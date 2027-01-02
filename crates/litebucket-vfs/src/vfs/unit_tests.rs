use super::*;
use bytes::Bytes;
use crate::crypto::KeyTexts;
use litebucket_cas::{ListedObject, ObjectData};
use std::ffi::{CString, c_void};
use std::sync::atomic::AtomicU64;

#[derive(Default)]
struct MemStore {
    objects: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
    etag_seq: AtomicU64,
    gets: AtomicU64,
    ranges: AtomicU64,
    puts: AtomicU64,
    deletes: AtomicU64,
    list_after_used: AtomicU64,
    put_delay_ms: AtomicU64,
}

impl BlockingObjectStore for MemStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        let (body, etag) = g
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        Ok(ObjectData {
            body: Bytes::copy_from_slice(body),
            etag: etag.clone(),
        })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.get_range_with_etag(key, start, end_inclusive).map(|(bytes, _)| bytes)
    }
    fn get_range_with_etag(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<(Bytes, Option<String>), S3Error> {
        self.ranges.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        let (body, etag) = g
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        let s = (start as usize).min(body.len());
        let e = ((end_inclusive as usize) + 1).min(body.len());
        Ok((Bytes::copy_from_slice(&body[s..e]), Some(etag.clone())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        self.objects.write().insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        // Setting it to 0 lets an upload that is waiting go on.
        let started = Instant::now();
        while key.contains("/ltx/")
            && started.elapsed() < Duration::from_millis(self.put_delay_ms.load(Ordering::Relaxed))
        {
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut g = self.objects.write();
        if g.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, expected: &str) -> Result<String, S3Error> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        let mut g = self.objects.write();
        match g.get(key) {
            Some((_, cur)) if cur == expected => {}
            _ => return Err(S3Error::PreconditionFailed(key.to_string())),
        }
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.deletes.fetch_add(1, Ordering::Relaxed);
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None)
    }
    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ListedObject>, S3Error> {
        if start_after.is_some() {
            self.list_after_used.fetch_add(1, Ordering::Relaxed);
        }
        let g = self.objects.read();
        Ok(g.iter()
            .filter(|(k, _)| {
                k.starts_with(prefix) && start_after.map(|sa| k.as_str() > sa).unwrap_or(true)
            })
            .map(|(k, (b, e))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: e.clone(),
            })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: 0,
            bytes_uploaded: 0,
            get_requests: self.gets.load(Ordering::Relaxed),
            range_requests: self.ranges.load(Ordering::Relaxed),
            put_requests: self.puts.load(Ordering::Relaxed),
            delete_requests: self.deletes.load(Ordering::Relaxed),
            retries: 0,
            precondition_failures: 0,
        }
    }
    fn reset_metrics(&self) {
        self.gets.store(0, Ordering::Relaxed);
        self.ranges.store(0, Ordering::Relaxed);
        self.puts.store(0, Ordering::Relaxed);
        self.deletes.store(0, Ordering::Relaxed);
    }
}

#[test]
fn an_app_does_not_wait_for_the_check_for_long() {
    let mut conn = Connection::open_in_memory().unwrap();
    let rows = "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 20000) INSERT INTO t SELECT x FROM n;";
    conn.execute_batch(&format!("CREATE TABLE t (id); CREATE INDEX i ON t(id); {rows}")).unwrap();
    assert_eq!(is_sound(&mut conn, Duration::ZERO), Ok(Some("after 0ns".into())));
    assert_eq!(is_sound(&mut conn, LOOK_FOR_A_MIX), Ok(None));
    // SQLite reports these, too, and the database is whole.
    conn.execute_batch("PRAGMA ignore_check_constraints = ON; CREATE TABLE c (x CHECK (x > 0)); INSERT INTO c VALUES (-1), (-2)").unwrap();
    conn.execute_batch("PRAGMA ignore_check_constraints = OFF; CREATE TABLE n (x); INSERT INTO n VALUES (NULL)").unwrap();
    conn.execute_batch("PRAGMA writable_schema = ON; UPDATE sqlite_schema SET sql = 'CREATE TABLE n (x NOT NULL)' WHERE name = 'n'").unwrap();
    conn.execute_batch("PRAGMA writable_schema = RESET").unwrap();
    let lines = conn.prepare("PRAGMA integrity_check").unwrap().query_map([], |r| r.get::<_, String>(0)).unwrap().count();
    assert_eq!(lines, 3);
    assert_eq!(is_sound(&mut conn, LOOK_FOR_A_MIX), Ok(None));
    conn.execute_batch("PRAGMA writable_schema = ON; UPDATE sqlite_schema SET rootpage = 2 WHERE name = 'i'").unwrap();
    conn.execute_batch("PRAGMA writable_schema = RESET").unwrap();
    assert!(is_sound(&mut conn, LOOK_FOR_A_MIX).is_err());
}

#[test]
fn a_super_journal_is_there_until_it_is_deleted() {
    let mut there = SuperJournals::default();
    let name = |database: &str, n: usize| format!("{database}-mj{n:06X}9AB");
    there.is_written(&name("a", 1));
    there.is_written(&name("b", 1));
    for n in 2..=SuperJournals::KEPT {
        there.is_written(&name("a", n)); // none of the others can be in the way of this many
    }
    assert!(there.has(&name("a", 1)) && there.has(&name("b", 1)) && !there.has(&name("a", 99)) && !there.has(&name("c", 1)));
    there.is_written(&name("a", 50));
    assert!(!there.has(&name("a", 1)) && there.has(&name("a", 50)) && there.has(&name("b", 1)));
    there.deleted(&name("b", 1));
    assert!(!there.has(&name("b", 1)) && !there.0.contains_key("b"), "nothing stays behind");
    for other in ["", "a", "a-journal", "a-wal", "file-mj000001XAB", "-mj00000", "üüüüüü"] {
        there.is_written(other);
        assert!(!there.has(other), "{other}");
    }
}

/// "Locked" is only possible if every name in the super-journal is certainly one of ours.
#[test]
fn a_name_in_a_super_journal_is_only_ours_without_a_doubt() {
    let file = std::env::temp_dir().join(format!("one-of-ours-{}", uuid::Uuid::new_v4()));
    let (name, journal) = (file.display().to_string(), format!("{}-journal", file.display()));
    let z_name = CString::new(name.clone()).unwrap();
    let has = |written: &str| OpenDatabases::has_journal(written.as_bytes());
    let written = format!("{journal}\0");
    assert!(!has(&written), "nobody has it open");
    let key = OpenDatabases::opened(z_name.as_ptr());
    OpenDatabases::opened(z_name.as_ptr());
    assert!(has(&written));
    assert!(!has(&journal) && !has(&format!("{name}\0")) && !has(&format!("{name}-other-journal\0")) && !has("") && !has("\0"), "not a name of ours");
    std::fs::write(&journal, "a local file has the same name").unwrap();
    assert!(!has(&written), "it can be the journal of a local file");
    std::fs::remove_file(&journal).unwrap();
    OpenDatabases::closed(key);
    assert!(has(&written), "one connection still has it open");
    OpenDatabases::closed(key);
    assert!(!has(&written), "it is closed");

    let db = S3SqliteDb::open_with_store(Arc::new(MemStore::default()), S3VfsOptions::new("one-of-ours")).unwrap();
    let written = format!("{}-journal\0", db.conn().path().unwrap());
    assert!(has(&written));
    drop(db);
    assert!(!has(&written), "its last connection is closed");
}

/// SQLite copies the old pages into its journal, with whatever people have written into a row. We must not remember them.
#[test]
fn a_page_that_ends_like_the_name_of_a_super_journal_does_not_stay_in_memory() {
    let db = S3SqliteDb::open_with_store(Arc::new(MemStore::default()), S3VfsOptions::new("looks-like-a-name")).unwrap();
    let mut rows = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000)
        SELECT i, '' FROM n;".to_string();
    // Each text fills a page of its own to the last byte, and the next one replaces it there.
    let part = "-mj0123449AB";
    for n in 0..=10 {
        rows += &format!("UPDATE t SET v = '12345{}' || printf('%012d', {n}000 + id) || '{}';", part.repeat(100), part.repeat(280));
    }
    db.conn().execute_batch(&rows).unwrap();
    let there = SuperJournals::all().lock();
    let from_a_page = there.0.values().flatten().filter(|name| name.ends_with(part)).count();
    assert_eq!(from_a_page, 0, "of 10,000 rows");
}

/// Laravel makes our router the default VFS. If the first database is a local file, SQLite asks there, also for ours.
#[test]
fn behind_the_router_a_super_journal_is_there_as_well() {
    let mut router: ffi::sqlite3_vfs = unsafe { std::mem::zeroed() };
    let mut ask = |name: &CStr| {
        let mut there = -1;
        assert_eq!(unsafe { router_access(&mut router, name.as_ptr(), ffi::SQLITE_ACCESS_EXISTS, &mut there) }, ffi::SQLITE_OK);
        there
    };
    let name = c"/srv/app/local.db-mj0A1B2C9FF";
    assert_eq!(ask(name), 0);
    SuperJournals::name_is_written(name.to_bytes());
    assert_eq!((ask(name), ask(c"/srv/app/local.db-mj0A1B2C9F0")), (1, 0));
}

/// The local file rolls back first and deletes it, without a sync. Ours still has to ask. If the commit is over, it is really gone.
#[test]
fn behind_the_router_only_the_end_of_the_commit_deletes_a_super_journal() {
    unsafe extern "C" fn deletes(_: *mut ffi::sqlite3_vfs, _: *const c_char, _: c_int) -> c_int {
        ffi::SQLITE_OK
    }
    let mut local = ffi::sqlite3_vfs { xDelete: Some(deletes), ..unsafe { std::mem::zeroed() } };
    let mut router = ffi::sqlite3_vfs { pAppData: (&raw mut local).cast(), ..unsafe { std::mem::zeroed() } };
    let name = c"/srv/app/other.db-mj0A1B2C9FF";
    SuperJournals::name_is_written(name.to_bytes());
    assert_eq!(unsafe { router_delete(&mut router, name.as_ptr(), 0) }, ffi::SQLITE_OK);
    assert!(SuperJournals::is_there(name.as_ptr()));
    assert_eq!(unsafe { router_delete(&mut router, name.as_ptr(), 1) }, ffi::SQLITE_OK);
    assert!(!SuperJournals::is_there(name.as_ptr()));
}

#[test]
fn a_refusal_is_said_at_once_and_then_every_five_minutes() {
    let (mut refusals, now) = (Refusals::default(), Instant::now());
    for (prefix, why, secs, due) in [
        ("c1", "with 9 pages", 0, true),
        ("c1", "with 9 pages", 1, false),
        ("c1", "with 10 pages", 2, false),
        ("c2", "with 9 pages", 2, true),
        ("c1", "another reason", 3, true),
        ("c1", "with 11 pages", 299, false),
        ("c1", "with 12 pages", 300, true),
        ("c1", "with 13 pages", 301, false),
    ] {
        assert_eq!(refusals.is_due(prefix, why, now + Duration::from_secs(secs)), due, "{prefix}, {why}, after {secs} s");
    }
}

#[test]
fn overlay_publish_and_retirement_are_mutually_exclusive() {
    use overlay::publish::{pin_root, protect_late_pins, verify_pin};
    let store = MemStore::default();
    let owner = "prod/";
    let snapshots = "prod/snapshots/";
    let chunk = "prod/snapshots/1.ltx".to_string();
    let boot = "prod/snapshots/1.lbp".to_string();
    let keys = vec![chunk.clone(), boot.clone()];
    let mut protected = HashSet::new();
    assert!(verify_pin(&store, owner, &keys).is_err());
    store.put_object(&chunk, vec![1]).unwrap();
    store.put_object(&boot, vec![1]).unwrap();
    let guard = protect_late_pins(&store, snapshots, &keys, &mut protected).unwrap();
    assert!(protected.is_empty());
    assert!(verify_pin(&store, owner, &keys).is_err());
    drop(guard);
    let record = BranchPinRecord {
        branch_prefix: "previews/1".into(),
        manifest_txid: 1,
        pinned_keys: keys.clone(),
        created_at_ms: 1,
        expires_at_ms: Some(2),
        fork_txid: Some(1),
        fork_manifest: None,
    };
    let pin = branch_pin_object_key(&pin_root(owner), "previews/1/");
    store
        .put_object(&pin, serde_json::to_vec(&record).unwrap())
        .unwrap();
    verify_pin(&store, owner, &keys).unwrap();
    let _guard = protect_late_pins(&store, snapshots, &keys, &mut protected).unwrap();
    assert!(protected.contains(&chunk));
    assert!(protected.contains(&boot));
}

#[test]
fn coalesced_readahead_slashes_cold_scan_range_gets() {
    let store = Arc::new(MemStore::default());
    let mut w_opts = S3VfsOptions::new("ra-test");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    w_opts.flush_max_pages = 512;
    let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT NOT NULL);")
        .unwrap();
    let pad = "x".repeat(1500);
    for i in 1..=200i64 {
        w.conn().execute("INSERT INTO t VALUES (?1, ?2)", (i, &pad)).unwrap();
    }
    w.flush().unwrap();
    let pages = w.stats().commit_pages;
    assert!(pages >= 80, "expected >= 80 pages, got {pages}");
    drop(w);

    // Cold open with coalesced read-ahead (32 pages = 128 KB) + L2 SSD cache + tiny 4-page L1
    let l2_dir = std::env::temp_dir().join(format!("s3ltx-ra-test-{}", uuid::Uuid::new_v4()));
    let mut r_opts = S3VfsOptions::new("ra-test");
    r_opts.cache_pages = 4;
    r_opts.readahead_pages = 32;
    r_opts.disk_cache_dir = Some(l2_dir.clone());
    r_opts.disk_cache_bytes = 8 * 1024 * 1024;
    let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    r.reset_s3_metrics();

    let cnt: i64 = r.conn().query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0)).unwrap();
    assert_eq!(cnt, 200);
    let range_gets = r.stats().s3.range_requests;
    assert!(
        range_gets <= 8,
        "coalesced read-ahead should scan {pages} pages in <= 8 Range GETs, used {range_gets}"
    );

    // Second scan must hit L2 SSD with ZERO S3 Range GETs
    r.reset_s3_metrics();
    let cnt2: i64 = r.conn().query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0)).unwrap();
    assert_eq!(cnt2, 200);
    assert_eq!(r.stats().s3.range_requests, 0);
    assert!(r.stats().disk_cache_hits >= 50);
    drop(r);
    let _ = std::fs::remove_dir_all(&l2_dir);
}

#[test]
fn push_and_pull_handles_wal_8k_pages_force_corrupt_and_pitr() {
    let store = Arc::new(MemStore::default());
    let dir = std::env::temp_dir().join(format!("s3ltx-pp-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();

    // 1. WAL-mode local DB with 8192-byte pages!
    let wal_path = dir.join("wal8k.sqlite3");
    {
        let c = Connection::open(&wal_path).unwrap();
        c.execute_batch(
            "PRAGMA page_size = 8192; PRAGMA journal_mode = WAL;
             CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);
             INSERT INTO items (name) VALUES ('one'), ('two');",
        )
        .unwrap();
    }
    let rep = push_sqlite_file_with_store(store.clone(), "mig8k", &wal_path, false).unwrap();
    assert_eq!(rep.page_size, 8192);
    assert_eq!(rep.txid, 1);

    // Source file MUST still have untouched WAL header bytes (2, 2)!
    let orig_hdr = std::fs::read(&wal_path).unwrap();
    assert_eq!((orig_hdr[18], orig_hdr[19]), (2, 2));

    // Second push without --force MUST fail; with --force MUST succeed!
    assert!(push_sqlite_file_with_store(store.clone(), "mig8k", &wal_path, false).is_err());
    let forced = push_sqlite_file_with_store(store.clone(), "mig8k", &wal_path, true).unwrap();
    assert_eq!(forced.txid, 2);

    // Corrupt / non-SQLite file MUST be rejected
    let bad = dir.join("corrupt.sqlite3");
    std::fs::write(&bad, b"not a sqlite database at all").unwrap();
    assert!(push_sqlite_file_with_store(store.clone(), "bad", &bad, false).is_err());

    // Open pushed 8K DB in S3SqliteDb, write txid=3, then pull head AND pull --txid 2!
    let db = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("mig8k")).unwrap();
    db.conn().execute("INSERT INTO items (name) VALUES ('three')", []).unwrap();
    drop(db);

    let out_head = dir.join("head.sqlite3");
    let r_head = pull_sqlite_file_with_store(store.clone(), "mig8k", &out_head, None).unwrap();
    assert_eq!(r_head.integrity_check, "ok");
    assert_eq!(r_head.page_size, 8192);
    let c_head = Connection::open(&out_head).unwrap();
    let n_head: i64 = c_head.query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
    assert_eq!(n_head, 3);

    let out_tx2 = dir.join("tx2.sqlite3");
    let r_tx2 =
        pull_sqlite_file_with_store(store.clone(), "mig8k", &out_tx2, Some(forced.txid)).unwrap();
    assert_eq!(r_tx2.integrity_check, "ok");
    let c_tx2 = Connection::open(&out_tx2).unwrap();
    let n_tx2: i64 = c_tx2.query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
    assert_eq!(n_tx2, 2);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn async_background_compaction_with_concurrent_commits_never_404s() {
    let store = Arc::new(MemStore::default());
    let mut opts = S3VfsOptions::new("async-gc");
    opts.async_compact = true;
    opts.compact_every_txids = 4;
    opts.retain_txids = 2;
    opts.cache_pages = 2; // Tiny L1 forces re-reads from S3 after background GC!
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn()
        .execute_batch("CREATE TABLE log (id INTEGER PRIMARY KEY, msg TEXT);")
        .unwrap();
    for i in 1..=16i64 {
        db.conn()
            .execute("INSERT INTO log VALUES (?1, ?2)", (i, format!("row-{i}-{}", "z".repeat(400))))
            .unwrap();
        std::thread::sleep(Duration::from_millis(5));
    }

    // Wait for any in-flight background compactor to finish cleanly
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.state.inner.lock().compacting_in_flight.load(Ordering::SeqCst)
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(5));
    }

    // Live connection with tiny 2-page L1 MUST still read every row with ZERO 404s!
    let live_cnt: i64 = db.conn().query_row("SELECT COUNT(*) FROM log", [], |r| r.get(0)).unwrap();
    assert_eq!(live_cnt, 16);
    let chk: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(chk, "ok");
    assert!(db.verify_ltx_chain().unwrap() >= 17);

    // Fresh cold connection MUST also see all 16 rows & pass integrity_check
    let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("async-gc")).unwrap();
    let cold_cnt: i64 = cold.conn().query_row("SELECT COUNT(*) FROM log", [], |r| r.get(0)).unwrap();
    assert_eq!(cold_cnt, 16);
}

#[test]
fn parallel_cold_boot_and_start_after_catch_up() {
    let store = Arc::new(MemStore::default());
    let a = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("par-boot")).unwrap();
    a.conn().execute_batch("CREATE TABLE k (id INTEGER PRIMARY KEY);").unwrap();
    for i in 1..=20i64 {
        a.conn().execute("INSERT INTO k VALUES (?1)", [i]).unwrap();
    }

    // Cold boot B across 21 uncompacted LTX files using parallel Wave 1 + Wave 2
    let mut b = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("par-boot")).unwrap();
    assert_eq!(b.current_txid(), 21);
    let cnt: i64 = b.conn().query_row("SELECT COUNT(*) FROM k", [], |r| r.get(0)).unwrap();
    assert_eq!(cnt, 20);

    // Write 3 more txids on A, then catch_up on B -> must use start-after and fetch only 3 headers!
    for i in 21..=23i64 {
        a.conn().execute("INSERT INTO k VALUES (?1)", [i]).unwrap();
    }
    store.reset_metrics();
    let before_sa = store.list_after_used.load(Ordering::Relaxed);
    let applied = b.catch_up().unwrap();
    assert_eq!(applied, 3);
    assert!(store.list_after_used.load(Ordering::Relaxed) > before_sa);
    // 3 new LTX headers + 1 page-1 read during reopen_conn() PRAGMA check (vs 24 without start-after!)
    assert!(store.metrics_snapshot().range_requests <= 4);
    let cnt2: i64 = b.conn().query_row("SELECT COUNT(*) FROM k", [], |r| r.get(0)).unwrap();
    assert_eq!(cnt2, 23);
}

#[test]
fn fenced_strict_immediately_catches_up_despite_long_refresh_ms() {
    let store = Arc::new(MemStore::default());
    let a = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("fence-refresh")).unwrap();
    a.conn().execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO items VALUES (1, 'a');").unwrap();

    let mut opts_b = S3VfsOptions::new("fence-refresh");
    opts_b.auto_refresh_on_lock = true;
    opts_b.refresh_interval_ms = 60_000; // 60s warm read cache window
    let b = S3SqliteDb::open_with_store(store.clone(), opts_b).unwrap();
    // Prime B's last_refresh
    let n0: i64 = b.conn().query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
    assert_eq!(n0, 1);

    // A advances head while B's 60s refresh window is still active
    a.conn().execute("INSERT INTO items VALUES (2, 'b')", []).unwrap();

    // B attempts write -> hits 412 fence (SQLITE_BUSY)
    let err = b.conn().execute("INSERT INTO items VALUES (3, 'c')", []);
    assert!(err.is_err(), "stale writer B must be fenced by 412");

    // Immediately retrying on B MUST bypass the 60s refresh_ms window via force_fence_catchup and succeed!
    b.conn().execute("INSERT INTO items VALUES (3, 'c')", []).unwrap();
    let n_final: i64 = b.conn().query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
    assert_eq!(n_final, 3);
}

/// The upload of a commit stands still, and reads go on. A read that waits for it would never end, however
/// fast the machine is.
#[test]
fn non_blocking_put_allows_concurrent_reads() {
    let store = Arc::new(MemStore::default());
    let db = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("nonblock-put")).unwrap();
    db.conn()
        .execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO items VALUES (1, 'committed');")
        .unwrap();

    // Connections that share the exact same registered S3DbState (just like sqlx::SqlitePool!)
    let reg_key = db.reg_key.clone();
    let open = move || {
        Connection::open_with_flags_and_vfs(&reg_key, OpenFlags::SQLITE_OPEN_READ_WRITE, VFS_NAME).unwrap()
    };
    let count = |conn: &Connection| conn.query_row("SELECT COUNT(*) FROM items", [], |r| r.get::<_, i64>(0));
    let reader_conn = open();

    store.put_delay_ms.store(u64::MAX, Ordering::Relaxed);
    let puts = store.puts.load(Ordering::Relaxed);
    let writer = std::thread::spawn(move || {
        open().execute("INSERT INTO items VALUES (2, 'in-flight')", []).unwrap();
    });
    while store.puts.load(Ordering::Relaxed) == puts {
        assert!(!writer.is_finished(), "the commit ended without an upload");
        std::thread::sleep(Duration::from_millis(1));
    }

    let (tx, rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for _ in 0..5 {
            let _ = tx.send(count(&reader_conn));
        }
        reader_conn
    });
    let seen: Result<Vec<_>, _> = (0..5).map(|_| rx.recv_timeout(Duration::from_secs(60))).collect();
    // Whatever came out, the upload goes on now, so that both threads can end.
    store.put_delay_ms.store(0, Ordering::Relaxed);
    writer.join().unwrap();
    let reader_conn = reader.join().unwrap();

    for cnt in seen.expect("a read waited for the upload of another connection's commit") {
        assert_eq!(cnt.unwrap(), 1, "reader must see committed snapshot (no dirty read!)");
    }
    // Once the writer's PUT completes, the reader sees row 2 cleanly!
    assert_eq!(count(&reader_conn).unwrap(), 2);
}

#[test]
fn zero_wrapper_cross_node_writes_updates_deletes_with_write_lease() {
    let store = Arc::new(MemStore::default());
    let mut opts_a = S3VfsOptions::new("lease-zero-wrap");
    opts_a.write_lease = true;
    opts_a.write_lease_ttl_ms = 2_000;
    let a = S3SqliteDb::open_with_store(store.clone(), opts_a).unwrap();
    a.conn()
        .execute_batch(
            "CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL UNIQUE, edits INTEGER NOT NULL DEFAULT 0);",
        )
        .unwrap();

    let mut opts_b = S3VfsOptions::new("lease-zero-wrap");
    opts_b.write_lease = true;
    opts_b.write_lease_ttl_ms = 2_000;
    let b = S3SqliteDb::open_with_store(store.clone(), opts_b).unwrap();

    // ZERO retry wrappers! Two independent nodes concurrently doing INSERT, UPDATE, and DELETE!
    let t_a = std::thread::spawn(move || {
        for i in 1..=6i64 {
            a.conn()
                .execute("INSERT INTO posts (title) VALUES (?1)", [format!("a-{i}")])
                .unwrap();
            a.conn()
                .execute("UPDATE posts SET edits = edits + 1 WHERE title = ?1", [format!("a-{i}")])
                .unwrap();
        }
        a.conn()
            .execute("DELETE FROM posts WHERE title = 'a-6'", [])
            .unwrap();
        a
    });
    let t_b = std::thread::spawn(move || {
        for i in 1..=6i64 {
            b.conn()
                .execute("INSERT INTO posts (title) VALUES (?1)", [format!("b-{i}")])
                .unwrap();
            b.conn()
                .execute("UPDATE posts SET edits = edits + 1 WHERE title = ?1", [format!("b-{i}")])
                .unwrap();
        }
        b.conn()
            .execute("DELETE FROM posts WHERE title = 'b-6'", [])
            .unwrap();
        b
    });

    let _a = t_a.join().unwrap();
    let _b = t_b.join().unwrap();

    let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("lease-zero-wrap")).unwrap();
    let (cnt, sum_edits): (i64, i64) = cold
        .conn()
        .query_row("SELECT COUNT(*), COALESCE(SUM(edits), 0) FROM posts", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    let chk: String = cold
        .conn()
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 10, "expected 5 a-rows + 5 b-rows after 2 deletes");
    assert_eq!(sum_edits, 10, "every surviving row must have edits=1");
    assert_eq!(chk, "ok");
}

#[test]
fn batched_mode_write_lease_handoff_preserves_all_staged_commits() {
    let store = Arc::new(MemStore::default());
    let mut opts_a = S3VfsOptions::new("batched-handoff");
    opts_a.sync_mode = SyncMode::Batched;
    opts_a.flush_interval_ms = 0; // disable bg flusher so all 20 rows stay staged in RAM until handoff!
    opts_a.write_lease = true;
    opts_a.write_lease_ttl_ms = 2_000;
    let a = S3SqliteDb::open_with_store(store.clone(), opts_a).unwrap();
    a.conn()
        .execute_batch("CREATE TABLE ledger (id INTEGER PRIMARY KEY, val INTEGER NOT NULL);")
        .unwrap();
    for i in 1..=20i64 {
        a.conn()
            .execute("INSERT INTO ledger VALUES (?1, ?2)", (i, i * 10))
            .unwrap();
    }
    assert!(a.stats().staged_commits >= 20, "writes must still be staged in RAM on node A");

    // Node B boots in Batched mode and immediately writes + updates + deletes with ZERO retry wrapper!
    let mut opts_b = S3VfsOptions::new("batched-handoff");
    opts_b.sync_mode = SyncMode::Batched;
    opts_b.flush_interval_ms = 0;
    opts_b.write_lease = true;
    opts_b.write_lease_ttl_ms = 2_000;
    let b = S3SqliteDb::open_with_store(store.clone(), opts_b).unwrap();
    b.conn().execute("INSERT INTO ledger VALUES (21, 210)", []).unwrap();
    b.conn().execute("UPDATE ledger SET val = 999 WHERE id = 1", []).unwrap();
    b.conn().execute("DELETE FROM ledger WHERE id = 20", []).unwrap();
    b.flush().unwrap();

    let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("batched-handoff")).unwrap();
    let cnt: i64 = cold.conn().query_row("SELECT COUNT(*) FROM ledger", [], |r| r.get(0)).unwrap();
    let v1: i64 = cold.conn().query_row("SELECT val FROM ledger WHERE id = 1", [], |r| r.get(0)).unwrap();
    let chk: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(cnt, 20, "20 A rows + 1 B row - 1 deleted row = 20");
    assert_eq!(v1, 999);
    assert_eq!(chk, "ok");
    drop(a);
}

#[test]
fn pipelined_batched_flushes_immediately_without_waiting_for_timer() {
    let store = Arc::new(MemStore::default());
    let mut opts = S3VfsOptions::new("pipelined-flush");
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 60_000; // 60s fallback timer — Condvar MUST wake immediately at t=0ms!
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn()
        .execute_batch("CREATE TABLE ev (id INTEGER PRIMARY KEY, msg TEXT);")
        .unwrap();
    db.flush().unwrap();

    let until = |what: &str, so: &dyn Fn() -> bool| {
        let started = Instant::now();
        while !so() {
            assert!(started.elapsed() < Duration::from_secs(30), "not in 30 s: {what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    };

    // A single write goes up at once, and not when the timer says so.
    store.reset_metrics();
    db.conn().execute("INSERT INTO ev VALUES (1, 'instant')", []).unwrap();
    until("the upload begins", &|| store.metrics_snapshot().put_requests > 0);
    until("it is done", &|| db.stats().staged_commits == 0 && db.state.inner.lock().flush_gate.try_lock().is_some());

    // The upload of the first one is held back until the nine others have said OK, and then they go up together. A COMMIT that
    // waits for it takes 20 seconds. So much time is no question of how busy the machine is.
    store.reset_metrics();
    store.put_delay_ms.store(20_000, Ordering::Relaxed);
    let started = Instant::now();
    for i in 2..=11i64 {
        db.conn().execute("INSERT INTO ev VALUES (?1, ?2)", (i, format!("burst-{i}"))).unwrap();
        assert!(started.elapsed() < Duration::from_secs(15), "commit {i} waited for an upload");
        until("the upload begins", &|| store.metrics_snapshot().put_requests > 0);
    }
    store.put_delay_ms.store(0, Ordering::Relaxed);
    until("everything is uploaded", &|| db.stats().staged_commits == 0 && db.state.inner.lock().flush_gate.try_lock().is_some());
    assert_eq!(store.metrics_snapshot().put_requests, 2, "the nine others didn't go up together");

    let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("pipelined-flush")).unwrap();
    let cnt: i64 = cold.conn().query_row("SELECT COUNT(*) FROM ev", [], |r| r.get(0)).unwrap();
    assert_eq!(cnt, 11);
}

#[test]
fn security_regressions_encryption_downgrade_and_uri_override_blocked() {
    let key = EncryptionKey::from_bytes([0x5Au8; 32]);
    let plain_page = vec![0xAAu8; 4096];
    let loc = PageLocation {
        key: Arc::from("tenants/acme/main/ltx/0000000000000001.ltx"),
        start: 68,
        end: 68 + 4095,
        encrypted: false,
        min_txid: 1,
        txid: 1,
        is_snapshot: false,
        file: None,
    };

    // 1. Encryption downgrade attack: unencrypted page MUST fail closed when key is set!
    let err = decode_stored_page(&plain_page, 4096, &loc, 1, Some(&key), false).unwrap_err();
    assert!(
        err.to_string().contains("downgrade") || err.to_string().contains("unencrypted"),
        "expected downgrade rejection, got: {err}"
    );

    // Explicit plaintext migration flag (`allow_plaintext_read = true`) permits one-time rekey.
    assert_eq!(
        decode_stored_page(&plain_page, 4096, &loc, 1, Some(&key), true).unwrap(),
        plain_page
    );

    // 2. Duplicate matrix params (`%3Bprefix=...` decoded by SQLite) must be rejected.
    let dup_uri = std::ffi::CString::new("tenants/acme;prefix=evil;prefix=tenants/acme").unwrap();
    let parsed = unsafe { parse_uri_params(dup_uri.as_ptr(), 0) };
    assert!(parsed.is_err(), "duplicate matrix parameter must be rejected");

    // 3. S3Config Debug output must redact secret_key and session_token.
    let mut cfg = S3Config::local_dev();
    cfg.secret_key = "SUPER_SECRET_DO_NOT_LOG".into();
    cfg.session_token = Some("SESSION_TOKEN_DO_NOT_LOG".into());
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("SUPER_SECRET_DO_NOT_LOG"));
    assert!(!dbg.contains("SESSION_TOKEN_DO_NOT_LOG"));
    assert!(dbg.contains("[REDACTED]"));
}

#[test]
fn cold_open_inline_warms_l1_and_consumes_prefetched_list() {
    let store = Arc::new(MemStore::default());
    let key = EncryptionKey::from_bytes([0x3Cu8; 32]);

    let mut writer_opts = S3VfsOptions::new("inline-warm");
    writer_opts.encryption_key = Some(key.clone());
    writer_opts.tenant_key_id = Some("acme".into());
    let writer = S3SqliteDb::open_with_store(store.clone(), writer_opts).unwrap();
    writer
        .conn()
        .execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, val INTEGER);
             INSERT INTO items VALUES (1, 'alpha', 10), (2, 'beta', 20);",
        )
        .unwrap();
    writer
        .conn()
        .execute("INSERT INTO items VALUES (3, 'gamma', 30)", [])
        .unwrap();
    drop(writer);

    // Simulate `laravel-tenanted` `check_exists` calling `s3_prefix_exists_and_prefetch`
    // right before opening the tenant DB (non-empty bucket isolates prefetch entries).
    assert!(s3_prefix_exists_and_prefetch(store.as_ref(), "test-bucket", "inline-warm").unwrap());
    let (manifest_obj, prefetched_ltx) =
        take_prefetched_list("test-bucket", "inline-warm/").expect("prefetched list must be stashed");
    // It only says that the database uses the main key. Nothing is compacted yet.
    let manifest: SnapshotManifest = serde_json::from_slice(&manifest_obj.expect("the first commit settles the key").body).unwrap();
    assert_eq!((manifest.snapshot_txid, manifest.wrapped_dek), (0, None));
    assert_eq!(prefetched_ltx.len(), 3);
    // Single-use: a second take must return None.
    assert!(take_prefetched_list("test-bucket", "inline-warm/").is_none());

    store.reset_metrics();
    let tmp_cache = std::env::temp_dir().join(format!(
        "litebucket-inline-warm-test-{}",
        uuid::Uuid::new_v4()
    ));
    let mut reader_opts = S3VfsOptions::new("inline-warm");
    reader_opts.encryption_key = Some(key);
    reader_opts.tenant_key_id = Some("acme".into());
    reader_opts.disk_cache_dir = Some(tmp_cache.clone());
    reader_opts.disk_cache_bytes = 2 * 1024 * 1024;
    reader_opts.warmup_mode = WarmupMode::Auto;
    let reader = S3SqliteDb::open_with_store(store.clone(), reader_opts).unwrap();

    let boot_metrics = store.metrics_snapshot();
    let boot_ranges = boot_metrics.range_requests;
    assert!(
        (1..=3).contains(&boot_ranges),
        "expected 1 Range GET per LTX file, got {boot_ranges}"
    );

    let sum: i64 = reader
        .conn()
        .query_row("SELECT SUM(val) FROM items", [], |r| r.get(0))
        .unwrap();
    assert_eq!(sum, 60);

    // Give any accidental background L2 prefetcher a brief moment to fire if it wasn't skipped.
    std::thread::sleep(Duration::from_millis(40));
    let after_metrics = store.metrics_snapshot();
    let stats = reader.stats();
    assert_eq!(
        stats.cache_misses, 0,
        "small encrypted DB must warm L1 inline during open with 0 cold page misses"
    );
    assert_eq!(
        after_metrics.range_requests, boot_ranges,
        "first SELECT + L2 mirror must incur 0 post-boot S3 Range GETs"
    );

    // Whoever opens it after such a look takes the manifest from there. It is only asked for once, next to the commits: is there a newer one?
    assert!(s3_prefix_exists_and_prefetch(store.as_ref(), "test-bucket", "inline-warm").unwrap());
    store.reset_metrics();
    {
        let mut g = reader.state.inner.lock();
        g.s3_bucket = "test-bucket".into();
        g.load_initial_index().unwrap();
        assert!(g.manifest_dek_persisted && g.manifest_wrapped_dek.is_none(), "it says that the database uses the main key");
    }
    assert_eq!(store.metrics_snapshot().get_requests, 1);
    assert!(take_prefetched_list("test-bucket", "inline-warm/").is_none(), "the open has used it");
    drop(reader);
    let _ = std::fs::remove_dir_all(&tmp_cache);
}

#[test]
fn catch_up_inline_warms_delta_ltx_into_l1() {
    let store = Arc::new(MemStore::default());
    let key = EncryptionKey::from_bytes([0x77u8; 32]);

    let mut opts_w = S3VfsOptions::new("catchup-inline");
    opts_w.encryption_key = Some(key.clone());
    let writer = S3SqliteDb::open_with_store(store.clone(), opts_w).unwrap();
    writer
        .conn()
        .execute_batch("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT); INSERT INTO kv VALUES (1, 'a');")
        .unwrap();

    let mut opts_r = S3VfsOptions::new("catchup-inline");
    opts_r.encryption_key = Some(key);
    let mut reader = S3SqliteDb::open_with_store(store.clone(), opts_r).unwrap();
    let _: String = reader
        .conn()
        .query_row("SELECT v FROM kv WHERE k = 1", [], |r| r.get(0))
        .unwrap();

    writer
        .conn()
        .execute("INSERT INTO kv VALUES (2, 'b-delta')", [])
        .unwrap();

    let misses_before = reader.stats().cache_misses;
    let applied = reader.catch_up().unwrap();
    assert_eq!(applied, 1);
    let ranges_after_catchup = store.metrics_snapshot().range_requests;

    let val: String = reader
        .conn()
        .query_row("SELECT v FROM kv WHERE k = 2", [], |r| r.get(0))
        .unwrap();
    assert_eq!(val, "b-delta");
    assert_eq!(
        reader.stats().cache_misses, misses_before,
        "catch_up must pre-populate small delta LTX frames directly into L1"
    );
    assert_eq!(
        store.metrics_snapshot().range_requests, ranges_after_catchup,
        "reading newly caught-up delta row must incur 0 extra S3 Range GETs"
    );
}

#[test]
fn flush_staged_and_flush_prefix_preserve_write_lease() {
    let store = Arc::new(MemStore::default());
    let prefix = format!("lease-preserve-{}", uuid::Uuid::new_v4());
    let mut opts = S3VfsOptions::new(&prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0;
    opts.write_lease = true;
    opts.write_lease_ttl_ms = 5_000;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();

    db.conn()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
        .unwrap();
    assert!(flush_prefix(&prefix).unwrap());
    assert_eq!(db.stats().staged_commits, 0);
    assert!(
        db.state.inner.lock().lease_held_until.is_some(),
        "flush_prefix must keep the active write lease hot in RAM"
    );

    // Pause background lease poller so we deterministically measure ONLY foreground write + flush S3 calls.
    db.state.inner.lock().paused_bg.store(true, Ordering::Relaxed);
    std::thread::sleep(Duration::from_millis(20));

    // Next write + flush_staged_dbs: 1 PUT of the LTX and 1 GET of the manifest, nothing for the lease.
    store.reset_metrics();
    db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
    assert!(flush_staged_dbs() >= 1);
    let m = store.metrics_snapshot();
    assert_eq!(
        m.get_requests, 1,
        "with an active write lease only the manifest is looked at, not write_lock.json"
    );
    assert_eq!(m.put_requests, 1, "expected only 1 LTX frame PUT, no lease thrashing");
    assert!(db.state.inner.lock().lease_held_until.is_some());

    // This is what `flush_all_open_dbs` does with every database. Here it would take the leases of the tests that run beside this
    // one. That it gives back all of them is in `tests/shutdown_drain.rs` and `tests/rolling_deploy.rs`.
    let _ = flush_and_confirm(&db.state.inner, None);
    release_write_lease_unless_needed(&db.state.inner);
    assert!(
        db.state.inner.lock().lease_held_until.is_none(),
        "nobody needs the lease any more, and it wasn't given back"
    );
}

#[test]
fn cold_open_compacted_small_db_inline_warms_chunk_with_zero_misses() {
    let store = Arc::new(MemStore::default());
    let key = EncryptionKey::from_bytes([0x6Du8; 32]);

    let mut writer_opts = S3VfsOptions::new("compacted-inline");
    writer_opts.encryption_key = Some(key.clone());
    writer_opts.tenant_key_id = Some("globex".into());
    let writer = S3SqliteDb::open_with_store(store.clone(), writer_opts).unwrap();
    writer
        .conn()
        .execute_batch(
            "CREATE TABLE projects (id INTEGER PRIMARY KEY, name TEXT, score INTEGER);
             INSERT INTO projects VALUES (1, 'one', 10), (2, 'two', 20);",
        )
        .unwrap();
    // Compact into chunked snapshot (`manifest.json` + 1 small chunk), then add 1 tail LTX!
    let report = writer.compact_and_gc().unwrap();
    assert_eq!(report.manifest.chunks.len(), 1);
    assert!(
        report.manifest.inline_chunk_b64.is_some(),
        "small single-chunk compacted DB must embed inline_chunk_b64 in manifest.json for 1-RTT cold boots"
    );

    // First verify TRUE 1-RTT cold boot (no tail LTX): 0 Range GETs, 0 cold cache misses!
    store.reset_metrics();
    {
        let mut r0_opts = S3VfsOptions::new("compacted-inline");
        r0_opts.encryption_key = Some(key.clone());
        r0_opts.tenant_key_id = Some("globex".into());
        let r0 = S3SqliteDb::open_with_store(store.clone(), r0_opts).unwrap();
        assert_eq!(
            store.metrics_snapshot().range_requests,
            0,
            "compacted small DB with no tail LTX must boot in 1 Wave-1 RTT with ZERO Range GETs!"
        );
        let sum0: i64 = r0
            .conn()
            .query_row("SELECT SUM(score) FROM projects", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sum0, 30);
        assert_eq!(r0.stats().cache_misses, 0);
        assert_eq!(store.metrics_snapshot().range_requests, 0);
    }

    // Now add 1 tail LTX after compaction and verify Wave 2 fetches ONLY the 1 tail LTX!
    writer
        .conn()
        .execute("INSERT INTO projects VALUES (3, 'three', 30)", [])
        .unwrap();
    drop(writer);

    // Also verify `s3_prefix_exists_and_prefetch` stashes the full `manifest.json` body so
    // compacted tenant cold opens skip Wave 1 completely!
    assert!(
        s3_prefix_exists_and_prefetch(store.as_ref(), "test-bucket", "compacted-inline")
            .unwrap()
    );
    let (prefetched_manifest, prefetched_ltx) =
        take_prefetched_list("test-bucket", "compacted-inline/")
            .expect("compacted prefetch must be stashed");
    assert!(
        prefetched_manifest.is_some(),
        "s3_prefix_exists_and_prefetch must prefetch manifest.json body in parallel with ltx/ LIST"
    );
    assert!(!prefetched_ltx.is_empty());

    store.reset_metrics();
    let mut reader_opts = S3VfsOptions::new("compacted-inline");
    reader_opts.encryption_key = Some(key);
    reader_opts.tenant_key_id = Some("globex".into());
    let reader = S3SqliteDb::open_with_store(store.clone(), reader_opts).unwrap();
    let boot_ranges = store.metrics_snapshot().range_requests;
    assert_eq!(
        boot_ranges, 1,
        "Wave 2 should fetch ONLY the 1 tail LTX (compacted chunk came inline from manifest.json!)"
    );

    let sum: i64 = reader
        .conn()
        .query_row("SELECT SUM(score) FROM projects", [], |r| r.get(0))
        .unwrap();
    assert_eq!(sum, 60);
    assert_eq!(
        reader.stats().cache_misses,
        0,
        "compacted small encrypted DB must warm L1 inline with 0 cold page misses"
    );
    assert_eq!(
        store.metrics_snapshot().range_requests,
        boot_ranges,
        "first SELECT on compacted small DB must incur 0 post-boot S3 Range GETs"
    );
}

#[test]
fn shared_global_scheduler_and_read_your_writes_catch_up_prefix() {
    let store = Arc::new(MemStore::default());
    let prefix = format!("ryw-{}", uuid::Uuid::new_v4().simple());

    let mut primary_opts = S3VfsOptions::new(&prefix);
    primary_opts.sync_mode = SyncMode::Batched;
    primary_opts.flush_interval_ms = 50;
    let primary = S3SqliteDb::open_with_store(store.clone(), primary_opts).unwrap();
    primary
        .conn()
        .execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT); INSERT INTO items VALUES (1, 'init');")
        .unwrap();
    let tx1 = flush_staged_prefix_or_all(Some(&prefix)).unwrap();
    assert!(tx1 >= 1);

    let mut replica_opts = S3VfsOptions::new(&prefix);
    replica_opts.sync_mode = SyncMode::Batched;
    replica_opts.flush_interval_ms = 0;
    replica_opts.refresh_interval_ms = 60_000; // long poll interval to prove immediate catch_up_prefix!
    let replica = S3SqliteDb::open_with_store(store.clone(), replica_opts).unwrap();
    let v1: String = replica
        .conn()
        .query_row("SELECT val FROM items WHERE id = 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v1, "init");

    // Primary commits a batched write (instant local commit) and flushes for forwarded-write RYW.
    primary
        .conn()
        .execute("INSERT INTO items VALUES (2, 'fresh-from-primary')", [])
        .unwrap();
    let tx2 = flush_staged_prefix_or_all(Some(&prefix)).unwrap();
    assert!(tx2 > tx1);

    // Replica calls `catch_up_prefix` right after forwarded write returns -> sees row immediately!
    let seen_tx = catch_up_prefix(Some(&prefix)).unwrap();
    assert!(seen_tx >= tx2);
    let v2: String = replica
        .conn()
        .query_row("SELECT val FROM items WHERE id = 2", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v2, "fresh-from-primary");

    // Also verify background global scheduler flushes a batched write automatically without manual flush!
    primary
        .conn()
        .execute("INSERT INTO items VALUES (3, 'auto-flushed')", [])
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if primary.stats().staged_commits == 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        primary.stats().staged_commits,
        0,
        "shared global flusher pool must drain staged batched writes automatically"
    );
}

#[test]
fn catch_up_to_txid_fast_path_and_convergence() {
    let store = Arc::new(MemStore::default());
    let prefix = format!("txid-ryw-{}", uuid::Uuid::new_v4().simple());

    let mut p_opts = S3VfsOptions::new(&prefix);
    p_opts.sync_mode = SyncMode::Batched;
    p_opts.flush_interval_ms = 50;
    let primary = S3SqliteDb::open_with_store(store.clone(), p_opts).unwrap();
    primary
        .conn()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'v1');")
        .unwrap();
    let tx1 = flush_staged_prefix_or_all(Some(&prefix)).unwrap();

    let mut s_opts = S3VfsOptions::new(&prefix);
    s_opts.sync_mode = SyncMode::Batched;
    s_opts.flush_interval_ms = 0;
    s_opts.refresh_interval_ms = 60_000;
    let standby = S3SqliteDb::open_with_store(store.clone(), s_opts).unwrap();
    assert_eq!(effective_txid_for_prefix(Some(&prefix)), Some(tx1));

    // Fast path: already at tx1 -> 0 extra S3 requests!
    let before_gets = store.metrics_snapshot().get_requests;
    let before_ranges = store.metrics_snapshot().range_requests;
    let fast = catch_up_to_txid(Some(&prefix), tx1, 500).unwrap();
    assert_eq!(fast, tx1);
    assert_eq!(store.metrics_snapshot().get_requests, before_gets);
    assert_eq!(store.metrics_snapshot().range_requests, before_ranges);

    // Primary commits a batched write (instant local commit, flushed async at t=0ms).
    primary
        .conn()
        .execute("INSERT INTO t VALUES (2, 'v2-direct-primary')", [])
        .unwrap();
    let watermark = effective_txid_for_prefix(Some(&prefix)).unwrap();
    assert!(
        watermark > tx1,
        "effective_txid must predict next txid even while batched commit is staged/flushing"
    );

    // Standby immediately calls catch_up_to_txid(watermark) -> waits briefly for primary's async
    // flush to land in S3 and converges!
    let reached = catch_up_to_txid(Some(&prefix), watermark, 1_500).unwrap();
    assert!(reached >= watermark);
    let val: String = standby
        .conn()
        .query_row("SELECT v FROM t WHERE id = 2", [], |r| r.get(0))
        .unwrap();
    assert_eq!(val, "v2-direct-primary");
}

#[test]
fn cold_owner_probe_caches_and_invalidates() {
    let store = Arc::new(MemStore::default());
    let prefix = format!("cold-owner-{}", uuid::Uuid::new_v4().simple());
    let lock_key = format!("{prefix}/write_lock.json");

    // 1. Live peer lease -> discovered and cached!
    let live_rec = WriteLockRecord {
        owner: "node-a".into(),
        epoch: 1,
        expires_at_ms: Utc::now().timestamp_millis() + 30_000,
        yield_to: None,
        owner_addr: Some("http://10.0.1.10:8080".into()),
        unsaved: None,
        given: false,
        takes_turn: false,
    };
    let _ = store
        .put_object(&lock_key, serde_json::to_vec(&live_rec).unwrap())
        .unwrap();

    let gets_before = store.metrics_snapshot().get_requests;
    assert_eq!(
        current_write_owner_addr_or_probe_with_store(&prefix, "http://10.0.1.20:8080", store.as_ref()),
        Some("http://10.0.1.10:8080".to_string())
    );
    assert_eq!(store.metrics_snapshot().get_requests, gets_before + 1);

    // Second call within 3s TTL hits RAM cache (0 extra S3 GETs).
    assert_eq!(
        current_write_owner_addr_or_probe_with_store(&prefix, "http://10.0.1.20:8080", store.as_ref()),
        Some("http://10.0.1.10:8080".to_string())
    );
    assert_eq!(store.metrics_snapshot().get_requests, gets_before + 1);

    // Self-owner is never returned.
    invalidate_cached_write_owner(&prefix);
    assert_eq!(
        current_write_owner_addr_or_probe_with_store(&prefix, "http://10.0.1.10:8080", store.as_ref()),
        None
    );

    // Expired lease is ignored after invalidation.
    invalidate_cached_write_owner(&prefix);
    let expired_rec = WriteLockRecord {
        owner: "node-a".into(),
        epoch: 1,
        expires_at_ms: Utc::now().timestamp_millis() - 5_000,
        yield_to: None,
        owner_addr: Some("http://10.0.1.10:8080".into()),
        unsaved: None,
        given: false,
        takes_turn: false,
    };
    let _ = store
        .put_object(&lock_key, serde_json::to_vec(&expired_rec).unwrap())
        .unwrap();
    assert_eq!(
        current_write_owner_addr_or_probe_with_store(&prefix, "http://10.0.1.20:8080", store.as_ref()),
        None
    );
}

static ENV_TEST_LOCK: Mutex<()> = Mutex::new(());

#[test]
fn resolve_dynamic_knobs_precedence_uri_over_env_over_defaults() {
    let _lock = ENV_TEST_LOCK.lock();
    const KEYS: &[&str] = &[
        "LITEBUCKET_SYNC_MODE",
        "LITEBUCKET_COMPACT_EVERY",
        "LITEBUCKET_RETAIN_TXIDS",
        "LITEBUCKET_RETAIN_HOURS",
        "LITEBUCKET_REFRESH_MS",
        "LITEBUCKET_RAM_CACHE_MB",
        "LITEBUCKET_DISK_CACHE_MB",
        "LITEBUCKET_DISK_CACHE_PERSISTENT",
        "LITEBUCKET_WARMUP",
        "LITEBUCKET_HOTLIST",
        "LITEBUCKET_WRITE_LEASE",
    ];
    struct EnvRestore(Vec<(&'static str, Option<String>)>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (k, v) in &self.0 {
                // SAFETY: test cleans up env vars before returning.
                unsafe {
                    match v {
                        Some(val) => std::env::set_var(k, val),
                        None => std::env::remove_var(k),
                    }
                }
            }
        }
    }
    let saved: Vec<_> = KEYS.iter().map(|&k| (k, std::env::var(k).ok())).collect();
    let _restore = EnvRestore(saved);
    for &k in KEYS {
        unsafe {
            std::env::remove_var(k);
        }
    }

    // 0. Nobody has said how often to look for others' commits.
    let refresh_ms = |params: &[(&str, &str)], defaults| {
        let params = params.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        resolve_dynamic_knobs(&params, defaults).refresh_interval_ms
    };
    let nothing = DefaultVfsDefaults::default();
    assert_eq!(refresh_ms(&[], nothing), 0, "strict: every query looks");
    assert_eq!(refresh_ms(&[("sync", "batched")], nothing), 500);
    assert_eq!(refresh_ms(&[("sync", "batched"), ("refresh_ms", "0")], nothing), 0);
    assert_eq!(refresh_ms(&[("sync", "batched"), ("auto_refresh", "1")], nothing), 0, "every query looks");
    assert_eq!(refresh_ms(&[], DefaultVfsDefaults { sync_mode: Some(SyncMode::Batched), ..nothing }), 500);
    let never = DefaultVfsDefaults { refresh_interval_ms: u64::MAX, ..nothing };
    assert_eq!((refresh_ms(&[("sync", "batched")], never), refresh_ms(&[], never)), (0, 0));
    unsafe { std::env::set_var("LITEBUCKET_SYNC_MODE", "batched") };
    assert_eq!(refresh_ms(&[], nothing), 500);
    unsafe { std::env::set_var("LITEBUCKET_REFRESH_MS", "0") };
    assert_eq!(refresh_ms(&[], nothing), 0);
    for k in ["LITEBUCKET_SYNC_MODE", "LITEBUCKET_REFRESH_MS"] {
        unsafe { std::env::remove_var(k) };
    }

    // 1. No URI params & no env vars -> uses DefaultVfsDefaults!
    let defaults = DefaultVfsDefaults {
        sync_mode: Some(SyncMode::Batched),
        shared_pool: true,
        write_lease: true,
        refresh_interval_ms: 750,
        ram_cache_mb: 128,
        disk_cache_mb: 128,
        disk_cache_persistent: true,
        warmup_mode: WarmupMode::Full,
        hotlist: true,
        compact_every_txids: 24,
        retain_txids: Some(64),
        retain_hours: 168,
    };
    let empty = HashMap::new();
    let from_defaults = resolve_dynamic_knobs(&empty, defaults);
    assert_eq!(from_defaults.sync_mode, SyncMode::Batched);
    assert_eq!(from_defaults.compact_every_txids, 24);
    assert_eq!(from_defaults.retain_txids, 64);
    assert_eq!(from_defaults.retain_duration_secs, 168 * 3_600);
    assert_eq!(from_defaults.refresh_interval_ms, 750);
    assert_eq!(from_defaults.ram_cache_mb, 128);
    assert_eq!(from_defaults.disk_cache_mb, 128);
    assert!(from_defaults.disk_cache_persistent);
    assert_eq!(from_defaults.warmup_mode, WarmupMode::Full);
    assert!(from_defaults.hotlist);
    assert!(from_defaults.write_lease_enabled);

    let defaults_hotlist = DefaultVfsDefaults {
        warmup_mode: WarmupMode::Hotlist,
        hotlist: false,
        retain_txids: Some(0),
        ..defaults
    };
    let from_defaults_hl = resolve_dynamic_knobs(&empty, defaults_hotlist);
    assert_eq!(from_defaults_hl.warmup_mode, WarmupMode::Hotlist);
    assert!(!from_defaults_hl.hotlist);
    assert_eq!(from_defaults_hl.retain_txids, 0);

    // 2. LITEBUCKET_* env vars override DefaultVfsDefaults!
    unsafe {
        std::env::set_var("LITEBUCKET_SYNC_MODE", "strict");
        std::env::set_var("LITEBUCKET_COMPACT_EVERY", "50");
        std::env::set_var("LITEBUCKET_RETAIN_TXIDS", "10");
        std::env::set_var("LITEBUCKET_RETAIN_HOURS", "72");
        std::env::set_var("LITEBUCKET_REFRESH_MS", "2000");
        std::env::set_var("LITEBUCKET_RAM_CACHE_MB", "96");
        std::env::set_var("LITEBUCKET_DISK_CACHE_MB", "256");
        std::env::set_var("LITEBUCKET_DISK_CACHE_PERSISTENT", "0");
        std::env::set_var("LITEBUCKET_WARMUP", "off");
        std::env::set_var("LITEBUCKET_HOTLIST", "0");
        std::env::set_var("LITEBUCKET_WRITE_LEASE", "0");
    }
    let from_env = resolve_dynamic_knobs(&empty, defaults);
    assert_eq!(from_env.sync_mode, SyncMode::Strict);
    assert_eq!(from_env.compact_every_txids, 50);
    assert_eq!(from_env.retain_txids, 10);
    assert_eq!(from_env.retain_duration_secs, 72 * 3_600);
    assert_eq!(from_env.refresh_interval_ms, 2000);
    assert_eq!(from_env.ram_cache_mb, 96);
    assert_eq!(from_env.disk_cache_mb, 256);
    assert!(!from_env.disk_cache_persistent);
    assert_eq!(from_env.warmup_mode, WarmupMode::Off);
    assert!(!from_env.hotlist);
    assert!(!from_env.write_lease_enabled);

    // 3. Explicit URI params override BOTH env vars and DefaultVfsDefaults!
    let mut uri_params = HashMap::new();
    uri_params.insert("sync".into(), "batched".into());
    uri_params.insert("compact_every".into(), "8".into());
    uri_params.insert("retain_txids".into(), "5".into());
    uri_params.insert("retain_hours".into(), "24".into());
    uri_params.insert("refresh_ms".into(), "100".into());
    uri_params.insert("ram_cache_mb".into(), "192".into());
    uri_params.insert("disk_cache_mb".into(), "512".into());
    uri_params.insert("disk_cache_persistent".into(), "1".into());
    uri_params.insert("warmup".into(), "hotlist".into());
    uri_params.insert("hotlist".into(), "1".into());
    uri_params.insert("write_lease".into(), "1".into());
    let from_uri = resolve_dynamic_knobs(&uri_params, defaults);
    assert_eq!(from_uri.sync_mode, SyncMode::Batched);
    assert_eq!(from_uri.compact_every_txids, 8);
    assert_eq!(from_uri.retain_txids, 5);
    assert_eq!(from_uri.retain_duration_secs, 24 * 3_600);
    assert_eq!(from_uri.refresh_interval_ms, 100);
    assert_eq!(from_uri.ram_cache_mb, 192);
    assert_eq!(from_uri.disk_cache_mb, 512);
    assert!(from_uri.disk_cache_persistent);
    assert_eq!(from_uri.warmup_mode, WarmupMode::Hotlist);
    assert!(from_uri.hotlist);
    assert!(from_uri.write_lease_enabled);
}

/// Uploads as `(level, first txid, last txid)`, in the order of their keys.
#[test]
fn what_belongs_in_a_history() {
    use FrameState::{Covered, Damaged, Real};
    for (frames, not_real) in [
        (vec![(0, 1, 1), (1, 2, 5), (0, 6, 6), (1, 7, 9), (2, 10, 40)], vec![]),
        // An upload at the beginning of what was merged, in the middle, at its end, and two of them.
        (vec![(1, 2, 3), (0, 4, 4), (1, 4, 6), (0, 7, 7)], vec![(1, Covered)]),
        (vec![(1, 2, 3), (0, 5, 5), (1, 4, 6), (0, 7, 7)], vec![(1, Covered)]),
        (vec![(1, 2, 3), (1, 4, 6), (0, 6, 6), (0, 7, 7)], vec![(2, Covered)]),
        (vec![(0, 1, 1), (0, 4, 4), (0, 7, 7), (1, 2, 9), (0, 10, 10)], vec![(1, Covered), (2, Covered)]),
        // An older release merged the stray at 4 with what was before it.
        (vec![(0, 1, 1), (2, 2, 4), (1, 4, 6), (0, 7, 7)], vec![(1, Damaged)]),
        // Killed before it deleted the originals: of two, and of an hour with merged ones in it.
        (vec![(0, 1, 1), (0, 2, 2), (1, 2, 3), (0, 3, 3), (0, 4, 4)], vec![(1, Covered), (3, Covered)]),
        (vec![(0, 1, 1), (1, 2, 5), (0, 6, 6), (1, 7, 9), (2, 2, 9), (0, 10, 10)], vec![(1, Covered), (2, Covered), (3, Covered)]),
        // Two cleanups at once.
        (vec![(0, 1, 1), (1, 2, 5), (1, 2, 7), (1, 6, 9), (0, 10, 10)], vec![(1, Covered)]),
        (vec![(0, 1, 1), (1, 2, 5), (1, 5, 7), (0, 8, 8)], vec![]),
    ] {
        let framed = frames.iter().map(|&(level, min_txid, max_txid)| {
            let level = [LtxLevel::L0, LtxLevel::L1, LtxLevel::L2][level];
            let hdr = LtxHeader {
                flags: LTX_FLAG_INCREMENTAL,
                page_size: 4096,
                commit_pages: 1,
                min_txid,
                max_txid,
                timestamp_ms: 0,
                page_count: 1,
                payload_crc64: 0,
                mark: 0,
            };
            (ltx_rollup_key("ltx/", level, max_txid), hdr)
        });
        let framed: Vec<_> = framed.collect();
        let states = frame_states(&framed.iter().map(|(key, hdr)| (key.as_str(), *hdr)).collect::<Vec<_>>());
        let mut expected = vec![Real; frames.len()];
        not_real.into_iter().for_each(|(i, state)| expected[i] = state);
        assert!(states == expected, "{frames:?}");
    }
}

type Turn = Box<dyn FnOnce() + Send>;
/// Before the first upload to a key with this in it, others get a turn.
struct Held {
    mem: Arc<MemStore>,
    others: Mutex<Option<(&'static str, Turn)>>,
}
impl Held {
    fn turn(&self, key: &str) {
        let now = self.others.lock().take_if(|(at, _)| key.contains(*at));
        if let Some((_, others)) = now {
            others();
        }
    }
}
impl BlockingObjectStore for Held {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.mem.get_object(key)
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        self.mem.get_range(key, start, end)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.mem.put_object(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.turn(key);
        self.mem.put_if_none_match(key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.turn(key);
        self.mem.put_if_match(key, body, etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.mem.delete_object(key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.mem.list_prefix(prefix)
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.mem.metrics_snapshot()
    }
    fn reset_metrics(&self) {}
}

/// Processes that share a database of six chunks, with about one row on each page.
struct Sharing {
    mem: Arc<MemStore>,
    sync_mode: SyncMode,
    want: Vec<i64>,
}
impl Sharing {
    fn new(sync_mode: SyncMode) -> Self {
        let new = Self { mem: Arc::default(), sync_mode, want: vec![0; 80] };
        new.open().conn().execute_batch(
            "BEGIN; CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, body TEXT);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 80)
             INSERT INTO t SELECT i, 0, hex(zeroblob(1800)) FROM s; COMMIT",
        ).unwrap();
        new
    }
    /// Promoted from a branch that has made 100 commits. `promote` copies its chunks under new names, and they keep
    /// the txid from the branch, which is far above the ones here.
    fn promoted(sync_mode: SyncMode) -> Self {
        let mut new = Self::new(sync_mode);
        new.open().compact_and_gc().unwrap();
        let store: Arc<dyn BlockingObjectStore> = new.mem.clone();
        crate::ops::branch_sqlite_prefix_with_store_ttl(store.clone(), "sharing", "branch", None, false, None, None, true, None).unwrap();
        let branch = new.open_as("branch", store.clone());
        (0..100).for_each(|_| new.add(&branch, 40, 40));
        new.add(&branch, 1, 80);
        drop(branch);
        crate::ops::promote_branch_with_store(store.clone(), "branch", "sharing", None, false, None, None).unwrap();
        crate::ops::shred_prefix_with_store(store, "branch").unwrap();
        let live = live_manifest(new.mem.as_ref(), "sharing/").unwrap().unwrap();
        assert!(live.chunks.iter().all(|c| c.txid > live.snapshot_txid + 80 && c.published_at() == live.snapshot_txid), "{live:?}");
        new
    }
    fn open(&self) -> S3SqliteDb {
        self.open_through(self.mem.clone())
    }
    fn open_through(&self, store: Arc<dyn BlockingObjectStore>) -> S3SqliteDb {
        self.open_as("sharing", store)
    }
    fn open_as(&self, prefix: &str, store: Arc<dyn BlockingObjectStore>) -> S3SqliteDb {
        let opts = S3VfsOptions {
            sync_mode: self.sync_mode,
            write_lease: self.sync_mode == SyncMode::Batched,
            write_lease_ttl_ms: 50,
            snapshot_chunk_pages: 16,
            compact_every_txids: 0,
            refresh_interval_ms: 0,
            auto_refresh_on_lock: true,
            ..S3VfsOptions::new(prefix)
        };
        let db = S3SqliteDb::open_with_store(store, opts).unwrap();
        db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
        db
    }
    /// A disk cache keeps pages of chunks that are gone. Without one, a process that is behind gets an error instead.
    fn open_with_cache(&self, dir: &Path) -> S3SqliteDb {
        let opts = S3VfsOptions {
            snapshot_chunk_pages: 16,
            auto_refresh_on_lock: true,
            disk_cache_dir: Some(dir.to_path_buf()),
            disk_cache_bytes: 16 << 20,
            ..S3VfsOptions::new("sharing")
        };
        S3SqliteDb::open_with_store(self.mem.clone(), opts).unwrap()
    }
    fn rows(db: &S3SqliteDb) -> rusqlite::Result<Vec<i64>> {
        db.conn().prepare("SELECT n FROM t ORDER BY id")?.query_map([], |r| r.get(0))?.collect()
    }
    /// More than 16 rows are more than one chunk of pages, so a large commit.
    fn add(&mut self, db: &S3SqliteDb, from: usize, to: usize) {
        assert_eq!(Self::rows(db).unwrap(), self.want);
        db.conn().execute("UPDATE t SET n = n + 1 WHERE id BETWEEN ?1 AND ?2", [from as i64, to as i64]).unwrap();
        db.flush().unwrap();
        self.want[from - 1..to].iter_mut().for_each(|n| *n += 1);
    }
    /// Every row, for those who run and for somebody who opens the database now.
    fn check(&self, running: &[&S3SqliteDb], case: &str, broken: &mut Vec<String>) {
        for (i, db) in running.iter().copied().chain([&self.open()]).enumerate() {
            match Self::rows(db) {
                Ok(rows) if rows == self.want => {}
                Ok(_) => broken.push(format!("{case}: reader {i} has other rows")),
                Err(e) => broken.push(format!("{case}: reader {i}: {e}")),
            }
        }
    }
}

/// Two processes change the same chunk, and both compact. Each one gives it a name of its own, and only one of
/// them is in the manifest. Then the chunk rests until cleanup deletes the other one. Whoever wrote that one
/// must not put it into a manifest or a commit again.
#[test]
fn a_chunk_that_another_process_has_written_again_is_not_used_any_more() {
    let mut broken = Vec::new();
    for (sync_mode, new) in [
        (SyncMode::Strict, Sharing::new as fn(_) -> _),
        (SyncMode::Batched, Sharing::new),
        (SyncMode::Strict, Sharing::promoted),
        (SyncMode::Batched, Sharing::promoted),
    ] {
        for large_commit in [false, true] {
            let mut db = new(sync_mode);
            let (a, b) = (db.open(), db.open());
            // Different rows of the same chunk.
            db.add(&a, 40, 40);
            db.add(&b, 41, 41);
            Sharing::rows(&a).unwrap();
            a.compact_and_gc().unwrap();
            db.add(&b, 1, 1);
            b.compact_and_gc().unwrap();
            // Now only the first chunk changes, for longer than commits are kept.
            for i in 1..=80 {
                db.add(&b, 1, 1);
                Sharing::rows(&a).unwrap();
                match i {
                    20 | 60 => drop(a.compact_and_gc().unwrap()),
                    40 | 80 => drop(b.compact_and_gc().unwrap()),
                    _ => {}
                }
            }
            if large_commit {
                db.add(&a, 55, 78);
            } else {
                db.add(&a, 1, 1);
                a.compact_and_gc().unwrap();
            }
            db.check(&[&a, &b], &format!("{sync_mode:?}, large commit: {large_commit}"), &mut broken);
        }
    }
    assert!(broken.is_empty(), "{broken:#?}");
}

/// A promoted chunk that others have replaced counts as replaced, although its `txid` is far above the snapshot. No
/// compaction deletes it yet, because v0.8.0 would publish it again. The next release can, if this one never does.
#[test]
fn a_promoted_chunk_that_others_have_replaced_is_not_published_again() {
    for large_commit in [false, true] {
        let mut db = Sharing::promoted(SyncMode::Strict);
        let cache = std::env::temp_dir().join(format!("litebucket-replaced-{}-{large_commit}", std::process::id()));
        std::fs::create_dir_all(&cache).unwrap();
        let (a, b) = (db.open_with_cache(&cache), db.open());
        Sharing::rows(&a).unwrap();
        let theirs = |b: &S3SqliteDb| b.compact_and_gc().unwrap().manifest.chunks;
        // Others use another size, so they write every chunk again. The first one only sees their commits.
        b.state.inner.lock().snapshot_chunk_pages = 8;
        for _ in 0..2 {
            (0..5).for_each(|_| { db.add(&b, 1, 1); Sharing::rows(&a).unwrap(); });
            theirs(&b);
        }
        if large_commit { db.add(&a, 1, 40) } else { db.add(&a, 1, 1); a.compact_and_gc().unwrap(); }
        let live = live_manifest(db.mem.as_ref(), "sharing/").unwrap().unwrap();
        let again: Vec<_> = live.chunks.iter().filter(|c| c.key.contains("/chunk-")).collect();
        assert!(again.is_empty(), "large commit: {large_commit}, replaced and published again: {again:#?}");
        let mut broken = Vec::new();
        db.check(&[&a, &b], "at the end", &mut broken);
        assert!(broken.is_empty(), "{broken:#?}");
        let _ = std::fs::remove_dir_all(&cache);
    }
}

/// Nobody has replaced anything: a compaction writes the chunk that has changed, and leaves the promoted ones alone.
#[test]
fn a_compaction_does_not_write_promoted_chunks_again() {
    for (new, promoted) in [(Sharing::new as fn(_) -> _, false), (Sharing::promoted, true)] {
        let mut db = new(SyncMode::Strict);
        let a = db.open();
        a.compact_and_gc().unwrap();
        let before = db.mem.list_prefix("sharing/snapshots/c").unwrap().len();
        db.add(&a, 1, 1);
        a.compact_and_gc().unwrap();
        let after = db.mem.list_prefix("sharing/snapshots/c").unwrap().len();
        assert_eq!(after - before, 1, "promoted: {promoted}");
    }
}

/// Every form of name that a chunk, a boot pack or a commit was ever given, and the txid that went in.
#[test]
fn the_name_of_a_chunk_tells_its_txid() {
    for key in [
        "a/snapshots/c00000003-000000000000002a-0123456789ab.ltx", // compaction, push, rekey, the replicator
        "a/snapshots/c00000003-r4096-000000000000002a-0123456789ab.ltx", // the same with another size
        "a/snapshots/chunk-000003-tx000000000000002a-01234567.ltx", // promote
        "a/snapshots/boot-000000000000002a-0123456789ab.lbp",
        "a/snapshots/c00000003-000000000000002a.ltx",
        "a/ltx/000000000000002a.ltx",
        "a/ltx/000000000000002a-l1-000000000000002a.ltx",
        "a/ltx/000000000000002a-l2-000000000000002a.ltx",
        "0000000000000007/snapshots/c00000003-000000000000002a-0123456789ab.ltx", // a database with such a name
    ] {
        assert_eq!(txid_in_name(key), Some(42), "{key}");
    }
    let mut chunk = Sharing::promoted(SyncMode::Strict).open().compact_and_gc().unwrap().manifest.chunks.remove(5);
    assert_eq!(txid_in_name(&chunk.key), Some(chunk.published_at()), "{}", chunk.key);
    assert!(chunk.txid > chunk.published_at() + 80);
    chunk.key = "a/snapshots/chunk.ltx".into();
    assert_eq!(chunk.published_at(), chunk.txid, "a name without a txid");
}

/// The same, but the others replace and delete the chunk while the first one is in the middle of it.
#[test]
fn others_can_compact_during_a_compaction_and_a_large_commit() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Does {
        LargeCommit,
        Compact,
        CompactUnderTheLock,
    }
    let mut broken = Vec::new();
    // What it does, before which upload it is held, and up to which commit the two others have followed when
    // they compact. The first one has compacted at 3, and everybody else is at 43.
    for (does, held_at, others) in [
        // Before its chunks: the second one of the others deletes what the first one has replaced.
        (Does::LargeCommit, "/snapshots/c", [30, 43]),
        // Before the commit itself. With two at 43, the second one has just opened the database, and has nothing
        // to swap.
        (Does::LargeCommit, "/ltx/", [43, 0]),
        (Does::LargeCommit, "/ltx/", [43, 43]),
        (Does::Compact, "/snapshots/c", [30, 40]),
        // After its chunks and before the swap.
        (Does::Compact, "/snapshots/boot-", [30, 40]),
        (Does::CompactUnderTheLock, "/snapshots/boot-", [30, 40]),
    ] {
        let mut db = Sharing::new(SyncMode::Strict);
        let store = Arc::new(Held { mem: db.mem.clone(), others: Mutex::new(None) });
        let a = db.open_through(store.clone());
        let (b, c) = (Arc::new(Mutex::new(db.open())), Arc::new(Mutex::new(db.open())));
        db.add(&a, 40, 40);
        db.add(&b.lock(), 41, 41);
        Sharing::rows(&a).unwrap();
        assert_eq!(a.compact_and_gc().unwrap().manifest.snapshot_txid, 3);
        for txid in 4..=43 {
            db.add(&a, 1, 1);
            for (other, until) in [&b, &c].into_iter().zip(others) {
                if txid <= until {
                    Sharing::rows(&other.lock()).unwrap();
                }
            }
        }
        if others == [43, 43] {
            *c.lock() = db.open();
        }
        let ran = Arc::new(AtomicU64::new(0));
        let turn = {
            let (b, c, ran) = (b.clone(), c.clone(), ran.clone());
            move || {
                for (other, until) in [b, c].into_iter().zip(others).filter(|(_, until)| *until > 0) {
                    let done = other.lock().compact_and_gc().is_ok_and(|done| done.manifest.snapshot_txid == until);
                    ran.fetch_add(u64::from(done), Ordering::SeqCst);
                }
            }
        };
        *store.others.lock() = Some((held_at, Box::new(turn)));
        match does {
            Does::LargeCommit => db.add(&a, 55, 78),
            Does::Compact => drop(a.compact_and_gc().unwrap()),
            Does::CompactUnderTheLock => drop(a.compact().unwrap()),
        }
        let case = format!("{does:?}, held before {held_at}, the others at {others:?}");
        if ran.load(Ordering::SeqCst) != others.iter().filter(|until| **until > 0).count() as u64 {
            broken.push(format!("{case}: one of the others could not compact"));
        }
        db.check(&[&a, &b.lock(), &c.lock()], &case, &mut broken);
    }
    assert!(broken.is_empty(), "{broken:#?}");
}

/// Above 16 MB, `restore` in place is a large commit as well.
#[test]
fn others_can_compact_during_a_large_restore() {
    let mem = Arc::new(MemStore::default());
    let open = || {
        let opts = S3VfsOptions {
            compact_every_txids: 0,
            refresh_interval_ms: 0,
            auto_refresh_on_lock: true,
            write_lease: false,
            ..S3VfsOptions::new("restored")
        };
        S3SqliteDb::open_with_store(mem.clone(), opts).unwrap()
    };
    let read = |db: &S3SqliteDb| {
        db.conn().query_row("SELECT sum(n), sum(length(body)) FROM t", [], |r| Ok((r.get(0)?, r.get(1)?)))
    };
    let add = |db: &S3SqliteDb, id: i64| {
        read(db).unwrap();
        db.conn().execute("UPDATE t SET n = n + 1 WHERE id = ?1", [id]).unwrap();
    };
    let a = open();
    a.conn().execute_batch(
        "BEGIN; CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, body TEXT);
         WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 4500)
         INSERT INTO t SELECT i, 0, hex(zeroblob(1800)) FROM s; COMMIT",
    ).unwrap();
    let b = Arc::new(Mutex::new(open()));
    // Both change the second chunk, and then it rests.
    add(&a, 4400);
    add(&b.lock(), 4401);
    read(&a).unwrap();
    a.compact_and_gc().unwrap();
    for _ in 0..40 {
        add(&a, 1);
    }
    let then: (i64, i64) = (2, 4500 * 3600);
    assert_eq!(read(&b.lock()).unwrap(), (42, then.1));
    let last = open();
    let turn = move || {
        b.lock().compact_and_gc().unwrap();
        last.compact_and_gc().unwrap();
    };
    let store = Arc::new(Held { mem: mem.clone(), others: Mutex::new(Some(("/ltx/", Box::new(turn)))) });
    crate::ops::restore_in_place_with_store(store.clone(), "restored", 3, None).unwrap();
    assert!(store.others.lock().is_none());
    assert_eq!(read(&open()).unwrap(), then);
    assert_eq!(read(&a).unwrap(), then);
}

/// Without the live manifest nobody knows which chunks others have replaced.
#[test]
fn nothing_is_reused_or_deleted_while_the_manifest_is_unreadable() {
    let mut db = Sharing::new(SyncMode::Strict);
    let a = db.open();
    db.add(&a, 40, 40);
    a.compact_and_gc().unwrap();
    (0..40).for_each(|_| db.add(&a, 1, 1));
    let good = db.mem.get_object("sharing/manifest.json").unwrap().body.to_vec();
    db.mem.put_object("sharing/manifest.json", b"{".to_vec()).unwrap();
    let before = db.mem.list_prefix("sharing/").unwrap();
    a.compact_and_gc().unwrap_err();
    a.compact().unwrap_err();
    a.conn().execute("UPDATE t SET n = n + 1 WHERE id BETWEEN 55 AND 78", []).unwrap_err();
    let after = db.mem.list_prefix("sharing/").unwrap();
    for obj in before {
        assert!(after.iter().any(|o| (&o.key, &o.etag) == (&obj.key, &obj.etag)), "{} is gone", obj.key);
    }
    db.mem.put_object("sharing/manifest.json", good).unwrap();
    let mut broken = Vec::new();
    db.check(&[&a], "with the manifest again", &mut broken);
    db.add(&a, 55, 78);
    a.compact_and_gc().unwrap();
    db.check(&[&a], "after a large commit and a compaction", &mut broken);
    assert!(broken.is_empty(), "{broken:#?}");
}

/// What a cleanup spares, or can't delete because its process dies after the swap, goes with a later one.
#[test]
fn replaced_chunks_do_not_stay_for_good() {
    let mut db = Sharing::new(SyncMode::Strict);
    let a = db.open();
    for round in 0..6 {
        (0..40).for_each(|_| db.add(&a, 1 + 13 * round, 1 + 13 * round));
        // Every second one swaps, and dies before its cleanup.
        if round % 2 == 0 { drop(a.compact().unwrap()) } else { drop(a.compact_and_gc().unwrap()) }
    }
    (0..80).for_each(|_| db.add(&a, 1, 1));
    a.compact_and_gc().unwrap();
    (0..40).for_each(|_| db.add(&a, 1, 1));
    let live = a.compact_and_gc().unwrap().manifest;
    let left: Vec<String> = db.mem.list_prefix("sharing/snapshots/c").unwrap().into_iter().map(|o| o.key).collect();
    let more = left.iter().filter(|key| !live.chunks.iter().any(|c| c.key == **key)).count();
    assert!(more <= 1, "{} chunks are live, and {more} more are left: {left:#?}", live.chunks.len());
    let mut broken = Vec::new();
    db.check(&[&a], "at the end", &mut broken);
    assert!(broken.is_empty(), "{broken:#?}");
}

/// Cleanups that overlap: at the same time, one of them slow, or killed halfway. None of them fails a
/// commit, so every point in time stays what it was, and none that is listed is refused.
#[test]
fn overlapping_cleanups_change_no_point_in_time() {
    type Rows = Vec<(i64, String)>;
    let rows = |conn: &rusqlite::Connection| -> Rows {
        let ok: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(ok, "ok");
        let mut stmt = conn.prepare("SELECT id, v FROM t ORDER BY id").unwrap();
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
    };
    let mem = Arc::new(MemStore::default());
    let db = S3SqliteDb::open_with_store(mem.clone(), S3VfsOptions::new("two")).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    let mut versions: BTreeMap<u64, Rows> = BTreeMap::from([(db.current_txid(), Vec::new())]);
    for i in 1..=70i64 {
        // Scattered over many pages, and now and then fewer of them.
        let sql = match i % 9 {
            8 => format!("DELETE FROM t WHERE id % 7 = {}", i % 7),
            _ => format!(
                "WITH RECURSIVE s(k) AS (SELECT 0 UNION ALL SELECT k + 1 FROM s WHERE k < 25)
                 INSERT OR REPLACE INTO t SELECT k * 40 + {i} % 40, {i} || hex(randomblob(90)) FROM s"
            ),
        };
        db.conn().execute_batch(&sql).unwrap();
        versions.insert(db.current_txid(), rows(db.conn()));
    }
    let manifest = db.compact().unwrap();
    let all = mem.objects.read().clone();
    let bucket = |objects: &BTreeMap<String, (Vec<u8>, String)>| {
        Arc::new(MemStore { objects: RwLock::new(objects.clone()), ..Default::default() })
    };
    let clean = |store: &Arc<MemStore>, (cutoff, window, hourly): (u64, usize, bool)| {
        let config = RollupConfig {
            l1_window: window,
            l1_bucket_secs: 3_600,
            l1_min_age_secs: -7_200, // every bucket is old enough
            l2_window: if hourly { 16 } else { 0 },
            l2_bucket_secs: 3_600,
            l2_min_age_secs: -7_200,
            skip_branch_pin_protection: false,
            another_database: false,
        };
        let store: Arc<dyn BlockingObjectStore> = store.clone();
        gc_and_rollup_ltx_history_with_config(
            &store, "two/ltx/", "two/snapshots/", &manifest, Some(&[]), cutoff, 7 * 86_400, None, false, false, config,
        )
        .unwrap();
    };
    let mut refused = Vec::new();
    let mut check = |store: &Arc<MemStore>, case: &str| {
        let history = crate::ops::list_ltx_history_with_store(store.clone(), "two").unwrap();
        let points: Vec<u64> = history.iter().map(|f| f.txid).collect();
        for &txid in versions.keys() {
            let opts = S3VfsOptions { pin_txid: Some(txid), ..S3VfsOptions::new("two") };
            match S3SqliteDb::open_with_store(store.clone(), opts) {
                Ok(then) => {
                    assert_eq!(then.current_txid(), txid, "{case}: {points:?}");
                    assert!(points.contains(&txid), "{case}, txid {txid}: {points:?}");
                    assert!(rows(then.conn()) == versions[&txid], "{case}, txid {txid}");
                }
                Err(e) if !points.contains(&txid) => {
                    let before = points.iter().rfind(|&&p| p < txid).unwrap();
                    assert!(e.to_string().contains(&format!("The last one before it is txid {before}.")), "{case}, txid {txid}: {e}");
                }
                Err(e) => refused.push(format!("{case}, txid {txid}: {e}")),
            }
        }
    };
    for (slow, others) in [
        // The same settings: one commit apart, many, or none, with a later cleanup or without.
        ((33, 64, false), vec![(32, 64, false), (48, 64, false)]),
        ((40, 64, false), vec![(30, 64, false), (60, 64, false)]),
        ((40, 64, false), vec![(40, 64, false)]),
        ((33, 64, true), vec![(32, 64, true), (60, 64, true)]),
        // Different ones.
        ((40, 5, false), vec![(44, 7, false)]),
        ((44, 7, false), vec![(40, 5, false), (60, 5, false)]),
        ((40, 4, true), vec![(44, 9, true), (60, 9, true)]),
        ((40, 2, false), vec![(60, 2, false)]),
    ] {
        let case = format!("slow {slow:?}, others {others:?}");
        // It has read everything already, but uploads only once the others are done.
        let (store, slow_view) = (bucket(&all), bucket(&all));
        clean(&slow_view, slow);
        others.iter().for_each(|&other| clean(&store, other));
        check(&store, &format!("{case}: before the slow one uploads"));
        let done = slow_view.objects.read().clone();
        let merged = done.iter().filter(|(k, _)| !all.contains_key(*k));
        store.objects.write().extend(merged.map(|(k, v)| (k.clone(), v.clone())));
        check(&store, &format!("{case}: before the slow one deletes"));
        store.objects.write().retain(|k, _| !all.contains_key(k) || done.contains_key(k));
        check(&store, &format!("{case}: after it deleted"));
        clean(&store, (66, 64, false));
        check(&store, &format!("{case}: after one more cleanup"));

        // Killed after the uploads: the originals are still there. Then the next one goes on.
        let store = bucket(&all);
        clean(&store, slow);
        for (key, object) in &all {
            store.objects.write().entry(key.clone()).or_insert_with(|| object.clone());
        }
        check(&store, &format!("{case}: killed"));
        others.iter().for_each(|&other| clean(&store, other));
        check(&store, &format!("{case}: killed, then the others"));
    }

    // One merges 2 to 18. The other had still seen 18 on its own, and merges 18 to 29. The next cleanup finds
    // the first merged upload covered at its end, but only there: 2 to 17 are in no other one.
    let merged = |from: u64, to: u64, window, hourly| {
        let view = bucket(&all);
        view.objects.write().retain(|k, _| k.contains("/ltx/") && (from..=to).contains(&parse_txid_from_key(k).unwrap()));
        clean(&view, (to, window, hourly));
        let objects = view.objects.read().clone();
        assert_eq!(objects.len(), 1, "{from} to {to}: {:?}", objects.keys());
        objects
    };
    let store = bucket(&all);
    store.objects.write().retain(|k, _| !k.contains("/ltx/") || !(2..=28).contains(&parse_txid_from_key(k).unwrap()));
    store.objects.write().extend(merged(2, 18, 64, false));
    store.objects.write().extend(merged(18, 29, 4, true));
    check(&store, "covered only at its end");
    for cutoff in [30, 40, 50, 66] {
        clean(&store, (cutoff, 64, true));
        check(&store, &format!("covered only at its end, after a cleanup up to {cutoff}"));
    }
    assert!(refused.is_empty(), "{} refused:\n{}", refused.len(), refused.join("\n"));
}

#[test]
fn gc_uses_binary_search_and_minimal_gets_under_long_retention() {
    let mem = Arc::new(MemStore::default());
    let store: Arc<dyn BlockingObjectStore> = mem.clone();
    let mut opts = S3VfsOptions::new("gc-bsearch");
    opts.compact_every_txids = 0;
    opts.retain_txids = 2;
    opts.retain_duration_secs = 3_600;
    let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
    let conn = db.conn();
    conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    for i in 1..=49 {
        conn.execute("INSERT INTO t VALUES (?1, ?2)", rusqlite::params![i, format!("v{i}")])
            .unwrap();
        if i == 24 {
            db.compact().unwrap(); // Cleanup deletes up to an older snapshot: this one, at txid 25.
        }
    }
    // Compact creates snapshot at txid=50 (all 50 LTX frames are fresh -> 0 deleted).
    let before_reads =
        mem.gets.load(Ordering::Relaxed) + mem.ranges.load(Ordering::Relaxed);
    let rep = db.compact_and_gc().unwrap();
    let after_reads =
        mem.gets.load(Ordering::Relaxed) + mem.ranges.load(Ordering::Relaxed);
    assert_eq!(rep.deleted_ltx_files, 0);
    assert_eq!(rep.rolled_up_ltx_files, 0); // 48 eligible < 64 L1 window
    let gc_reads = after_reads - before_reads;
    // Should inspect ONLY eligible[0] (1 Range GET) + manifest CAS read — NOT all 48 frames!
    assert!(
        gc_reads <= 6,
        "expected O(1) GETs when oldest frame is inside retention window, got {gc_reads}"
    );

    // Now backdate txids 1..=25 by 2 hours (> 3600s) so binary search must delete ONLY 1..=25!
    let old_ts = Utc::now().timestamp_millis() - 7_200_000;
    for tx in 1..=25u64 {
        let key = format!("gc-bsearch/ltx/{tx:016x}.ltx");
        let obj = store.get_object(&key).unwrap();
        let (hdr, pages) = decode_ltx_pages_with_key(&obj.body, None).unwrap();
        let mut map = BTreeMap::new();
        for (pg, data) in pages {
            map.insert(pg, data);
        }
        let updated = encode_ltx_with_key(
            hdr.flags,
            hdr.page_size,
            hdr.commit_pages,
            hdr.min_txid,
            hdr.max_txid,
            old_ts,
            &map,
            None,
        )
        .unwrap();
        store.put_if_match(&key, updated, &obj.etag).unwrap();
    }

    let before_reads2 =
        mem.gets.load(Ordering::Relaxed) + mem.ranges.load(Ordering::Relaxed);
    let rep2 = db.compact_and_gc().unwrap();
    let after_reads2 =
        mem.gets.load(Ordering::Relaxed) + mem.ranges.load(Ordering::Relaxed);
    assert_eq!(rep2.deleted_ltx_files, 25);
    let bsearch_reads = after_reads2 - before_reads2;
    // Binary search over 48 frames takes <= 8 Range GETs (NOT 48)!
    assert!(
        bsearch_reads <= 14,
        "expected O(log N) binary-search GETs, got {bsearch_reads}"
    );
    // Verify remaining keys start at txid=26 and full chain + integrity check pass!
    let remaining = store.list_prefix("gc-bsearch/ltx/").unwrap();
    assert_eq!(remaining.len(), 25);
    assert_eq!(parse_txid_from_key(&remaining[0].key), Some(26));
    assert_eq!(db.verify_ltx_chain().unwrap(), 50);
}

/// Merging goes by blocks of the wall clock, five minutes each. If one ends in the middle of a test, its commits are merged in two parts. So a
/// test that counts them, or needs them to be merged, doesn't begin right before that.
fn begin_in_one_block() {
    let left = 300_000 - Utc::now().timestamp_millis().rem_euclid(300_000);
    if left < 10_000 {
        std::thread::sleep(Duration::from_millis(left as u64 + 5));
    }
}

#[test]
fn multilevel_l1_l2_rollup_collapses_history_and_preserves_pitr_and_integrity() {
    begin_in_one_block();
    let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
    let mut opts = S3VfsOptions::new("rollup-pitr");
    opts.compact_every_txids = 0;
    opts.retain_txids = 2;
    opts.retain_duration_secs = 3_600;
    let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
    let conn = db.conn();
    conn.execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT);")
        .unwrap();
    // txid=1 is CREATE TABLE; txid=2..=70 insert 69 rows (total 70 txids).
    for i in 1..=69 {
        conn.execute(
            "INSERT INTO items VALUES (?1, ?2)",
            rusqlite::params![i, format!("row-{i}")],
        )
        .unwrap();
    }

    // Default L1 window (64): txids 2..=65 collapse into 1 immutable `-l1-` frame!
    let rep = db.compact_and_gc().unwrap();
    assert_eq!(rep.deleted_ltx_files, 0);
    assert_eq!(rep.rolled_up_ltx_files, 63);
    let ltx_keys: Vec<String> = store
        .list_prefix("rollup-pitr/ltx/")
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    // Remaining: txid=1, txid=65-l1, txid=66..=70 => 7 objects instead of 70!
    assert_eq!(ltx_keys.len(), 7, "ltx keys: {ltx_keys:?}");
    assert!(ltx_keys.iter().any(|k| k.contains("0000000000000041-l1-0000000000000041.ltx")));
    assert_eq!(db.verify_ltx_chain().unwrap(), 70);

    // Fresh reader at head sees all 69 rows + integrity ok!
    let fresh = S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("rollup-pitr"))
        .unwrap();
    let fconn = fresh.conn();
    let ic: String = fconn
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ic, "ok");
    let head_cnt: i64 = fconn
        .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
        .unwrap();
    assert_eq!(head_cnt, 69);

    // PITR at the L1 boundary (txid=65 = CREATE TABLE + 64 rows!) is 100% exact!
    let mut pitr_opts = S3VfsOptions::new("rollup-pitr");
    pitr_opts.pin_txid = Some(65);
    let pitr_db = S3SqliteDb::open_with_store(Arc::clone(&store), pitr_opts).unwrap();
    let pconn = pitr_db.conn();
    let pitr_ic: String = pconn
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(pitr_ic, "ok");
    let pitr_cnt: i64 = pconn
        .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
        .unwrap();
    assert_eq!(pitr_cnt, 64);

    // Now test L1 -> L2 rollup deterministically (window L1=8, L2=4, age=0) on a fresh prefix!
    let store2: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
    let mut opts2 = S3VfsOptions::new("rollup-l2");
    opts2.compact_every_txids = 0;
    opts2.retain_txids = 2;
    opts2.retain_duration_secs = 3_600;
    let db2 = S3SqliteDb::open_with_store(Arc::clone(&store2), opts2).unwrap();
    let conn2 = db2.conn();
    conn2
        .execute_batch("CREATE TABLE kv (k INTEGER PRIMARY KEY, v INTEGER);")
        .unwrap();
    for i in 1..=39 {
        conn2
            .execute("INSERT INTO kv VALUES (?1, ?2)", rusqlite::params![i, i * 10])
            .unwrap();
    }
    let manifest2 = db2.compact().unwrap();
    assert_eq!(manifest2.snapshot_txid, 40);
    // Pass 1: 4 L1 windows (2..=9, 10..=17, 18..=25, 26..=33) = 28 collapsed into 4 L1s!
    let cfg = RollupConfig {
        l1_window: 8,
        l1_bucket_secs: 0,
        l1_min_age_secs: 0,
        l2_window: 4,
        l2_bucket_secs: 0,
        l2_min_age_secs: 0,
        skip_branch_pin_protection: false,
        another_database: false,
    };
    let st1 = gc_and_rollup_ltx_history_with_config(
        &store2,
        "rollup-l2/ltx/",
        "rollup-l2/snapshots/",
        &manifest2,
        Some(&[]),
        38,
        3_600,
        None,
        true,
        false,
        cfg,
    )
    .unwrap();
    assert_eq!(st1.rolled_up_ltx_files, 28);
    // Pass 2: the 4 L1 frames collapse into 1 immutable `-l2-` frame (txid 2..=33)!
    let st2 = gc_and_rollup_ltx_history_with_config(
        &store2,
        "rollup-l2/ltx/",
        "rollup-l2/snapshots/",
        &manifest2,
        Some(&[]),
        38,
        3_600,
        None,
        true,
        false,
        cfg,
    )
    .unwrap();
    assert_eq!(st2.rolled_up_ltx_files, 3);
    let l2_keys: Vec<String> = store2
        .list_prefix("rollup-l2/ltx/")
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    assert!(l2_keys.iter().any(|k| k.contains("-l2-")), "keys: {l2_keys:?}");
    assert_eq!(db2.verify_ltx_chain().unwrap(), 40);

    // PITR at L2 boundary (txid=33 = CREATE TABLE + 32 rows) + head (39 rows) are 100% exact!
    let mut p2 = S3VfsOptions::new("rollup-l2");
    p2.pin_txid = Some(33);
    let p2_db = S3SqliteDb::open_with_store(Arc::clone(&store2), p2).unwrap();
    let p2_conn = p2_db.conn();
    assert_eq!(
        p2_conn
            .query_row("SELECT COUNT(*) FROM kv", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        32
    );
    assert_eq!(
        p2_conn
            .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
}

#[test]
fn rollup_handles_aes256_gcm_encryption_and_vacuum_shrink() {
    begin_in_one_block();
    let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
    let key = EncryptionKey::from_bytes([0xAB; 32]);
    let mut opts = S3VfsOptions::new("rollup-enc-vac");
    opts.compact_every_txids = 0;
    opts.retain_txids = 2;
    opts.retain_duration_secs = 3_600;
    opts.encryption_key = Some(key.clone());
    let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
    let conn = db.conn();
    conn.execute_batch("CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload BLOB);")
        .unwrap();
    let big = vec![0x5Au8; 6_000];
    for i in 1..=40 {
        conn.execute(
            "INSERT INTO blobs VALUES (?1, ?2)",
            rusqlite::params![i, &big],
        )
        .unwrap();
    }
    // Delete half & VACUUM (shrinks commit_pages mid-window!), then insert more rows!
    conn.execute("DELETE FROM blobs WHERE id <= 30", []).unwrap();
    conn.execute_batch("VACUUM;").unwrap();
    for i in 41..=68 {
        conn.execute(
            "INSERT INTO blobs VALUES (?1, ?2)",
            rusqlite::params![i, format!("small-{i}").into_bytes()],
        )
        .unwrap();
    }
    let rep = db.compact_and_gc().unwrap();
    assert_eq!(rep.rolled_up_ltx_files, 63);
    assert_eq!(db.verify_ltx_chain().unwrap(), rep.manifest.snapshot_txid);

    // Fresh encrypted PITR reader at L1 boundary (txid=65) + head both pass integrity_check!
    let mut pitr_opts = S3VfsOptions::new("rollup-enc-vac");
    pitr_opts.encryption_key = Some(key.clone());
    pitr_opts.pin_txid = Some(65);
    let pitr = S3SqliteDb::open_with_store(Arc::clone(&store), pitr_opts).unwrap();
    let pconn = pitr.conn();
    assert_eq!(
        pconn
            .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
    let pitr_cnt: i64 = pconn
        .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
        .unwrap();
    assert!(pitr_cnt >= 30);

    let mut head_opts = S3VfsOptions::new("rollup-enc-vac");
    head_opts.encryption_key = Some(key);
    let head = S3SqliteDb::open_with_store(Arc::clone(&store), head_opts).unwrap();
    let hconn = head.conn();
    assert_eq!(
        hconn
            .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
    let head_cnt: i64 = hconn
        .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(head_cnt, 38); // 10 kept + 28 inserted
}

#[test]
fn rollup_self_heals_crash_orphaned_sources() {
    let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
    let mut opts = S3VfsOptions::new("rollup-crash");
    opts.compact_every_txids = 0;
    opts.retain_txids = 2;
    opts.retain_duration_secs = 3_600;
    let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
    let conn = db.conn();
    conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY);")
        .unwrap();
    for i in 1..=15 {
        conn.execute("INSERT INTO t VALUES (?1)", [i]).unwrap();
    }
    let manifest = db.compact().unwrap();
    // Save copies of source L0s 2..=9 BEFORE rollup to simulate a crash right before delete!
    let saved: Vec<(String, Vec<u8>)> = (2..=9u64)
        .map(|tx| {
            let k = format!("rollup-crash/ltx/{tx:016x}.ltx");
            let b = store.get_object(&k).unwrap().body.to_vec();
            (k, b)
        })
        .collect();
    let cfg = RollupConfig {
        l1_window: 8,
        l1_bucket_secs: 0,
        l1_min_age_secs: 0,
        l2_window: 16,
        l2_bucket_secs: 0,
        l2_min_age_secs: 3_600,
        skip_branch_pin_protection: false,
        another_database: false,
    };
    let st = gc_and_rollup_ltx_history_with_config(
        &store,
        "rollup-crash/ltx/",
        "rollup-crash/snapshots/",
        &manifest,
        Some(&[]),
        14,
        3_600,
        None,
        true,
        false,
        cfg,
    )
    .unwrap();
    assert_eq!(st.rolled_up_ltx_files, 7);

    // Re-inject the 8 L0 source files as if the process had been SIGKILL'd before deleting them!
    for (k, b) in saved {
        store.put_if_none_match(&k, b).unwrap();
    }
    // Even in the mid-crash state, PITR at txid=9 replays idempotently & cleanly!
    let mut pitr_opts = S3VfsOptions::new("rollup-crash");
    pitr_opts.pin_txid = Some(9);
    let pitr = S3SqliteDb::open_with_store(Arc::clone(&store), pitr_opts).unwrap();
    let pconn = pitr.conn();
    assert_eq!(
        pconn
            .query_row("SELECT COUNT(*) FROM t", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        8
    );

    // Next GC pass self-heals and deletes all 8 orphaned L0 source files!
    let st2 = gc_and_rollup_ltx_history_with_config(
        &store,
        "rollup-crash/ltx/",
        "rollup-crash/snapshots/",
        &manifest,
        Some(&[]),
        14,
        3_600,
        None,
        true,
        false,
        cfg,
    )
    .unwrap();
    assert_eq!(st2.deleted_ltx_files, 8);
    assert_eq!(db.verify_ltx_chain().unwrap(), 16);
}

#[test]
fn wall_clock_buckets_never_cross_5m_or_1h_boundaries() {
    let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
    let mut opts = S3VfsOptions::new("wall-clock-rollup");
    opts.compact_every_txids = 0;
    opts.retain_txids = 2;
    opts.retain_duration_secs = 24 * 3_600;
    let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
    let conn = db.conn();
    conn.execute_batch("CREATE TABLE log (id INTEGER PRIMARY KEY, note TEXT);")
        .unwrap();
    // txid=1: CREATE TABLE
    // txids 2..=5:   hour H-3 (3h+ ago -> L2 bucket A)
    // txids 6..=9:   hour H-2 (2h+ ago -> L2 bucket B)
    // txids 10..=13: 20m ago (closed 5m bucket C -> L1)
    // txids 14..=17: 12m ago (closed 5m bucket D -> L1)
    // txids 18..=21: 1m ago  (recent < 5m -> stays exact L0!)
    for i in 1..=20 {
        conn.execute(
            "INSERT INTO log VALUES (?1, ?2)",
            rusqlite::params![i, format!("entry-{i}")],
        )
        .unwrap();
    }
    let manifest = db.compact().unwrap();
    assert_eq!(manifest.snapshot_txid, 21);

    // Stamp each txid with deterministic wall-clock bucket timestamps!
    let now_ms = Utc::now().timestamp_millis();
    let hour_ms = 3_600_000i64;
    let five_min_ms = 300_000i64;
    let cur_hour_start = now_ms.div_euclid(hour_ms) * hour_ms;
    let cur_5m_start = now_ms.div_euclid(five_min_ms) * five_min_ms;

    let ts_for = |tx: u64| -> i64 {
        match tx {
            1 => cur_hour_start - 4 * hour_ms + 1_000,
            // Hour H-3 across two distinct 5-min buckets (+1m and +25m) -> 2 L1s -> 1 L2!
            2..=3 => cur_hour_start - 3 * hour_ms + 60_000 + ((tx as i64) * 1_000),
            4..=5 => cur_hour_start - 3 * hour_ms + 25 * 60_000 + ((tx as i64) * 1_000),
            // Hour H-2 across two distinct 5-min buckets (+1m and +25m) -> 2 L1s -> 1 L2!
            6..=7 => cur_hour_start - 2 * hour_ms + 60_000 + ((tx as i64) * 1_000),
            8..=9 => cur_hour_start - 2 * hour_ms + 25 * 60_000 + ((tx as i64) * 1_000),
            10..=13 => cur_5m_start - 4 * five_min_ms + ((tx as i64) * 1_000),
            14..=17 => cur_5m_start - 3 * five_min_ms + ((tx as i64) * 1_000),
            _ => now_ms - 60_000 + ((tx as i64) * 1_000),
        }
    };
    for tx in 1..=21u64 {
        let key = format!("wall-clock-rollup/ltx/{tx:016x}.ltx");
        let obj = store.get_object(&key).unwrap();
        let (hdr, pages) = decode_ltx_pages_with_key(&obj.body, None).unwrap();
        let mut map = BTreeMap::new();
        for (pg, data) in pages {
            map.insert(pg, data);
        }
        let updated = encode_ltx_with_key(
            hdr.flags,
            hdr.page_size,
            hdr.commit_pages,
            hdr.min_txid,
            hdr.max_txid,
            ts_for(tx),
            &map,
            None,
        )
        .unwrap();
        store.put_if_match(&key, updated, &obj.etag).unwrap();
    }

    // Run default wall-clock compaction (5-min L1, 1-hour L2)!
    let rep = db.compact_and_gc().unwrap();
    assert_eq!(rep.deleted_ltx_files, 0);
    // 4 buckets collapsed (each 4 -> 1 = 3 collapsed × 4 = 12) + 2 aged L1s merged in Pass 2B!
    // Run a second pass to ensure all aged buckets settle cleanly.
    let _ = db.compact_and_gc().unwrap();

    let keys: Vec<String> = store
        .list_prefix("wall-clock-rollup/ltx/")
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();

    // Expect:
    // - txid=1 (base L0)
    // - txid=5-l2 (hour H-3, NEVER merged with hour H-2!)
    // - txid=9-l2 (hour H-2)
    // - txid=13-l1 (5m bucket C, NEVER merged with bucket D!)
    // - txid=17-l1 (5m bucket D)
    // - txids 18, 19, 20, 21 (exact L0 because < 5 min old!)
    assert!(
        keys.iter().any(|k| k.contains("0000000000000005-l2-")),
        "expected hour H-3 L2 at txid=5, got {keys:?}"
    );
    assert!(
        keys.iter().any(|k| k.contains("0000000000000009-l2-")),
        "expected hour H-2 L2 at txid=9, got {keys:?}"
    );
    assert!(
        keys.iter().any(|k| k.contains("000000000000000d-l1-")),
        "expected 5m bucket C L1 at txid=13, got {keys:?}"
    );
    assert!(
        keys.iter().any(|k| k.contains("0000000000000011-l1-")),
        "expected 5m bucket D L1 at txid=17, got {keys:?}"
    );
    for recent_tx in 18..=21u64 {
        let expected = format!("wall-clock-rollup/ltx/{recent_tx:016x}.ltx");
        assert!(
            keys.contains(&expected),
            "expected recent (<5m) txid={recent_tx} to remain exact L0, got {keys:?}"
        );
    }
    assert_eq!(keys.len(), 9, "expected exact 9 objects, got {keys:?}");
    assert_eq!(db.verify_ltx_chain().unwrap(), 21);

    // Verify exact PITR at EVERY hourly L2 and 5-min L1 boundary!
    for (pin, expected_rows) in [(5, 4), (9, 8), (13, 12), (17, 16), (19, 18)] {
        let mut p = S3VfsOptions::new("wall-clock-rollup");
        p.pin_txid = Some(pin);
        let pdb = S3SqliteDb::open_with_store(Arc::clone(&store), p).unwrap();
        let pconn = pdb.conn();
        let ic: String = pconn
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ic, "ok");
        let cnt: i64 = pconn
            .query_row("SELECT COUNT(*) FROM log", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, expected_rows, "PITR mismatch at txid={pin}");
    }
}

#[test]
fn security_manifest_and_chunk_commit_block_cross_prefix_and_downgrade() {
    let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());

    // 1. Seed victim tenant with a chunked snapshot
    let vdb = S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("tenants/victim")).unwrap();
    vdb.conn().execute_batch("CREATE TABLE secrets (s TEXT); INSERT INTO secrets VALUES ('victim-secret');").unwrap();
    let v_manifest = vdb.compact().unwrap();
    assert!(!v_manifest.chunks.is_empty());

    // 2. Tamper attacker's manifest.json to point at victim's snapshot chunk!
    let mut evil_manifest = v_manifest.clone();
    evil_manifest.inline_chunk_b64 = None;
    store
        .put_object(
            "tenants/attacker/manifest.json",
            serde_json::to_vec(&evil_manifest).unwrap(),
        )
        .unwrap();
    assert!(
        S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("tenants/attacker")).is_err(),
        "tampered cross-prefix manifest.json must be rejected on open"
    );

    // 3. Zero-copy clone MUST NOT copy victim's snapshot chunk referenced by attacker's manifest!
    let clone_res = crate::ops::clone_sqlite_prefix_with_store(
        Arc::clone(&store),
        "tenants/attacker",
        "tenants/exfil",
        None,
        None,
        true,
        None,
    );
    assert!(
        clone_res.is_err(),
        "clone must reject tampered cross-prefix manifest"
    );
    assert!(
        store.list_prefix("tenants/exfil/").unwrap().is_empty(),
        "no victim objects may be copied into exfil prefix"
    );

    // 4. Tampered LTX_FLAG_CHUNK_COMMIT frame pointing at victim chunk must be rejected!
    let evil_json = serde_json::to_vec(&evil_manifest).unwrap();
    let evil_frame = encode_chunk_commit_ltx(4096, evil_manifest.commit_pages, 1, 1000, &evil_json);
    store
        .put_object("tenants/attacker2/ltx/0000000000000001.ltx", evil_frame)
        .unwrap();
    assert!(
        S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("tenants/attacker2")).is_err(),
        "tampered cross-prefix LTX_FLAG_CHUNK_COMMIT must be rejected"
    );

    // 5. Malicious page_size=0 in manifest must fail cleanly (never divide-by-zero panic!)
    let mut zero_ps = v_manifest.clone();
    zero_ps.page_size = 0;
    assert!(validate_snapshot_manifest(&zero_ps, "tenants/victim/", false).is_err());

    // 6. Encryption downgrade in manifest chunks (encrypted=false when key is active) must fail!
    assert!(validate_snapshot_manifest(&v_manifest, "tenants/victim/", true).is_err());
}

#[test]
fn security_peer_url_and_write_lock_block_ssrf_bypasses() {
    for bad in [
        "http://169.254.169.254",
        "http://100.100.100.200",
        "http://0.0.0.0:8080",
        "http://[::]:8080",
        "http://[::ffff:169.254.169.254]",
        "http://[::ffff:100.100.100.200]",
        "http://[::ffff:0.0.0.0]",
        "http://[fe80::1]:8080",
        "http://[fd00:0ec2::254]",
        "http://[fd00:ec2:0:0:0:0:0:254]",
        "http://metadata.goog",
        "http://metadata.google.internal",
        "http://2852039166",
        "http://0xa9fea9fe",
        "http://0251.0376.0251.0376",
        "http://10.0.1.10:8080/admin",
        "http://10.0.1.10:8080/?x=1",
        "http://user:pass@10.0.1.10:8080",
        "file:///etc/passwd",
    ] {
        assert!(
            validate_peer_url(bad).is_err(),
            "expected SSRF URL to be rejected: {bad}"
        );
    }
    assert_eq!(
        validate_peer_url("http://10.0.1.10:8080/").unwrap(),
        "http://10.0.1.10:8080"
    );
    assert_eq!(
        validate_peer_url("http://127.0.0.1:8080").unwrap(),
        "http://127.0.0.1:8080"
    );

    // Poisoned write_lock.json with IPv4-mapped metadata IP must return None from VFS probe!
    let store = Arc::new(MemStore::default());
    let poisoned = WriteLockRecord {
        owner: "evil-pod".into(),
        epoch: 1,
        expires_at_ms: Utc::now().timestamp_millis() + 60_000,
        yield_to: None,
        owner_addr: Some("http://[::ffff:169.254.169.254]".into()),
        unsaved: None,
        given: false,
        takes_turn: false,
    };
    store
        .put_object("ssrf-lock/write_lock.json", serde_json::to_vec(&poisoned).unwrap())
        .unwrap();
    assert_eq!(
        current_write_owner_addr_or_probe_with_store(
            "ssrf-lock",
            "http://10.0.1.20:8080",
            store.as_ref()
        ),
        None
    );
}

#[test]
fn security_gc_and_rollup_block_forged_l1_overflow_skew_gap_and_downgrade() {
    use crate::ltx::encode_ltx;
    let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
    let key = EncryptionKey::parse(
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    )
    .unwrap();

    let mut opts = S3VfsOptions::new("sec-gc");
    opts.compact_every_txids = 0;
    opts.retain_txids = 1;
    opts.retain_duration_secs = u64::MAX; // Previously overflowed i64 and wiped ALL frames!
    opts.encryption_key = Some(key.clone());
    let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);").unwrap();
    for i in 1..=5 {
        db.conn().execute("INSERT INTO t VALUES (?1, 'v')", [i]).unwrap();
    }
    // 1. retain_duration_secs = u64::MAX must NOT overflow and delete frames!
    let rep = db.compact_and_gc().unwrap();
    assert_eq!(rep.deleted_ltx_files, 0);
    assert_eq!(store.list_prefix("sec-gc/ltx/").unwrap().len(), 6);

    // 2. Forged/corrupted L1 frame claiming min_txid=1..max_txid=5 must NOT trigger Phase 1.5 deletion!
    let mut fake_pages = BTreeMap::new();
    fake_pages.insert(1, vec![0xEE; 4096]);
    let forged_plain_l1 = encode_ltx(
        LTX_FLAG_INCREMENTAL,
        4096,
        2,
        1,
        5,
        Utc::now().timestamp_millis(),
        &fake_pages,
    )
    .unwrap();
    store
        .put_object("sec-gc/ltx/0000000000000005-l1-deadbeef.ltx", forged_plain_l1)
        .unwrap();
    let rep2 = db.compact_and_gc().unwrap();
    assert_eq!(
        rep2.deleted_ltx_files, 0,
        "unencrypted/forged L1 frame must never delete real encrypted L0 frames in Phase 1.5"
    );
    for tx in 1..=5u64 {
        assert!(store.get_object(&format!("sec-gc/ltx/{tx:016x}.ltx")).is_ok());
    }

    // 3. Encryption downgrade in rollup: plaintext L0 frames must NOT roll up when key is active!
    let store2: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
    let mut pages = BTreeMap::new();
    pages.insert(1, vec![0x11; 4096]);
    let ts = Utc::now().timestamp_millis() - 3_600_000;
    for tx in 2..=5u64 {
        let raw = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 1, tx, tx, ts, &pages).unwrap();
        store2.put_object(&format!("dg/ltx/{tx:016x}.ltx"), raw).unwrap();
    }
    let entries: Vec<(u64, LtxLevel, String)> = (2..=5u64)
        .map(|tx| (tx, LtxLevel::L0, format!("dg/ltx/{tx:016x}.ltx")))
        .collect();
    let mut hcache = HashMap::new();
    let mut sizes = Listing { files: HashMap::new(), snapshot_txid: 0 };
    let step = merge_and_write_rollup_window(
        &store2,
        "dg/ltx/",
        LtxLevel::L1,
        &entries,
        Some(&key),
        &mut hcache,
        &mut sizes,
        true,
        0,
    )
    .unwrap();
    assert!(
        matches!(step, RollupStepResult::SkipPast(_)),
        "rollup must refuse to merge plaintext frames when encryption key is active"
    );

    // 4. Pass 2B / rollup must NEVER merge across a txid gap (e.g. txid 2..=3 and txid 6..=7)!
    let store3: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
    let f1 = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 1, 2, 3, ts, &pages).unwrap();
    let f2 = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 1, 6, 7, ts, &pages).unwrap();
    store3.put_object("gap/ltx/0000000000000003-l1-a.ltx", f1).unwrap();
    store3.put_object("gap/ltx/0000000000000007-l1-b.ltx", f2).unwrap();
    let gap_entries = vec![
        (3, LtxLevel::L1, "gap/ltx/0000000000000003-l1-a.ltx".to_string()),
        (7, LtxLevel::L1, "gap/ltx/0000000000000007-l1-b.ltx".to_string()),
    ];
    let mut hcache3 = HashMap::new();
    let mut sizes3 = Listing { files: HashMap::new(), snapshot_txid: 0 };
    let gap_step = merge_and_write_rollup_window(
        &store3,
        "gap/ltx/",
        LtxLevel::L2,
        &gap_entries,
        None,
        &mut hcache3,
        &mut sizes3,
        true,
        0,
    )
    .unwrap();
    assert!(
        matches!(gap_step, RollupStepResult::SkipPast(_)),
        "L2 rollup must never merge non-contiguous txid ranges across a gap"
    );

    // 5. Phase 1 clock skew: a single backdated newest frame must NOT delete fresh middle frames!
    // (Not from txid 1: a history that is still whole is kept until there is an older snapshot.)
    let store4: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
    let now_ms = Utc::now().timestamp_millis();
    let old_ms = now_ms - 7_200_000;
    let fresh_ms = now_ms - 60_000;
    let timestamps = [old_ms, fresh_ms, fresh_ms, fresh_ms, old_ms]; // frame 5 skewed old!
    for (i, &t_ms) in timestamps.iter().enumerate() {
        let tx = (i + 11) as u64;
        let raw = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 1, tx, tx, t_ms, &pages).unwrap();
        store4.put_object(&format!("skew/ltx/{tx:016x}.ltx"), raw).unwrap();
    }
    let dummy_manifest = SnapshotManifest {
        snapshot_txid: 15,
        snapshot_key: String::new(),
        page_size: 4096,
        commit_pages: 1,
        updated_at_ms: now_ms,
        chunk_pages: 0,
        chunks: Vec::new(),
        inline_chunk_b64: None,
        hot_page_ranges: Vec::new(),
        db_checksum: None,
        boot_pack_key: None,
        parent_prefixes: Vec::new(),
        expires_at_ms: None,
        wrapped_dek: None,
        fork_parent_prefix: None,
        fork_txid: None,
        last_ltx: None,
        life: None,
    };
    let gc_res = gc_and_rollup_ltx_history_with_config(
        &store4,
        "skew/ltx/",
        "skew/snapshots/",
        &dummy_manifest,
        Some(&[]),
        15,
        3_600,
        None,
        true,
        false,
        RollupConfig {
            l1_window: 0,
            l1_bucket_secs: 0,
            l1_min_age_secs: 0,
            l2_window: 0,
            l2_bucket_secs: 0,
            l2_min_age_secs: 0,
            skip_branch_pin_protection: false,
            another_database: false,
        },
    )
    .unwrap();
    assert_eq!(gc_res.deleted_ltx_files, 1, "only truly expired frame 11 may be deleted");
    assert!(store4.get_object("skew/ltx/000000000000000c.ltx").is_ok());
    assert!(store4.get_object("skew/ltx/000000000000000d.ltx").is_ok());
    assert!(store4.get_object("skew/ltx/000000000000000e.ltx").is_ok());
}

#[test]
fn pull_empty_prefix_does_not_create_zero_byte_file_and_push_412_maps_to_fenced() {
    let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
    let dir = std::env::temp_dir().join(format!("lb-empty-pull-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();

    // 1. Pulling an empty remote prefix returns Ok(txid=0, bytes_written=0) without creating a file
    let out_path = dir.join("missing.sqlite3");
    let rep = pull_sqlite_file_with_store_opts(
        Arc::clone(&store),
        "brand-new/empty",
        &out_path,
        None,
        None,
    )
    .unwrap();
    assert_eq!(rep.txid, 0);
    assert_eq!(rep.commit_pages, 0);
    assert_eq!(rep.bytes_written, 0);
    assert!(!out_path.exists(), "must not create a bogus 0-byte sqlite3 file");

    // 2. Bootstrap push collision (412 PreconditionFailed) maps directly to VfsError::Fenced
    let src_path = dir.join("src.sqlite3");
    {
        let c = open_local_sqlite(&src_path).unwrap();
        c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
            .unwrap();
    }
    push_sqlite_file_with_store_opts(Arc::clone(&store), "race-pfx", &src_path, false, None)
        .unwrap();
    let err = push_sqlite_file_with_store_opts(
        Arc::clone(&store),
        "race-pfx",
        &src_path,
        false,
        None,
    )
    .expect_err("duplicate bootstrap push without force must fence");
    assert!(
        matches!(err, VfsError::Fenced),
        "expected VfsError::Fenced, got {err:?}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn uri_parsing_combined_matrix_query_valueless_flags_and_prefix_resolution() {
    // 1. Combined matrix + query + valueless flags parse cleanly
    let uri = std::ffi::CString::new("prod/main;sync=batched?vfs=litebucket&shared").unwrap();
    let (path, params) = unsafe { parse_uri_params(uri.as_ptr(), 0) }.unwrap();
    assert_eq!(path, "prod/main");
    assert_eq!(params.get("sync").map(String::as_str), Some("batched"));
    assert_eq!(params.get("vfs").map(String::as_str), Some("litebucket"));
    assert_eq!(params.get("shared").map(String::as_str), Some("1"));

    // Duplicate across matrix and query must still be rejected
    let dup = std::ffi::CString::new("prod/main;sync=strict?sync=batched").unwrap();
    assert!(unsafe { parse_uri_params(dup.as_ptr(), 0) }.is_err());

    // 2. Explicit URI path `file:///tenants/acme?vfs=litebucket` (`path = "/tenants/acme"`)
    //    must NOT collide onto LITEBUCKET_PREFIX!
    let empty_params = HashMap::new();
    let with_env = |pairs: &[(&str, &str)]| {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |k: &str| map.get(k).cloned()
    };
    let tenant_pfx = resolve_dynamic_prefix_from(
        "/tenants/acme",
        &empty_params,
        with_env(&[("LITEBUCKET_PREFIX", "prod/main")]),
    )
    .unwrap();
    assert_eq!(tenant_pfx, "tenants/acme");

    // Local sqlite file path DOES use LITEBUCKET_PREFIX, and empty LITEBUCKET_PREFIX=""
    // falls back cleanly to S3_PREFIX!
    let local_pfx = resolve_dynamic_prefix_from(
        "/rails/storage/production.sqlite3",
        &empty_params,
        with_env(&[("LITEBUCKET_PREFIX", ""), ("S3_PREFIX", "fallback/prod")]),
    )
    .unwrap();
    assert_eq!(local_pfx, "fallback/prod");

    let empty_path_pfx = resolve_dynamic_prefix_from(
        "",
        &empty_params,
        with_env(&[("LITEBUCKET_PREFIX", "   "), ("S3_PREFIX", "fallback/s3")]),
    )
    .unwrap();
    assert_eq!(empty_path_pfx, "fallback/s3");
}

/// With a shared cache, `ATTACH` and an app that opens its own database can use the same file at the same time.
#[test]
fn a_refusal_is_only_for_whoever_it_was_made_for() {
    unsafe extern "C" fn is_opening(_: *mut ffi::sqlite3, _: *const c_char) -> c_int {
        -1
    }
    unsafe extern "C" fn has_opened(_: *mut ffi::sqlite3, _: *const c_char) -> c_int {
        0
    }
    unsafe extern "C" fn nobody_may_ask(_: *mut ffi::sqlite3, _: *const c_char) -> c_int {
        panic!("this can wait for another thread for good")
    }
    for (first, is_on_top) in [(has_opened as unsafe extern "C" fn(_, _) -> _, false), (is_opening, false), (is_opening, true)] {
        let app = S3SqliteDb::open_with_store(Arc::new(MemStore::default()), S3VfsOptions::new("shop/main")).unwrap();
        app.conn().execute_batch("CREATE TABLE orders (id)").unwrap();
        let rows = || app.conn().query_row("SELECT count(*) FROM orders", [], |r| r.get::<_, i64>(0));
        let db = unsafe { app.conn().handle() };
        let mut file: *mut S3MainFile = ptr::null_mut();
        let found = unsafe { ffi::sqlite3_file_control(db, ptr::null(), ffi::SQLITE_FCNTL_FILE_POINTER, (&raw mut file).cast()) };
        assert_eq!(found, ffi::SQLITE_OK);
        let main = unsafe { own_db_filename(db, c"main".as_ptr()) };
        let address = if is_on_top { c"a copy".as_ptr() } else { main };
        let line = "a_refusal_is_only_for_whoever_it_was_made_for".to_string();
        let name = UnclearName { name: c"import.sqlite3".into(), address, line, is_refused: true, user: ptr::null(), opener: ptr::null_mut() };
        let unclear = Box::into_raw(Box::new(name));
        unsafe { (*file).unclear = unclear };
        let use_as = |address, opener| unsafe { ((*unclear).address, (*unclear).opener) = (address, opener) };
        // What SQLite does right after `xOpen`, and again whenever another connection gets the same file.
        let hand_over = |txn_state, user: &*mut ffi::sqlite3| {
            let file = file; // the pointer, not a field of it
            unsafe {
                (*file).sqlite.txn_state = txn_state;
                let control = (*(*file).base.pMethods).xFileControl.unwrap();
                control(file.cast(), ffi::SQLITE_FCNTL_PDB, ptr::from_ref(user).cast_mut().cast())
            }
        };
        assert_eq!(hand_over(first, &db), ffi::SQLITE_OK);
        assert_eq!(rows(), Ok(0), "the app can't use its own database");
        if is_on_top {
            assert!(unsafe { (*unclear).user.is_null() }, "nothing tells its connections apart");
            continue;
        }
        // Then a connection with another main database uses it, and SQLite unlocks after a lock that has failed.
        use_as(c"another file".as_ptr(), ptr::null_mut());
        for _ in 0..3 {
            assert!(rows().is_err(), "ATTACH reads what it may not have");
        }
        let write = unsafe { (*(*file).base.pMethods).xWrite.unwrap() };
        assert_eq!(unsafe { write(file.cast(), [0u8; 4096].as_ptr().cast(), 4096, 0) }, ffi::SQLITE_CANTOPEN, "ATTACH writes");
        // Then the app opens it as its own. SQLite hands it over with the connection before, which can be closed by now. Already the
        // app's first statement has to work.
        let gone = ptr::dangling_mut::<ffi::sqlite3>();
        assert_eq!(hand_over(nobody_may_ask, &gone), ffi::SQLITE_OK);
        use_as(main, ptr::null_mut());
        assert_eq!(rows(), Ok(0), "the app can't use its own database");
    }
}

#[test]
fn a_line_is_said_once_a_minute_and_then_forgotten() {
    let (mut said, start) = (HashMap::new(), Instant::now());
    let mut is_due = |line: &str, second: u64| {
        let due = is_due(&mut said, line, start + Duration::from_secs(second), A_MINUTE);
        (due, said.len())
    };
    assert_eq!([is_due("a", 0), is_due("a", 59), is_due("b", 59)], [(true, 1), (false, 1), (true, 2)]);
    // It counts from when it was said, not from the last try.
    assert_eq!([is_due("a", 60), is_due("b", 60)], [(true, 2), (false, 2)]);
    // A name for each customer, one per second, for two hours.
    for second in 200..7_400 {
        let (due, remembered) = is_due(&format!("customer {second}"), second);
        assert!(due && remembered <= 60, "{second}: {remembered}");
    }
}

/// What SQLite passes on for a plain name, and for one that it has read itself: `file:` is off then, and it hands over
/// the parameters separately, which comes to the same here.
#[test]
fn a_name_that_looks_like_a_local_file_needs_a_sign_of_the_bucket() {
    let refused = |name: &str| {
        let raw = std::ffi::CString::new(name).unwrap();
        let (path, params) = unsafe { parse_uri_params(raw.as_ptr(), 0) }.unwrap();
        // SQLite hasn't read anything of it.
        !names_the_bucket(&path, &params, false) && why_not_attach(name, &path, &params, false).is_some()
    };
    for name in [
        "/data/import.sqlite3", "/data/import", "./import", "../import", "~/import", ".\\import", "C:\\import", "c:/import",
        "\\\\server\\import", "import.db", "backups/import.sqlite", "IMPORT.DB", "import.Sqlite3", "/data/x.db?mode=ro&cache=private",
        " ./import", "import.db ", "import.db/", "import?vfs=unix", "import?VFS=unix", "import?vfs=", "x.db?vfs=unix&prefix=app/main", "a;b.db", "a?b.db",
        "./a;b", "/data/x.db?_fk=1", "/data/x.db?readonly", "/data/x.db?VFS=litebucket", "/data/x.db?prefix=",
        "x.db?sync=strict", "FILE:/data/x.db", "File:/data/import", " file:/data/x.db?vfs=unix", "sqlite:///data/x.db", "litebucket://acme",
        "litebucket://acme?vfs=litebucket", "main?Vfs=unix&prefix=app/main",
    ] {
        assert!(refused(name), "{name} would be a database in the bucket");
    }
    for name in [
        "app/main", "main", "backups/copy", "import.sqlite3-old", "a.b/c", "./db.sqlite3?vfs=litebucket", "/tenants/acme?vfs=litebucket",
        "factory.sqlite3;prefix=factory/main?vfs=litebucket", "/x.db;prefix=app/main", "litebucket://app/x.db;prefix=app/x.db", "app/main?sync=strict",
        "app/main?_fk=1", "x.db;prefix=app/main?vfs=litebucket-router", "litebucket://shop/main?overlay=/data/trial.lbo", "x.db?pin_txid=3", "x.db?at=5",
    ] {
        assert!(!refused(name), "{name} is meant to be in the bucket");
    }
    // Without our sign, no name at all reaches the database in LITEBUCKET_PREFIX.
    let starts = ["", " ", "file:", "FILE:", "file://", "sqlite:", "./", "../", "/", "//", "~/", "C:/", "a/", "./a/", "a;", "a?", "./a;"];
    let names = ["x", "x.db", "X.SQLITE3", "x.sqlite", "x.db3", "x.db-old", "x;y.db", "x?y.db", "ü.db", ".db", ".", ""];
    let ends = [
        "", " ", "/", "/.", "?", ";", "?&", "#y", "?vfs=unix", ";vfs=unix", "?vfs=", "?VFS=litebucket", "?mode=ro", "?mode=ro&vfs=unix", "?_fk=1",
        "?x", ";x", "?prefix=", ";prefix= ", "?Prefix=y", "?sync=strict", "?shared", "?at=5", "?base=y", "?overlay=y", "?x=.db", ";x=./y",
    ];
    let production = |key: &str| (key == "LITEBUCKET_PREFIX").then(|| "production".to_string());
    for (start, name, end) in starts.iter().flat_map(|s| names.iter().map(move |n| (s, n))).flat_map(|(s, n)| ends.map(|e| (s, n, e))) {
        let name = format!("{start}{name}{end}");
        let raw = std::ffi::CString::new(name.as_str()).unwrap();
        let Ok((path, params)) = (unsafe { parse_uri_params(raw.as_ptr(), 0) }) else { continue };
        if changes_no_database(&params) {
            continue;
        }
        assert!(!names_the_bucket(&path, &params, false), "{name}");
        let in_memory = path.is_empty() || path == ":memory:";
        let goes_to = resolve_dynamic_prefix_from(&path, &params, production);
        assert!(in_memory || refused(&name) || !goes_to.is_ok_and(|to| to == "production"), "{name}");
    }
}

#[test]
fn resolve_dynamic_knobs_ignores_empty_env_and_trims_newlines() {
    let _lock = ENV_TEST_LOCK.lock();
    const KEYS: &[&str] = &[
        "LITEBUCKET_SYNC_MODE",
        "LITEBUCKET_COMPACT_EVERY",
        "LITEBUCKET_RETAIN_TXIDS",
        "LITEBUCKET_RETAIN_HOURS",
        "LITEBUCKET_REFRESH_MS",
        "LITEBUCKET_RAM_CACHE_MB",
        "LITEBUCKET_DISK_CACHE_MB",
        "LITEBUCKET_DISK_CACHE_PERSISTENT",
        "LITEBUCKET_WARMUP",
        "LITEBUCKET_HOTLIST",
        "LITEBUCKET_WRITE_LEASE",
    ];
    struct EnvRestore(Vec<(&'static str, Option<String>)>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (k, v) in &self.0 {
                unsafe {
                    match v {
                        Some(val) => std::env::set_var(k, val),
                        None => std::env::remove_var(k),
                    }
                }
            }
        }
    }
    let saved: Vec<_> = KEYS.iter().map(|&k| (k, std::env::var(k).ok())).collect();
    let _restore = EnvRestore(saved);
    for &k in KEYS {
        unsafe {
            std::env::remove_var(k);
        }
    }

    let defaults = DefaultVfsDefaults {
        sync_mode: Some(SyncMode::Batched),
        shared_pool: true,
        write_lease: true,
        refresh_interval_ms: 500,
        ram_cache_mb: 64,
        disk_cache_mb: 64,
        disk_cache_persistent: true,
        warmup_mode: WarmupMode::Auto,
        hotlist: true,
        compact_every_txids: 16,
        retain_txids: Some(32),
        retain_hours: 168,
    };

    unsafe {
        std::env::set_var("LITEBUCKET_SYNC_MODE", "");
        std::env::set_var("LITEBUCKET_WRITE_LEASE", "   ");
        std::env::set_var("LITEBUCKET_RETAIN_HOURS", "");
        std::env::set_var("LITEBUCKET_DISK_CACHE_PERSISTENT", "");
        std::env::set_var("LITEBUCKET_COMPACT_EVERY", "20\n");
        std::env::set_var("LITEBUCKET_REFRESH_MS", " 750\n");
    }
    let resolved = resolve_dynamic_knobs(&HashMap::new(), defaults);
    assert_eq!(resolved.sync_mode, SyncMode::Batched);
    assert!(resolved.write_lease_enabled);
    assert_eq!(resolved.retain_duration_secs, 168 * 3_600);
    assert!(resolved.disk_cache_persistent);
    assert_eq!(resolved.compact_every_txids, 20);
    assert_eq!(resolved.refresh_interval_ms, 750);
}

#[test]
fn audit_regressions_crit2_high1_high3_high6() {
    // HIGH-1: Strict production peer URL policy blocks 0.0.0.0/8, loopback, NAT64, SIIT, multicast, unspecified
    for bad in [
        "http://0.1.2.3:8080",
        "http://127.0.0.1:8080",
        "http://127.1.2.3:8080",
        "http://[::1]:8080",
        "http://localhost:8080",
        "http://sub.localhost:8080",
        "http://[64:ff9b::169.254.169.254]",
        "http://[64:ff9b::a9fe:a9fe]",
        "http://[::ffff:10.0.0.1]:8080",
        "http://[::ffff:0:10.0.0.1]:8080",
        "http://[fd00:ec2::254]",
        "http://224.0.0.1:8080",
        "http://[ff02::1]:8080",
        "http://0.0.0.0:8080",
        "http://[::]:8080",
    ] {
        assert!(
            validate_peer_url_with_policy(bad, false).is_err(),
            "HIGH-1: strict policy must reject {bad}"
        );
    }
    assert!(validate_peer_url_with_policy("http://10.0.1.10:8080", false).is_ok());
    // resolve_and_validate_peer_url resolves 127.0.0.1 in #[cfg(test)] (loopback allowed in tests)
    let (orig, addrs) = resolve_and_validate_peer_url("http://127.0.0.1:8080/").unwrap();
    assert_eq!(orig, "http://127.0.0.1:8080");
    assert!(!addrs.is_empty());

    // HIGH-6: decode_stored_page must error on truncated unencrypted page instead of zero-padding
    let loc = PageLocation {
        key: Arc::from("pfx/ltx/0000000000000001.ltx"),
        start: 68,
        end: 4163,
        encrypted: false,
        min_txid: 1,
        txid: 1,
        is_snapshot: false,
        file: None,
    };
    let short_err = decode_stored_page(&[0x42u8; 100], 4096, &loc, 1, None, false)
        .expect_err("HIGH-6: truncated unencrypted page must error instead of zero-padding");
    assert!(matches!(short_err, VfsError::Ltx(LtxError::BadPageSize { .. })));

    // CRIT-2: try_claim_or_request_yield MUST NOT overwrite pending `yield_to` when `owner == node_id`
    let store = Arc::new(MemStore::default());
    let lock_rec = WriteLockRecord {
        owner: "node-a".into(),
        epoch: 3,
        expires_at_ms: Utc::now().timestamp_millis() + 30_000,
        yield_to: Some("node-b".into()),
        owner_addr: None,
        unsaved: None,
        given: false,
        takes_turn: false,
    };
    store
        .put_object("crit2/write_lock.json", serde_json::to_vec(&lock_rec).unwrap())
        .unwrap();
    let store_dyn: Arc<dyn BlockingObjectStore> = Arc::clone(&store) as Arc<dyn BlockingObjectStore>;
    let claimant = |last_epoch| Claimant {
        node_id: "node-a",
        advertise_addr: None,
        ttl_ms: 5_000,
        last_epoch,
        insist: true,
        stuck: false,
    };
    let claim = try_claim_or_request_yield(
        &store_dyn,
        "crit2/write_lock.json",
        claimant(lock_rec.epoch),
        |_| {},
    );
    assert!(
        matches!(claim, LeaseClaim::Busy { .. }),
        "CRIT-2: self-claim while yield_to=Some(peer) must return Busy"
    );
    let stored: WriteLockRecord =
        serde_json::from_slice(&store.get_object("crit2/write_lock.json").unwrap().body).unwrap();
    assert_eq!(
        stored.yield_to.as_deref(),
        Some("node-b"),
        "CRIT-2: pending yield_to must NOT be cleared by owner"
    );
    // The same, but we don't have it with that epoch: it was handed to us, and node-b wants it back before we have
    // claimed it. It's our turn first, and the wish stays.
    let claim = try_claim_or_request_yield(&store_dyn, "crit2/write_lock.json", claimant(1), |_| {
        panic!("nobody was killed")
    });
    assert!(matches!(claim, LeaseClaim::Claimed { epoch: 4, shared: true, .. }));
    let stored: WriteLockRecord =
        serde_json::from_slice(&store.get_object("crit2/write_lock.json").unwrap().body).unwrap();
    assert_eq!(stored.yield_to.as_deref(), Some("node-b"));

    // CRIT-2: ensure_write_lease_unlocked returns SQLITE_BUSY immediately while `g.yielding == true`
    let mut opts = S3VfsOptions::new("crit2");
    opts.write_lease = true;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.state.inner.lock().yielding = true;
    let rc = ensure_write_lease_unlocked(&db.state.inner, 1, ffi::SQLITE_LOCK_NONE, 0, 0, 0);
    assert_eq!(rc, Err(ffi::SQLITE_BUSY));
    db.state.inner.lock().yielding = false;

    // HIGH-3: stale async compaction (txid=50) must NOT clobber newer PageIndex base chunks (txid=51)
    // and must retain_up_to(commit_pages) so VACUUM-truncated pages are never resurrected!
    let mut idx = PageIndex::new(4096);
    let newer_chunks = vec![SnapshotChunk {
        chunk_idx: 0,
        key: "pfx/snapshots/c00000000-0000000000000033.ltx".into(),
        txid: 51,
        page_count: 10,
        data_offset: 68,
        encrypted: false,
        checksum: None,
    }];
    idx.set_base_chunks_at(4096, newer_chunks, 51);
    assert_eq!(idx.base_snapshot_txid(), 51);
    {
        let mut g = db.state.inner.lock();
        g.page_index = idx;
        g.commit_pages = 5; // shrunk via VACUUM
        g.page_index.retain_up_to(5);
        assert!(g.page_index.get(6).is_none());
        // A stale compaction at txid=50 fails the monotonicity check `50 > 51`!
        assert!(50 <= g.page_index.base_snapshot_txid());
    }
}

/// When a new reader would have waited in the first twelve seconds, asked every ms. `readers`: how many still read.
fn waits(urgent: bool, from: u64, readers: impl Fn(u64) -> usize) -> Vec<(u64, u64)> {
    let (start, mut way, mut found) = (Instant::now(), MakingWay::default(), Vec::<(u64, u64)>::new());
    way.waits(start, 1, urgent, || true);
    for ms in from..12_000 {
        if way.waits(start + Duration::from_millis(ms), readers(ms), urgent, || true) {
            match found.last_mut() {
                Some((_, end)) if *end == ms => *end += 1,
                _ => found.push((ms, ms + 1)),
            }
        }
    }
    found
}

#[test]
fn new_readers_wait_shortly_and_seldom() {
    let some_leave = |ms: u64| 100_000 - ms as usize / 10;
    let all = vec![(100, 150), (400, 600), (1_600, 1_850), (6_600, 6_850), (11_600, 11_850)];
    assert_eq!(waits(false, 0, some_leave), all);
    // Nobody comes to an end, so there is no use in it.
    let in_vain = vec![(100, 150), (400, 450), (1_600, 1_650), (6_600, 6_650), (11_600, 11_650)];
    assert_eq!(waits(false, 0, |_| 3), in_vain);
    // One does after 30 ms, and another one when it is over: that doesn't start it again.
    let one_leaves = |ms: u64| if ms < 1_630 { 3 } else if ms < 1_700 { 2 } else { 1 };
    assert_eq!(waits(false, 1_000, one_leaves), [(1_600, 1_680), (6_600, 6_650), (11_600, 11_650)]);
    // The first one comes late.
    assert_eq!(waits(false, 1_700, |_| 3)[0], (1_700, 1_750));
    let urgent = vec![(100, 300), (400, 1_200), (1_600, 2_600), (6_600, 7_600), (11_600, 12_000)];
    assert_eq!(waits(true, 0, |_| 3), urgent);
}

/// The bucket can have gone away since the refresh has fetched its list of new pages.
#[test]
fn a_refresh_without_its_pages_needs_a_new_answer() {
    let (start, mut way) = (Instant::now(), MakingWay::default());
    let waits = |way: &mut MakingWay, ms: u64, urgent: bool, all: bool| way.waits(start + Duration::from_millis(ms), 3, urgent, || all);
    way.answered = Some(start);
    assert!(!waits(&mut way, 0, false, false) && !way.ask);
    assert!(!waits(&mut way, 410, false, false) && std::mem::take(&mut way.ask), "the answer is from before");
    assert!(waits(&mut way, 411, false, true) && waits(&mut way, 412, true, false) && !way.ask);
    assert!(!waits(&mut way, 420, false, false) && !way.ask, "it asks once for each turn");
    // An answer in time, and the turn has all of its 200 ms from there.
    way.bucket_has_answered(start + Duration::from_millis(500));
    assert!(waits(&mut way, 501, false, false) && !way.ask && !waits(&mut way, 701, false, false));
    // The next turn is 1.2 s after the beginning of that one. This time the bucket needs 3 s for its answer.
    assert!(!waits(&mut way, 1_699, false, false) && !way.ask);
    assert!(!waits(&mut way, 1_701, false, false) && std::mem::take(&mut way.ask), "the next turn needs another answer");
    assert!(!waits(&mut way, 4_000, false, false) && !way.ask);
    way.bucket_has_answered(start + Duration::from_millis(4_700));
    assert!(waits(&mut way, 4_701, false, false), "the answer came late, and the turn with it");
    // An answer that nobody has waited for moves nothing.
    way.bucket_has_answered(start + Duration::from_millis(6_000));
    assert!(!waits(&mut way, 6_001, false, false) && !waits(&mut way, 9_699, false, false) && !way.ask);
    assert!(!waits(&mut way, 9_701, false, false) && way.ask);
}

#[test]
fn new_readers_wait_only_if_that_can_help() {
    let db = S3SqliteDb::open_with_store(Arc::new(MemStore::default()), S3VfsOptions::new("way")).unwrap();
    // `after`: how many ms the refresh has been waiting.
    let waits = |after: u64, change: fn(&mut DbInner)| {
        let mut g = db.state.inner.lock();
        let before = (g.fenced, g.writer_owner);
        g.pending_refresh = Some(PendingRemoteRefresh::Frames(Vec::new()));
        g.shared_readers = [1, 2].into();
        g.making_way = MakingWay { since: Instant::now().checked_sub(Duration::from_millis(after)), ..Default::default() };
        change(&mut g);
        let waits = g.makes_way_for_refresh();
        (g.fenced, g.writer_owner) = before;
        (g.pending_refresh, g.staged_commit_pages) = (None, None);
        g.staged_pages.clear();
        g.flushing_pages.clear();
        g.shared_readers.clear();
        waits
    };
    assert!(waits(1_601, |_| ()));
    assert!(!waits(1_601, |g| g.pending_refresh = None));
    assert!(!waits(1_601, |g| g.shared_readers.clear()));
    assert!(!waits(1_601, |g| g.writer_owner = Some(1)));
    assert!(!waits(1_601, |g| g.staged_commit_pages = Some(1)));
    assert!(!waits(1_601, |g| drop(g.flushing_pages.insert(1, Vec::new()))));
    // Longer only if the pages are gone, and that needs the reload.
    assert!(!waits(2_000, |_| ()));
    assert!(!waits(2_000, |g| g.making_way.pages_are_gone = true));
    assert!(!waits(2_000, |g| g.pending_refresh = Some(PendingRemoteRefresh::NeedsReload)));
    assert!(!waits(2_000, |g| (g.fenced, g.pending_refresh) = (true, Some(PendingRemoteRefresh::NeedsReload)))); // a refused commit
    assert!(waits(2_000, |g| (g.making_way.pages_are_gone, g.pending_refresh) = (true, Some(PendingRemoteRefresh::NeedsReload))));
}

#[test]
fn concurrent_background_refresh_never_tears_active_reader_across_compaction() {
    let store = Arc::new(MemStore::default());

    // 1. Writer A populates a multi-page B-tree with secondary index (`facilities` + `idx_layer`)
    //    and compacts to establish a multi-page snapshot at txid A.
    let mut w_opts = S3VfsOptions::new("torn-read-test");
    w_opts.sync_mode = SyncMode::Strict;
    w_opts.snapshot_chunk_pages = 32; // small chunks to exercise chunked compaction & splits
    w_opts.retain_txids = 16;
    let writer = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    writer
        .conn()
        .execute_batch(
            "CREATE TABLE facilities (
                id INTEGER PRIMARY KEY,
                layer TEXT NOT NULL,
                payload TEXT NOT NULL
            );
            CREATE INDEX idx_facilities_layer ON facilities(layer);",
        )
        .unwrap();
    {
        let tx = writer.conn().unchecked_transaction().unwrap();
        let mut stmt = tx
            .prepare("INSERT INTO facilities (id, layer, payload) VALUES (?1, ?2, ?3)")
            .unwrap();
        let pad = "A".repeat(220);
        for i in 1..=600i64 {
            let layer = format!("layer-{}", i % 5);
            stmt.execute(rusqlite::params![i, layer, format!("{pad}-{i}")])
                .unwrap();
        }
        drop(stmt);
        tx.commit().unwrap();
    }
    writer.compact_and_gc().unwrap();
    let txid_before = writer.stats().current_txid;

    // 2. Reader B opens on the same bucket with tiny L1 cache (16 pages) so B-tree scans
    //    must perform many page reads from the store while holding SQLITE_LOCK_SHARED.
    let mut r_opts = S3VfsOptions::new("torn-read-test");
    r_opts.auto_refresh_on_lock = true;
    r_opts.refresh_interval_ms = 50;
    r_opts.cache_pages = 16;
    r_opts.readahead_pages = 1;
    let reader = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    assert_eq!(reader.stats().current_txid, txid_before);

    // 3. Reader B begins a read transaction and steps halfway through the B-tree index scan,
    //    actively holding SQLITE_LOCK_SHARED with txid_before pages cached in SQLite's PCache.
    reader.conn().execute_batch("BEGIN").unwrap();
    let mut stmt = reader
        .conn()
        .prepare("SELECT id, layer FROM facilities ORDER BY layer, id")
        .unwrap();
    let mut rows = stmt.query([]).unwrap();
    let mut seen = 0usize;
    while seen < 120 {
        let row = rows
            .next()
            .expect("first half of scan must succeed")
            .expect("expected row");
        let _id: i64 = row.get(0).unwrap();
        seen += 1;
    }
    assert!(
        !reader.state.inner.lock().shared_readers.is_empty(),
        "Reader B must actively hold SQLITE_LOCK_SHARED mid-scan"
    );

    // 4. WHILE Reader B is paused mid-scan, Writer A upserts/overwrites all rows + adds 800
    //    more rows across 10 commits (within `retain_txids = 16`, so previous snapshot chunks
    //    remain intact for active readers!) AND runs chunked compaction.
    for batch in 0..10i64 {
        let tx = writer.conn().unchecked_transaction().unwrap();
        let mut up = tx
            .prepare(
                "INSERT INTO facilities (id, layer, payload) VALUES (?1, ?2, ?3)
                 ON CONFLICT(id) DO UPDATE SET layer = excluded.layer, payload = excluded.payload",
            )
            .unwrap();
        let pad = "B".repeat(260);
        for j in 0..140i64 {
            let id = batch * 140 + j + 1;
            let layer = format!("layer-{}", (id + 2) % 7);
            up.execute(rusqlite::params![id, layer, format!("{pad}-{id}")])
                .unwrap();
        }
        drop(up);
        tx.commit().unwrap();
    }
    writer.compact_and_gc().unwrap();
    let txid_after = writer.stats().current_txid;
    assert!(txid_after > txid_before);

    // 5. Deterministically run background catch-up right in the middle of Reader B's scan!
    run_background_catch_up(
        Arc::clone(&reader.state.inner),
        Arc::new(AtomicBool::new(true)),
    );
    {
        let g = reader.state.inner.lock();
        assert_eq!(
            g.current_txid, txid_before,
            "background catch-up MUST NOT advance current_txid while a SHARED reader is active"
        );
        assert!(
            g.pending_refresh.is_some(),
            "background catch-up MUST defer fetched updates into pending_refresh"
        );
    }

    // 6. Reader B finishes the rest of the scan AND runs GROUP BY on the same transaction:
    //    zero SQLITE_CORRUPT errors, exact consistent txid_before row count (600)!
    while let Some(row) = rows
        .next()
        .expect("second half of scan must NEVER hit SQLITE_CORRUPT")
    {
        let _id: i64 = row.get(0).unwrap();
        seen += 1;
    }
    drop(rows);
    drop(stmt);
    assert_eq!(seen, 600, "active reader must see full consistent pre-update snapshot");

    let grouped_before: i64 = reader
        .conn()
        .query_row("SELECT COUNT(*) FROM facilities", [], |r| r.get(0))
        .expect("COUNT(*) inside same transaction must stay consistent");
    assert_eq!(grouped_before, 600);

    // 7. Reader B releases SHARED -> deferred pending_refresh applies immediately on unlock!
    reader.conn().execute_batch("COMMIT").unwrap();
    {
        let g = reader.state.inner.lock();
        assert!(g.shared_readers.is_empty());
        assert!(
            g.pending_refresh.is_none(),
            "pending_refresh must be applied automatically when last SHARED reader unlocks"
        );
        assert_eq!(
            g.current_txid, txid_after,
            "Reader B must immediately advance to Writer A's compacted txid on unlock"
        );
    }

    // 8. Next transaction sees ALL of Writer A's new rows and passes integrity_check!
    let count_after: i64 = reader
        .conn()
        .query_row("SELECT COUNT(*) FROM facilities", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count_after, 1400);
    let layers: Vec<(String, i64)> = {
        let mut st = reader
            .conn()
            .prepare("SELECT layer, COUNT(*) FROM facilities GROUP BY layer ORDER BY layer")
            .unwrap();
        st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(layers.len(), 7);
    assert_eq!(layers.iter().map(|(_, c)| *c).sum::<i64>(), 1400);
    let integrity: String = reader
        .conn()
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");

    // 9. Also verify the `has_gap` full-snapshot reload path (`PendingRemoteRefresh::Snapshot`):
    //    Warm Reader B's L1 cache on txid_after, start a scan, then let Writer A advance
    //    beyond `retain_txids` + compact_and_gc (creating a real txid gap in ltx/).
    //    Background catch-up MUST preload the new snapshot off-lock, defer it in
    //    `pending_refresh`, never tear the active scan, and swap cleanly on unlock!
    reader.conn().execute_batch("BEGIN").unwrap();
    let mut st_gap = reader
        .conn()
        .prepare("SELECT id, layer FROM facilities ORDER BY id")
        .unwrap();
    let mut rows_gap = st_gap.query([]).unwrap();
    let mut gap_seen = 0usize;
    while gap_seen < 50 {
        rows_gap.next().unwrap().unwrap();
        gap_seen += 1;
    }
    // Populate Reader B's L1 cache? Actually L1 is 16 pages; keep old chunks readable by
    // only deleting LTX gap (not chunks) — wait: let's insert a single row per txid 20 times
    // into a separate table or keep retain_txids small, and verify `PendingRemoteRefresh::Snapshot`!
    for k in 1..=22i64 {
        writer
            .conn()
            .execute(
                "INSERT INTO facilities (id, layer, payload) VALUES (?1, 'gap-layer', 'gap-row')",
                rusqlite::params![10_000 + k],
            )
            .unwrap();
    }
    writer.compact_and_gc().unwrap();
    let txid_gap = writer.stats().current_txid;
    assert!(txid_gap >= txid_after + 22);

    run_background_catch_up(
        Arc::clone(&reader.state.inner),
        Arc::new(AtomicBool::new(true)),
    );
    {
        let g = reader.state.inner.lock();
        assert_eq!(
            g.current_txid, txid_after,
            "gap reload MUST defer while Reader B holds SHARED"
        );
        assert!(
            matches!(g.pending_refresh, Some(PendingRemoteRefresh::Snapshot(_))),
            "txid gap must preload PendingRemoteRefresh::Snapshot off-lock"
        );
    }
    drop(rows_gap);
    drop(st_gap);
    reader.conn().execute_batch("COMMIT").unwrap();
    {
        let g = reader.state.inner.lock();
        assert!(g.pending_refresh.is_none());
        assert_eq!(g.current_txid, txid_gap);
    }
    let final_count: i64 = reader
        .conn()
        .query_row("SELECT COUNT(*) FROM facilities", [], |r| r.get(0))
        .unwrap();
    assert_eq!(final_count, 1422);
}

#[test]
fn in_process_shared_pool_exclusive_lock_waits_for_active_shared_reader() {
    let store = Arc::new(MemStore::default());
    let mut opts = S3VfsOptions::new("pool-lock-isolation");
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0;
    opts.cache_pages = 16;
    let db1 = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db1.conn()
        .execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
             CREATE INDEX idx_items_v ON items(v);",
        )
        .unwrap();
    {
        let tx = db1.conn().unchecked_transaction().unwrap();
        let mut st = tx.prepare("INSERT INTO items (id, v) VALUES (?1, ?2)").unwrap();
        for i in 1..=400i64 {
            st.execute(rusqlite::params![i, format!("val-{i:04}-{}", "X".repeat(200))])
                .unwrap();
        }
        drop(st);
        tx.commit().unwrap();
    }

    // Open a second connection sharing the EXACT SAME `DbInner` (mirrors sqlx connection pool)
    let conn2 = Connection::open_with_flags_and_vfs(
        &db1.reg_key,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        VFS_NAME,
    )
    .unwrap();
    conn2.busy_timeout(Duration::from_secs(5)).unwrap();

    // Conn 1 starts scanning and holds SHARED mid-query
    db1.conn().execute_batch("BEGIN").unwrap();
    let mut st = db1
        .conn()
        .prepare("SELECT id, v FROM items ORDER BY v")
        .unwrap();
    let mut rows = st.query([]).unwrap();
    let mut count = 0usize;
    while count < 100 {
        rows.next().unwrap().unwrap();
        count += 1;
    }

    // Spawn Conn 2 trying to write & commit while Conn 1 holds SHARED
    let writer_done = Arc::new(AtomicBool::new(false));
    let writer_done_t = Arc::clone(&writer_done);
    let handle = std::thread::spawn(move || {
        conn2
            .execute_batch(
                "BEGIN IMMEDIATE;
                 UPDATE items SET v = 'updated-' || id WHERE id <= 200;
                 INSERT INTO items (id, v) VALUES (9999, 'new-row');
                 COMMIT;",
            )
            .unwrap();
        writer_done_t.store(true, Ordering::SeqCst);
        drop(conn2);
    });

    // Give writer thread time to attempt EXCLUSIVE (it MUST wait on PENDING while Conn 1 holds SHARED)
    std::thread::sleep(Duration::from_millis(60));
    assert!(
        !writer_done.load(Ordering::SeqCst),
        "writer MUST NOT commit EXCLUSIVE while another pooled connection holds SHARED"
    );

    // Conn 1 finishes its scan cleanly with zero torn reads and sees pre-update values!
    while let Some(row) = rows.next().expect("active reader must never see torn write") {
        let v: String = row.get(1).unwrap();
        assert!(
            v.starts_with("val-"),
            "active reader must not observe uncommitted/concurrently committed values: {v}"
        );
        count += 1;
    }
    drop(rows);
    drop(st);
    assert_eq!(count, 400);

    // Conn 1 unlocks -> Conn 2 immediately acquires EXCLUSIVE and commits!
    db1.conn().execute_batch("COMMIT").unwrap();
    handle.join().expect("writer thread must succeed cleanly");
    assert!(writer_done.load(Ordering::SeqCst));

    let total: i64 = db1
        .conn()
        .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
        .unwrap();
    assert_eq!(total, 401);
}

/// The version of the schema that SQLite sees is shifted after a reload. If there is no page 1 any more,
/// SQLite makes a new one without reading it, and nothing may be taken off that.
#[test]
fn a_database_that_is_made_again_after_a_reload_has_the_usual_schema_version() {
    let store = Arc::new(MemStore::default());
    let mut opts = S3VfsOptions::new("made-again");
    opts.sync_mode = SyncMode::Strict;
    let db = S3SqliteDb::open_with_store(store.clone(), opts.clone()).unwrap();
    let version = |db: &S3SqliteDb| db.conn().query_row("PRAGMA schema_version", [], |r| r.get::<_, i64>(0)).unwrap() as u32;
    db.conn().execute_batch("CREATE TABLE a(v); CREATE TABLE b(v)").unwrap();
    db.state.inner.lock().load_initial_index().unwrap();
    // Once for the reload, and once because SQLite had its list from its own CREATE TABLE.
    assert_eq!(version(&db), SCHEMA_SHIFT.wrapping_mul(2).wrapping_add(2));
    for key in store.list_prefix("made-again/").unwrap() {
        store.delete_object(&key.key).unwrap();
    }
    db.state.inner.lock().load_initial_index().unwrap();
    db.conn().execute_batch("CREATE TABLE a(v)").unwrap();
    assert_eq!(version(&S3SqliteDb::open_with_store(store, opts).unwrap()), 1);
}

/// In a small database every commit of others can be a shift. A connection that waits in the pool must not
/// get a version again that it had before, or one that changes to the tables lead to.
#[test]
fn the_shift_does_not_come_back() {
    let mut shift = 0u32;
    for n in 1..1_000_000 {
        shift = shift.wrapping_add(SCHEMA_SHIFT);
        assert!(shift.min(shift.wrapping_neg()) > 1_000, "{n} shifts: {shift}");
    }
}

#[test]
fn the_list_of_tables_on_page_1() {
    let file = std::env::temp_dir().join(format!("page-1-{}.sqlite3", uuid::Uuid::new_v4()));
    let conn = rusqlite::Connection::open(&file).unwrap();
    let after = |sql: &str| {
        conn.execute_batch(sql).unwrap();
        tables_on_page_1(&std::fs::read(&file).unwrap()[..4096])
    };
    let one = after("CREATE TABLE a(v)");
    assert!(one.is_some());
    assert_eq!(after("INSERT INTO a VALUES (randomblob(9000))"), one);
    let two = after("CREATE TABLE b(v)");
    assert!(two.is_some() && two != one);
    assert_eq!(after("DELETE FROM a"), two);
    // The end of this one is in another page, where it can change without a trace on page 1.
    assert_eq!(after(&format!("CREATE TABLE c(v /* {} */)", "x".repeat(4_200))), None);
    assert!(after("DROP TABLE c").is_some());
    // And now the list goes on in other pages.
    let many: String = (0..99).map(|i| format!("CREATE TABLE t{i}(id INTEGER PRIMARY KEY, name TEXT);")).collect();
    assert_eq!(after(&many), None);
    std::fs::remove_file(&file).unwrap();
    assert_eq!((tables_on_page_1(&[]), tables_on_page_1(&[13; 104])), (None, None));
}

#[test]
fn gc_404_mid_scan_refuses_to_mix_newer_snapshot_and_reloads_on_next_txn() {
    begin_in_one_block();
    let store = Arc::new(MemStore::default());

    let mut w_opts = S3VfsOptions::new("gc-404-isolation");
    w_opts.sync_mode = SyncMode::Strict;
    w_opts.retain_txids = 1;
    let writer = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    writer
        .conn()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT);")
        .unwrap();
    for i in 1..=50i64 {
        writer
            .conn()
            .execute(
                "INSERT INTO t VALUES (?1, ?2)",
                rusqlite::params![i, format!("{}-{i}", "Z".repeat(300))],
            )
            .unwrap();
    }

    // Reader opens at txid A with tiny L1 cache and NO auto-refresh
    let mut r_opts = S3VfsOptions::new("gc-404-isolation");
    r_opts.auto_refresh_on_lock = false;
    r_opts.cache_pages = 16;
    r_opts.readahead_pages = 1;
    let reader = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    let txid_a = reader.stats().current_txid;

    // Reader enters SHARED and reads row 1 (populates `readers_with_data_reads`), then clear
    // L1 cache so subsequent pages in this scan MUST fault from S3!
    reader.conn().execute_batch("BEGIN").unwrap();
    let _: i64 = reader
        .conn()
        .query_row("SELECT id FROM t WHERE id = 1", [], |r| r.get(0))
        .unwrap();
    reader.state.inner.lock().cache.clear();
    assert!(!reader.state.inner.lock().readers_with_data_reads.is_empty());

    // Writer commits more txids + compacts + GCs ALL old LTX files from txid A!
    for i in 51..=65i64 {
        writer
            .conn()
            .execute(
                "INSERT INTO t VALUES (?1, ?2)",
                rusqlite::params![i, format!("{}-{i}", "W".repeat(300))],
            )
            .unwrap();
    }
    writer.compact_and_gc().unwrap();
    let txid_b = writer.stats().current_txid;
    assert!(txid_b > txid_a);

    // Reader now attempts a full scan that faults on a GC'd LTX page:
    // It MUST fail cleanly with IOERR (NOT SQLITE_CORRUPT!), and schedule NeedsReload.
    let res: Result<Vec<i64>, _> = reader
        .conn()
        .prepare("SELECT id FROM t ORDER BY id")
        .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect());
    let err = res.expect_err("faulting on a GC'd LTX page mid-scan must fail instead of mixing newer snapshot pages");
    let msg = err.to_string().to_lowercase();
    assert!(
        !msg.contains("malformed") && !msg.contains("corrupt"),
        "GC 404 mid-scan must NEVER produce SQLITE_CORRUPT, got: {err}"
    );
    let _ = reader.conn().execute_batch("ROLLBACK");

    // Next transaction reloads cleanly and sees all 65 rows with integrity_check == ok!
    let count: i64 = reader
        .conn()
        .query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 65);
    assert_eq!(reader.stats().current_txid, txid_b);
    let integrity: String = reader
        .conn()
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
}

#[test]
fn huge_chunk_commit_and_compaction_keep_l2_warm_zero_cold_cliff() {
    let store = Arc::new(MemStore::default());
    let l2_dir = std::env::temp_dir().join(format!("lb-l2-warm-{}", uuid::Uuid::new_v4()));

    let mut opts = S3VfsOptions::new("l2-warm-chunk-commit");
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0;
    opts.cache_pages = 16; // Tiny L1 so post-commit reads MUST rely on L2 SSD!
    opts.snapshot_chunk_pages = 32; // 128 KB chunks -> bulk txn reliably triggers huge_chunk_commit
    opts.disk_cache_dir = Some(l2_dir.clone());
    opts.disk_cache_bytes = 16 * 1024 * 1024;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();

    db.conn()
        .execute_batch(
            "CREATE TABLE facilities (
                id INTEGER PRIMARY KEY,
                layer TEXT NOT NULL,
                state TEXT NOT NULL,
                city TEXT NOT NULL,
                code TEXT NOT NULL,
                payload TEXT NOT NULL
            );
            CREATE INDEX idx_f_layer ON facilities(layer);
            CREATE INDEX idx_f_state ON facilities(state);
            CREATE INDEX idx_f_city ON facilities(city);
            CREATE INDEX idx_f_code ON facilities(code);",
        )
        .unwrap();

    // Transaction 1: bulk insert (> 32 dirty pages -> triggers `huge_chunk_commit`!)
    {
        let tx = db.conn().unchecked_transaction().unwrap();
        let mut st = tx
            .prepare("INSERT INTO facilities VALUES (?1, ?2, ?3, ?4, ?5, ?6)")
            .unwrap();
        let pad = "P".repeat(200);
        for i in 1..=900i64 {
            st.execute(rusqlite::params![
                i,
                format!("layer-{}", i % 9),
                format!("ST-{}", i % 50),
                format!("city-{}", i % 120),
                format!("code-{:06}", (i * 7919) % 10000),
                format!("{pad}-{i}")
            ])
            .unwrap();
        }
        drop(st);
        tx.commit().unwrap();
    }
    assert!(
        db.stats().snapshot_chunks >= 2,
        "expected multi-chunk huge_chunk_commit, got {} chunks",
        db.stats().snapshot_chunks
    );

    // Immediately after huge_chunk_commit, L2 SSD MUST already contain the new chunk keys
    // -> full index scan + Transaction 2 read/upsert needs ZERO S3 Range GETs!
    db.reset_s3_metrics();
    let cnt: i64 = db
        .conn()
        .query_row("SELECT COUNT(*) FROM facilities", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 900);
    let groups: i64 = db
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM (SELECT layer, COUNT(*) FROM facilities GROUP BY layer)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(groups, 9);
    assert_eq!(
        db.stats().s3.range_requests,
        0,
        "post-huge_chunk_commit index scans must hit warm L2 with 0 S3 Range GETs"
    );

    // Transaction 2: upsert into existing indexes + small commit + compact_and_gc
    db.reset_s3_metrics();
    {
        let tx = db.conn().unchecked_transaction().unwrap();
        let mut st = tx
            .prepare(
                "INSERT INTO facilities VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(id) DO UPDATE SET layer = excluded.layer, code = excluded.code",
            )
            .unwrap();
        for i in 1..=120i64 {
            st.execute(rusqlite::params![
                i * 7,
                format!("layer-{}", (i + 3) % 9),
                format!("ST-{}", i % 50),
                format!("city-{}", i % 120),
                format!("code-{:06}", (i * 104729) % 10000),
                "updated"
            ])
            .unwrap();
        }
        drop(st);
        tx.commit().unwrap();
    }
    // It replaces a snapshot, and reads the time of that one's last commit for the list that it keeps.
    assert_eq!(
        db.stats().s3.range_requests,
        1,
        "Transaction 2 upsert after huge_chunk_commit must NOT re-download pages from S3"
    );

    db.flush().unwrap();
    db.compact_and_gc().unwrap();
    db.reset_s3_metrics();
    let cnt2: i64 = db
        .conn()
        .query_row("SELECT COUNT(*) FROM facilities", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt2, 900);
    assert_eq!(
        db.stats().s3.range_requests,
        0,
        "post-compaction scan must hit warm L2 with 0 S3 Range GETs"
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&l2_dir);
}

#[test]
fn interleaved_secondary_index_cold_scan_uses_coalesced_readahead() {
    let store = Arc::new(MemStore::default());
    let mut w_opts = S3VfsOptions::new("interleaved-idx-ra");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch(
            "CREATE TABLE facilities (
                id INTEGER PRIMARY KEY,
                layer TEXT NOT NULL,
                a TEXT NOT NULL,
                b TEXT NOT NULL,
                c TEXT NOT NULL,
                d TEXT NOT NULL,
                e TEXT NOT NULL,
                payload TEXT NOT NULL
            );
            CREATE INDEX idx_layer ON facilities(layer);
            CREATE INDEX idx_a ON facilities(a);
            CREATE INDEX idx_b ON facilities(b);
            CREATE INDEX idx_c ON facilities(c);
            CREATE INDEX idx_d ON facilities(d);
            CREATE INDEX idx_e ON facilities(e);",
        )
        .unwrap();
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let mut st = tx
            .prepare("INSERT INTO facilities VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)")
            .unwrap();
        let pad = "M".repeat(180);
        for i in 1..=2500i64 {
            st.execute(rusqlite::params![
                i,
                format!("layer-{:02}", i % 12),
                format!("a-{:06}", (i * 7919) % 50000),
                format!("b-{:06}", (i * 104729) % 50000),
                format!("c-{:06}", (i * 3571) % 50000),
                format!("d-{:06}", (i * 65521) % 50000),
                format!("e-{:06}", (i * 15485863) % 50000),
                format!("{pad}-{i}")
            ])
            .unwrap();
        }
        drop(st);
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    w.compact_and_gc().unwrap();
    let total_pages = w.stats().commit_pages;
    assert!(total_pages >= 200, "expected >= 200 pages, got {total_pages}");
    drop(w);

    // Cold open with L2 SSD cache (empty!) + stride-aware coalesced readahead (128 pages = 512 KB)
    let l2_dir = std::env::temp_dir().join(format!("lb-idx-ra-{}", uuid::Uuid::new_v4()));
    let mut r_opts = S3VfsOptions::new("interleaved-idx-ra");
    r_opts.cache_pages = 16;
    r_opts.readahead_pages = 128;
    r_opts.disk_cache_dir = Some(l2_dir.clone());
    r_opts.disk_cache_bytes = 16 * 1024 * 1024;
    r_opts.warmup_mode = WarmupMode::Off; // force true cold scan!
    let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    r.reset_s3_metrics();

    let grouped: Vec<(String, i64)> = {
        let mut st = r
            .conn()
            .prepare("SELECT layer, COUNT(*) FROM facilities GROUP BY layer ORDER BY layer")
            .unwrap();
        st.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(grouped.len(), 12);
    assert_eq!(grouped.iter().map(|(_, c)| *c).sum::<i64>(), 2500);
    let cold_range_gets = r.stats().s3.range_requests;
    assert!(
        cold_range_gets <= 16,
        "stride-aware readahead must scan interleaved index across {total_pages} pages in <= 16 Range GETs, used {cold_range_gets}"
    );

    // Second scan of the same index must be 100% warm in L2 with ZERO S3 Range GETs!
    r.reset_s3_metrics();
    let grouped2: Vec<(String, i64)> = {
        let mut st = r
            .conn()
            .prepare("SELECT layer, COUNT(*) FROM facilities GROUP BY layer ORDER BY layer")
            .unwrap();
        st.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(grouped2, grouped);
    assert_eq!(r.stats().s3.range_requests, 0);

    drop(r);
    let _ = std::fs::remove_dir_all(&l2_dir);
}

#[test]
fn multiple_dbs_share_single_bounded_l2_disk_cache() {
    let store = Arc::new(MemStore::default());
    let l2_dir =
        std::env::temp_dir().join(format!("lb-multi-db-shared-l2-{}", uuid::Uuid::new_v4()));
    let db_names = ["control", "catalog", "signals", "shippers", "crawl"];
    let cap_bytes = 64 * 1024; // 16 pages TOTAL across all 5 DBs

    let mut dbs = Vec::new();
    for (idx, name) in db_names.iter().enumerate() {
        let mut opts = S3VfsOptions::new(format!("app/{name}"));
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;
        opts.cache_pages = 4;
        opts.disk_cache_dir = Some(l2_dir.clone());
        opts.disk_cache_bytes = cap_bytes;
        opts.disk_cache_persistent = false;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, db_tag TEXT NOT NULL, body TEXT NOT NULL);",
            )
            .unwrap();
        let pad = format!("{name}-{}", "X".repeat(600));
        {
            let tx = db.conn().unchecked_transaction().unwrap();
            let mut st = tx
                .prepare("INSERT INTO items VALUES (?1, ?2, ?3)")
                .unwrap();
            for row in 1..=80i64 {
                st.execute(rusqlite::params![row, *name, format!("{idx}-{row}-{pad}")])
                    .unwrap();
            }
            drop(st);
            tx.commit().unwrap();
        }
        db.flush().unwrap();
        dbs.push(db);
    }

    // Read back from all 5 DBs (exercising L2 hits + evictions across all 5 DBs).
    for (name, db) in db_names.iter().zip(dbs.iter()) {
        let (cnt, tag): (i64, String) = db
            .conn()
            .query_row(
                "SELECT COUNT(*), MIN(db_tag) FROM items",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(cnt, 80);
        assert_eq!(tag, *name);
    }

    // Strictly ONE shared `l2-*.bin` file must exist in `l2_dir`, bounded by the single 64 KiB
    // cap (+ 28B header per slot), NOT 5 × 64 KiB!
    let bin_files: Vec<_> = std::fs::read_dir(&l2_dir)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_str().is_some_and(|n| n.ends_with(".bin")))
        .collect();
    assert_eq!(
        bin_files.len(),
        1,
        "5 open DBs must share ONE process-wide L2 disk cache ring file, found {}",
        bin_files.len()
    );
    let max_expected = 16 * (28 + 4096) as u64;
    let actual_len = bin_files[0].metadata().unwrap().len();
    assert!(
        actual_len <= max_expected,
        "shared L2 ring ({actual_len} B) exceeded single-cap bound ({max_expected} B)"
    );

    // Also verify per-tenant HKDF encrypted DBs share ONE encrypted ring file without mixing!
    let master = EncryptionKey::from_bytes([0x55u8; 32]);
    let mut enc_dbs = Vec::new();
    for tenant in ["tenant-alpha", "tenant-beta"] {
        let mut opts = S3VfsOptions::new(format!("tenants/{tenant}/main"));
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;
        opts.cache_pages = 4;
        opts.disk_cache_dir = Some(l2_dir.clone());
        opts.disk_cache_bytes = cap_bytes;
        opts.encryption_key = Some(master.derive_for_tenant(tenant).unwrap());
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE secrets (k TEXT PRIMARY KEY, v TEXT NOT NULL);")
            .unwrap();
        db.conn()
            .execute(
                "INSERT INTO secrets VALUES (?1, ?2)",
                rusqlite::params!["who", tenant],
            )
            .unwrap();
        db.flush().unwrap();
        enc_dbs.push(db);
    }
    for (tenant, db) in ["tenant-alpha", "tenant-beta"].iter().zip(enc_dbs.iter()) {
        let v: String = db
            .conn()
            .query_row("SELECT v FROM secrets WHERE k = 'who'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, *tenant);
    }
    let all_bins: Vec<_> = std::fs::read_dir(&l2_dir)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_str().is_some_and(|n| n.ends_with(".bin")))
        .collect();
    assert_eq!(
        all_bins.len(),
        2,
        "5 plaintext DBs + 2 encrypted tenant DBs must allocate only 2 shared ring files total (1 plaintext + 1 encrypted), found {}",
        all_bins.len()
    );

    drop(enc_dbs);
    drop(dbs);
    // After all DBs drop (and any transient global-scheduler Weak upgrade finishes), all
    // ephemeral shared ring files must be auto-removed!
    let deadline = Instant::now() + Duration::from_millis(500);
    loop {
        let remaining_bins: Vec<_> = std::fs::read_dir(&l2_dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_str().is_some_and(|n| n.ends_with(".bin")))
            .collect();
        if remaining_bins.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "shared ephemeral L2 ring files must be cleaned up when all DBs close (still found {})",
            remaining_bins.len()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let _ = std::fs::remove_dir_all(&l2_dir);
}

#[test]
fn large_db_manifest_hotlist_selectively_warms_btree_and_hot_set_without_self_eviction() {
    let store = Arc::new(MemStore::default());
    let mut w_opts = S3VfsOptions::new("hotlist-large-db");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    w_opts.cache_pages = 128; // Small L1 so hot queries stay sharply concentrated!
    let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT NOT NULL, payload TEXT NOT NULL);
             CREATE INDEX idx_items_code ON items(code);",
        )
        .unwrap();
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let mut st = tx
            .prepare("INSERT INTO items VALUES (?1, ?2, ?3)")
            .unwrap();
        let pad = "H".repeat(1500);
        for i in 1..=2600i64 {
            st.execute(rusqlite::params![i, format!("code-{i:06}"), format!("{pad}-{i}")])
                .unwrap();
        }
        drop(st);
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    drop(w);

    // Open a fresh server instance (empty SQLite connection pager cache) to serve hot
    // queries through the VFS, then compact so `manifest.json` captures B-tree interior
    // pages + the live hot working set deterministically.
    let mut w2_opts = S3VfsOptions::new("hotlist-large-db");
    w2_opts.sync_mode = SyncMode::Batched;
    w2_opts.flush_interval_ms = 0;
    w2_opts.cache_pages = 128;
    w2_opts.warmup_mode = WarmupMode::Off;
    let w = S3SqliteDb::open_with_store(store.clone(), w2_opts).unwrap();
    // Query a specific hot subset of rows via secondary index so those pages are hottest in L1
    for i in 1..=20i64 {
        let id: i64 = w
            .conn()
            .query_row(
                "SELECT id FROM items WHERE code = ?1",
                rusqlite::params![format!("code-{i:06}")],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(id, i);
    }
    w.compact_and_gc().unwrap();
    let total_pages = w.stats().commit_pages as usize;
    assert!(
        total_pages >= 1000,
        "expected > 4 MiB DB (>= 1000 pages), got {total_pages}"
    );

    // Verify `manifest.json` persisted valid non-empty `hot_page_ranges` starting with page 1
    // and including B-tree interior + hot leaf pages!
    let manifest_obj = store.get_object("hotlist-large-db/manifest.json").unwrap();
    let manifest: SnapshotManifest = serde_json::from_slice(&manifest_obj.body).unwrap();
    assert!(
        !manifest.hot_page_ranges.is_empty(),
        "compaction must persist hot_page_ranges in manifest.json"
    );
    assert_eq!(
        manifest.hot_page_ranges[0][0], 1,
        "hot_page_ranges must prioritize page 1"
    );
    let hot_total: usize = manifest.hot_page_ranges.iter().map(|r| r[1] as usize).sum();
    assert!(
        hot_total < total_pages,
        "hotlist ({hot_total} pages) should be a selective subset of {total_pages}-page DB"
    );
    drop(w);

    // Cold open with L1 cap (256 pages = 1 MiB) STRICTLY SMALLER than logical DB (> 4 MiB),
    // disk_cache_bytes = 0, and `WarmupMode::Auto` -> MUST selectively warm hotlist into L1
    // without self-evicting!
    let mut r_opts = S3VfsOptions::new("hotlist-large-db");
    r_opts.cache_pages = 256;
    r_opts.disk_cache_bytes = 0;
    r_opts.warmup_mode = WarmupMode::Auto;
    let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();

    let expected_warm = hot_total.min(256) as u64;
    let deadline = Instant::now() + Duration::from_secs(5);
    while r.stats().warmup_in_progress || (r.stats().cached_pages as u64) < expected_warm {
        assert!(
            Instant::now() < deadline,
            "selective hotlist L1 warmup timed out: cached {} / {expected_warm} (hotlist_warmed={}, active={})",
            r.stats().cached_pages,
            r.stats().hotlist_pages_warmed,
            r.stats().warmup_in_progress
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let st = r.stats();
    assert!(
        st.hotlist_pages_warmed >= expected_warm.saturating_sub(4),
        "expected hotlist_pages_warmed ({}) near {expected_warm}",
        st.hotlist_pages_warmed
    );
    assert_eq!(st.disk_cache_pages, 0);
    assert!(st.cached_pages <= 256);
    assert_eq!(
        st.cache_evictions, 0,
        "selective hotlist warmup must NEVER overfill/self-evict L1 RAM"
    );

    // Indexed lookups against our hot subset hit L1 RAM with ZERO S3 Range GETs!
    r.reset_s3_metrics();
    for i in 1..=20i64 {
        let id: i64 = r
            .conn()
            .query_row(
                "SELECT id FROM items WHERE code = ?1",
                rusqlite::params![format!("code-{i:06}")],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(id, i);
    }
    assert_eq!(
        r.stats().s3.range_requests,
        0,
        "hot-set indexed queries after manifest hotlist warmup must use 0 S3 Range GETs (before={st:?}, after={:?}, hot_total={hot_total}, hot_ranges={:?})",
        r.stats(),
        manifest.hot_page_ranges
    );

    // Accessing a brand-new working set + calling `update_hotlist()` updates manifest.json
    // via CAS without rewriting chunks!
    for i in 2400..=2410i64 {
        let id: i64 = r
            .conn()
            .query_row(
                "SELECT id FROM items WHERE code = ?1",
                rusqlite::params![format!("code-{i:06}")],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(id, i);
    }
    let updated_count = r.update_hotlist().unwrap();
    assert!(updated_count > 0);
    let manifest_after: SnapshotManifest =
        serde_json::from_slice(&store.get_object("hotlist-large-db/manifest.json").unwrap().body)
            .unwrap();
    assert_eq!(manifest_after.chunks, manifest.chunks);
    assert!(
        manifest_after.hot_page_ranges.iter().map(|r| r[1] as usize).sum::<usize>() >= hot_total
    );
}

#[test]
fn validate_manifest_rejects_malformed_hot_page_ranges_and_accepts_legacy_manifests() {
    let base = SnapshotManifest {
        snapshot_txid: 1,
        snapshot_key: String::new(),
        page_size: 4096,
        commit_pages: 100,
        updated_at_ms: 1_700_000_000_000,
        chunk_pages: 4096,
        chunks: Vec::new(),
        inline_chunk_b64: None,
        hot_page_ranges: Vec::new(),
        db_checksum: None,
        boot_pack_key: None,
        parent_prefixes: Vec::new(),
        expires_at_ms: None,
        wrapped_dek: None,
        fork_parent_prefix: None,
        fork_txid: None,
        last_ltx: None,
        life: None,
    };
    assert!(validate_snapshot_manifest(&base, "app/", false).is_ok());

    // Legacy manifest JSON without `hot_page_ranges` deserializes cleanly!
    let legacy_json = r#"{
        "snapshot_txid": 5,
        "snapshot_key": "",
        "page_size": 4096,
        "commit_pages": 100,
        "updated_at_ms": 1700000000000,
        "chunk_pages": 4096,
        "chunks": []
    }"#;
    let parsed_legacy: SnapshotManifest = serde_json::from_str(legacy_json).unwrap();
    assert!(parsed_legacy.hot_page_ranges.is_empty());
    assert!(validate_snapshot_manifest(&parsed_legacy, "app/", false).is_ok());

    // Invalid start == 0, count == 0, OOB > commit_pages, unsorted/overlapping
    for bad in [
        vec![[0, 1]],
        vec![[1, 0]],
        vec![[95, 10]],
        vec![[u32::MAX, 2]],
        vec![[10, 5], [12, 2]],
        vec![[20, 2], [5, 2]],
    ] {
        let mut m = base.clone();
        m.hot_page_ranges = bad.clone();
        assert!(
            validate_snapshot_manifest(&m, "app/", false).is_err(),
            "expected invalid hot_page_ranges to fail validation: {bad:?}"
        );
    }

    // Oversized total pages (> MAX_HOT_PAGES_TOTAL)
    let mut too_many_pages = base.clone();
    too_many_pages.commit_pages = MAX_HOT_PAGES_TOTAL + 100;
    too_many_pages.hot_page_ranges = vec![[1, MAX_HOT_PAGES_TOTAL + 1]];
    assert!(validate_snapshot_manifest(&too_many_pages, "app/", false).is_err());

    // Oversized range count (> MAX_HOT_PAGE_RANGES)
    let mut too_many_ranges = base.clone();
    too_many_ranges.commit_pages = (MAX_HOT_PAGE_RANGES as u32) * 3;
    too_many_ranges.hot_page_ranges = (0..=MAX_HOT_PAGE_RANGES)
        .map(|i| [(i as u32) * 2 + 1, 1])
        .collect();
    assert!(validate_snapshot_manifest(&too_many_ranges, "app/", false).is_err());
}

#[test]
fn hotlist_disabled_omits_hot_page_ranges_from_manifest() {
    let store = Arc::new(MemStore::default());
    let mut opts = S3VfsOptions::new("no-hotlist");
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0;
    opts.hotlist = false;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn()
        .execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
             INSERT INTO t VALUES (1, 'a'), (2, 'b');",
        )
        .unwrap();
    db.flush().unwrap();
    db.compact_and_gc().unwrap();

    let raw = store.get_object("no-hotlist/manifest.json").unwrap().body;
    let json_str = std::str::from_utf8(&raw).unwrap();
    assert!(
        !json_str.contains("hot_page_ranges"),
        "hotlist=false must omit hot_page_ranges from manifest.json"
    );
    let parsed: SnapshotManifest = serde_json::from_slice(&raw).unwrap();
    assert!(parsed.hot_page_ranges.is_empty());
}

#[test]
fn cold_boot_l1_ram_warmup_serves_full_scan_with_zero_s3_gets_and_zero_disk_cache() {
    let store = Arc::new(MemStore::default());
    let mut w_opts = S3VfsOptions::new("cold-l1-warmup");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch(
            "CREATE TABLE catalog (id INTEGER PRIMARY KEY, name TEXT NOT NULL, payload TEXT NOT NULL);",
        )
        .unwrap();
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let mut st = tx
            .prepare("INSERT INTO catalog VALUES (?1, ?2, ?3)")
            .unwrap();
        let pad = "G".repeat(1200);
        for i in 1..=2200i64 {
            st.execute(rusqlite::params![i, format!("grain-{i:05}"), format!("{pad}-{i}")])
                .unwrap();
        }
        drop(st);
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    w.compact_and_gc().unwrap();
    let total_pages = w.stats().commit_pages as usize;
    assert!(
        total_pages > 512,
        "DB must exceed inline-warm threshold so background L1 warmup is exercised (got {total_pages} pages)"
    );
    drop(w);

    // Cold open with ZERO L2 disk cache (`disk_cache_bytes = 0`), 16 MB L1 RAM, and L1 warmup!
    let mut r_opts = S3VfsOptions::new("cold-l1-warmup");
    r_opts.cache_pages = 4096;
    r_opts.disk_cache_bytes = 0;
    r_opts.warmup_mode = WarmupMode::Auto;
    let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while r.stats().cached_pages < total_pages {
        assert!(
            Instant::now() < deadline,
            "background L1 RAM warmup timed out: cached {} / {total_pages} pages",
            r.stats().cached_pages
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(r.stats().disk_cache_pages, 0, "must use 0 L2 disk pages");

    // Full table scan after background L1 RAM warmup MUST hit 100% L1 RAM with ZERO S3 GETs!
    r.reset_s3_metrics();
    let (cnt, matched): (i64, i64) = r
        .conn()
        .query_row(
            "SELECT COUNT(*), SUM(CASE WHEN name LIKE 'grain-%' THEN 1 ELSE 0 END) FROM catalog",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(cnt, 2200);
    assert_eq!(matched, 2200);
    assert_eq!(
        r.stats().s3.range_requests,
        0,
        "full scan after L1 RAM warmup must perform ZERO S3 Range GETs"
    );
}

#[test]
fn gapped_interleaved_btree_cold_scan_coalesces_across_delta_gaps_and_cached_pages() {
    let store = Arc::new(MemStore::default());
    let mut w_opts = S3VfsOptions::new("gapped-btree-ra");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    w_opts.compact_every_txids = 0;
    let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch(
            "CREATE TABLE orgs (id INTEGER PRIMARY KEY, name TEXT NOT NULL, body TEXT NOT NULL);
             CREATE TABLE people (id INTEGER PRIMARY KEY, org_id INTEGER NOT NULL, bio TEXT NOT NULL);
             CREATE TABLE facts (id INTEGER PRIMARY KEY, org_id INTEGER NOT NULL, val TEXT NOT NULL);
             CREATE INDEX idx_orgs_name ON orgs(name);",
        )
        .unwrap();
    // Interleave inserts across 3 tables so `orgs` leaf pages are non-consecutive!
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let mut st_o = tx.prepare("INSERT INTO orgs VALUES (?1, ?2, ?3)").unwrap();
        let mut st_p = tx.prepare("INSERT INTO people VALUES (?1, ?2, ?3)").unwrap();
        let mut st_f = tx.prepare("INSERT INTO facts VALUES (?1, ?2, ?3)").unwrap();
        let pad_o = "O".repeat(600);
        let pad_p = "P".repeat(700);
        let pad_f = "F".repeat(700);
        for i in 1..=900i64 {
            st_o.execute(rusqlite::params![i, format!("org-{:05}", (i * 7919) % 10000), format!("{pad_o}-{i}")])
                .unwrap();
            st_p.execute(rusqlite::params![i, i, format!("{pad_p}-{i}")])
                .unwrap();
            st_f.execute(rusqlite::params![i, i, format!("{pad_f}-{i}")])
                .unwrap();
        }
        drop(st_o);
        drop(st_p);
        drop(st_f);
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    w.compact_and_gc().unwrap();

    // Update scattered `orgs` rows in a separate delta LTX so the compacted snapshot chunk
    // has genuine cross-object holes in `page_index`!
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let mut upd = tx
            .prepare("UPDATE orgs SET name = ?2 WHERE id = ?1")
            .unwrap();
        for i in (10..=900i64).step_by(37) {
            upd.execute(rusqlite::params![i, format!("org-updated-{i:05}")])
                .unwrap();
        }
        drop(upd);
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    let total_pages = w.stats().commit_pages;
    assert!(total_pages >= 400);
    drop(w);

    // Cold reader: NO L2 disk, NO background prefetch — pure demand-path cold scan!
    let mut r_opts = S3VfsOptions::new("gapped-btree-ra");
    r_opts.cache_pages = 4096;
    r_opts.disk_cache_bytes = 0;
    r_opts.warmup_mode = WarmupMode::Off;
    r_opts.readahead_pages = 512;
    let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();

    // Warm a couple of scattered rows first so L1 already contains pages mid-chunk!
    let _: String = r
        .conn()
        .query_row("SELECT name FROM orgs WHERE id = 200", [], |row| row.get(0))
        .unwrap();
    let _: String = r
        .conn()
        .query_row("SELECT name FROM orgs WHERE id = 500", [], |row| row.get(0))
        .unwrap();
    r.reset_s3_metrics();

    let (cnt, updated_cnt): (i64, i64) = r
        .conn()
        .query_row(
            "SELECT COUNT(*), SUM(CASE WHEN name LIKE 'org-updated-%' THEN 1 ELSE 0 END) FROM orgs",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(cnt, 900);
    assert_eq!(updated_cnt, 25);
    let range_gets = r.stats().s3.range_requests;
    assert!(
        range_gets <= 16,
        "gapped interleaved cold scan across {total_pages} pages must coalesce into <= 16 Range GETs, used {range_gets}"
    );
}

#[test]
fn mem_truncate_reclaims_oversized_journal_heap_capacity() {
    let mut mf = MemFile {
        base: unsafe { std::mem::zeroed() },
        data: Box::into_raw(Box::new(MemData { bytes: Vec::with_capacity(4 * 1024 * 1024), ..MemData::default() })),
    };
    let payload = vec![0x5Au8; 2 * 1024 * 1024];
    unsafe {
        assert_eq!(
            mem_write(
                (&mut mf as *mut MemFile).cast(),
                payload.as_ptr().cast(),
                payload.len() as c_int,
                0
            ),
            ffi::SQLITE_OK
        );
        assert!((*mf.data).bytes.capacity() >= 2 * 1024 * 1024);
        assert_eq!(
            mem_truncate((&mut mf as *mut MemFile).cast(), 0),
            ffi::SQLITE_OK
        );
        assert_eq!((*mf.data).bytes.len(), 0);
        assert!(
            (*mf.data).bytes.capacity() <= 128 * 1024,
            "mem_truncate(0) must shrink oversized capacity, still {} bytes",
            (*mf.data).bytes.capacity()
        );
        assert_eq!(mem_close((&mut mf as *mut MemFile).cast()), ffi::SQLITE_OK);
    }
}

#[test]
fn encode_hot_page_ranges_prioritizes_live_hot_pages_on_twenty_gb_db_with_many_structural_pages() {
    // Simulate a 20 GiB DB (5,242,880 pages) where cold archive tables have 50,000 scattered
    // interior B-tree pages at low page numbers, while the active working set lives near the
    // tail of the DB (`5_200_000..5_200_500`).
    let commit_pages: u32 = 5_242_880;
    let cold_structural: Vec<u32> = (1..=50_000u32).map(|i| i * 2).collect();
    let live_hot: Vec<u32> = (5_200_000..5_200_500u32).collect();

    let ranges = encode_hot_page_ranges(
        &cold_structural,
        &live_hot,
        commit_pages,
        DEFAULT_HOTLIST_MAX_PAGES,
    );
    assert!(!ranges.is_empty());
    assert!(ranges.len() <= MAX_HOT_PAGE_RANGES);
    let expanded: HashSet<u32> =
        expand_hot_page_ranges(&ranges, commit_pages, MAX_HOT_PAGES_TOTAL as usize)
            .into_iter()
            .collect();
    assert!(expanded.contains(&1), "page 1 must always be prioritized");
    for pg in 5_200_000..5_200_500u32 {
        assert!(
            expanded.contains(&pg),
            "hot working-set page {pg} on 20 GiB DB must NEVER be starved by cold structural pages"
        );
    }
    assert!(expanded.len() <= DEFAULT_HOTLIST_MAX_PAGES);

    // Must pass strict manifest validation!
    let manifest = SnapshotManifest {
        snapshot_txid: 1,
        snapshot_key: "big/snapshots/c0.ltx".into(),
        page_size: 4096,
        commit_pages,
        updated_at_ms: 1,
        chunk_pages: 4096,
        chunks: Vec::new(),
        inline_chunk_b64: None,
        hot_page_ranges: ranges,
        db_checksum: None,
        boot_pack_key: None,
        parent_prefixes: Vec::new(),
        expires_at_ms: None,
        wrapped_dek: None,
        fork_parent_prefix: None,
        fork_txid: None,
        last_ltx: None,
        life: None,
    };
    validate_snapshot_manifest(&manifest, "big/", false).unwrap();
}

#[test]
fn multi_tenant_auto_warmup_uses_free_l1_headroom_and_never_thrashes_live_tenants() {
    let store = Arc::new(MemStore::default());
    // Seed 6 distinct ~400 KB tenant DBs (~100 pages each, > 64 KB inline threshold)
    for t in 1..=6usize {
        let mut w_opts = S3VfsOptions::new(format!("tenants/t{t}/main"));
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
            .unwrap();
        let tx = w.conn().unchecked_transaction().unwrap();
        let pad = format!("T{t}-") + &"X".repeat(1200);
        for i in 1..=250i64 {
            tx.execute(
                "INSERT INTO docs VALUES (?1, ?2)",
                rusqlite::params![i, format!("{pad}-{i}")],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        w.flush().unwrap();
        w.compact_and_gc().unwrap();
        drop(w);
    }

    // Tight shared L1 pool: 1 MiB (256 pages) shared across all 6 tenants (~516 pages total).
    // Tenants 1–3 fill free headroom cleanly; Tenant 1 is actively queried (hot live tenant);
    // opening Tenants 4–6 with `WarmupMode::Auto` MUST skip speculative warmup and NEVER
    // thrash Tenant 1's live hot pages out of shared L1!
    let shared = crate::cache::SharedRamCache::new(1024 * 1024);
    let mut readers = Vec::new();
    for t in 1..=3usize {
        let mut r_opts = S3VfsOptions::new(format!("tenants/t{t}/main"));
        r_opts.shared_ram_cache = Some(shared.clone());
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Auto;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while r.stats().warmup_in_progress {
            assert!(Instant::now() < deadline, "warmup timed out for tenant {t}");
            std::thread::sleep(Duration::from_millis(5));
        }
        readers.push(r);
    }

    // Tenant 1 is an actively queried hot tenant (full scan hits 0 S3 Range GETs!).
    readers[0].reset_s3_metrics();
    let cnt0: i64 = readers[0]
        .conn()
        .query_row("SELECT COUNT(*) FROM docs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(cnt0, 250);
    assert_eq!(readers[0].stats().s3.range_requests, 0);

    // Now open Tenants 4..=6 while the 1 MiB shared L1 pool is already full!
    for t in 4..=6usize {
        let mut r_opts = S3VfsOptions::new(format!("tenants/t{t}/main"));
        r_opts.shared_ram_cache = Some(shared.clone());
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Auto;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while r.stats().warmup_in_progress {
            assert!(Instant::now() < deadline, "warmup timed out for tenant {t}");
            std::thread::sleep(Duration::from_millis(5));
        }
        readers.push(r);
    }

    assert!(shared.current_bytes() <= 1024 * 1024);
    // Opening tenants 4..=6 when shared L1 is already full MUST NOT stream their ~86 pages
    // into L1 (only SQLite's 1-page demand header read touches L1; 0 warmup thrashing!).
    for (idx, r) in readers.iter().enumerate() {
        let st = r.stats();
        assert!(
            st.cache_evictions <= 2,
            "WarmupMode::Auto on tenant {} must NOT thrash shared L1 (evictions={}, cached={})",
            idx + 1,
            st.cache_evictions,
            st.cached_pages
        );
        if idx >= 3 {
            assert!(
                st.cached_pages <= 2,
                "tenant {} opened into a full L1 pool should skip speculative warmup (cached_pages={})",
                idx + 1,
                st.cached_pages
            );
            assert_eq!(
                st.hotlist_pages_warmed, 0,
                "tenant {} opened into a full L1 pool should warm 0 speculative pages",
                idx + 1
            );
        }
    }

    // Tenant 1's hot working set MUST STILL serve its full scan at ZERO S3 Range GETs!
    readers[0].reset_s3_metrics();
    let cnt: i64 = readers[0]
        .conn()
        .query_row("SELECT COUNT(*) FROM docs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(cnt, 250);
    assert_eq!(
        readers[0].stats().s3.range_requests,
        0,
        "Tenant 1's live hot pages must remain 100% resident in L1 after Tenants 4..6 opened"
    );
}

#[test]
fn cold_backward_order_by_desc_scan_coalesces_without_serial_meltdown() {
    let store = Arc::new(MemStore::default());
    let mut w_opts = S3VfsOptions::new("backward-scan");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch("CREATE TABLE events (id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
        .unwrap();
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let mut st = tx.prepare("INSERT INTO events VALUES (?1, ?2)").unwrap();
        let pad = "D".repeat(1500);
        for i in 1..=2600i64 {
            st.execute(rusqlite::params![i, format!("{pad}-{i}")]).unwrap();
        }
        drop(st);
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    w.compact_and_gc().unwrap();
    let total_pages = w.stats().commit_pages;
    assert!(total_pages >= 1000, "expected >= 1000 pages, got {total_pages}");
    drop(w);

    // Cold reader: NO background warmup, NO L2 disk — pure demand-path `ORDER BY id DESC`!
    let mut r_opts = S3VfsOptions::new("backward-scan");
    r_opts.cache_pages = 2048;
    r_opts.disk_cache_bytes = 0;
    r_opts.warmup_mode = WarmupMode::Off;
    r_opts.readahead_pages = 256;
    let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    r.reset_s3_metrics();

    let mut stmt = r
        .conn()
        .prepare("SELECT id, LENGTH(body) FROM events ORDER BY id DESC")
        .unwrap();
    let rows: Vec<(i64, i64)> = stmt
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(|x| x.unwrap())
        .collect();
    assert_eq!(rows.len(), 2600);
    assert_eq!(rows[0].0, 2600);
    assert_eq!(rows[2599].0, 1);

    let range_gets = r.stats().s3.range_requests;
    assert!(
        range_gets <= 16,
        "cold ORDER BY id DESC over {total_pages} pages must coalesce backward into <= 16 Range GETs (not ~{total_pages} serial GETs!), used {range_gets}"
    );
}

#[test]
fn cold_multi_cursor_join_keeps_independent_readahead_streams_ramped() {
    let store = Arc::new(MemStore::default());
    let mut w_opts = S3VfsOptions::new("multi-cursor-join");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch(
            "CREATE TABLE left_t (id INTEGER PRIMARY KEY, val TEXT NOT NULL);
             CREATE TABLE right_t (id INTEGER PRIMARY KEY, val TEXT NOT NULL);",
        )
        .unwrap();
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let mut st_l = tx.prepare("INSERT INTO left_t VALUES (?1, ?2)").unwrap();
        let mut st_r = tx.prepare("INSERT INTO right_t VALUES (?1, ?2)").unwrap();
        let pad = "M".repeat(1500);
        for i in 1..=2000i64 {
            st_l.execute(rusqlite::params![i, format!("L-{pad}-{i}")]).unwrap();
        }
        for i in 1..=2000i64 {
            st_r.execute(rusqlite::params![i, format!("R-{pad}-{i}")]).unwrap();
        }
        drop(st_l);
        drop(st_r);
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    w.compact_and_gc().unwrap();
    let total_pages = w.stats().commit_pages;
    assert!(total_pages >= 1500, "expected >= 1500 pages, got {total_pages}");
    drop(w);

    // Cold reader: NO warmup, NO L2 disk — run a merge/nested JOIN touching BOTH tables
    // simultaneously (separated by ~800+ pages!) so two cursors alternate every row!
    let mut r_opts = S3VfsOptions::new("multi-cursor-join");
    r_opts.cache_pages = 4096;
    r_opts.disk_cache_bytes = 0;
    r_opts.warmup_mode = WarmupMode::Off;
    r_opts.readahead_pages = 256;
    let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    r.reset_s3_metrics();

    let (matched_rows, total_len): (i64, i64) = r
        .conn()
        .query_row(
            "SELECT COUNT(*), SUM(LENGTH(l.val) + LENGTH(r.val))
             FROM left_t l
             JOIN right_t r ON r.id = l.id",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(matched_rows, 2000);
    assert!(total_len > 6_000_000);

    let range_gets = r.stats().s3.range_requests;
    assert!(
        range_gets <= 32,
        "cold multi-cursor JOIN over {total_pages} pages must keep independent streams ramped (<= 32 Range GETs), used {range_gets}"
    );
}

#[test]
fn cold_large_scan_pipelines_async_lookahead_on_parallel_store() {
    struct ParallelMemStore {
        inner: Arc<MemStore>,
    }
    impl BlockingObjectStore for ParallelMemStore {
        fn supports_parallel_io(&self) -> bool {
            true
        }
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            self.inner.ensure_bucket()
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.inner.get_object(key)
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
            self.inner.get_range(key, start, end_inclusive)
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_object(key, body)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_if_none_match(key, body)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.inner.put_if_match(key, body, etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.inner.delete_object(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.inner.list_prefix(prefix)
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            self.inner.metrics_snapshot()
        }
        fn reset_metrics(&self) {
            self.inner.reset_metrics()
        }
    }

    let inner = Arc::new(MemStore::default());
    let store: Arc<dyn BlockingObjectStore> = Arc::new(ParallelMemStore {
        inner: inner.clone(),
    });
    let mut w_opts = S3VfsOptions::new("pipelined-scan");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch("CREATE TABLE logs (id INTEGER PRIMARY KEY, msg TEXT NOT NULL);")
        .unwrap();
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let mut st = tx.prepare("INSERT INTO logs VALUES (?1, ?2)").unwrap();
        let pad = "P".repeat(1500);
        for i in 1..=2600i64 {
            st.execute(rusqlite::params![i, format!("{pad}-{i}")]).unwrap();
        }
        drop(st);
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    w.compact_and_gc().unwrap();
    drop(w);

    let mut r_opts = S3VfsOptions::new("pipelined-scan");
    r_opts.cache_pages = 2048;
    r_opts.disk_cache_bytes = 0;
    r_opts.warmup_mode = WarmupMode::Off;
    r_opts.readahead_pages = 256;
    let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    r.reset_s3_metrics();

    let (cnt, sum_len): (i64, i64) = r
        .conn()
        .query_row("SELECT COUNT(*), SUM(LENGTH(msg)) FROM logs", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(cnt, 2600);
    assert!(sum_len > 3_900_000);
    // Wait briefly for any in-flight lookahead job to finish cleanly before dropping.
    let deadline = Instant::now() + Duration::from_secs(3);
    while r.stats().warmup_in_progress && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        r.stats().s3.range_requests <= 20,
        "pipelined cold scan should complete in <= 20 Range GETs, used {}",
        r.stats().s3.range_requests
    );
}

#[test]
fn cold_page_fault_singleflight_deduplicates_concurrent_readers() {
    use std::sync::Barrier;

    struct SlowRangeStore {
        inner: Arc<MemStore>,
        delay: Duration,
    }
    impl BlockingObjectStore for SlowRangeStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            self.inner.ensure_bucket()
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.inner.get_object(key)
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
            std::thread::sleep(self.delay);
            self.inner.get_range(key, start, end_inclusive)
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_object(key, body)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_if_none_match(key, body)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.inner.put_if_match(key, body, etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.inner.delete_object(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.inner.list_prefix(prefix)
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            self.inner.metrics_snapshot()
        }
        fn reset_metrics(&self) {
            self.inner.reset_metrics()
        }
    }

    let inner_store = Arc::new(MemStore::default());
    let mut w_opts = S3VfsOptions::new("singleflight-cold");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    let w = S3SqliteDb::open_with_store(inner_store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL);")
        .unwrap();
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let pad = "S".repeat(1500);
        for i in 1..=300i64 {
            tx.execute(
                "INSERT INTO kv VALUES (?1, ?2)",
                rusqlite::params![i, format!("{pad}-{i}")],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    w.compact_and_gc().unwrap();
    drop(w);

    let slow_store: Arc<dyn BlockingObjectStore> = Arc::new(SlowRangeStore {
        inner: inner_store.clone(),
        delay: Duration::from_millis(30),
    });
    let mut r_opts = S3VfsOptions::new("singleflight-cold");
    r_opts.cache_pages = 512;
    r_opts.disk_cache_bytes = 0;
    r_opts.warmup_mode = WarmupMode::Off;
    r_opts.readahead_pages = 1;
    let r = S3SqliteDb::open_with_store(slow_store, r_opts).unwrap();
    // Ensure L1 is empty so all 8 concurrent connections miss the exact same cold row pages!
    r.state.inner.lock().cache.clear();
    r.reset_s3_metrics();

    let reg_key = r.reg_key.clone();
    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let rk = reg_key.clone();
        let bar = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let conn = Connection::open_with_flags_and_vfs(
                &rk,
                OpenFlags::SQLITE_OPEN_READ_ONLY,
                VFS_NAME,
            )
            .unwrap();
            bar.wait();
            let v: String = conn
                .query_row("SELECT val FROM kv WHERE id = 150", [], |row| row.get(0))
                .unwrap();
            assert!(v.ends_with("-150"));
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let st = r.stats();
    assert!(
        st.singleflight_coalesced >= 1,
        "8 concurrent cold readers must coalesce via singleflight (coalesced={}, range_requests={})",
        st.singleflight_coalesced,
        st.s3.range_requests
    );
    assert!(
        st.s3.range_requests <= 8,
        "singleflight must prevent 8x thundering herd (range_requests={})",
        st.s3.range_requests
    );
    assert!(st.range_latency.count >= 1);
}

#[test]
fn lz4_inline_manifest_boots_encrypted_and_plain_160kb_db_in_one_rtt() {
    for encrypted in [false, true] {
        let store = Arc::new(MemStore::default());
        let prefix = if encrypted { "lz4-inline-enc" } else { "lz4-inline-plain" };
        let key = encrypted.then(|| EncryptionKey::from_bytes([0x42u8; 32]));
        let mut w_opts = S3VfsOptions::new(prefix);
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        w_opts.encryption_key = key.clone();
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
            .unwrap();
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let pad = "compressible-json-payload-repeated-".repeat(30);
            for i in 1..=140i64 {
                tx.execute(
                    "INSERT INTO docs VALUES (?1, ?2)",
                    rusqlite::params![i, format!("{pad}-{i}")],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        let rep = w.compact_and_gc().unwrap();
        let logical_bytes = (rep.manifest.commit_pages as usize) * (rep.manifest.page_size as usize);
        assert!(
            logical_bytes > INLINE_MANIFEST_CHUNK_MAX_BYTES,
            "DB should be > 64 KiB raw ({logical_bytes} bytes) to prove LZ4 4x 1-RTT expansion"
        );
        assert!(
            rep.manifest.inline_chunk_b64.is_some(),
            "LZ4-compressed {logical_bytes}-byte DB (encrypted={encrypted}) must embed inline_chunk_b64"
        );
        drop(w);

        // Cold open: MUST hydrate 100% from manifest.json in 1 RTT with ZERO Range GETs!
        store.reset_metrics();
        let mut r_opts = S3VfsOptions::new(prefix);
        r_opts.encryption_key = key;
        r_opts.warmup_mode = WarmupMode::Off;
        r_opts.disk_cache_bytes = 0;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        let cnt: i64 = r
            .conn()
            .query_row("SELECT COUNT(*) FROM docs", [], |row| row.get(0))
            .unwrap();
        assert_eq!(cnt, 140);
        assert_eq!(
            r.stats().s3.range_requests,
            0,
            "160 KB LZ4 inline manifest (encrypted={encrypted}) must boot & query with ZERO S3 Range GETs"
        );
    }
}

#[test]
fn cold_scatter_storm_emits_warning_and_prometheus_histogram() {
    let store = Arc::new(MemStore::default());
    let mut w_opts = S3VfsOptions::new("scatter-obs");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch("CREATE TABLE big (id INTEGER PRIMARY KEY, pad TEXT NOT NULL);")
        .unwrap();
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let pad = "R".repeat(3500);
        for i in 1..=200i64 {
            tx.execute(
                "INSERT INTO big VALUES (?1, ?2)",
                rusqlite::params![i, format!("{pad}-{i}")],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    w.compact_and_gc().unwrap();
    drop(w);

    let mut r_opts = S3VfsOptions::new("scatter-obs");
    r_opts.cache_pages = 8; // Tiny L1 + random jumps + readahead=1 triggers scatter storm
    r_opts.disk_cache_bytes = 0;
    r_opts.warmup_mode = WarmupMode::Off;
    r_opts.readahead_pages = 1;
    let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    // Non-contiguous point lookups, 60 in a row. It takes 50 misses within one second, and a busy machine needs more than one try.
    let started = Instant::now();
    while r.stats().cold_scatter_warnings == 0 && started.elapsed() < Duration::from_secs(30) {
        for step in 0..60i64 {
            let id = ((step * 37) % 199) + 1;
            let _: i64 = r
                .conn()
                .query_row("SELECT LENGTH(pad) FROM big WHERE id = ?1", [id], |row| row.get(0))
                .unwrap();
        }
    }
    let st = r.stats();
    assert!(
        st.cold_scatter_warnings >= 1,
        "60 uncoalesced 1-page cold misses in 1s must trigger cold_scatter_warnings"
    );
    assert!(st.range_latency.count >= 50);

    let prom = crate::ops::format_prometheus_metrics(&[st]);
    assert!(prom.contains("litebucket_singleflight_coalesced_total"));
    assert!(prom.contains("litebucket_cold_scatter_warnings_total"));
    assert!(prom.contains("litebucket_s3_range_get_duration_ms_bucket"));
    assert!(prom.contains("litebucket_s3_range_get_duration_ms_count"));
}

#[test]
fn two_phase_priority_warmup_warms_hotlist_before_bulk_without_duplicates() {
    let store = Arc::new(MemStore::default());
    let mut w_opts = S3VfsOptions::new("two-phase");
    w_opts.sync_mode = SyncMode::Batched;
    w_opts.flush_interval_ms = 0;
    w_opts.snapshot_chunk_pages = 32; // Force multi-chunk DB (~6+ chunks)
    let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
    w.conn()
        .execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
        .unwrap();
    {
        let tx = w.conn().unchecked_transaction().unwrap();
        let body = "P".repeat(3500);
        for i in 1..=180i64 {
            tx.execute(
                "INSERT INTO items VALUES (?1, ?2)",
                rusqlite::params![i, format!("{body}-{i}")],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    w.flush().unwrap();
    w.compact_and_gc().unwrap();
    drop(w);

    // Pin hot_page_ranges explicitly to page 1 + the final chunk's pages so we can verify
    // Phase 1 fetches the last chunk BEFORE Phase 2 streams chunk 0/1/2...
    let m_obj = store.get_object("two-phase/manifest.json").unwrap();
    let mut manifest: SnapshotManifest = serde_json::from_slice(&m_obj.body).unwrap();
    assert!(manifest.chunks.len() >= 4, "need multi-chunk DB for two-phase test");
    let last_chunk_key = manifest.chunks.last().unwrap().key.clone();
    let last_pg = manifest.commit_pages;
    manifest.inline_chunk_b64 = None;
    manifest.hot_page_ranges = vec![[1, 1], [last_pg.saturating_sub(3), 4]];
    store
        .put_object(
            "two-phase/manifest.json",
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();

    #[derive(Clone)]
    struct RangeLogStore {
        inner: Arc<MemStore>,
        ranges: Arc<Mutex<Vec<(String, u64, u64)>>>,
    }
    impl BlockingObjectStore for RangeLogStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            self.inner.ensure_bucket()
        }
        fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
            self.inner.get_object(key)
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
            self.ranges
                .lock()
                .push((key.to_owned(), start, end_inclusive));
            self.inner.get_range(key, start, end_inclusive)
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_object(key, body)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_if_none_match(key, body)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.inner.put_if_match(key, body, etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.inner.delete_object(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<litebucket_cas::ListedObject>, S3Error> {
            self.inner.list_prefix(prefix)
        }
        fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
            self.inner.metrics_snapshot()
        }
        fn reset_metrics(&self) {
            self.inner.reset_metrics()
        }
    }

    let log_store = Arc::new(RangeLogStore {
        inner: store.clone(),
        ranges: Arc::new(Mutex::new(Vec::new())),
    });
    let mut r_opts = S3VfsOptions::new("two-phase");
    r_opts.cache_pages = 4096; // Entire DB fits in L1 -> triggers full_l1 + priority_pages!
    r_opts.disk_cache_bytes = 0;
    r_opts.warmup_mode = WarmupMode::Auto;
    let r = S3SqliteDb::open_with_store(log_store.clone(), r_opts).unwrap();

    // Wait for background two-phase warmup to finish filling L1
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if r.stats().cached_pages >= manifest.commit_pages as usize {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    let st = r.stats();
    assert_eq!(st.cached_pages, manifest.commit_pages as usize);
    assert!(
        st.hotlist_pages_warmed >= 4,
        "Phase 1 priority warmup must warm hot_page_ranges first (got {})",
        st.hotlist_pages_warmed
    );

    let ranges = log_store.ranges.lock().clone();
    let last_chunk_first_idx = ranges
        .iter()
        .position(|(k, _, _)| k == &last_chunk_key)
        .expect("last chunk must be fetched");
    let mid_chunk_key = manifest.chunks[2].key.clone();
    let mid_chunk_first_idx = ranges
        .iter()
        .position(|(k, _, _)| k == &mid_chunk_key)
        .expect("mid chunk must be fetched");
    assert!(
        last_chunk_first_idx < mid_chunk_first_idx,
        "Phase 1 priority hotlist chunk ({last_chunk_key} @ {last_chunk_first_idx}) must be fetched BEFORE Phase 2 bulk chunk ({mid_chunk_key} @ {mid_chunk_first_idx})"
    );
}

#[test]
fn ten_gb_cold_open_with_delta_ltx_completes_in_o_of_delta_time() {
    let store = Arc::new(MemStore::default());
    // Build a valid 1-page SQLite DB header for page 1 so SQLite can open cleanly.
    let tmp_path = std::env::temp_dir()
        .join(format!("lb-10gb-test-{}.sqlite3", uuid::Uuid::new_v4()));
    {
        let c = open_local_sqlite(&tmp_path).unwrap();
        c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
            .unwrap();
    }
    let mut page1 = vec![0u8; 4096];
    {
        use std::io::Read;
        let mut f = std::fs::File::open(&tmp_path).unwrap();
        f.read_exact(&mut page1).unwrap();
    }
    let _ = std::fs::remove_file(&tmp_path);

    // Synthesize a 10 GiB (2,621,440 pages = 640 x 16 MiB chunks) manifest.json + ONE
    // tiny 4 KiB uncompacted delta LTX at txid=2 touching page 1!
    let commit_pages: u32 = 2_621_440; // 10 GiB logical
    let chunk_pages: u32 = 4_096;
    let total_chunks = commit_pages / chunk_pages;
    let chunks: Vec<SnapshotChunk> = (0..total_chunks)
        .map(|cidx| SnapshotChunk {
            chunk_idx: cidx,
            key: format!("ten-gb/snapshots/c{cidx:08x}-0000000000000001-aabbccddeeff.ltx"),
            txid: 1,
            page_count: chunk_pages,
            data_offset: 16_456,
            encrypted: false,
            checksum: None,
        })
        .collect();
    let manifest = SnapshotManifest {
        snapshot_txid: 1,
        snapshot_key: chunks[0].key.clone(),
        page_size: 4096,
        commit_pages,
        updated_at_ms: Utc::now().timestamp_millis(),
        chunk_pages,
        chunks,
        inline_chunk_b64: None,
        hot_page_ranges: vec![[1, 1]],
        db_checksum: None,
        boot_pack_key: None,
        parent_prefixes: Vec::new(),
        expires_at_ms: None,
        wrapped_dek: None,
        fork_parent_prefix: None,
        fork_txid: None,
        last_ltx: None,
        life: None,
    };
    store
        .put_object("ten-gb/manifest.json", serde_json::to_vec(&manifest).unwrap())
        .unwrap();
    let delta_ltx = encode_ltx_entries_with_key(
        LTX_FLAG_INCREMENTAL,
        4096,
        commit_pages,
        2,
        2,
        Utc::now().timestamp_millis(),
        &[(1, page1)],
        None,
    )
    .unwrap();
    store
        .put_object("ten-gb/ltx/0000000000000002.ltx", delta_ltx)
        .unwrap();

    let started = Instant::now();
    let mut opts = S3VfsOptions::new("ten-gb");
    opts.warmup_mode = WarmupMode::Off;
    opts.disk_cache_bytes = 0;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_millis(250),
        "10 GiB DB cold open with 1-page delta LTX must be O(delta), not O(commit_pages) (took {elapsed:?})"
    );
    let st = db.stats();
    assert_eq!(st.commit_pages, commit_pages);
    assert_eq!(st.cached_pages, 1, "delta LTX page 1 must be warmed in L1");
    assert!(
        st.page_index_bytes < 512 * 1024,
        "PageIndex RAM at 10 GiB must stay O(chunks) (<512 KiB, got {})",
        st.page_index_bytes
    );
}

#[test]
fn chunked_push_populates_manifest_hot_page_ranges_with_btree_interior_pages() {
    let store = Arc::new(MemStore::default());
    let tmp_path = std::env::temp_dir()
        .join(format!("lb-push-hotlist-{}.sqlite3", uuid::Uuid::new_v4()));
    {
        let c = open_local_sqlite(&tmp_path).unwrap();
        c.execute_batch(
            "PRAGMA page_size = 4096;
             CREATE TABLE catalog (id INTEGER PRIMARY KEY, code TEXT NOT NULL, pad TEXT NOT NULL);
             CREATE INDEX idx_catalog_code ON catalog(code);",
        )
        .unwrap();
        let tx = c.unchecked_transaction().unwrap();
        let pad = "X".repeat(1200);
        for i in 1..=300i64 {
            tx.execute(
                "INSERT INTO catalog VALUES (?1, ?2, ?3)",
                rusqlite::params![i, format!("CODE-{i:06}"), pad],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }

    // Push with 16-page chunks to exercise the chunked push path cleanly.
    let rep = push_sqlite_file_with_store_chunk_pages(
        store.clone(),
        "pushed-cat",
        &tmp_path,
        false,
        None,
        16,
    )
    .unwrap();
    let _ = std::fs::remove_file(&tmp_path);
    assert!(rep.commit_pages > 32);

    let m_obj = store.get_object("pushed-cat/manifest.json").unwrap();
    let manifest: SnapshotManifest = serde_json::from_slice(&m_obj.body).unwrap();
    assert!(
        !manifest.hot_page_ranges.is_empty(),
        "chunked push must populate manifest.hot_page_ranges immediately"
    );
    let expanded = expand_hot_page_ranges(
        &manifest.hot_page_ranges,
        manifest.commit_pages,
        DEFAULT_HOTLIST_MAX_PAGES,
    );
    assert!(expanded.contains(&1), "push hot_page_ranges must include page 1");
    assert!(
        expanded.len() >= 2,
        "push hot_page_ranges must include discovered B-tree interior pages (got {expanded:?})"
    );
}

/// Deterministic repro for Bug 1A:
/// Process B enters `SHARED` at txid=N with hot SQLite `PCache`, Process A commits txid=N+1
/// allocating freelist pages, and a background catch-up deposits txid=N+1 into Process B's
/// `pending_refresh` right during `try_claim_or_request_yield`.
/// Process B MUST NEVER commit stale txid=N `PCache` mutations on top of txid=N+1!
#[test]
fn repro_pending_refresh_during_lease_claim_never_corrupts_db() {
    let base_store = Arc::new(MemStore::default());
    let prefix = "repro-bug1a";

    // 1. Seed schema + create & delete rows so the DB has freelist pages ready to allocate!
    let mut init_opts = S3VfsOptions::new(prefix);
    init_opts.sync_mode = SyncMode::Strict;
    init_opts.write_lease = true;
    init_opts.write_lease_ttl_ms = 2_000;
    init_opts.refresh_interval_ms = 0;
    let db_a = S3SqliteDb::open_with_store(base_store.clone(), init_opts.clone()).unwrap();
    db_a.conn()
        .execute_batch(
            "CREATE TABLE cache_locks (key TEXT PRIMARY KEY, owner TEXT NOT NULL, expiration INTEGER NOT NULL);
             CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, queue TEXT NOT NULL, payload TEXT NOT NULL);
             CREATE TABLE pipeline_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
        )
        .unwrap();
    {
        let tx = db_a.conn().unchecked_transaction().unwrap();
        let big = "Z".repeat(3000);
        for i in 1..=30i64 {
            tx.execute(
                "INSERT INTO pipeline_runs (body) VALUES (?1)",
                [format!("{big}-{i}")],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    // Free half the pages into SQLite's freelist so concurrent writers compete for the exact same page numbers!
    db_a.conn()
        .execute("DELETE FROM pipeline_runs WHERE id % 2 = 0", [])
        .unwrap();
    db_a.conn()
        .execute(
            "INSERT INTO cache_locks VALUES ('tick-0', 'a', 100)",
            [],
        )
        .unwrap();

    // 2. Open Process B with a store wrapper that triggers a remote write from Process A +
    //    deposits the new frame into Process B's `pending_refresh` right when Process B
    //    claims `write_lock.json`!
    let hook_inner: Arc<Mutex<Option<Arc<Mutex<DbInner>>>>> = Arc::new(Mutex::new(None));
    let hook_fired = Arc::new(AtomicBool::new(false));
    let hook_arm = Arc::new(AtomicBool::new(false));

    #[derive(Clone)]
    struct RaceHookStore {
        inner: Arc<MemStore>,
        prefix: String,
        b_inner: Arc<Mutex<Option<Arc<Mutex<DbInner>>>>>,
        arm: Arc<AtomicBool>,
        fired: Arc<AtomicBool>,
    }
    impl BlockingObjectStore for RaceHookStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            self.inner.ensure_bucket()
        }
        fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
            let res = self.inner.get_object(key);
            if key.ends_with("/write_lock.json")
                && self.arm.load(Ordering::SeqCst)
                && !self.fired.swap(true, Ordering::SeqCst)
            {
                // Simulate `spawn_background_catch_up` landing Process A's new LTX frame into
                // Process B's `pending_refresh` while Process B is inside `try_claim_or_request_yield`!
                if let Some(b_arc) = self.b_inner.lock().clone() {
                    let cur_tx = b_arc.lock().current_txid;
                    let ltx_prefix = format!("{}/ltx/", self.prefix);
                    let mut objs = self.inner.list_prefix(&ltx_prefix).unwrap();
                    objs.sort_by(|a, b| a.key.cmp(&b.key));
                    let mut frames = Vec::new();
                    for o in objs {
                        if let Some(txid) = parse_txid_from_key(&o.key)
                            && txid > cur_tx
                        {
                            let (hdr, pgnos) =
                                fetch_ltx_header_and_index_store(self.inner.as_ref(), &o.key)
                                    .unwrap();
                            frames.push(FetchedRemoteFrame::Standard {
                                key: o.key,
                                hdr,
                                pgnos,
                                etag: ETag::default(),
                                body: None,
                            });
                        }
                    }
                    if !frames.is_empty() {
                        b_arc
                            .lock()
                            .stash_pending_refresh(PendingRemoteRefresh::Frames(frames));
                    }
                }
            }
            res
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
            self.inner.get_range(key, start, end_inclusive)
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_object(key, body)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_if_none_match(key, body)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.inner.put_if_match(key, body, etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.inner.delete_object(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<litebucket_cas::ListedObject>, S3Error> {
            self.inner.list_prefix(prefix)
        }
        fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
            self.inner.metrics_snapshot()
        }
        fn reset_metrics(&self) {
            self.inner.reset_metrics()
        }
    }

    let hook_store = Arc::new(RaceHookStore {
        inner: base_store.clone(),
        prefix: prefix.to_owned(),
        b_inner: hook_inner.clone(),
        arm: hook_arm.clone(),
        fired: hook_fired.clone(),
    });

    let mut b_opts = S3VfsOptions::new(prefix);
    b_opts.sync_mode = SyncMode::Strict;
    b_opts.write_lease = true;
    b_opts.write_lease_ttl_ms = 2_000;
    b_opts.refresh_interval_ms = 60_000; // Keep Process B's PCache pinned on txid=N until write!
    let db_b = S3SqliteDb::open_with_store(hook_store.clone(), b_opts).unwrap();
    *hook_inner.lock() = Some(Arc::clone(&db_b.state.inner));

    // Warm Process B's SQLite PCache on all tables + page 1 + freelist at txid=N.
    let _: i64 = db_b
        .conn()
        .query_row("SELECT COUNT(*) FROM cache_locks", [], |r| r.get(0))
        .unwrap();
    let _: i64 = db_b
        .conn()
        .query_row("SELECT COUNT(*) FROM pipeline_runs", [], |r| r.get(0))
        .unwrap();
    let _: i64 = db_b
        .conn()
        .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
        .unwrap();

    // 3. Process A now allocates freelist pages into `jobs` and releases its lease!
    {
        let tx = db_a.conn().unchecked_transaction().unwrap();
        let payload = "A".repeat(3000);
        for i in 1..=8i64 {
            tx.execute(
                "INSERT INTO jobs (queue, payload) VALUES ('default', ?1)",
                [format!("{payload}-{i}")],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    release_write_lease_unlocked(&db_a.state.inner);

    // 4. Arm the race hook and have Process B allocate freelist pages into `pipeline_runs`!
    //    BEFORE the fix: `pending_refresh` applies Process A's commit during lease claim,
    //    `catch_up_inner()` returns 0, `RESERVED` succeeds with stale PCache, and Process B
    //    re-allocates the EXACT same freelist pages as Process A -> CORRUPTS THE DB!
    hook_arm.store(true, Ordering::SeqCst);
    {
        let payload = "B".repeat(3000);
        for i in 1..=4i64 {
            db_b.conn()
                .execute(
                    "INSERT INTO pipeline_runs (body) VALUES (?1)",
                    [format!("{payload}-{i}")],
                )
                .unwrap();
        }
    }
    assert!(hook_fired.load(Ordering::SeqCst), "race hook must have fired");

    // 5. Cold verify from S3: `PRAGMA integrity_check` MUST be `"ok"` AND both A's jobs
    //    AND B's pipeline_runs MUST be intact!
    let mut v_opts = S3VfsOptions::new(prefix);
    v_opts.warmup_mode = WarmupMode::Off;
    let verifier = S3SqliteDb::open_with_store(base_store.clone(), v_opts).unwrap();
    let checks: Vec<String> = verifier
        .conn()
        .prepare("PRAGMA integrity_check")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        checks,
        vec!["ok".to_string()],
        "DB corrupted after pending_refresh lease-claim race: {checks:?}"
    );
    let jobs_cnt: i64 = verifier
        .conn()
        .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(jobs_cnt, 8, "Process A's committed jobs must not be lost");
}

/// Defense-in-depth Barrier #2 test:
/// Even if a stale `PCache` somehow reached `sync_commit_unlocked` with a Page 1 whose
/// SQLite File Change Counter (bytes 24..28) failed to advance past `last_committed_change_counter`,
/// `sync_commit_unlocked` MUST hard-fence and upload ZERO bytes to S3!
#[test]
fn sync_commit_change_counter_barrier_blocks_stale_pcache_commit() {
    let store = Arc::new(MemStore::default());
    let mut opts = S3VfsOptions::new("cc-barrier");
    opts.sync_mode = SyncMode::Strict;
    opts.write_lease = false;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'ok');")
        .unwrap();

    let tx_before = db.stats().current_txid;
    let p1 = db.state.inner.lock().cache.get_vec(1).expect("page 1 cached");
    let cur_cc = page1_change_counter(&p1).expect("valid page 1 header");

    // Simulate a stale SQLite PCache writing Page 1 with the SAME (non-advancing) change_counter!
    {
        let mut g = db.state.inner.lock();
        g.writer_base_commits = Some(g.commits);
        g.writer_base_reset_gen = Some(g.pager_reset_gen);
        g.last_committed_change_counter = Some(cur_cc);
        g.dirty_pages.insert(1, p1.clone()).unwrap();
    }
    store.reset_metrics();
    let res = sync_commit_unlocked(&db.state.inner, false);
    assert!(
        matches!(res, Err(VfsError::Fenced)),
        "stale Page 1 change_counter must be hard-fenced before S3 PUT, got {res:?}"
    );
    assert_eq!(
        store.metrics_snapshot().put_requests,
        0,
        "stale commit must upload ZERO objects to S3"
    );
    assert_eq!(db.stats().current_txid, tx_before);
}

/// Full multi-process concurrent stress test reproducing `rebulk-data`'s exact 3-process
/// topology (`serve`, `queue:work`, `schedule:work`) sharing one bucket with `SyncMode::Strict`,
/// `write_lease = true`, aggressive compaction (`compact_every = 8`), background refreshes,
/// and heavy freelist/B-tree churn across `cache_locks`, `jobs`, `pipeline_runs`, and `sessions`.
#[test]
fn multi_process_rebulk_data_stress_three_concurrent_writers_with_compaction() {
    let store = Arc::new(MemStore::default());
    let prefix = "rebulk-control-stress";

    // Bootstrap schema + freelist pages
    {
        let mut init = S3VfsOptions::new(prefix);
        init.sync_mode = SyncMode::Strict;
        init.write_lease = true;
        init.write_lease_ttl_ms = 1_200;
        init.compact_every_txids = 8;
        init.refresh_interval_ms = 5;
        let db = S3SqliteDb::open_with_store(store.clone(), init).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE cache_locks (key TEXT PRIMARY KEY, owner TEXT NOT NULL, expiration INTEGER NOT NULL);
                 CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, queue TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, payload TEXT NOT NULL);
                 CREATE TABLE pipeline_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL, body TEXT NOT NULL);
                 CREATE TABLE sessions (id TEXT PRIMARY KEY, payload TEXT NOT NULL, last_activity INTEGER NOT NULL);",
            )
            .unwrap();
        let tx = db.conn().unchecked_transaction().unwrap();
        let pad = "S".repeat(2500);
        for i in 1..=20i64 {
            tx.execute(
                "INSERT INTO pipeline_runs (source, body) VALUES ('seed', ?1)",
                [format!("{pad}-{i}")],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        db.conn()
            .execute("DELETE FROM pipeline_runs WHERE id % 2 = 0", [])
            .unwrap();
        release_write_lease_unlocked(&db.state.inner);
    }

    let make_proc = |store: Arc<MemStore>| {
        let mut o = S3VfsOptions::new(prefix);
        o.sync_mode = SyncMode::Strict;
        o.write_lease = true;
        o.write_lease_ttl_ms = 1_200;
        o.compact_every_txids = 8;
        o.refresh_interval_ms = 5;
        o.disk_cache_bytes = 0;
        S3SqliteDb::open_with_store(store, o).unwrap()
    };

    let proc_serve = make_proc(store.clone());
    let proc_queue = make_proc(store.clone());
    let proc_sched = make_proc(store.clone());

    let committed_runs = Arc::new(AtomicUsize::new(0));
    let committed_jobs = Arc::new(AtomicUsize::new(0));
    let committed_sessions = Arc::new(AtomicUsize::new(0));

    // Helper: retry SQLITE_BUSY (the normal application contract under multi-process Strict mode)
    fn exec_retry(conn: &Connection, mut f: impl FnMut(&Connection) -> rusqlite::Result<()>) -> bool {
        for _ in 0..40 {
            match f(conn) {
                Ok(()) => return true,
                Err(rusqlite::Error::SqliteFailure(err, _))
                    if err.code == rusqlite::ErrorCode::DatabaseBusy
                        || err.code == rusqlite::ErrorCode::DatabaseLocked =>
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("unexpected SQLite error during concurrent stress: {e}"),
            }
        }
        false
    }

    std::thread::scope(|s| {
        // Process 1: `schedule:work` — cache_locks + enqueue jobs
        let jobs_ok = Arc::clone(&committed_jobs);
        s.spawn(move || {
            let payload = "J".repeat(2400);
            for i in 0..20usize {
                let key = format!("sched-lock-{}", i % 5);
                exec_retry(proc_sched.conn(), |c| {
                    c.execute(
                        "INSERT OR REPLACE INTO cache_locks (key, owner, expiration) VALUES (?1, 'sched', ?2)",
                        rusqlite::params![&key, (i as i64) + 1000],
                    )?;
                    Ok(())
                });
                if exec_retry(proc_sched.conn(), |c| {
                    c.execute(
                        "INSERT INTO jobs (queue, payload) VALUES ('default', ?1)",
                        [format!("{payload}-{i}")],
                    )?;
                    Ok(())
                }) {
                    jobs_ok.fetch_add(1, Ordering::Relaxed);
                }
                if i % 3 == 0 {
                    exec_retry(proc_sched.conn(), |c| {
                        c.execute("DELETE FROM cache_locks WHERE key = ?1", [&key])?;
                        Ok(())
                    });
                }
                let _ = proc_sched.poll_write_lease_once();
            }
            release_write_lease_unlocked(&proc_sched.state.inner);
        });

        // Process 2: `queue:work` — poll/update/delete jobs + insert pipeline_runs (freelist churn!)
        let runs_ok = Arc::clone(&committed_runs);
        s.spawn(move || {
            let body = "R".repeat(2600);
            for i in 0..20usize {
                let _: i64 = proc_queue
                    .conn()
                    .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
                    .unwrap_or(0);
                if exec_retry(proc_queue.conn(), |c| {
                    c.execute(
                        "INSERT INTO pipeline_runs (source, body) VALUES ('worker', ?1)",
                        [format!("{body}-{i}")],
                    )?;
                    Ok(())
                }) {
                    runs_ok.fetch_add(1, Ordering::Relaxed);
                }
                if i % 2 == 0 {
                    exec_retry(proc_queue.conn(), |c| {
                        c.execute(
                            "DELETE FROM jobs WHERE id = (SELECT MIN(id) FROM jobs)",
                            [],
                        )?;
                        Ok(())
                    });
                }
                let _ = proc_queue.poll_write_lease_once();
            }
            release_write_lease_unlocked(&proc_queue.state.inner);
        });

        // Process 3: `serve` — sessions writes + read queries
        let sess_ok = Arc::clone(&committed_sessions);
        s.spawn(move || {
            let payload = "W".repeat(1800);
            for i in 0..20usize {
                let _: i64 = proc_serve
                    .conn()
                    .query_row("SELECT COUNT(*) FROM pipeline_runs", [], |r| r.get(0))
                    .unwrap_or(0);
                if exec_retry(proc_serve.conn(), |c| {
                    c.execute(
                        "INSERT OR REPLACE INTO sessions (id, payload, last_activity) VALUES (?1, ?2, ?3)",
                        rusqlite::params![format!("sess-{}", i % 10), format!("{payload}-{i}"), i as i64],
                    )?;
                    Ok(())
                }) {
                    sess_ok.fetch_add(1, Ordering::Relaxed);
                }
                let _ = proc_serve.poll_write_lease_once();
            }
            release_write_lease_unlocked(&proc_serve.state.inner);
        });
    });

    assert!(
        committed_jobs.load(Ordering::Relaxed) >= 5
            && committed_runs.load(Ordering::Relaxed) >= 5
            && committed_sessions.load(Ordering::Relaxed) >= 5,
        "all 3 concurrent processes must make write progress (jobs={}, runs={}, sess={})",
        committed_jobs.load(Ordering::Relaxed),
        committed_runs.load(Ordering::Relaxed),
        committed_sessions.load(Ordering::Relaxed)
    );

    // Cold-open a brand new verifier straight from S3 and run full PRAGMA integrity_check!
    let mut v_opts = S3VfsOptions::new(prefix);
    v_opts.warmup_mode = WarmupMode::Off;
    let verifier = S3SqliteDb::open_with_store(store.clone(), v_opts).unwrap();
    let checks: Vec<String> = verifier
        .conn()
        .prepare("PRAGMA integrity_check")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        checks,
        vec!["ok".to_string()],
        "DB corrupted after 3-process concurrent stress + compaction: {checks:?}"
    );
}

/// Repro stress test for concurrent `DROP TABLE; VACUUM; CREATE TABLE` (shrinking
/// `commit_pages` via `xSync` + `xTruncate`) overlapping with a multi-connection `serve`
/// process executing `INSERT OR REPLACE / UPDATE` on `sessions` with a secondary index
/// (`sessions_last_activity_index`).
/// `(user_id, ip_address, user_agent, payload, last_activity)` of a row in `sessions`.
type SessionRow = (i64, String, String, String, i64);

/// The row that write number `i` to session `id` leaves behind. Number 0 is the seed.
fn session_row(id: &str, i: i64) -> SessionRow {
    match id.strip_prefix("seed-") {
        Some(n) => {
            let n = n.parse().unwrap();
            let (payload, last_activity) = if i == 0 {
                ("p".repeat(400), 1000 + n)
            } else {
                (format!("upd-{i}"), 5000 + i)
            };
            (n, "127.0.0.1".into(), "ua".into(), payload, last_activity)
        }
        None => (i % 7, "10.0.0.1".into(), "chrome".into(), format!("sess-payload-{i}"), 2000 + i),
    }
}

fn read_session(conn: &Connection, id: &str) -> rusqlite::Result<Option<SessionRow>> {
    use rusqlite::OptionalExtension;
    conn.query_row(
        "SELECT user_id, ip_address, user_agent, payload, last_activity FROM sessions WHERE id = ?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )
    .optional()
}

/// What one connection was told about its writes. Each session id has one writer.
#[derive(Default)]
struct WriterLog {
    /// Per session id: the last acknowledged write, and the later ones that returned an error.
    ///
    /// A write that returned an error may still have landed: the upload can succeed and the
    /// answer get lost. So until the next acknowledged write to that id, both values are right.
    /// Never right: a value older than the last acknowledged one, no row after an
    /// acknowledgement, and a value nobody wrote.
    sessions: BTreeMap<String, (Option<i64>, Vec<i64>)>,
    wrong: Vec<String>,
    /// How often SQLite refused a write, by error.
    refused: BTreeMap<String, usize>,
    slowest: Duration,
}

impl WriterLog {
    fn retry(&mut self, conn: &Connection, mut f: impl FnMut(&Connection) -> rusqlite::Result<()>) -> bool {
        let started = Instant::now();
        let mut done = false;
        for _ in 0..80 {
            match f(conn) {
                Ok(()) => {
                    done = true;
                    break;
                }
                Err(rusqlite::Error::SqliteFailure(err, _))
                    if err.code == rusqlite::ErrorCode::DatabaseBusy
                        || err.code == rusqlite::ErrorCode::DatabaseLocked
                        || err.code == rusqlite::ErrorCode::SchemaChanged =>
                {
                    *self.refused.entry(format!("{:?} ({})", err.code, err.extended_code)).or_default() += 1;
                    std::thread::sleep(Duration::from_millis(4));
                }
                Err(e) => panic!("unexpected SQLite error: {e} (last_vfs_error={:?})", last_vfs_error()),
            }
        }
        self.slowest = self.slowest.max(started.elapsed());
        done
    }

    /// Look at `id` before write number `i` replaces it, so that a lost write can't hide behind
    /// a later one, then write and remember the answer.
    fn write_session(
        &mut self,
        conn: &Connection,
        id: &str,
        i: i64,
        write: impl FnMut(&Connection) -> rusqlite::Result<()>,
    ) -> bool {
        let mut found = None;
        if self.sessions.contains_key(id)
            && WriterLog::default().retry(conn, |c| {
                found = read_session(c, id)?;
                Ok(())
            })
        {
            self.check(id, found.as_ref(), "the server, before its next write");
        }
        let acknowledged = self.retry(conn, write);
        let (last, unsure) = self.sessions.entry(id.to_string()).or_default();
        if acknowledged {
            *last = Some(i);
            unsure.clear();
        } else {
            unsure.push(i);
        }
        acknowledged
    }

    fn check(&mut self, id: &str, found: Option<&SessionRow>, seen_by: &str) {
        let (last, unsure) = &self.sessions[id];
        let right = match found {
            Some(row) => last.iter().chain(unsure).any(|&i| session_row(id, i) == *row),
            None => last.is_none(),
        };
        if !right {
            self.wrong.push(format!(
                "{id}: last acknowledged write {last:?}, later ones that failed {unsure:?}, {seen_by} found {found:?}"
            ));
        }
    }
}

#[test]
fn concurrent_vacuum_and_sessions_index_writes_never_corrupt() {
    let store = Arc::new(MemStore::default());
    let prefix = "vacuum-sessions-stress";

    // Seed schema matching rebulk-data's control/main (`sessions` + `sessions_last_activity_index`
    // + a large drop/recreate table so VACUUM shrinks `commit_pages` substantially).
    {
        let mut init = S3VfsOptions::new(prefix);
        init.sync_mode = SyncMode::Strict;
        init.write_lease = true;
        init.write_lease_ttl_ms = 1_200;
        init.compact_every_txids = 8;
        init.refresh_interval_ms = 5;
        let db = S3SqliteDb::open_with_store(store.clone(), init).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE sessions (
                     id TEXT PRIMARY KEY,
                     user_id INTEGER,
                     ip_address TEXT,
                     user_agent TEXT,
                     payload TEXT NOT NULL,
                     last_activity INTEGER NOT NULL
                 );
                 CREATE INDEX sessions_user_id_index ON sessions(user_id);
                 CREATE INDEX sessions_last_activity_index ON sessions(last_activity);
                 CREATE TABLE bloat (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
            )
            .unwrap();
        let tx = db.conn().unchecked_transaction().unwrap();
        let pad = "B".repeat(3200);
        for i in 1..=100i64 {
            tx.execute("INSERT INTO bloat (body) VALUES (?1)", [format!("{pad}-{i}")])
                .unwrap();
        }
        for i in 1..=15i64 {
            tx.execute(
                "INSERT INTO sessions (id, user_id, ip_address, user_agent, payload, last_activity)
                 VALUES (?1, ?2, '127.0.0.1', 'ua', ?3, ?4)",
                rusqlite::params![format!("seed-{i}"), i, "p".repeat(400), 1000 + i],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        release_write_lease_unlocked(&db.state.inner);
    }

    // Open Process B (`serve`) with TWO pooled connections sharing one `DbInner` (like sqlx!)
    let mut serve_opts = S3VfsOptions::new(prefix);
    serve_opts.sync_mode = SyncMode::Strict;
    serve_opts.write_lease = true;
    serve_opts.write_lease_ttl_ms = 1_200;
    serve_opts.compact_every_txids = 8;
    serve_opts.refresh_interval_ms = 5;
    serve_opts.disk_cache_bytes = 0;
    let serve_db = S3SqliteDb::open_with_store(store.clone(), serve_opts).unwrap();
    let serve_reg = format!("s3ltx-vac-serve-{}", uuid::Uuid::new_v4());
    registry()
        .write()
        .insert(serve_reg.clone(), serve_db.state.clone());
    let serve_conn2 = Connection::open_with_flags_and_vfs(
        &serve_reg,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        VFS_NAME,
    )
    .unwrap();
    serve_conn2
        .execute_batch("PRAGMA busy_timeout = 15000; PRAGMA synchronous = FULL;")
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let stop_b1 = Arc::clone(&stop);
    let stop_b2 = Arc::clone(&stop);
    let logins_ok = Arc::new(AtomicUsize::new(0));
    let logins_1 = Arc::clone(&logins_ok);
    let logins_2 = Arc::clone(&logins_ok);

    /// Lets the server's threads end when the loop below panics; the scope waits for them.
    struct StopOnDrop(Arc<AtomicBool>);
    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let serve_node = serve_db.state.inner.lock().node_id.clone();
    let started = Instant::now();
    let mut vacuum = WriterLog::default();
    let mut rounds = 0usize;
    let mut writes_after_six = 0usize;
    let mut refill_refused = 0usize;

    let (login, update, (lease_ms, longest_pause)) = std::thread::scope(|s| {
        let stopping = StopOnDrop(Arc::clone(&stop));
        // Whom the lease record in the bucket names, looked up every 5 ms. "Asked back" means that
        // the other side wants it already. The longest time between two looks shows how long the
        // machine kept a thread that only sleeps from running.
        let (lease_store, stop_lease) = (Arc::clone(&store), Arc::clone(&stop));
        let lease = s.spawn(move || {
            let mut held = BTreeMap::<&str, u128>::new();
            let mut longest = Duration::ZERO;
            let mut last = Instant::now();
            while !stop_lease.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(5));
                let rec = lease_store
                    .objects
                    .read()
                    .get("vacuum-sessions-stress/write_lock.json")
                    .and_then(|(body, _)| serde_json::from_slice::<WriteLockRecord>(body).ok());
                let holder = match rec {
                    Some(r) if r.owner.is_empty() => "nobody",
                    Some(r) if r.expires_at_ms <= Utc::now().timestamp_millis() => "nobody (expired)",
                    Some(r) if r.owner == serve_node && r.yield_to.is_some() => "server, asked back",
                    Some(r) if r.owner == serve_node => "server",
                    Some(r) if r.yield_to.is_some() => "vacuum, asked back",
                    Some(_) => "vacuum",
                    None => "nobody",
                };
                let gap = last.elapsed();
                last = Instant::now();
                longest = longest.max(gap);
                *held.entry(holder).or_default() += gap.as_micros();
            }
            held.values_mut().for_each(|us| *us /= 1000);
            (held, longest)
        });

        // Serve connection 1: POST /login (INSERT OR REPLACE + UPDATE sessions)
        let serve_state = serve_db.state.clone();
        let login = s.spawn(move || {
            let mut log = WriterLog::default();
            let mut i = 0i64;
            while !stop_b1.load(Ordering::Relaxed) {
                i += 1;
                let sid = format!("login-{}", i % 25);
                let ok = log.write_session(serve_db.conn(), &sid, i, |c| {
                    c.execute(
                        "INSERT OR REPLACE INTO sessions (id, user_id, ip_address, user_agent, payload, last_activity)
                         VALUES (?1, ?2, '10.0.0.1', 'chrome', ?3, ?4)",
                        rusqlite::params![&sid, i % 7, format!("sess-payload-{i}"), 2000 + i],
                    )?;
                    Ok(())
                });
                if ok {
                    logins_1.fetch_add(1, Ordering::Relaxed);
                }
                let _ = poll_write_lease_unlocked(&serve_state.inner);
            }
            release_write_lease_unlocked(&serve_state.inner);
            log
        });

        // Serve connection 2 (same process pool!): concurrent reads + session updates
        let update = s.spawn(move || {
            let mut log = WriterLog {
                sessions: (1..=15).map(|n| (format!("seed-{n}"), (Some(0), Vec::new()))).collect(),
                ..Default::default()
            };
            let mut i = 0i64;
            while !stop_b2.load(Ordering::Relaxed) {
                i += 1;
                let _ = serve_conn2.query_row(
                    "SELECT COUNT(*) FROM sessions WHERE last_activity > 0",
                    [],
                    |r| r.get::<_, i64>(0),
                );
                let sid = format!("seed-{}", (i % 15) + 1);
                let ok = log.write_session(&serve_conn2, &sid, i, |c| {
                    c.execute(
                        "UPDATE sessions SET last_activity = ?1, payload = ?2 WHERE id = ?3",
                        rusqlite::params![5000 + i, format!("upd-{i}"), &sid],
                    )?;
                    Ok(())
                });
                if ok {
                    logins_2.fetch_add(1, Ordering::Relaxed);
                }
            }
            log
        });

        // Process A (ephemeral command containers): repeatedly DROP TABLE bloat; VACUUM; CREATE TABLE bloat + re-seed!
        // Six rounds, then more until the server has got 5 writes through: how fast the machine is
        // must not decide the result. After two more minutes the server counts as locked out.
        let mut give_up_at = None;
        for round in 0usize.. {
            if round >= 6 {
                let writes = logins_ok.load(Ordering::Relaxed);
                if round == 6 {
                    writes_after_six = writes;
                }
                if writes >= 5 || Instant::now() > *give_up_at.get_or_insert_with(|| Instant::now() + Duration::from_secs(120)) {
                    break;
                }
            }
            rounds = round + 1;
            let mut cmd_opts = S3VfsOptions::new(prefix);
            cmd_opts.sync_mode = SyncMode::Strict;
            cmd_opts.write_lease = true;
            cmd_opts.write_lease_ttl_ms = 1_200;
            cmd_opts.compact_every_txids = 8;
            cmd_opts.refresh_interval_ms = 5;
            cmd_opts.disk_cache_bytes = 0;
            let cmd_db = S3SqliteDb::open_with_store(store.clone(), cmd_opts).unwrap();

            assert!(
                vacuum.retry(cmd_db.conn(), |c| {
                    c.execute_batch("DROP TABLE IF EXISTS bloat;")
                }),
                "round {round}: DROP TABLE must succeed"
            );
            assert!(
                vacuum.retry(cmd_db.conn(), |c| c.execute_batch("VACUUM;")),
                "round {round}: VACUUM must succeed"
            );
            assert!(
                vacuum.retry(cmd_db.conn(), |c| {
                    c.execute_batch(
                        "CREATE TABLE bloat (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
                    )
                }),
                "round {round}: CREATE TABLE must succeed"
            );
            let refused_before: usize = vacuum.refused.values().sum();
            assert!(
                vacuum.retry(cmd_db.conn(), |c| {
                    let tx = c.unchecked_transaction()?;
                    let pad = "B".repeat(3200);
                    for j in 1..=40i64 {
                        tx.execute(
                            "INSERT INTO bloat (body) VALUES (?1)",
                            [format!("{pad}-{round}-{j}")],
                        )?;
                    }
                    tx.commit()
                }),
                "round {round}: re-seed bloat must succeed"
            );
            refill_refused = vacuum.refused.values().sum::<usize>() - refused_before;
            let _ = poll_write_lease_unlocked(&cmd_db.state.inner);
            drop(cmd_db); // Releases lease cleanly like ephemeral container exit!
        }
        drop(stopping);
        (login.join().unwrap(), update.join().unwrap(), lease.join().unwrap())
    });

    registry().write().remove(&serve_reg);
    let writes = logins_ok.load(Ordering::Relaxed);
    let story = format!(
        "{writes} server writes ({writes_after_six} after six rounds) in {rounds} rounds and {:.1} s; \
         the lease record named, ms: {lease_ms:?}; longest pause of a sleeping thread: {longest_pause:?}; \
         logins refused {:?}, slowest {:?}; updates refused {:?}, slowest {:?}; \
         vacuum refused {:?}, slowest {:?}",
        started.elapsed().as_secs_f64(),
        login.refused,
        login.slowest,
        update.refused,
        update.slowest,
        vacuum.refused,
        vacuum.slowest,
    );
    eprintln!("{story}");

    // The data first, also when the server was locked out. Open the bucket cold.
    let mut v_opts = S3VfsOptions::new(prefix);
    v_opts.warmup_mode = WarmupMode::Off;
    v_opts.disk_cache_bytes = 0;
    let verifier = S3SqliteDb::open_with_store(store.clone(), v_opts).unwrap();
    let checks: Vec<String> = verifier
        .conn()
        .prepare("PRAGMA integrity_check")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        checks,
        vec!["ok".to_string()],
        "DB corrupted during concurrent VACUUM + sessions index writes: {checks:?}\n{story}"
    );

    // Every acknowledged value is there, seen from the bucket and by the server along the way.
    let mut wrong = Vec::new();
    let mut known = HashSet::new();
    for mut log in [login, update] {
        for id in log.sessions.keys().cloned().collect::<Vec<_>>() {
            let found = read_session(verifier.conn(), &id).unwrap();
            log.check(&id, found.as_ref(), "a cold reader");
            known.insert(id);
        }
        wrong.append(&mut log.wrong);
    }
    assert!(wrong.is_empty(), "acknowledged writes are gone or wrong:\n{}\n{story}", wrong.join("\n"));

    // The counts: no row nobody wrote, and both indexes list every row.
    let ids: Vec<String> = verifier
        .conn()
        .prepare("SELECT id FROM sessions NOT INDEXED")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    let strangers: Vec<_> = ids.iter().filter(|id| !known.contains(*id)).collect();
    assert!(strangers.is_empty(), "rows nobody wrote: {strangers:?}\n{story}");
    for index in ["sessions_user_id_index", "sessions_last_activity_index"] {
        let n: i64 = verifier
            .conn()
            .query_row(&format!("SELECT COUNT(*) FROM sessions INDEXED BY {index}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, ids.len() as i64, "{index} and the table disagree\n{story}");
    }
    // The other process's last refill: 40 rows, each once. A refused try may have landed too.
    let mut copies = BTreeMap::<String, usize>::new();
    let mut refill = verifier.conn().prepare("SELECT body FROM bloat").unwrap();
    for body in refill.query_map([], |r| r.get::<_, String>(0)).unwrap() {
        *copies.entry(body.unwrap()).or_default() += 1;
    }
    let pad = "B".repeat(3200);
    let last_refill: Vec<String> = (1..=40).map(|j| format!("{pad}-{}-{j}", rounds - 1)).collect();
    assert!(
        copies.len() == 40 && last_refill.iter().all(|b| copies.contains_key(b)),
        "the last refill of bloat is incomplete: {} different rows\n{story}",
        copies.len()
    );
    assert!(
        copies.values().all(|&n| n <= 1 + refill_refused),
        "rows of the last refill are there more than once, {refill_refused} tries were refused\n{story}"
    );

    assert!(
        writes >= 5,
        "serve process must have completed session writes during VACUUM rounds: {story}"
    );
}

/// Repro stress test matching exact `rebulk-data` production settings (`SyncMode::Batched`,
/// `write_lease = true`, `disk_cache_bytes = 4MB`, `compact_every = 8`, `async_compact = true`,
/// `refresh_interval_ms = 20`, `flush_interval_ms = 15`, `put_delay_ms = 3`) while an ephemeral
/// command runs `DROP TABLE; VACUUM; BEGIN; CREATE TABLE; COMMIT; flush` against a live
/// multi-connection `serve` process continuously writing `sessions`
/// (`sessions_last_activity_index`)!
#[test]
fn batched_concurrent_vacuum_and_sessions_index_writes_never_corrupt() {
    let store = Arc::new(MemStore::default());
    store.put_delay_ms.store(3, Ordering::Relaxed);
    let prefix = "batched-vacuum-sessions";
    let l2_dir_serve =
        std::env::temp_dir().join(format!("s3ltx-bvac-serve-{}", uuid::Uuid::new_v4()));
    let l2_dir_cmd =
        std::env::temp_dir().join(format!("s3ltx-bvac-cmd-{}", uuid::Uuid::new_v4()));

    // Seed schema matching rebulk-data `control/main`
    {
        let mut init = S3VfsOptions::new(prefix);
        init.sync_mode = SyncMode::Batched;
        init.write_lease = true;
        init.write_lease_ttl_ms = 1_200;
        init.compact_every_txids = 8;
        init.async_compact = true;
        init.auto_refresh_on_lock = true;
        init.refresh_interval_ms = 20;
        init.flush_interval_ms = 15;
        init.flush_max_pages = 64;
        let db = S3SqliteDb::open_with_store(store.clone(), init).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE sessions (
                     id VARCHAR(255) PRIMARY KEY,
                     user_id INTEGER,
                     ip_address VARCHAR(45),
                     user_agent TEXT,
                     payload TEXT NOT NULL,
                     last_activity DATETIME NOT NULL
                 );
                 CREATE INDEX sessions_user_id_index ON sessions(user_id);
                 CREATE INDEX sessions_last_activity_index ON sessions(last_activity);
                 CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, queue TEXT, payload TEXT);
                 CREATE TABLE pipeline_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
            )
            .unwrap();
        let tx = db.conn().unchecked_transaction().unwrap();
        let pad = "B".repeat(3200);
        for i in 1..=120i64 {
            tx.execute(
                "INSERT INTO pipeline_runs (body) VALUES (?1)",
                [format!("{pad}-{i}")],
            )
            .unwrap();
        }
        for i in 1..=20i64 {
            tx.execute(
                "INSERT INTO sessions (id, user_id, ip_address, user_agent, payload, last_activity)
                 VALUES (?1, ?2, '127.0.0.1', 'ua', ?3, ?4)",
                rusqlite::params![format!("seed-{i}"), i, "p".repeat(400), 1700000000 + i],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        db.flush().unwrap();
        release_write_lease_unlocked(&db.state.inner);
    }

    // Open Process B (`serve`) with TWO pooled connections sharing one `DbInner`
    let mut serve_opts = S3VfsOptions::new(prefix);
    serve_opts.sync_mode = SyncMode::Batched;
    serve_opts.write_lease = true;
    serve_opts.write_lease_ttl_ms = 1_200;
    serve_opts.compact_every_txids = 8;
    serve_opts.async_compact = true;
    serve_opts.auto_refresh_on_lock = true;
    serve_opts.refresh_interval_ms = 20;
    serve_opts.flush_interval_ms = 15;
    serve_opts.flush_max_pages = 64;
    serve_opts.disk_cache_dir = Some(l2_dir_serve.clone());
    serve_opts.disk_cache_bytes = 4 * 1024 * 1024;
    let serve_db = S3SqliteDb::open_with_store(store.clone(), serve_opts).unwrap();
    let serve_reg = format!("s3ltx-bvac-serve-{}", uuid::Uuid::new_v4());
    registry()
        .write()
        .insert(serve_reg.clone(), serve_db.state.clone());
    let serve_conn2 = Connection::open_with_flags_and_vfs(
        &serve_reg,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        VFS_NAME,
    )
    .unwrap();
    serve_conn2
        .execute_batch("PRAGMA busy_timeout = 15000; PRAGMA synchronous = FULL;")
        .unwrap();

    fn exec_retry(
        conn: &Connection,
        mut f: impl FnMut(&Connection) -> rusqlite::Result<()>,
    ) -> bool {
        for _ in 0..120 {
            match f(conn) {
                Ok(()) => return true,
                Err(rusqlite::Error::SqliteFailure(err, _))
                    if err.code == rusqlite::ErrorCode::DatabaseBusy
                        || err.code == rusqlite::ErrorCode::DatabaseLocked
                        || err.code == rusqlite::ErrorCode::SchemaChanged
                        || err.code == rusqlite::ErrorCode::ReadOnly =>
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("unexpected SQLite error: {e} (last_vfs_error={:?})", last_vfs_error()),
            }
        }
        false
    }

    struct StopOnDrop(Arc<AtomicBool>);
    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let stop = Arc::new(AtomicBool::new(false));
    let stop_b1 = Arc::clone(&stop);
    let stop_b2 = Arc::clone(&stop);
    let logins_ok = Arc::new(AtomicUsize::new(0));
    let logins_1 = Arc::clone(&logins_ok);
    let logins_2 = Arc::clone(&logins_ok);

    std::thread::scope(|s| {
        let _stop_guard = StopOnDrop(Arc::clone(&stop));
        let serve_state = serve_db.state.clone();
        s.spawn(move || {
            let mut i = 0i64;
            while !stop_b1.load(Ordering::Relaxed) {
                i += 1;
                let sid = format!("login-{}", i % 30);
                let ok = exec_retry(serve_db.conn(), |c| {
                    c.execute(
                        "INSERT OR REPLACE INTO sessions (id, user_id, ip_address, user_agent, payload, last_activity)
                         VALUES (?1, ?2, '10.0.0.1', 'chrome', ?3, ?4)",
                        rusqlite::params![&sid, i % 7, format!("sess-payload-{i}"), 1700002000 + i],
                    )?;
                    Ok(())
                });
                if ok {
                    logins_1.fetch_add(1, Ordering::Relaxed);
                }
                let _ = poll_write_lease_unlocked(&serve_state.inner);
            }
            let _ = drain_all_staged_unlocked(&serve_state.inner, false);
            release_write_lease_unlocked(&serve_state.inner);
        });

        s.spawn(move || {
            let mut i = 0i64;
            while !stop_b2.load(Ordering::Relaxed) {
                i += 1;
                let _ = serve_conn2.query_row(
                    "SELECT COUNT(*) FROM sessions WHERE last_activity > 0",
                    [],
                    |r| r.get::<_, i64>(0),
                );
                let ok = exec_retry(&serve_conn2, |c| {
                    c.execute(
                        "UPDATE sessions SET last_activity = ?1, payload = ?2 WHERE id = ?3",
                        rusqlite::params![1700005000 + i, format!("upd-{i}"), format!("seed-{}", (i % 20) + 1)],
                    )?;
                    Ok(())
                });
                if ok {
                    logins_2.fetch_add(1, Ordering::Relaxed);
                }
            }
        });

        // Process A (ephemeral command containers): exact `data:repair-control` sequence!
        for round in 0..8usize {
            let mut cmd_opts = S3VfsOptions::new(prefix);
            cmd_opts.sync_mode = SyncMode::Batched;
            cmd_opts.write_lease = true;
            cmd_opts.write_lease_ttl_ms = 1_200;
            cmd_opts.compact_every_txids = 8;
            cmd_opts.async_compact = true;
            cmd_opts.auto_refresh_on_lock = true;
            cmd_opts.refresh_interval_ms = 20;
            cmd_opts.flush_interval_ms = 15;
            cmd_opts.flush_max_pages = 64;
            cmd_opts.disk_cache_dir = Some(l2_dir_cmd.clone());
            cmd_opts.disk_cache_bytes = 4 * 1024 * 1024;
            let cmd_db = S3SqliteDb::open_with_store(store.clone(), cmd_opts).unwrap();

            assert!(
                exec_retry(cmd_db.conn(), |c| {
                    c.execute_batch(
                        "DROP TABLE IF EXISTS pipeline_runs; DROP TABLE IF EXISTS jobs;",
                    )
                }),
                "round {round}: DROP TABLE must succeed"
            );
            assert!(
                exec_retry(cmd_db.conn(), |c| c.execute_batch("VACUUM;")),
                "round {round}: VACUUM must succeed"
            );
            assert!(
                exec_retry(cmd_db.conn(), |c| {
                    let tx = c.unchecked_transaction()?;
                    tx.execute_batch(
                        "CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, queue TEXT, payload TEXT);
                         CREATE TABLE pipeline_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
                    )?;
                    let pad = "B".repeat(3200);
                    for j in 1..=50i64 {
                        tx.execute(
                            "INSERT INTO pipeline_runs (body) VALUES (?1)",
                            [format!("{pad}-{round}-{j}")],
                        )?;
                    }
                    tx.commit()
                }),
                "round {round}: CREATE TABLE + re-seed must succeed"
            );
            let _ = cmd_db.flush();
            let chk: Vec<String> = cmd_db
                .conn()
                .prepare("PRAGMA integrity_check")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            assert_eq!(
                chk,
                vec!["ok".to_string()],
                "round {round}: same-process integrity_check failed after VACUUM: {chk:?}"
            );
            let _ = poll_write_lease_unlocked(&cmd_db.state.inner);
            drop(cmd_db);
        }
        stop.store(true, Ordering::Relaxed);
    });

    registry().write().remove(&serve_reg);
    let _ = std::fs::remove_dir_all(&l2_dir_serve);
    let _ = std::fs::remove_dir_all(&l2_dir_cmd);

    let mut v_opts = S3VfsOptions::new(prefix);
    v_opts.warmup_mode = WarmupMode::Off;
    let verifier = S3SqliteDb::open_with_store(store.clone(), v_opts).unwrap();
    let checks: Vec<String> = verifier
        .conn()
        .prepare("PRAGMA integrity_check")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        checks,
        vec!["ok".to_string()],
        "DB corrupted during Batched concurrent VACUUM + sessions index writes: {checks:?}"
    );
}

/// Deterministic repro for the `SyncMode::Batched` L1 cache split-page corruption bug:
/// 1. Process B has `(P_tbl = v0, P_idx = v0)` cached in L1.
/// 2. Tx 1 (`INSERT INTO sessions`) stages `(Page 1 = v1, P_tbl = v1, P_idx = v1)`.
/// 3. Flush #1 starts uploading Tx 1 (`txid = N`) to S3/R2 (slow PUT).
/// 4. While Flush #1 is in flight, Tx 2 (`UPDATE sessions SET payload = ...`, touching `P_tbl`
///    but NOT `P_idx`!) stages `(Page 1 = v2, P_tbl = v2)` into `staged_pages`.
/// 5. Flush #1 SUCCEEDS (`txid = N`). Previously, `if !g.staged_pages.contains_key(&pgno)`
///    updated `g.cache[P_idx] = v1` while LEAVING `g.cache[P_tbl] = v0` (stale)!
/// 6. Process A commits `txid = N+1` on an unrelated table (does NOT touch `P_tbl`), fencing
///    Process B's Flush #2 with `412 PreconditionFailed` and clearing `staged_pages`.
/// 7. Process B catches up `txid = N+1` (still never invalidates `P_tbl`!), then runs
///    `INSERT INTO sessions` -> reads stale `P_tbl = v0` + fresh `P_idx = v1` from L1 and
///    commits `wrong # of entries in index sessions_last_activity_index` into S3/R2!
#[test]
fn repro_batched_inflight_flush_overlap_never_corrupts_sessions_index() {
    let store = Arc::new(MemStore::default());
    let prefix = "repro-batched-l1-split-index";

    // 1. Seed DB with `sessions` + `sessions_last_activity_index` + unrelated `jobs` table.
    {
        let mut init = S3VfsOptions::new(prefix);
        init.sync_mode = SyncMode::Strict;
        let db = S3SqliteDb::open_with_store(store.clone(), init).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE sessions (
                     id VARCHAR(255) PRIMARY KEY,
                     user_id INTEGER,
                     payload TEXT NOT NULL,
                     last_activity INTEGER NOT NULL
                 );
                 CREATE INDEX sessions_last_activity_index ON sessions(last_activity);
                 CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
            )
            .unwrap();
        db.conn()
            .execute(
                "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES ('s1', 1, 'v0', 100)",
                [],
            )
            .unwrap();
    }

    // 2. Open Process B (`serve`) in Batched mode (manual flush control) and prime L1 cache
    //    with `v0` of BOTH `sessions` table page AND `sessions_last_activity_index` page!
    let mut b_opts = S3VfsOptions::new(prefix);
    b_opts.sync_mode = SyncMode::Batched;
    b_opts.flush_interval_ms = 0;
    b_opts.flush_max_pages = 512;
    b_opts.auto_refresh_on_lock = true;
    b_opts.refresh_interval_ms = 0;
    let b = S3SqliteDb::open_with_store(store.clone(), b_opts).unwrap();
    let cnt0: i64 = b
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM sessions INDEXED BY sessions_last_activity_index",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cnt0, 1);

    // 3. Tx 1 on Process B: INSERT a second session (touches Page 1, P_tbl, AND P_idx!).
    b.conn()
        .execute(
            "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES ('s2', 2, 'v1', 200)",
            [],
        )
        .unwrap();

    // 4. Start Flush #1 on a background thread. Its PUT waits until Tx 2 has committed into
    //    `staged_pages`, so Flush #1 is in flight then, however slow this machine is.
    store.put_delay_ms.store(120_000, Ordering::Relaxed);
    let b_inner = Arc::clone(&b.state.inner);
    let flush1 = std::thread::spawn(move || flush_staged_unlocked(&b_inner));

    // Wait until Flush #1 has moved Tx 1 into `flushing_pages` and dropped the mutex.
    let deadline = Instant::now() + Duration::from_secs(60);
    while b.state.inner.lock().flushing_pages.is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(
        !b.state.inner.lock().flushing_pages.is_empty(),
        "Flush #1 must be in flight"
    );

    // 5. While Flush #1 is in flight, Tx 2 on Process B updates ONLY `payload` (touches Page 1
    //    and `P_tbl`, NOT `sessions_last_activity_index` page `P_idx`!).
    b.conn()
        .execute("UPDATE sessions SET payload = 'v2' WHERE id = 's1'", [])
        .unwrap();

    // Let Flush #1 succeed (`txid = N`).
    assert!(!b.state.inner.lock().flushing_pages.is_empty(), "Flush #1 must still be in flight");
    store.put_delay_ms.store(0, Ordering::Relaxed);
    assert!(flush1.join().unwrap().unwrap(), "Flush #1 must succeed");

    // 6. Process A commits an unrelated table (`jobs`) at `txid = N+1` (does NOT touch `sessions`!).
    {
        let mut a_opts = S3VfsOptions::new(prefix);
        a_opts.sync_mode = SyncMode::Strict;
        let a = S3SqliteDb::open_with_store(store.clone(), a_opts).unwrap();
        a.conn()
            .execute("INSERT INTO jobs (body) VALUES ('job-1')", [])
            .unwrap();
    }

    // 7. Process B's Flush #2 (uploading Tx 2) gets fenced by S3 412 and clears `staged_pages`!
    let f2 = b.flush();
    assert!(
        matches!(f2, Err(VfsError::Fenced)),
        "Flush #2 must be fenced by Process A's commit, got {f2:?}"
    );

    // 8. Process B catches up Process A's `jobs` commit (does NOT touch `P_tbl`!) and runs
    //    `PRAGMA integrity_check` + a new `INSERT INTO sessions`!
    let local_chk: Vec<String> = b
        .conn()
        .prepare("PRAGMA integrity_check")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        local_chk,
        vec!["ok".to_string()],
        "Process B L1 cache became corrupted after in-flight flush + 412 fence: {local_chk:?}"
    );

    b.conn()
        .execute(
            "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES ('s3', 3, 'v3', 300)",
            [],
        )
        .unwrap();
    b.flush().unwrap();

    // 9. Fresh verifier reading straight from S3/R2 MUST report `ok`!
    let verifier = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
    let remote_chk: Vec<String> = verifier
        .conn()
        .prepare("PRAGMA integrity_check")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        remote_chk,
        vec!["ok".to_string()],
        "S3/R2 DB corrupted with split table/index pages: {remote_chk:?}"
    );
}

/// Verify `VACUUM` shrinking `commit_pages` adopts SQLite's validated Page 1 in-header
/// `db_size` directly inside `xSync`, committing the shrunk page count ATOMICALLY in ONE
/// single LTX frame (zero half-truncated intermediate txid and zero redundant 0-page truncate)!
#[test]
fn vacuum_shrink_commits_atomically_in_one_ltx_frame() {
    let store = Arc::new(MemStore::default());
    let prefix = "atomic-vacuum-one-frame";
    let db = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
    db.conn()
        .execute_batch(
            "CREATE TABLE big (id INTEGER PRIMARY KEY, pad TEXT NOT NULL);
             CREATE TABLE keep (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
             CREATE INDEX keep_v_idx ON keep(v);",
        )
        .unwrap();
    {
        let tx = db.conn().unchecked_transaction().unwrap();
        let pad = "X".repeat(3200);
        for i in 1..=100i64 {
            tx.execute("INSERT INTO big VALUES (?1, ?2)", (i, &pad))
                .unwrap();
        }
        for i in 1..=10i64 {
            tx.execute("INSERT INTO keep VALUES (?1, ?2)", (i, format!("v-{i}")))
                .unwrap();
        }
        tx.commit().unwrap();
    }
    db.conn().execute_batch("DROP TABLE big;").unwrap();
    let before_pages = db.stats().commit_pages;
    let before_txid = db.current_txid();
    assert!(before_pages >= 80, "expected >= 80 pages before VACUUM, got {before_pages}");

    db.conn().execute_batch("VACUUM;").unwrap();
    let after_pages = db.stats().commit_pages;
    let after_txid = db.current_txid();
    assert!(
        after_pages < 20,
        "expected VACUUM to shrink DB below 20 pages, got {after_pages}"
    );
    assert_eq!(
        after_txid,
        before_txid + 1,
        "VACUUM shrink must commit atomically in ONE single LTX frame (expected txid {}, got {})",
        before_txid + 1,
        after_txid
    );

    let verifier = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
    assert_eq!(verifier.stats().commit_pages, after_pages);
    let chk: String = verifier
        .conn()
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(chk, "ok");
}

/// Verify an already-active `RESERVED` writer completes its `RESERVED -> EXCLUSIVE` upgrade
/// immediately (no 800ms livelock and no `writer_owner` desync!) when a peer requests
/// cooperative lease yield mid-transaction.
#[test]
fn reserved_to_exclusive_upgrade_finishes_cleanly_during_lease_yield() {
    let store = Arc::new(MemStore::default());
    let prefix = "reserved-yield-upgrade";
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0;
    opts.write_lease = true;
    opts.write_lease_ttl_ms = 2_000;
    let a = S3SqliteDb::open_with_store(store.clone(), opts.clone()).unwrap();
    a.conn()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    a.flush().unwrap();

    // Begin IMMEDIATE transaction on A -> A now holds `SQLITE_LOCK_RESERVED` (`writer_owner`).
    a.conn().execute_batch("BEGIN IMMEDIATE;").unwrap();
    assert!(a.state.inner.lock().writer_owner.is_some());

    // Peer B requests cooperative yield by writing `yield_to = nodeB` onto `write_lock.json`.
    let lock_key = format!("{prefix}/write_lock.json");
    let obj = store.get_object(&lock_key).unwrap();
    let mut rec: WriteLockRecord = serde_json::from_slice(&obj.body).unwrap();
    rec.yield_to = Some("peer-b".to_string());
    store
        .put_if_match(&lock_key, serde_json::to_vec(&rec).unwrap(), &obj.etag)
        .unwrap();

    // Start cooperative lease handoff on a background thread (sets `g.yielding = true` and
    // waits for A's active `RESERVED` writer to finish!).
    let a_inner = Arc::clone(&a.state.inner);
    let handoff = std::thread::spawn(move || poll_write_lease_unlocked(&a_inner));

    // Wait until `g.yielding` is active.
    let deadline = Instant::now() + Duration::from_secs(2);
    while !a.state.inner.lock().yielding && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(a.state.inner.lock().yielding, "poll_write_lease must enter yielding state");

    // Now A finishes its INSERT + COMMIT (`RESERVED -> EXCLUSIVE` upgrade while `yielding == true`)!
    // Must succeed rapidly (< 200ms) instead of livelocking 800ms!
    let started = Instant::now();
    a.conn()
        .execute("INSERT INTO t VALUES (1, 'committed-before-yield')", [])
        .unwrap();
    a.conn().execute_batch("COMMIT;").unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "RESERVED -> EXCLUSIVE upgrade livelocked during yield ({:?})",
        started.elapsed()
    );

    // Handoff must now complete cleanly, draining A's staged commit BEFORE transferring lease!
    // Which thread hands it off doesn't matter: the background one looks as well, and only one does it.
    handoff.join().unwrap();
    let owner = || serde_json::from_slice::<WriteLockRecord>(&store.get_object(&lock_key).unwrap().body).unwrap().owner;
    let deadline = Instant::now() + Duration::from_secs(2);
    while owner() != "peer-b" && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(owner(), "peer-b", "cooperative lease handoff must succeed");
    let verifier = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
    let cnt: i64 = verifier
        .conn()
        .query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 1);
}

#[test]
fn push_without_force_refuses_to_overwrite_compacted_gcd_prefix() {
    let store = Arc::new(MemStore::default());
    let prefix = "push-gcd-guard";
    let mut opts = S3VfsOptions::new(prefix);
    opts.retain_txids = 1;
    opts.retain_duration_secs = 0;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a');")
        .unwrap();
    db.conn().execute("INSERT INTO t VALUES (2, 'b')", []).unwrap();
    db.compact().unwrap(); // Cleanup deletes up to an older snapshot.
    db.conn().execute("INSERT INTO t VALUES (3, 'c')", []).unwrap();
    db.compact_and_gc().unwrap();
    // `ltx/0000...0001.ltx` was GC'd, leaving `manifest.json` + snapshots!
    assert!(store.get_object(&format!("{prefix}/ltx/{:016x}.ltx", 1u64)).is_err());

    let tmp = std::env::temp_dir().join(format!("lb-push-guard-{}.sqlite3", uuid::Uuid::new_v4()));
    {
        let c = open_local_sqlite(&tmp).unwrap();
        c.execute_batch("CREATE TABLE x (id INT); INSERT INTO x VALUES (99);").unwrap();
    }
    let err = push_sqlite_file_with_store_opts(store.clone(), prefix, &tmp, false, None)
        .unwrap_err();
    assert!(
        matches!(err, VfsError::Fenced),
        "push without --force must reject compacted/GC'd prefix, got {err}"
    );
    let _ = std::fs::remove_file(&tmp);
}

/// Fault-injecting store for synchronous commit PUTs (`ltx/` keys only).
/// `mode`: 0 = off, 1 = 503 BEFORE the write lands, 2 = 503 AFTER the write lands
/// (lost response), 3 = a competing writer lands different bytes first, then 503.
struct CommitPutFaultStore {
    inner: Arc<MemStore>,
    mode: std::sync::atomic::AtomicUsize,
    faults_left: std::sync::atomic::AtomicUsize,
    ltx_puts: std::sync::atomic::AtomicUsize,
}
impl CommitPutFaultStore {
    fn new(inner: Arc<MemStore>) -> Self {
        Self {
            inner,
            mode: std::sync::atomic::AtomicUsize::new(0),
            faults_left: std::sync::atomic::AtomicUsize::new(0),
            ltx_puts: std::sync::atomic::AtomicUsize::new(0),
        }
    }
    fn arm(&self, mode: usize, faults: usize) {
        use std::sync::atomic::Ordering::SeqCst;
        self.faults_left.store(faults, SeqCst);
        self.mode.store(mode, SeqCst);
        self.ltx_puts.store(0, SeqCst);
    }
}
impl BlockingObjectStore for CommitPutFaultStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        self.inner.ensure_bucket()
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.inner.get_object(key)
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
        self.inner.get_range(key, start, end_inclusive)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.inner.put_object(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        use std::sync::atomic::Ordering::SeqCst;
        let mode = self.mode.load(SeqCst);
        if mode == 0 || !key.contains("/ltx/") {
            return self.inner.put_if_none_match(key, body);
        }
        self.ltx_puts.fetch_add(1, SeqCst);
        if self.faults_left.load(SeqCst) == 0 {
            return self.inner.put_if_none_match(key, body);
        }
        self.faults_left.fetch_sub(1, SeqCst);
        let unavailable = S3Error::Status { status: 503, key: key.to_string(), body: "simulated".into() };
        match mode {
            1 => Err(unavailable),
            2 => {
                self.inner.put_if_none_match(key, body)?;
                Err(unavailable)
            }
            _ => {
                let mut rival = body;
                let last = rival.len() - 1;
                rival[last] ^= 0xFF;
                let _ = self.inner.put_if_none_match(key, rival);
                Err(unavailable)
            }
        }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.inner.put_if_match(key, body, etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.inner.delete_object(key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.inner.list_prefix(prefix)
    }
    fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
        self.inner.metrics_snapshot()
    }
    fn reset_metrics(&self) {
        self.inner.reset_metrics()
    }
}

fn strict_commit_fault_db(prefix: &str) -> (Arc<MemStore>, Arc<CommitPutFaultStore>, S3SqliteDb) {
    let inner = Arc::new(MemStore::default());
    let faulty = Arc::new(CommitPutFaultStore::new(Arc::clone(&inner)));
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Strict;
    let db = S3SqliteDb::open_with_store(faulty.clone(), opts).unwrap();
    db.conn()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    (inner, faulty, db)
}

fn durable_count(inner: Arc<MemStore>, prefix: &str) -> i64 {
    let verifier = S3SqliteDb::open_with_store(inner, S3VfsOptions::new(prefix)).unwrap();
    verifier
        .conn()
        .query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn strict_commit_survives_transient_503_before_put_lands() {
    let prefix = "strict-503-pre-write";
    let (inner, faulty, db) = strict_commit_fault_db(prefix);
    faulty.arm(1, 2);
    db.conn()
        .execute("INSERT INTO t VALUES (1, 'a')", [])
        .expect("two transient 503s must not fail the SQLite commit");
    assert_eq!(faulty.ltx_puts.load(Ordering::SeqCst), 3);
    db.conn().execute("INSERT INTO t VALUES (2, 'b')", []).unwrap();
    assert_eq!(durable_count(inner, prefix), 2);
}

#[test]
fn strict_commit_503_after_put_landed_is_success_not_fence() {
    let prefix = "strict-503-post-write";
    let (inner, faulty, db) = strict_commit_fault_db(prefix);
    faulty.arm(2, 1);
    db.conn()
        .execute("INSERT INTO t VALUES (1, 'a')", [])
        .expect("a lost response to a landed PUT must commit");
    // No duplicate PUT: the probe found our byte-identical LTX.
    assert_eq!(faulty.ltx_puts.load(Ordering::SeqCst), 1);
    assert!(!db.state.inner.lock().fenced, "own landed PUT must never fence the writer");
    db.conn().execute("INSERT INTO t VALUES (2, 'b')", []).unwrap();
    assert_eq!(durable_count(inner, prefix), 2);
}

#[test]
fn strict_commit_503_when_rival_owns_txid_still_fences() {
    let prefix = "strict-503-rival";
    let (_inner, faulty, db) = strict_commit_fault_db(prefix);
    faulty.arm(3, 1);
    let res = db.conn().execute("INSERT INTO t VALUES (1, 'a')", []);
    assert!(res.is_err(), "a rival's LTX at our txid must never be adopted as our commit");
    assert!(db.state.inner.lock().fenced, "rival-owned txid must fence, not retry");
}

#[test]
fn strict_commit_persistent_503_fails_after_bounded_attempts() {
    let prefix = "strict-503-persistent";
    let (inner, faulty, db) = strict_commit_fault_db(prefix);
    faulty.arm(1, usize::MAX);
    let res = db.conn().execute("INSERT INTO t VALUES (1, 'a')", []);
    assert!(res.is_err(), "a persistent outage must still surface as a failed commit");
    assert_eq!(faulty.ltx_puts.load(Ordering::SeqCst), COMMIT_PUT_MAX_ATTEMPTS as usize);
    faulty.arm(0, 0);
    assert_eq!(durable_count(inner, prefix), 0);
}

/// During an outage, an app can try it with each request, for each of its customers.
#[test]
fn why_nothing_opens_is_said_once_for_each_kind_of_error() {
    let said = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let hears = std::rc::Rc::clone(&said);
    WHILE_SAYING.set(Some(Box::new(move |line| hears.borrow_mut().push(line.to_string()))));
    // No other test in this process has these.
    for status in [597, 598, 597] {
        for customer in 0..1_000 {
            let key = format!("tenants/{customer}/manifest.json");
            say_why_nothing_opens(&format!("/tenants/{customer}"), &VfsError::S3(S3Error::Status { status, key, body: format!("request {customer}") }));
        }
    }
    // It has said why itself.
    say_line_once("bucket", "another key than the one that is set here");
    say_why_nothing_opens("shop", &VfsError::S3(S3Error::Config("another key than the one that is set here".into())));
    WHILE_SAYING.set(None);
    let line = |status| {
        format!(
            "'tenants/0' can't be opened: s3 error: s3 status {status} on tenants/0/manifest.json: request 0. SQLite only says \"unable to open \
             database file\" about this"
        )
    };
    assert_eq!(*said.borrow(), [line(597), line(598), "another key than the one that is set here".to_string()]);
}

#[test]
fn commit_put_timeout_is_short_and_scales_with_ltx_size() {
    // Small commits must not inherit the 30 s client-wide request timeout.
    assert_eq!(commit_put_timeout(4 * 1024), Duration::from_secs(5));
    assert_eq!(commit_put_timeout(3 * 1024 * 1024 + 7), Duration::from_secs(8));
}

#[test]
fn commit_put_uses_bounded_per_request_timeout() {
    struct TimeoutRecordingStore {
        inner: MemStore,
        seen: Mutex<Vec<Duration>>,
    }
    impl BlockingObjectStore for TimeoutRecordingStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            self.inner.ensure_bucket()
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.inner.get_object(key)
        }
        fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
            self.inner.get_range(key, start, end)
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_object(key, body)
        }
        fn put_if_none_match(&self, _: &str, _: Vec<u8>) -> Result<String, S3Error> {
            panic!("commit PUT must go through put_if_none_match_with_timeout");
        }
        fn put_if_none_match_with_timeout(
            &self,
            key: &str,
            body: Vec<u8>,
            timeout: Duration,
        ) -> Result<String, S3Error> {
            self.seen.lock().push(timeout);
            self.inner.put_if_none_match(key, body)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.inner.put_if_match(key, body, etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.inner.delete_object(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.inner.list_prefix(prefix)
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            self.inner.metrics_snapshot()
        }
        fn reset_metrics(&self) {
            self.inner.reset_metrics()
        }
    }
    let store = TimeoutRecordingStore {
        inner: MemStore::default(),
        seen: Mutex::new(Vec::new()),
    };
    put_commit_ltx_resolving_ambiguity(&store, "p", "p/ltx/1.ltx", vec![7u8; 4096]).unwrap();
    assert_eq!(*store.seen.lock(), vec![Duration::from_secs(5)]);
}

#[test]
fn batched_should_flush_drains_prior_commit_so_503_on_t2_never_loses_t1() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct FailNthPutStore {
        inner: Arc<MemStore>,
        puts: AtomicUsize,
        fail_on_put: AtomicUsize,
        enabled: AtomicBool,
    }
    impl BlockingObjectStore for FailNthPutStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            self.inner.ensure_bucket()
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.inner.get_object(key)
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
            self.inner.get_range(key, start, end_inclusive)
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_object(key, body)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            if self.enabled.load(Ordering::SeqCst) {
                let n = self.puts.fetch_add(1, Ordering::SeqCst) + 1;
                if n == self.fail_on_put.load(Ordering::SeqCst) {
                    return Err(S3Error::Status {
                        status: 503,
                        key: key.to_string(),
                        body: "simulated pre-write 503".into(),
                    });
                }
            }
            self.inner.put_if_none_match(key, body)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.inner.put_if_match(key, body, etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.inner.delete_object(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.inner.list_prefix(prefix)
        }
        fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
            self.inner.metrics_snapshot()
        }
        fn reset_metrics(&self) {
            self.inner.reset_metrics()
        }
    }

    let inner = Arc::new(MemStore::default());
    let faulty = Arc::new(FailNthPutStore {
        inner: Arc::clone(&inner),
        puts: AtomicUsize::new(0),
        fail_on_put: AtomicUsize::new(2), // 1st put = T1 drain succeeds, 2nd put = T2 fails!
        enabled: AtomicBool::new(false),
    });
    let prefix = "batched-drain-t1-before-t2";
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0;
    opts.flush_max_pages = 64;
    opts.write_lease = true;
    let db = S3SqliteDb::open_with_store(faulty.clone(), opts).unwrap();
    db.conn()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    db.flush().unwrap();

    // T1 stays staged locally (no schema change, below flush_max_pages)
    db.conn().execute("INSERT INTO t VALUES (1, 't1-committed')", []).unwrap();
    assert!(db.state.inner.lock().has_staged());

    // Enable fault injection: PUT #1 (T1 drain) succeeds, PUT #2 (T2 DDL) hits 503!
    faulty.enabled.store(true, Ordering::SeqCst);
    let t2_res = db
        .conn()
        .execute_batch("CREATE TABLE t2 (id INTEGER PRIMARY KEY);");
    assert!(t2_res.is_err(), "T2 DDL must fail on 503");

    // T1 MUST be durably persisted in S3 (never lost by T2's rollback!), and T2 must NOT exist!
    let verifier = S3SqliteDb::open_with_store(inner, S3VfsOptions::new(prefix)).unwrap();
    let cnt: i64 = verifier
        .conn()
        .query_row("SELECT COUNT(*) FROM t WHERE id = 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 1, "already-committed T1 must survive T2 synchronous flush failure");
    let t2_exists: i64 = verifier
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='t2'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(t2_exists, 0, "failed T2 DDL must not leak into S3");
}

#[test]
fn phase_b_db_checksum_boot_pack_and_causal_bookmarks_end_to_end() {
    let store = Arc::new(MemStore::default());
    let prefix = "phase-b-e2e";
    let key = EncryptionKey::from_bytes([0x42; 32]);
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = Some(key.clone());
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0;

    let writer = S3SqliteDb::open_with_store(store.clone(), opts.clone()).unwrap();
    writer
        .conn()
        .execute_batch(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, slug TEXT UNIQUE, body TEXT);
             CREATE INDEX idx_docs_slug ON docs(slug);",
        )
        .unwrap();
    let big = "Z".repeat(2048);
    writer.conn().execute_batch("BEGIN IMMEDIATE;").unwrap();
    for i in 1..=300 {
        writer
            .conn()
            .execute(
                "INSERT INTO docs VALUES (?1, ?2, ?3)",
                rusqlite::params![i, format!("slug-{i:04}"), big],
            )
            .unwrap();
    }
    writer.conn().execute_batch("COMMIT;").unwrap();
    let bm = writer.flush_and_bookmark().unwrap();
    assert!(bm.starts_with("lb1_"));
    let rep = writer.compact_and_gc().unwrap();

    // 1. Cumulative whole-DB XOR `db_checksum` must be populated on manifest + every chunk!
    let manifest_cs = rep.manifest.db_checksum.expect("manifest must carry db_checksum");
    assert!(rep.manifest.chunks.iter().all(|c| c.checksum.is_some()));

    // 2. Multi-page encrypted DB (> 256 KiB, no inline_chunk_b64) must emit a 1-RTT `.lbp` boot pack!
    assert!(
        rep.manifest.inline_chunk_b64.is_none(),
        "300×2KB DB should exceed inline_chunk_b64 threshold"
    );
    let bp_key = rep
        .manifest
        .boot_pack_key
        .as_deref()
        .expect("compacted >256KB DB must emit 1-RTT boot_pack_key");
    assert!(bp_key.ends_with(".lbp"));

    // 3. Pull verifies `db_checksum` end-to-end and returns matching `PullReport::db_checksum`!
    let tmp = std::env::temp_dir().join(format!("lb-phase-b-{}.sqlite3", uuid::Uuid::new_v4()));
    let pulled =
        pull_sqlite_file_with_store_opts(store.clone(), prefix, &tmp, None, Some(key.clone()))
            .unwrap();
    assert_eq!(pulled.integrity_check, "ok");
    assert_eq!(pulled.db_checksum, Some(manifest_cs));
    let _ = std::fs::remove_file(&tmp);

    // 4. Cold boot on brand-new reader hydrates Page 1 + B-tree interior pages directly from
    //    the 1-RTT `.lbp` boot pack with ZERO extra Page 1 Range GET!
    store.reset_metrics();
    let mut r_opts = opts.clone();
    r_opts.warmup_mode = WarmupMode::Auto;
    let mut reader = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    assert!(
        reader.stats().hotlist_pages_warmed >= 1,
        "cold boot must hydrate B-tree spine from 1-RTT boot_pack"
    );
    // Causal bookmark 0-RTT fast path when already at >= bookmark txid
    store.reset_metrics();
    let got_tx = reader.at_least_bookmark(&bm).unwrap();
    assert!(got_tx >= rep.manifest.snapshot_txid);
    assert_eq!(store.metrics_snapshot().get_requests, 0);

    // Reject cross-prefix bookmark fail-closed!
    let foreign_bm = encode_bookmark("other/tenant", 1);
    assert!(reader.at_least_bookmark(&foreign_bm).is_err());

    // Write a new row on writer, emit bookmark2, and prove reader catches up via `at_least_bookmark`!
    writer
        .conn()
        .execute(
            "INSERT INTO docs VALUES (999, 'slug-0999', 'fresh-causal-row')",
            [],
        )
        .unwrap();
    let bm2 = writer.flush_and_bookmark().unwrap();
    reader.at_least_bookmark(&bm2).unwrap();
    let body: String = reader
        .conn()
        .query_row("SELECT body FROM docs WHERE id = 999", [], |r| r.get(0))
        .unwrap();
    assert_eq!(body, "fresh-causal-row");
}

#[test]
fn push_chunked_emits_boot_pack_with_schema_roots_and_supports_quick_check_and_hotlist_off() {
    let dir = std::env::temp_dir().join(format!("lb-push-bp-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("multi.sqlite3");

    let expected_roots: Vec<u32> = {
        let c = open_local_sqlite(&db_path).unwrap();
        c.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE threads (id INTEGER PRIMARY KEY, title TEXT NOT NULL, updated_at TEXT NOT NULL);
             CREATE INDEX idx_threads_updated ON threads(updated_at);
             CREATE TABLE messages (id INTEGER PRIMARY KEY, thread_id INTEGER NOT NULL, body TEXT NOT NULL);
             CREATE INDEX idx_messages_thread ON messages(thread_id);",
        )
        .unwrap();
        let body = "M".repeat(1500);
        c.execute_batch("BEGIN IMMEDIATE;").unwrap();
        for i in 1..=80 {
            c.execute(
                "INSERT INTO threads VALUES (?1, ?2, ?3)",
                rusqlite::params![i, format!("thread-{i:03}"), format!("2026-12-15T00:{:02}:00Z", i % 60)],
            )
            .unwrap();
            c.execute(
                "INSERT INTO messages VALUES (?1, ?2, ?3)",
                rusqlite::params![i, i, body],
            )
            .unwrap();
        }
        c.execute_batch("COMMIT;").unwrap();
        let mut roots: Vec<u32> = collect_schema_root_pages(&c).into_iter().collect();
        roots.sort_unstable();
        roots
    };
    assert!(expected_roots.len() >= 4, "expected page 1 + tables + indexes");

    // 1. Multi-chunk encrypted push with Quick integrity check must emit a valid 1-RTT boot_pack
    //    containing Page 1 + all sqlite_master root pages!
    let store = Arc::new(MemStore::default());
    let key = EncryptionKey::from_bytes([0x5a; 32]);
    let rep = push_sqlite_file_with_store_chunk_pages_opts(
        store.clone(),
        "push-bp",
        &db_path,
        PushOptions {
            force: false,
            encryption_key: Some(key.clone()),
            integrity_check: PushIntegrityCheck::Quick,
            hotlist: Some(true),
        },
        8,
        (None, None),
        &mut Default::default(),
    )
    .unwrap();
    let bp_key = rep
        .boot_pack_key
        .as_deref()
        .expect("chunked push must emit 1-RTT boot_pack_key");
    assert!(bp_key.starts_with("push-bp/snapshots/boot-"));
    assert!(bp_key.ends_with(".lbp"));

    let manifest_raw = store.get_object("push-bp/manifest.json").unwrap().body;
    let manifest: SnapshotManifest = serde_json::from_slice(&manifest_raw).unwrap();
    assert_eq!(manifest.boot_pack_key.as_deref(), Some(bp_key));
    assert!(!manifest.hot_page_ranges.is_empty());
    assert!(manifest.chunks.len() >= 4);

    let bp_raw = store.get_object(bp_key).unwrap().body;
    let bp_pages = decode_boot_pack(&bp_raw, manifest.page_size, 1, Some(&key), true).unwrap();
    let bp_pgnos: HashSet<u32> = bp_pages.iter().map(|(pg, _)| *pg).collect();
    for root in &expected_roots {
        assert!(
            bp_pgnos.contains(root),
            "boot_pack must include schema rootpage {root}, got {bp_pgnos:?}"
        );
    }

    // Cold boot brand-new reader -> hydrates Page 1 + roots directly from Wave 2 boot_pack!
    let mut r_opts = S3VfsOptions::new("push-bp");
    r_opts.encryption_key = Some(key.clone());
    r_opts.warmup_mode = WarmupMode::Auto;
    let reader = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    assert!(
        reader.stats().hotlist_pages_warmed >= expected_roots.len() as u64,
        "cold boot must warm boot_pack pages, got {}",
        reader.stats().hotlist_pages_warmed
    );
    let cnt: i64 = reader
        .conn()
        .query_row("SELECT COUNT(*) FROM threads", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 80);

    // 2. hotlist = Some(false) must suppress both boot_pack_key and hot_page_ranges.
    let rep_no_hl = push_sqlite_file_with_store_chunk_pages_opts(
        store.clone(),
        "push-no-hl",
        &db_path,
        PushOptions {
            force: false,
            encryption_key: None,
            integrity_check: PushIntegrityCheck::Quick,
            hotlist: Some(false),
        },
        8,
        (None, None),
        &mut Default::default(),
    )
    .unwrap();
    assert!(rep_no_hl.boot_pack_key.is_none());
    let m2_raw = store.get_object("push-no-hl/manifest.json").unwrap().body;
    let m2: SnapshotManifest = serde_json::from_slice(&m2_raw).unwrap();
    assert!(m2.boot_pack_key.is_none());
    assert!(m2.hot_page_ranges.is_empty());

    // 3. Corrupt file must still be rejected even with PushIntegrityCheck::Quick.
    let bad_path = dir.join("corrupt.sqlite3");
    std::fs::write(&bad_path, b"not a valid sqlite database file").unwrap();
    assert!(
        push_sqlite_file_with_store_chunk_pages_opts(
            store.clone(),
            "push-bad",
            &bad_path,
            PushOptions {
                force: false,
                encryption_key: None,
                integrity_check: PushIntegrityCheck::Quick,
                hotlist: Some(true),
            },
            8,
            (None, None),
            &mut Default::default(),
        )
        .is_err()
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn build_and_upload_boot_pack_trims_incompressible_pages_instead_of_dropping() {
    let store = Arc::new(MemStore::default());
    // Generate 128 pseudo-random incompressible 4 KiB pages (~512 KiB > 256 KiB compressed cap).
    let mut priority = BTreeMap::new();
    for pg in 1..=(BOOT_PACK_MAX_PAGES as u32) {
        let mut buf = vec![0u8; 4096];
        let mut state: u64 = (pg as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xdead_beef;
        for chunk in buf.as_chunks_mut::<8>().0 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            chunk.copy_from_slice(&state.to_le_bytes());
        }
        priority.insert(pg, buf);
    }
    let (bp_key, count, compressed_bytes) = build_and_upload_boot_pack(
        store.as_ref(),
        "trim-bp/",
        1,
        4096,
        200,
        priority,
        BTreeMap::new(),
        None,
        false,
    )
    .expect("incompressible pages must trim down instead of dropping boot_pack");
    assert!((1..BOOT_PACK_MAX_PAGES).contains(&count));
    assert!(compressed_bytes <= crate::ltx::BOOT_PACK_MAX_COMPRESSED_BYTES + 12);
    let raw = store.get_object(&bp_key).unwrap().body;
    let decoded = decode_boot_pack(&raw, 4096, 1, None, false).unwrap();
    assert_eq!(decoded.len(), count);
    assert_eq!(decoded[0].0, 1, "Page 1 must always remain first after trimming");
}

#[test]
fn parallel_chunk_pull_matches_source_with_encryption_overlay_and_pitr_in_minimal_range_gets() {
    let dir = std::env::temp_dir().join(format!("lb-par-pull-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let src_path = dir.join("src.sqlite3");
    let out_head = dir.join("head.sqlite3");
    let out_tx1 = dir.join("tx1.sqlite3");

    // Build a ~2.5 MB SQLite DB (~640 pages) so chunking & coalescing exercise multiple spans!
    {
        let conn = open_local_sqlite(&src_path).unwrap();
        conn.execute_batch(
            "PRAGMA page_size = 4096;
             CREATE TABLE records (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
        )
        .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let blob = "A".repeat(3000);
        for i in 1..=700 {
            tx.execute(
                "INSERT INTO records (id, body) VALUES (?1, ?2)",
                rusqlite::params![i, format!("{i:04}-{blob}")],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }

    let store = Arc::new(MemStore::default());
    let key = EncryptionKey::from_bytes([0x5au8; 32]);
    let push_rep = push_sqlite_file_with_store_opts(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        "par-pull-enc",
        &src_path,
        false,
        Some(key.clone()),
    )
    .unwrap();
    assert!(push_rep.commit_pages >= 500);

    // Apply an incremental txid=2 mutation through S3SqliteDb so pull exercises BOTH
    // base snapshot chunks AND incremental overlay LTX frames!
    {
        let mut opts = S3VfsOptions::new("par-pull-enc");
        opts.encryption_key = Some(key.clone());
        let db = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            opts,
        )
        .unwrap();
        db.conn
            .execute("INSERT INTO records (id, body) VALUES (701, 'overlay-tx2')", [])
            .unwrap();
        db.conn
            .execute("UPDATE records SET body = 'updated-1' WHERE id = 1", [])
            .unwrap();
    }

    // Reset Range GET counter and pull head -> must issue far fewer Range GETs than pages!
    store.ranges.store(0, Ordering::Relaxed);
    let rep_head = pull_sqlite_file_with_store_opts(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        "par-pull-enc",
        &out_head,
        None,
        Some(key.clone()),
    )
    .unwrap();
    let ranges_used = store.ranges.load(Ordering::Relaxed);
    assert_eq!(rep_head.integrity_check, "ok");
    assert!(
        ranges_used <= 16,
        "expected bulk coalesced Range GETs (<=16) for {} pages, got {ranges_used}",
        rep_head.commit_pages
    );

    let hconn = open_local_sqlite(&out_head).unwrap();
    let cnt_head: i64 = hconn
        .query_row("SELECT COUNT(*) FROM records", [], |r| r.get(0))
        .unwrap();
    let body_1: String = hconn
        .query_row("SELECT body FROM records WHERE id = 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt_head, 701);
    assert_eq!(body_1, "updated-1");

    // Also pull pinned PITR txid=1 and confirm pre-overlay state!
    let rep_tx1 = pull_sqlite_file_with_store_opts(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        "par-pull-enc",
        &out_tx1,
        Some(1),
        Some(key),
    )
    .unwrap();
    assert_eq!(rep_tx1.txid, 1);
    assert_eq!(rep_tx1.integrity_check, "ok");
    let t1conn = open_local_sqlite(&out_tx1).unwrap();
    let cnt_tx1: i64 = t1conn
        .query_row("SELECT COUNT(*) FROM records", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt_tx1, 700);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fast_compaction_coalesces_fragmented_chunks_multi_bucket_rollups_and_phase3_gc() {
    let mem = Arc::new(MemStore::default());
    let store: Arc<dyn BlockingObjectStore> = Arc::clone(&mem) as Arc<dyn BlockingObjectStore>;
    let mut opts = S3VfsOptions::new("fast-compact-gc");
    opts.compact_every_txids = 0;
    opts.retain_txids = 2;
    opts.retain_duration_secs = 72 * 3_600;
    let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
    let conn = db.conn();
    conn.execute_batch(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
    )
    .unwrap();
    // Seed enough rows to span multiple pages inside chunk 0, then compact baseline.
    let payload = "A".repeat(3200);
    conn.execute_batch("BEGIN;").unwrap();
    for i in 1..=120 {
        conn.execute(
            "INSERT INTO docs VALUES (?1, ?2)",
            rusqlite::params![i, format!("{i:04}-{payload}")],
        )
        .unwrap();
    }
    conn.execute_batch("COMMIT;").unwrap();
    let _base_manifest = db.compact().unwrap();

    // Update 24 scattered rows across different pages in individual commits -> fragments
    // page_index across 24 LTX files over the base snapshot chunk.
    for i in (1..=120).step_by(5) {
        conn.execute(
            "UPDATE docs SET body = ?2 WHERE id = ?1",
            rusqlite::params![i, format!("upd-{i:04}-{payload}")],
        )
        .unwrap();
    }

    // Compaction MUST coalesce the base snapshot chunk into 1 gap-tolerant Range GET instead
    // of splitting it on every single overridden page!
    mem.ranges.store(0, Ordering::Relaxed);
    let m2 = db.compact().unwrap();
    let ranges_during_compact = mem.ranges.load(Ordering::Relaxed);
    assert!(
        ranges_during_compact <= 30,
        "expected gap-tolerant coalesced Range GETs during fragmented chunk rebuild (<=30), got {ranges_during_compact}"
    );
    assert!(m2.snapshot_txid >= 26);

    // Backdate 68 L0 frames across 10 distinct 5-minute buckets (including a single-frame
    // bucket!) so multi-bucket Pass 2A must roll up all multi-frame buckets in ONE pass with
    // zero re-download thrashing!
    for i in 1..=48 {
        conn.execute(
            "INSERT INTO docs VALUES (?1, ?2)",
            rusqlite::params![1000 + i, format!("b-{i}")],
        )
        .unwrap();
    }
    let m3 = db.compact().unwrap();
    let head_txid = m3.snapshot_txid;
    let now_ms = Utc::now().timestamp_millis();
    let base_bucket_ms = ((now_ms - 4 * 3_600 * 1_000) / 300_000) * 300_000;
    let ltx_list = store.list_prefix("fast-compact-gc/ltx/").unwrap();
    let mut bucket_idx = 0i64;
    let mut in_bucket = 0usize;
    for obj in &ltx_list {
        let Some(tx) = parse_txid_from_key(&obj.key) else {
            continue;
        };
        if tx <= 1 || tx > head_txid - 2 {
            continue;
        }
        // Bucket 2 intentionally gets only 1 frame to prove single-frame buckets never
        // cause a SkipPast(1) re-download storm!
        let bucket_size = if bucket_idx == 2 { 1 } else { 7 };
        let ts = base_bucket_ms + bucket_idx * 300_000 + (in_bucket as i64) * 1_000;
        in_bucket += 1;
        if in_bucket >= bucket_size {
            bucket_idx += 1;
            in_bucket = 0;
        }
        let raw = store.get_object(&obj.key).unwrap();
        let (hdr, pages) = decode_ltx_pages_with_key(&raw.body, None).unwrap();
        let map: BTreeMap<u32, Vec<u8>> = pages.into_iter().collect();
        let updated = encode_ltx_with_key(
            hdr.flags,
            hdr.page_size,
            hdr.commit_pages,
            hdr.min_txid,
            hdr.max_txid,
            ts,
            &map,
            None,
        )
        .unwrap();
        store.put_if_match(&obj.key, updated, &raw.etag).unwrap();
    }

    // Plant 10 extra historical snapshot generations (all inside 72h retention) + 5 superseded
    // `.lbp` boot packs to verify:
    //   1. `.lbp` boot packs are deleted immediately WITHOUT triggering Pass 3A/3B L0 scans.
    //   2. Snapshot chunk retention check uses O(log N) <= 2 Range GETs (1 GET fast path!).
    for snap_gen in 1..=10u64 {
        let dummy_hdr = encode_ltx_entries_with_key(
            LTX_FLAG_SNAPSHOT,
            4096,
            1,
            1,
            snap_gen,
            now_ms - 60_000,
            &[(1, vec![0u8; 4096])],
            None,
        )
        .unwrap();
        store
            .put_object(
                &format!("fast-compact-gc/snapshots/c00000000-{snap_gen:016x}-old{snap_gen}.ltx"),
                dummy_hdr,
            )
            .unwrap();
    }
    for snap_gen in 1..=5u64 {
        store
            .put_object(
                &format!("fast-compact-gc/snapshots/boot-{snap_gen:016x}-old{snap_gen}.lbp"),
                b"LBP1dummy".to_vec(),
            )
            .unwrap();
    }

    mem.gets.store(0, Ordering::Relaxed);
    mem.ranges.store(0, Ordering::Relaxed);
    let gc = gc_and_rollup_ltx_history_with_config(
        &store,
        "fast-compact-gc/ltx/",
        "fast-compact-gc/snapshots/",
        &m3,
        Some(&[]),
        head_txid - 2,
        72 * 3_600,
        None,
        true,
        false,
        RollupConfig {
            l1_window: 64,
            l1_bucket_secs: 300,
            l1_min_age_secs: 300,
            l2_window: 16,
            l2_bucket_secs: 3_600,
            l2_min_age_secs: 3_600,
            skip_branch_pin_protection: false,
            another_database: false,
        },
    )
    .unwrap();

    // All 5 superseded `.lbp` boot packs deleted while all 10 <72h snapshot chunks preserved!
    assert!(
        gc.deleted_snapshot_files >= 5,
        "expected >=5 superseded .lbp boot packs deleted, got {}",
        gc.deleted_snapshot_files
    );
    // Multi-bucket Pass 2A rolled up dozens of L0 frames in ONE single pass!
    assert!(
        gc.rolled_up_ltx_files >= 50,
        "expected multi-bucket Pass 2A to roll up >=50 L0s in one pass, got {}",
        gc.rolled_up_ltx_files
    );
    // Phase 3 MUST NOT have scanned all 10 snapshot generations sequentially or triggered Pass 3B!
    let ranges_used = mem.ranges.load(Ordering::Relaxed);
    assert!(
        ranges_used <= 12,
        "expected O(1)/O(log N) Range GETs in GC (<=12), got {ranges_used}"
    );
    // Verify full LTX chain & fresh reader integrity!
    assert_eq!(db.verify_ltx_chain().unwrap(), head_txid);
    let fresh =
        S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("fast-compact-gc"))
            .unwrap();
    let ic: String = fresh
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ic, "ok");
    let cnt: i64 = fresh
        .conn()
        .query_row("SELECT COUNT(*) FROM docs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 168);
}

/// Holds the first read of an uploaded transaction until the test lets it go on, and can be down.
struct SlowRefreshStore {
    mem: Arc<MemStore>,
    gate: Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    down: AtomicBool,
    /// How long each LIST takes, in ms.
    slow: AtomicU64,
    lists: AtomicUsize,
}

impl SlowRefreshStore {
    fn new(mem: Arc<MemStore>) -> Arc<Self> {
        Arc::new(Self { mem, gate: Mutex::new(None), down: AtomicBool::new(false), slow: AtomicU64::new(0), lists: AtomicUsize::new(0) })
    }

    fn takes(&self, ms: u64) {
        self.slow.store(ms, Ordering::SeqCst);
    }

    fn up(&self, key: &str) -> Result<&MemStore, S3Error> {
        if self.down.load(Ordering::SeqCst) {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "down".into() });
        }
        if key.contains("/ltx/0")
            && let Some((listed, go_on)) = self.gate.lock().take()
        {
            listed.send(()).unwrap();
            go_on.recv().unwrap();
        }
        Ok(&self.mem)
    }
}

impl BlockingObjectStore for SlowRefreshStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.up(key)?.get_object(key)
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.up(key)?.get_range(key, start, end_inclusive)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.up("")?.put_object(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.up("")?.put_if_none_match(key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.up("")?.put_if_match(key, body, etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.up("")?.delete_object(key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.up("")?.list_prefix(prefix)
    }
    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ListedObject>, S3Error> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(self.slow.load(Ordering::SeqCst)));
        self.up("")?.list_prefix_after(prefix, start_after)
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.mem.metrics_snapshot()
    }
    fn reset_metrics(&self) {}
    /// A bucket of its own: what a query remembers about one mustn't disturb other tests.
    fn bucket_scope(&self) -> Option<String> {
        Some(format!("{self:p}"))
    }
}

fn open_with_lease(store: Arc<dyn BlockingObjectStore>) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("old-refresh");
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0;
    opts.write_lease = true;
    opts.write_lease_ttl_ms = 60_000; // must not end during the test
    let db = S3SqliteDb::open_with_store(store, opts).unwrap();
    db.conn().busy_timeout(Duration::ZERO).unwrap();
    db
}

fn insert(db: &S3SqliteDb, who: &str) -> bool {
    db.conn().execute("INSERT INTO t VALUES (?1)", [who]).is_ok()
}

fn rows(db: &S3SqliteDb) -> rusqlite::Result<String> {
    let sql = "SELECT group_concat(who, ' ') FROM (SELECT who FROM t ORDER BY rowid)";
    db.conn().query_row(sql, [], |r| r.get(0))
}

/// B's background refresh lists the bucket and sees `a1`. Then A uploads `a2` and gives the write
/// lease back, B takes it and sees that it has to catch up. Only then does the refresh end, without `a2`.
/// Returns B, its view of the bucket, and a second connection of the same process, which has been
/// reading all along if `reading`.
fn refresh_from_before_the_claim(reading: bool) -> (Arc<SlowRefreshStore>, S3SqliteDb, Connection) {
    let mem = Arc::new(MemStore::default());
    let (listed, has_listed) = std::sync::mpsc::channel();
    let (go_on, may_go_on) = std::sync::mpsc::channel();
    let slow = SlowRefreshStore::new(Arc::clone(&mem));
    let a = open_with_lease(mem);
    a.conn().execute_batch("CREATE TABLE t (who TEXT)").unwrap();
    a.flush().unwrap();
    let b = open_with_lease(Arc::clone(&slow) as Arc<dyn BlockingObjectStore>);
    assert_eq!(b.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)), Ok(0));
    let reader = b.open_pooled_conn().unwrap();
    if reading {
        reader.execute_batch("BEGIN; SELECT * FROM t").unwrap();
    }

    assert!(insert(&a, "a1"));
    a.flush().unwrap();
    *slow.gate.lock() = Some((listed, may_go_on));
    let inner = Arc::clone(&b.state.inner);
    let refresh = std::thread::spawn(move || {
        run_background_catch_up(inner, Arc::new(AtomicBool::new(true)))
    });
    has_listed.recv().unwrap();
    assert!(insert(&a, "a2"));
    a.flush().unwrap();
    a.release_write_lease();
    assert!(!insert(&b, "b") && b.holds_write_lease(), "B takes the lease and sees that it has to catch up");
    go_on.send(()).unwrap();
    refresh.join().unwrap();
    (slow, b, reader)
}

/// B writes and uploads, and every commit is there for somebody who opens the database afterwards.
fn writes_and_loses_nothing(bucket: &SlowRefreshStore, b: &S3SqliteDb, all: &str) {
    // SQLite may be told to reread its cache first, so this can take a few tries.
    assert!((0..5).any(|_| insert(b, "b")), "B may write");
    b.flush().expect("B's acknowledged commit was thrown away");
    assert_eq!(rows(&open_with_lease(Arc::clone(&bucket.mem) as Arc<dyn BlockingObjectStore>)).unwrap(), all);
}

/// If B took the old refresh for catching up, it would write on an old state, and its own
/// acknowledged commit would be refused by S3 and thrown away.
#[test]
fn a_refresh_that_began_before_the_lease_was_claimed_is_not_a_catch_up() {
    let (bucket, b, _) = refresh_from_before_the_claim(false);
    writes_and_loses_nothing(&bucket, &b, "a1 a2 b");
}

#[test]
fn after_an_old_refresh_a_process_that_only_reads_needs_one_query_to_catch_up() {
    let (_bucket, b, _) = refresh_from_before_the_claim(false);
    assert_eq!(rows(&b).unwrap(), "a1 a2");
    assert!(!b.was_fenced());
}

/// While queries overlap, nothing may change what they read, so B can't catch up and can't write.
/// They go on reading, and the first moment without a query is enough.
#[test]
fn after_an_old_refresh_overlapping_queries_do_not_keep_writers_out_for_good() {
    let (bucket, b, mut reader) = refresh_from_before_the_claim(true);
    let mut next = b.open_pooled_conn().unwrap();
    for _ in 0..20 {
        next.execute_batch("BEGIN; SELECT * FROM t").unwrap();
        reader.execute_batch("COMMIT").unwrap();
        assert!(!insert(&b, "b"), "a query is still reading the old state");
        std::mem::swap(&mut reader, &mut next);
    }
    reader.execute_batch("COMMIT").unwrap();
    writes_and_loses_nothing(&bucket, &b, "a1 a2 b");
}

/// The same handle goes on when the bucket is back, and it acknowledges nothing until then.
#[test]
fn after_an_old_refresh_a_bucket_that_was_down_is_enough_to_go_on() {
    let (bucket, b, _) = refresh_from_before_the_claim(false);
    bucket.down.store(true, Ordering::SeqCst);
    for _ in 0..3 {
        assert!(rows(&b).map_or(true, |r| r == "a1"), "the last good version or an error");
        assert!(!insert(&b, "b"));
    }
    bucket.down.store(false, Ordering::SeqCst);
    assert_eq!(rows(&b).unwrap(), "a1 a2");
    writes_and_loses_nothing(&bucket, &b, "a1 a2 b");
}

#[test]
fn after_an_old_refresh_a_lost_lease_can_be_had_again() {
    let (bucket, b, _) = refresh_from_before_the_claim(false);
    bucket.mem.delete_object("old-refresh/write_lock.json").unwrap();
    let c = open_with_lease(Arc::clone(&bucket.mem) as Arc<dyn BlockingObjectStore>);
    assert!(insert(&c, "c"));
    c.flush().unwrap();
    b.poll_write_lease_once();
    assert!(!b.holds_write_lease());
    assert!(!insert(&b, "b"), "C has the lease, B asks for it");
    c.release_write_lease();
    writes_and_loses_nothing(&bucket, &b, "a1 a2 c b");
}

/// What a shutdown does for each database.
#[test]
fn after_an_old_refresh_a_shutdown_still_gives_the_lease_back() {
    let (bucket, b, _) = refresh_from_before_the_claim(false);
    assert!(!drain_all_staged_unlocked(&b.state.inner, false).unwrap(), "nothing is waiting");
    release_write_lease_unlocked(&b.state.inner);
    let c = open_with_lease(Arc::clone(&bucket.mem) as Arc<dyn BlockingObjectStore>);
    assert!(insert(&c, "c"), "C needn't wait for the lease to end");
    c.flush().unwrap();
    c.release_write_lease();
    writes_and_loses_nothing(&bucket, &b, "a1 a2 c b");
}

/// Without the lease nobody looks in the background, so with `refresh_ms=100` a look is overdue after a second.
const A_PAUSE: Duration = Duration::from_millis(1_100);
const AT_ONCE: Duration = Duration::from_millis(500);

/// Reads `a1` in this database. Then somebody else writes `a2`.
fn reader(bucket: &Arc<SlowRefreshStore>, name: &str) -> S3SqliteDb {
    let other = S3SqliteDb::open_with_store(Arc::clone(&bucket.mem) as Arc<dyn BlockingObjectStore>, S3VfsOptions::new(name)).unwrap();
    other.conn().execute_batch("CREATE TABLE t (who TEXT); INSERT INTO t VALUES ('a1')").unwrap();
    let mut opts = S3VfsOptions::new(name);
    (opts.sync_mode, opts.auto_refresh_on_lock, opts.refresh_interval_ms) = (SyncMode::Batched, true, 100);
    opts.flush_interval_ms = 0;
    let db = S3SqliteDb::open_with_store(Arc::clone(bucket) as Arc<dyn BlockingObjectStore>, opts).unwrap();
    assert_eq!(rows(&db).unwrap(), "a1");
    // On a full machine, this query is late, and begins a look in the background. If that one saw `a2`, a test in which the bucket is down
    // next would need a page that nobody has loaded.
    while db.state.inner.lock().refresh_in_flight.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(insert(&other, "a2"));
    db
}

/// Several databases that nobody has used for [`A_PAUSE`].
fn after_a_pause(databases: usize) -> (Arc<SlowRefreshStore>, Vec<S3SqliteDb>) {
    let bucket = SlowRefreshStore::new(Arc::new(MemStore::default()));
    let dbs = (0..databases).map(|i| reader(&bucket, &format!("pause-{i}"))).collect();
    std::thread::sleep(A_PAUSE);
    (bucket, dbs)
}

/// What the query says, and how long it took.
fn asks(db: &S3SqliteDb) -> (String, Duration) {
    let began = Instant::now();
    (rows(db).unwrap(), began.elapsed())
}

fn catches_up(db: &S3SqliteDb) {
    let until = Instant::now() + Duration::from_secs(20);
    while rows(db).unwrap() != "a1 a2" {
        assert!(Instant::now() < until, "it doesn't catch up");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// It got a version as old as the pause, and only the second query saw what others had written meanwhile.
#[test]
fn the_first_query_after_a_pause_sees_what_others_have_written() {
    let (bucket, dbs) = after_a_pause(2);
    assert_eq!(asks(&dbs[0]).0, "a1 a2");
    // A new connection gets what the open one has.
    assert_eq!(dbs[1].open_pooled_conn().unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get(0)), Ok(2));
    // And after the next pause again.
    let other = S3SqliteDb::open_with_store(Arc::clone(&bucket.mem) as Arc<dyn BlockingObjectStore>, S3VfsOptions::new("pause-1")).unwrap();
    assert!(insert(&other, "a3"));
    std::thread::sleep(A_PAUSE);
    assert_eq!(asks(&dbs[1]).0, "a1 a2 a3");
    dbs[0].conn().execute_batch("PRAGMA litebucket_catch_up").unwrap();
    assert!(!dbs[0].state.inner.lock().look_is_overdue(), "that was a look, too");
}

/// While we have the lease, nobody looks for others. So a look that has failed in an outage before stays the last one for as long as the app
/// writes, and it says nothing about the bucket of today.
#[test]
fn after_a_commit_without_an_answer_an_old_failure_does_not_count() {
    let store = Arc::new(CommitPutFaultStore::new(Arc::new(MemStore::default())));
    let mut opts = S3VfsOptions::new("no-answer");
    (opts.sync_mode, opts.write_lease, opts.flush_interval_ms) = (SyncMode::Batched, true, 0);
    (opts.auto_refresh_on_lock, opts.refresh_interval_ms) = (true, 60_000);
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t(v)").unwrap();
    db.flush().unwrap();
    db.state.inner.lock().look_failed = true;
    store.arm(1, 1);
    db.conn().execute("INSERT INTO t VALUES (zeroblob(400000))", []).unwrap_err();
    assert!(db.state.inner.lock().look_is_overdue(), "the next read waits for a new one");
    assert_eq!(db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)), Ok(0));
    assert!(!db.state.inner.lock().fenced, "and with that, it can write again");
}

#[test]
fn a_look_is_overdue_after_ten_times_refresh_ms_and_a_second_at_least() {
    let (_bucket, dbs) = after_a_pause(1);
    let mut g = dbs[0].state.inner.lock();
    for (refresh_ms, pause) in [(1, 1_000), (100, 1_000), (500, 5_000)] {
        g.refresh_interval_ms = refresh_ms;
        for (ago, overdue) in [(pause - 300, false), (pause, true)] {
            g.looked_at = Instant::now().checked_sub(Duration::from_millis(ago));
            assert_eq!(g.look_is_overdue(), overdue, "refresh_ms={refresh_ms}, {ago} ms ago");
        }
    }
}

/// After a quiet night, all databases can be asked at once. In the queue with its four threads, most would get their look too late.
#[test]
fn after_a_pause_each_of_many_databases_looks_at_once_and_only_once() {
    let (bucket, dbs) = after_a_pause(30);
    let conns: Vec<_> = dbs.iter().flat_map(|db| (0..3).map(|_| db.open_pooled_conn().unwrap())).collect();
    let pause = || {
        for db in &dbs {
            let mut g = db.state.inner.lock();
            let ago = Instant::now().checked_sub(Duration::from_secs(20));
            // Longer than the look takes: after it, no query starts another one.
            (g.refresh_interval_ms, g.looked_at, g.last_refresh) = (1_000, ago, ago);
        }
    };
    pause();
    bucket.takes(300);
    let (before, began) = (bucket.lists.load(Ordering::SeqCst), Instant::now());
    std::thread::scope(|threads| {
        for conn in conns {
            threads.spawn(move || assert_eq!(conn.query_row("SELECT count(*) FROM t", [], |r| r.get(0)), Ok(2)));
        }
    });
    assert!(began.elapsed() < Duration::from_millis(2_000), "{:?}", began.elapsed());
    assert_eq!(bucket.lists.load(Ordering::SeqCst), before + 30, "one look for three queries");
    // Now there is nothing new.
    bucket.takes(0);
    pause();
    dbs.iter().for_each(|db| assert_eq!(asks(db).0, "a1 a2"));
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(bucket.lists.load(Ordering::SeqCst), before + 60, "and none in the background after it");
}

/// The bucket doesn't answer. Each database used to wait for a second of its own, one after the other. Now it's one second for all.
#[test]
fn with_a_silent_bucket_one_query_waits_for_a_second_and_no_other_database() {
    let (bucket, dbs) = after_a_pause(30);
    bucket.takes(5_000);
    let (seen, first) = asks(&dbs[0]);
    assert!(seen == "a1" && (900..4_000).contains(&first.as_millis()), "{seen} after {first:?}");
    for db in dbs.iter().chain(&dbs[..1]) {
        let (seen, took) = asks(db);
        assert!(seen == "a1" && took < AT_ONCE, "{seen} after {took:?}");
    }
    // It's back. Until a look has had an answer again, a first query can be old once more, but not for long.
    bucket.takes(0);
    dbs.iter().for_each(catches_up);
}

/// The bucket answers, but slowly. A query waited in vain, the answer came, and after the next pause it all began again.
#[test]
fn a_look_that_takes_too_long_holds_up_only_one_query() {
    let (bucket, dbs) = after_a_pause(1);
    bucket.takes(1_300);
    assert!(asks(&dbs[0]).1 >= Duration::from_millis(900));
    for _ in 0..3 {
        std::thread::sleep(Duration::from_millis(1_500));
        let took = asks(&dbs[0]).1;
        assert!(took < AT_ONCE, "it waited again: {took:?}");
    }
    assert_eq!(asks(&dbs[0]).0, "a1 a2");
    bucket.takes(0);
    let until = Instant::now() + Duration::from_secs(20);
    while dbs[0].state.inner.lock().look_failed {
        assert!(Instant::now() < until, "no quick look");
        rows(&dbs[0]).unwrap();
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(A_PAUSE);
    assert!(dbs[0].state.inner.lock().look_is_overdue(), "after a quick one, they wait again");
}

/// One that has been on its way for a while doesn't hold up an app that is in use. One that waits in the queue hasn't begun yet.
#[test]
fn nobody_waits_for_a_look_that_hangs_already() {
    let (bucket, dbs) = after_a_pause(1);
    let long_ago = Instant::now().checked_sub(Duration::from_secs(3));
    {
        let mut g = dbs[0].state.inner.lock();
        g.look_began = long_ago; // that was the one before
        assert!(g.begins_a_look() && !g.begins_a_look());
    }
    assert!(asks(&dbs[0]).1 >= Duration::from_millis(900));
    looks_fail().lock().remove(&bucket.bucket_scope());
    dbs[0].state.inner.lock().look_began = long_ago;
    assert!(asks(&dbs[0]).1 < AT_ONCE);
}

/// In an outage, reading goes on without waiting. The first look that gets an answer again is enough.
#[test]
fn after_a_look_that_failed_no_query_waits() {
    let (bucket, dbs) = after_a_pause(2);
    bucket.down.store(true, Ordering::SeqCst);
    assert_eq!(asks(&dbs[0]).0, "a1");
    assert!(dbs[0].state.inner.lock().look_failed);
    looks_fail().lock().remove(&bucket.bucket_scope());
    assert!(!dbs[0].state.inner.lock().look_is_overdue(), "this database knows it by itself");
    assert!(dbs[1].state.inner.lock().look_is_overdue());
    assert_eq!(asks(&dbs[1]).0, "a1");
    bucket.down.store(false, Ordering::SeqCst);
    dbs.iter().for_each(catches_up);
}

/// Another version can't take the place of this one while somebody reads or writes, or while commits wait for their upload.
#[test]
fn nobody_waits_for_a_look_that_would_change_nothing() {
    let (bucket, dbs) = after_a_pause(3);
    bucket.takes(5_000);
    for (db, begin) in dbs.iter().zip(["BEGIN; SELECT * FROM t", "BEGIN IMMEDIATE", "INSERT INTO t VALUES ('mine')"]) {
        let conn = db.open_pooled_conn().unwrap();
        db.state.inner.lock().looked_at = Some(Instant::now());
        conn.execute_batch(begin).unwrap();
        db.state.inner.lock().looked_at = Instant::now().checked_sub(A_PAUSE);
        assert!(!db.state.inner.lock().look_is_overdue(), "{begin}");
        assert!(asks(db).1 < AT_ONCE, "{begin}");
    }
    bucket.takes(0);
}

/// Nobody else has written meanwhile, so an app that is alone with its lease never waits.
#[test]
fn whoever_has_the_lease_needs_no_look_after_a_pause() {
    let mut opts = S3VfsOptions::new("mine");
    (opts.sync_mode, opts.auto_refresh_on_lock, opts.refresh_interval_ms) = (SyncMode::Batched, true, 100);
    (opts.write_lease, opts.write_lease_ttl_ms) = (true, 60_000);
    let db = S3SqliteDb::open_with_store(SlowRefreshStore::new(Arc::new(MemStore::default())), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t (who TEXT)").unwrap();
    db.flush().unwrap();
    std::thread::sleep(A_PAUSE);
    let mut g = db.state.inner.lock();
    assert!(g.lease_held_until.is_some() && !g.look_is_overdue());
    g.lease_held_until = None;
    assert!(g.look_is_overdue());
}

/// Another thread may open a database just when the process ends. Whoever looks for open databases first, and says only
/// then that the process ends, misses its commits. The process that ends is a child of this test.
#[test]
fn the_end_of_a_process_is_announced_before_the_look_for_open_databases() {
    const CHILD: &str = "LITEBUCKET_TEST_THE_END";
    const NAME: &str = "vfs::tests::the_end_of_a_process_is_announced_before_the_look_for_open_databases";
    if std::env::var_os(CHILD).is_none() {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        let out = child.args(["--exact", NAME, "--nocapture"]).env(CHILD, "1").output().unwrap();
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(said.contains("announced: true"), "{said}{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(out.status.code(), Some(3), "{said}");
        return;
    }
    let mut opts = S3VfsOptions::new("the-end");
    opts.sync_mode = SyncMode::Batched;
    opts.write_lease = true;
    drop(S3SqliteDb::open_with_store(Arc::new(MemStore::default()), opts).unwrap());
    let (locked, is_locked) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let list = open_dbs().lock(); // the look has to wait
        locked.send(()).unwrap();
        let until = Instant::now() + Duration::from_secs(5);
        while !is_draining() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(1));
        }
        println!("announced: {}", is_draining());
        drop(list);
    });
    is_locked.recv().unwrap();
    std::process::exit(3);
}

/// A forked child gets the parent's lock as it was, and nobody there gives it back. SQLite has such
/// locks too. And a child keeps the file locks of other tests for a moment, even if it only starts a
/// program. So nothing may run beside this test: CI runs it by its name.
#[cfg(unix)]
#[test]
#[ignore = "forks, so it must run alone"]
fn an_inherited_connection_never_waits_for_a_lock_of_the_parent() {
    let mem = Arc::new(MemStore::default());
    let open = || {
        let mut opts = S3VfsOptions::new("inherited");
        opts.sync_mode = SyncMode::Strict;
        S3SqliteDb::open_with_store(Arc::clone(&mem) as Arc<dyn BlockingObjectStore>, opts).unwrap()
    };
    let db = open();
    db.conn().execute_batch("CREATE TABLE t (who TEXT); BEGIN; INSERT INTO t VALUES ('db')").unwrap();
    open().conn().execute_batch("INSERT INTO t VALUES ('rival')").unwrap();
    // The transaction stays open, and COMMIT goes straight to the sync when it is run again.
    db.conn().execute_batch("COMMIT").unwrap_err();
    assert!(!db.conn().is_autocommit());

    let held = db.state.inner.lock();
    // SAFETY: the child only uses `db`, and exits without unwinding or running exit handlers.
    let status = unsafe {
        let pid = libc::fork();
        if pid == 0 {
            libc::alarm(10); // ends the child if it hangs
            let refused = ["COMMIT", "PRAGMA litebucket_flush"].map(|sql| db.conn().execute_batch(sql).is_err());
            let file = main_file(db.conn()).unwrap().0 as *mut S3MainFile;
            (*file).synced_after_failure = true;
            let mut arg = 0u8;
            let controls = [ffi::SQLITE_FCNTL_SYNC, ffi::SQLITE_FCNTL_COMMIT_PHASETWO]
                .map(|op| main_file_control(file.cast(), op, (&raw mut arg).cast()) != ffi::SQLITE_OK);
            libc::_exit(if refused == [true; 2] && controls == [true; 2] { 0 } else { 1 });
        }
        let mut status = 0;
        assert_eq!(libc::waitpid(pid, &mut status, 0), pid);
        status
    };
    drop(held);
    assert!(!libc::WIFSIGNALED(status), "the child waited for the parent's lock");
    assert_eq!(libc::WEXITSTATUS(status), 0, "the child was not refused");
}

/// SQLite names a super-journal only in the first phase of a COMMIT. If we refuse it there, no `xSync` follows, and the next one can be the end
/// of a rollback.
#[test]
fn a_super_journal_that_was_refused_does_not_count_for_the_next_sync() {
    let db = open_no_wal(&Arc::new(MemStore::default()), SyncMode::Strict);
    db.conn().execute_batch("CREATE TABLE t (v)").unwrap();
    let file = main_file(db.conn()).unwrap().0 as *mut S3MainFile;
    let mut name = *b"super-journal\0";
    // SAFETY: the connection is open, and nobody else uses its file.
    let says = |name: *mut c_void| unsafe { (main_file_control(file.cast(), ffi::SQLITE_FCNTL_SYNC, name), (*file).has_super_journal) };
    db.state.inner.lock().failed_sync_in_txn = true;
    assert_eq!(says(name.as_mut_ptr().cast()), (ffi::SQLITE_IOERR_FSYNC, true));
    db.state.inner.lock().failed_sync_in_txn = false;
    assert_eq!(says(ptr::null_mut()), (ffi::SQLITE_OK, false));
}

/// Closed in the middle of a transaction that others have overtaken: the next connection can get the same address, and has nothing to do with it.
/// SQLite gives its locks back before it closes a file, also if a statement was still open. A VFS on top of ours may not.
#[test]
fn a_closed_connection_leaves_no_mark_behind() {
    unsafe extern "C" {
        /// Python and Node close with this one: with an open statement, the connection stays until that is gone, too.
        fn sqlite3_close_v2(db: *mut ffi::sqlite3) -> c_int;
    }
    for without_unlock in [false, true] {
        let db = open_no_wal(&Arc::new(MemStore::default()), SyncMode::Strict);
        db.conn().execute_batch("CREATE TABLE t (v); INSERT INTO t VALUES (1), (2)").unwrap();
        let conn = db.open_pooled_conn().unwrap();
        conn.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (3)").unwrap();
        {
            let mut g = db.state.inner.lock();
            g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1); // as if others had written
        }
        conn.execute_batch("COMMIT").unwrap_err();
        // SAFETY: `conn` is never used again, and nobody else uses its file.
        let address = unsafe {
            let raw = conn.handle();
            assert!(overtaken_connections().lock().contains(&(raw as usize)));
            let mut statement = ptr::null_mut();
            assert_eq!(ffi::sqlite3_prepare_v2(raw, c"SELECT v FROM t".as_ptr(), -1, &mut statement, ptr::null_mut()), ffi::SQLITE_OK);
            assert_eq!(ffi::sqlite3_step(statement), ffi::SQLITE_ROW);
            if without_unlock {
                main_close(main_file(&conn).unwrap().0.cast());
                assert!(!overtaken_connections().lock().contains(&(raw as usize)), "nobody comes to take it away any more");
            }
            std::mem::forget(conn);
            assert_eq!(sqlite3_close_v2(raw), ffi::SQLITE_OK);
            ffi::sqlite3_finalize(statement);
            raw as usize
        };
        assert!(!overtaken_connections().lock().contains(&address), "without unlock: {without_unlock}");
        // Usually the first one gets the address. All of them stay open, so if it doesn't, a later one can. (Or another test has it.)
        let mut others = vec![db.open_pooled_conn().unwrap()];
        while others.len() < 200 && unsafe { others.last().unwrap().handle() } as usize != address {
            others.push(db.open_pooled_conn().unwrap());
        }
        let same = others.last().unwrap();
        same.execute_batch("INSERT INTO t VALUES (4)").unwrap_or_else(|e| panic!("without unlock: {without_unlock}: {e}"));
        assert_eq!(same.query_row("SELECT group_concat(v) FROM t", [], |r| r.get::<_, String>(0)).unwrap(), "1,2,4");
    }
}

/// Everything is put back after a failed COMMIT, and the next one is right to say OK. The connection still has its lock, and goes on in the state
/// it knows. If that was out of date already, it stays out of date, and its next COMMIT is refused. No SQL gets there: nobody loads a newer
/// version while somebody has the lock.
#[test]
fn a_writer_that_was_out_of_date_stays_so_when_everything_is_put_back() {
    for behind in [0, 1] {
        let db = open_no_wal(&Arc::new(MemStore::default()), SyncMode::Strict);
        db.conn().execute_batch("CREATE TABLE t (v); BEGIN IMMEDIATE").unwrap();
        let file = main_file(db.conn()).unwrap().0 as *mut S3MainFile;
        {
            let mut g = db.state.inner.lock();
            assert_eq!(g.writer_owner, Some(file as usize));
            g.pager_reset_gen += behind;
        }
        // SAFETY: the connection is open, and nobody else uses its file.
        let said = unsafe {
            (*file).synced_after_failure = true;
            main_file_control(file.cast(), ffi::SQLITE_FCNTL_COMMIT_PHASETWO, ptr::null_mut())
        };
        let g = db.state.inner.lock();
        assert_eq!(said, ffi::SQLITE_NOTFOUND, "it says OK");
        assert_eq!(g.writer_base_reset_gen == Some(g.pager_reset_gen), behind == 0, "{behind} versions behind");
    }
}

const WAL: &str = "PRAGMA journal_mode = WAL";
const EXCLUSIVE: &str = "PRAGMA locking_mode = EXCLUSIVE";
/// SQLite's page 1 can be smaller than one of ours, or as large as several.
const PAGE_SIZES: [u32; 6] = [512, 1024, 2048, 4096, 8192, 65536];

fn open_no_wal(bucket: &Arc<MemStore>, sync_mode: SyncMode) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("no-wal");
    (opts.sync_mode, opts.flush_interval_ms) = (sync_mode, 0);
    S3SqliteDb::open_with_store(Arc::clone(bucket) as Arc<dyn BlockingObjectStore>, opts).unwrap()
}

/// The rows that somebody else finds, and the two bytes in the header that say WAL. That one also has to be able to write.
fn others_find(bucket: &Arc<MemStore>) -> (Vec<i64>, [u8; 2]) {
    let db = open_no_wal(bucket, SyncMode::Strict);
    let mode = db.state.inner.lock().read_page(1).unwrap()[18..20].try_into().unwrap();
    let mut rows = db.conn().prepare("SELECT id FROM t ORDER BY id").expect("nobody can open it any more");
    let rows = rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    assert_eq!(db.conn().query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");
    (rows, mode)
}

/// Each COMMIT that says OK has to be in the bucket, in strict mode at once.
fn saves_what_it_writes(bucket: &Arc<MemStore>, conn: &Connection, table: &str, what: &str) {
    let first = others_find(bucket).0.len() as i64 + 1;
    for id in first..first + 3 {
        conn.execute_batch(&format!("INSERT INTO {table} VALUES({id}); PRAGMA litebucket_flush")).unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(others_find(bucket), ((1..=id).collect(), [1, 1]), "{what}");
    }
}

fn journal_mode(conn: &Connection, sql: &str) -> String {
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

/// As the packages open it: with the write lease, and compactions in the background.
fn open_as_ruby_does(bucket: &Arc<MemStore>) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("no-wal");
    (opts.sync_mode, opts.write_lease, opts.flush_interval_ms, opts.refresh_interval_ms) = (SyncMode::Batched, true, 100, 500);
    (opts.compact_every_txids, opts.async_compact, opts.retain_txids, opts.auto_refresh_on_lock) = (16, true, 32, true);
    S3SqliteDb::open_with_store(Arc::clone(bucket) as Arc<dyn BlockingObjectStore>, opts).unwrap()
}

/// With exclusive locking, SQLite needs no shared memory for a WAL. In our VFS, it would only be in memory.
#[test]
fn there_is_no_wal_in_whatever_order_it_is_asked_for() {
    let orders: [&[&str]; 8] = [
        &[EXCLUSIVE, WAL],
        &[WAL, EXCLUSIVE],
        &[WAL, EXCLUSIVE, WAL, WAL],
        &[EXCLUSIVE, "SELECT 'delete' FROM t", WAL],
        &[EXCLUSIVE, "INSERT INTO t VALUES(2) RETURNING 'delete'", WAL],
        &["PRAGMA main.locking_mode = 'exclusive'", "PRAGMA main.journal_mode('wal')"],
        &[EXCLUSIVE, "PRAGMA locking_mode", "PRAGMA locking_mode = nonsense", "PRAGMA journal_mode = w"],
        &["PRAGMA locking_mode = NORMAL", WAL, EXCLUSIVE, WAL],
    ];
    type Open = fn(&Arc<MemStore>) -> S3SqliteDb;
    let ways: [(&str, Open); 3] = [
        ("strict", |bucket| open_no_wal(bucket, SyncMode::Strict)),
        ("batched", |bucket| open_no_wal(bucket, SyncMode::Batched)),
        ("as Ruby does", open_as_ruby_does),
    ];
    for (way, open) in ways {
        for order in orders {
            let bucket = Arc::new(MemStore::default());
            let db = open(&bucket);
            db.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); PRAGMA litebucket_flush").unwrap();
            for sql in order {
                let said = journal_mode(db.conn(), sql);
                assert!(sql.contains("locking_mode") || said == "delete", "{order:?}: {sql} says {said}");
            }
            db.flush().unwrap();
            saves_what_it_writes(&bucket, db.conn(), "t", &format!("{way}, {order:?}"));
            // Enough for a compaction, where there are any.
            for id in 1_000..1_020 {
                db.conn().execute_batch(&format!("INSERT INTO t VALUES({id})")).unwrap();
            }
            db.flush().unwrap();
            assert_eq!(others_find(&bucket).0.iter().filter(|id| **id >= 1_000).count(), 20, "{way}, {order:?}");
            assert_eq!(journal_mode(db.conn(), "PRAGMA journal_mode"), "delete");
        }
    }
}

#[test]
fn asking_for_a_wal_keeps_the_journal_mode_that_was_set() {
    let bucket = Arc::new(MemStore::default());
    let db = open_no_wal(&bucket, SyncMode::Strict);
    db.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)").unwrap();
    for mode in ["truncate", "persist", "memory", "delete"] {
        db.conn().execute_batch(&format!("{EXCLUSIVE}; PRAGMA journal_mode = {mode}")).unwrap();
        assert_eq!(journal_mode(db.conn(), WAL), mode);
        saves_what_it_writes(&bucket, db.conn(), "t", mode);
    }
}

/// SQLite tells our VFS about a PRAGMA when it prepares it, and drivers keep prepared statements.
#[test]
fn a_statement_from_before_the_exclusive_locking_gets_no_wal() {
    for size in PAGE_SIZES {
        let bucket = Arc::new(MemStore::default());
        let db = open_no_wal(&bucket, SyncMode::Strict);
        db.conn().execute_batch(&format!("PRAGMA page_size = {size}; CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)")).unwrap();
        let mut kept = [(); 3].map(|_| db.conn().prepare(WAL).unwrap());
        assert_eq!(kept[0].query_row([], |r| r.get::<_, String>(0)).unwrap(), "delete");
        db.conn().execute_batch(EXCLUSIVE).unwrap();
        for (n, kept) in kept.iter_mut().enumerate() {
            let before = db.current_txid();
            // The first one was run before, so SQLite prepares it again. The next one fails, but the connection goes on.
            let failed = kept.query([]).unwrap().mapped(|_| Ok(())).any(|row| row.is_err());
            assert_eq!((failed, db.current_txid()), (n == 1, before), "statement {n}, pages of {size}");
            saves_what_it_writes(&bucket, db.conn(), "t", &format!("a kept statement, pages of {size}"));
        }
    }
}

/// The same with other connections of the process, and with one database for several of them.
#[test]
fn another_connection_gets_no_wal_either() {
    for shared in [false, true] {
        for ask in [[EXCLUSIVE, WAL], [WAL, EXCLUSIVE]] {
            let bucket = Arc::new(MemStore::default());
            let db = open_no_wal(&bucket, SyncMode::Strict);
            db.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)").unwrap();
            let cache = if shared { "shared" } else { "private" };
            let [a, b] = [0, 1].map(|_| {
                let name = format!("file:{}?vfs={VFS_NAME}&cache={cache}", db.reg_key);
                Connection::open(name).unwrap()
            });
            a.execute_batch(ask[0]).unwrap();
            let _ = b.execute_batch(&format!("{}; SELECT * FROM t", ask[1]));
            let _ = a.execute_batch(&format!("SELECT * FROM t; {WAL}"));
            let what = format!("cache={cache}, {ask:?}");
            let mut wrote = 0;
            for conn in [&a, &b] {
                let id = others_find(&bucket).0.len() as i64 + 1;
                let said = conn.execute_batch(&format!("INSERT INTO t VALUES({id})"));
                assert_eq!(others_find(&bucket), ((1..id + i64::from(said.is_ok())).collect(), [1, 1]), "{what}: {said:?}");
                wrote += usize::from(said.is_ok());
            }
            assert!(wrote > 0, "{what}: nobody can write");
        }
    }
}

/// SQLite only asks the VFS of the main database about a PRAGMA that names none.
#[test]
fn an_attached_database_gets_no_wal() {
    for (size, exclusive_first) in PAGE_SIZES.into_iter().flat_map(|size| [(size, false), (size, true)]) {
        let bucket = Arc::new(MemStore::default());
        let db = open_no_wal(&bucket, SyncMode::Strict);
        db.conn().execute_batch(&format!("PRAGMA page_size = {size}; CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)")).unwrap();
        let saves = |app: &Connection, what: &str| saves_what_it_writes(&bucket, app, "b.t", &format!("{what}, pages of {size}"));
        let app = Connection::open_in_memory().unwrap();
        let attach = format!("ATTACH 'file:{}?vfs={VFS_NAME}' AS b", db.reg_key);
        let order = if exclusive_first { [EXCLUSIVE, &attach] } else { [&attach, EXCLUSIVE] };
        order.iter().for_each(|sql| app.execute_batch(sql).unwrap());
        let before = db.current_txid();
        app.execute_batch(WAL).unwrap(); // It gives up after the first row, and the error comes behind that.
        assert_eq!(db.current_txid(), before, "the PRAGMA has made a commit");
        saves(&app, "attached");
        app.execute_batch("PRAGMA b.journal_mode = DELETE").unwrap();
        let mut ask = app.prepare(WAL).unwrap();
        assert!(ask.query([]).unwrap().mapped(|_| Ok(())).any(|row| row.is_err()), "it only said OK");
        saves(&app, "attached, and asked to the end");
        app.execute_batch("PRAGMA b.locking_mode = EXCLUSIVE; PRAGMA b.journal_mode = WAL").unwrap();
        saves(&app, "attached, and named");
    }
}

/// A file beside it still gets its WAL, also if the locking was exclusive for a while.
#[cfg(unix)]
#[test]
fn a_local_file_that_is_attached_can_have_a_wal() {
    let bucket = Arc::new(MemStore::default());
    let db = open_no_wal(&bucket, SyncMode::Strict);
    db.conn().execute_batch(&format!("{EXCLUSIVE}; CREATE TABLE t(id INTEGER PRIMARY KEY); PRAGMA locking_mode = NORMAL")).unwrap();
    let file = std::env::temp_dir().join(format!("litebucket-attached-{}.db", uuid::Uuid::new_v4()));
    db.conn().execute_batch(&format!("ATTACH 'file:{}?vfs=unix' AS f; {WAL}", file.display())).unwrap();
    assert_eq!(journal_mode(db.conn(), "PRAGMA f.journal_mode"), "wal");
    db.conn().execute_batch("DETACH f").unwrap();
    std::fs::remove_file(file).unwrap();
    saves_what_it_writes(&bucket, db.conn(), "t", "with a local file beside it");
}

/// An older version has left it in WAL mode, with the rows 1 and 2. This process had opened it before: in Rust, opening it later
/// fails already.
fn opened_before_it_said_wal(bucket: &Arc<MemStore>, store: Arc<dyn BlockingObjectStore>, opts: S3VfsOptions, size: u32) -> S3SqliteDb {
    let old = open_no_wal(bucket, SyncMode::Batched);
    let make = format!("PRAGMA page_size = {size}; CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); PRAGMA litebucket_flush");
    old.conn().execute_batch(&make).unwrap();
    let db = S3SqliteDb::open_with_store(store, opts).unwrap();
    loop {
        old.conn().execute_batch("INSERT OR REPLACE INTO t VALUES(2)").unwrap();
        // Another test can flush all databases of this process at any moment. Then the page is uploaded already, as it was.
        if let Some(page) = old.state.inner.lock().staged_pages.get_mut(&1) {
            page[18..20].fill(2);
            break;
        }
    }
    old.flush().unwrap();
    drop(old);
    db.state.inner.lock().catch_up_inner().unwrap(); // `db.catch_up` opens its connection again, and can't
    db
}

/// With older versions, the two bytes in the header got into the bucket. The app that did that may still be running, with commits
/// that are only in its memory. So nobody else opens the database, let alone writes to it. An app with the same settings does,
/// and after its first commit everybody can again. That is what the line on stderr advises.
#[test]
fn a_database_that_says_wal_opens_again_after_a_commit_with_exclusive_locking() {
    let bucket = Arc::new(MemStore::default());
    let faulty = Arc::new(CommitPutFaultStore::new(Arc::clone(&bucket)));
    let db = opened_before_it_said_wal(&bucket, Arc::clone(&faulty) as Arc<dyn BlockingObjectStore>, S3VfsOptions::new("no-wal"), 4096);

    let commits = || bucket.objects.read().keys().filter(|key| key.contains("/ltx/")).count();
    let before = commits();
    let normal = db.open_pooled_conn().unwrap();
    for sql in ["SELECT * FROM t", "INSERT INTO t VALUES(3)", "CREATE TABLE another(a)", "BEGIN IMMEDIATE"] {
        let said = normal.execute_batch(sql).unwrap_err().to_string();
        assert!(said.contains("unable to open database file"), "{sql}: {said}");
        let why = last_vfs_error().unwrap();
        assert!(why.starts_with("no-wal: ") && why.contains("WAL mode") && why.contains("stop it first"), "{sql}: {why}");
    }
    let mut opts = S3VfsOptions::new("no-wal");
    opts.sync_mode = SyncMode::Strict;
    let said = S3SqliteDb::open_with_store(Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>, opts).err().unwrap().to_string();
    assert!(said.contains("unable to open database file"), "{said}");
    assert_eq!(commits(), before, "somebody has written");

    // What the line advises. This app must not hear that it can't be opened.
    set_last_vfs_error("no reason");
    let same = db.open_pooled_conn().unwrap();
    same.execute_batch(EXCLUSIVE).unwrap();
    assert_eq!(last_vfs_error().unwrap(), "no reason");
    assert_eq!(journal_mode(&same, WAL), "delete");
    // A large rollback is no commit here, either.
    let many = "WITH i(n) AS (SELECT 10 UNION ALL SELECT n + 1 FROM i WHERE n < 5000) INSERT INTO t SELECT n FROM i";
    same.execute_batch(&format!("PRAGMA cache_size = 2; BEGIN; {many}; ROLLBACK")).unwrap();
    assert_eq!(commits(), before, "it uploads a rollback");
    // After a failed COMMIT, SQLite puts page 1 back as it was given it. That is no change that got lost.
    faulty.arm(1, usize::MAX);
    same.execute_batch("BEGIN; INSERT INTO t VALUES(3)").unwrap();
    same.execute_batch("COMMIT").unwrap_err();
    let _ = same.execute_batch("ROLLBACK");
    assert!(db.state.inner.lock().lost_pages.is_empty(), "page 1 counts as lost");
    faulty.arm(0, 0);
    same.execute_batch("INSERT INTO t VALUES(3)").unwrap();
    assert_eq!(others_find(&bucket), (vec![1, 2, 3], [1, 1]));
    saves_what_it_writes(&bucket, &same, "t", "a database that said WAL");
    // And now the locking mode can go.
    drop(same);
    normal.execute_batch("INSERT INTO t VALUES(7)").unwrap();
    assert_eq!(others_find(&bucket).0, (1..=7).collect::<Vec<_>>());
}

/// The app reads before it sets the locking, and goes on after the error, as scripts do. SQLite has page 1 in its cache then.
#[test]
fn an_app_that_reads_before_it_sets_the_locking_gets_out_of_wal_too() {
    let orders: [&[&str]; 3] = [&[WAL, EXCLUSIVE], &["SELECT * FROM t", EXCLUSIVE, WAL], &["BEGIN", "SELECT * FROM t", EXCLUSIVE]];
    for (n, (sync_mode, write_lease)) in [(SyncMode::Strict, true), (SyncMode::Batched, true), (SyncMode::Strict, false)].into_iter().enumerate() {
        for (m, order) in orders.into_iter().enumerate() {
            let size = PAGE_SIZES[(n * 3 + m) % 6];
            let what = format!("{sync_mode:?}, lease: {write_lease}, pages of {size}, {order:?}");
            let bucket = Arc::new(MemStore::default());
            let mut opts = S3VfsOptions::new("no-wal");
            (opts.sync_mode, opts.write_lease, opts.flush_interval_ms) = (sync_mode, write_lease, 0);
            let db = opened_before_it_said_wal(&bucket, Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>, opts, size);
            let (app, late) = (db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap());
            late.execute_batch("SELECT * FROM t").unwrap_err();
            let said: Vec<_> = order.iter().map(|sql| app.execute_batch(sql).is_ok()).collect();
            assert_eq!(said.iter().filter(|ok| !**ok).count(), 1, "{what}: {said:?}");
            app.execute_batch("INSERT INTO t VALUES(3)").unwrap_or_else(|e| panic!("{what}: {e}"));
            if !app.is_autocommit() {
                app.execute_batch("COMMIT").unwrap();
            }
            app.execute_batch("PRAGMA litebucket_flush").unwrap();
            assert_eq!(others_find(&bucket), (vec![1, 2, 3], [1, 1]), "{what}");
            saves_what_it_writes(&bucket, &app, "t", &what);
            drop(app);
            // This one has only seen the page from before. By now it's healthy, and it sets the locking in the middle of a query
            // and a transaction. Nothing has to be read again then.
            late.execute_batch("BEGIN").unwrap();
            let mut query = late.prepare("SELECT id FROM t").unwrap();
            let mut rows = query.query([]).unwrap();
            rows.next().unwrap().unwrap();
            late.execute_batch(EXCLUSIVE).unwrap();
            late.execute_batch("INSERT INTO t VALUES(7)").unwrap_or_else(|e| panic!("{what}, in a transaction: {e}"));
            while rows.next().unwrap().is_some() {}
            late.execute_batch("COMMIT; PRAGMA litebucket_flush").unwrap();
            assert_eq!(others_find(&bucket), ((1..=7).collect(), [1, 1]), "{what}");
        }
    }
}

/// An app that attaches the database after it has set the locking gets nowhere on its own. What the docs advise helps.
#[test]
fn an_app_that_attaches_a_database_that_says_wal_opens_it_once_directly() {
    for size in PAGE_SIZES {
        let bucket = Arc::new(MemStore::default());
        let mut opts = S3VfsOptions::new("no-wal");
        opts.sync_mode = SyncMode::Strict;
        let db = opened_before_it_said_wal(&bucket, Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>, opts, size);
        let app = Connection::open_in_memory().unwrap();
        app.execute_batch(EXCLUSIVE).unwrap();
        let starts = format!("ATTACH 'file:{}?vfs={VFS_NAME}' AS b; INSERT INTO b.t VALUES(3)", db.reg_key);
        let said = app.execute_batch(&starts).unwrap_err().to_string();
        assert!(said.contains("unable to open database"), "pages of {size}: {said}");

        let once = db.open_pooled_conn().unwrap();
        once.execute_batch("PRAGMA locking_mode = EXCLUSIVE; PRAGMA user_version;").unwrap();
        assert_eq!(once.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
        once.execute_batch("PRAGMA user_version = 0;").unwrap();
        drop(once);
        let _ = app.execute_batch("DETACH b");
        app.execute_batch(&starts).unwrap_or_else(|e| panic!("pages of {size}: {e}"));
        assert_eq!(others_find(&bucket), (vec![1, 2, 3], [1, 1]), "pages of {size}");
        saves_what_it_writes(&bucket, &app, "b.t", &format!("attached, pages of {size}"));
    }
}

/// After a COMMIT that failed. Only the very start of page 1 has numbers that every commit changes, and one of them says where the
/// database ends, if it's up to date.
#[test]
fn small_pages_are_compared_where_they_are() {
    let db = open_no_wal(&Arc::new(MemStore::default()), SyncMode::Strict);
    db.conn().execute_batch("PRAGMA page_size = 512; CREATE TABLE t(id INTEGER PRIMARY KEY); CREATE TABLE u(a)").unwrap();
    let mut g = db.state.inner.lock();
    let mut page = g.read_page(1).unwrap();
    for at in (0..4096).step_by(512) {
        let changed = |byte: usize| {
            let mut small = page[at..at + 512].to_vec();
            small[byte] ^= 1;
            small
        };
        assert!(g.has_piece(1, at, &page[at..at + 512]));
        assert_eq!(g.has_piece(1, at, &changed(27)), at == 0, "the change counter, at {at}");
        assert!(!g.has_piece(1, at, &changed(31)), "the number of pages, at {at}");
        assert!(!g.has_piece(1, at, &changed(511)), "the last byte, at {at}");
    }
    assert_eq!(g.end(), 3 * 512);
    page[95] ^= 1;
    g.cache.insert_main(1, page);
    assert_eq!(g.end(), 4096, "an old SQLite has written since, and that one leaves the number as it was");
}

/// SQLite's backup also copies the two bytes.
#[test]
fn a_copy_of_a_database_with_a_wal_can_be_opened() {
    for (size, sync_mode) in PAGE_SIZES.into_iter().flat_map(|size| [(size, SyncMode::Strict), (size, SyncMode::Batched)]) {
        let file = std::env::temp_dir().join(format!("litebucket-copied-{}.db", uuid::Uuid::new_v4()));
        let source = open_local_sqlite(&file).unwrap();
        source.execute_batch(&format!("PRAGMA page_size = {size}; {WAL}; CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)")).unwrap();
        let bucket = Arc::new(MemStore::default());
        let mut db = open_no_wal(&bucket, sync_mode);
        db.conn().execute_batch(&format!("PRAGMA page_size = {size}; CREATE TABLE u(id INTEGER PRIMARY KEY); INSERT INTO u VALUES(1)")).unwrap();
        let copy = rusqlite::backup::Backup::new(&source, db.conn_mut()).unwrap();
        copy.run_to_completion(100, Duration::ZERO, None).unwrap();
        drop(copy);
        db.flush().unwrap();
        assert_eq!(others_find(&bucket), (vec![1], [1, 1]), "pages of {size}");
        saves_what_it_writes(&bucket, db.conn(), "t", &format!("a copy, pages of {size}"));
        drop(source);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", file.display()));
        }
    }
}

/// If there is still a way for SQLite to a WAL, it must fail, and not only say OK.
#[test]
fn a_wal_file_cannot_be_opened() {
    let bucket = Arc::new(MemStore::default());
    let _db = open_no_wal(&bucket, SyncMode::Strict);
    let vfs = unsafe { ffi::sqlite3_vfs_find(c"litebucket".as_ptr()) };
    for (kind, code) in [(ffi::SQLITE_OPEN_WAL, ffi::SQLITE_CANTOPEN), (ffi::SQLITE_OPEN_MAIN_JOURNAL, ffi::SQLITE_OK)] {
        let mut file = vec![0u64; unsafe { (*vfs).szOsFile } as usize / 8 + 1];
        let file = file.as_mut_ptr().cast::<ffi::sqlite3_file>();
        let flags = kind | ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE;
        assert_eq!(unsafe { vfs_open(vfs, c"no-wal-wal".as_ptr(), file, flags, ptr::null_mut()) }, code);
        if code == ffi::SQLITE_OK {
            unsafe { mem_close(file) };
        }
    }
}

/// When a connection is closed, the report of a lost commit moves from the database to the list of the process. A flush must
/// find it in one of the two at any moment.
#[test]
fn the_report_of_a_loss_is_never_nowhere() {
    let mut opts = S3VfsOptions::new("report-on-its-way");
    opts.sync_mode = SyncMode::Batched;
    let db = S3SqliteDb::open_with_store(Arc::new(MemStore::default()), opts).unwrap();
    let inner = Arc::clone(&db.state.inner);
    inner.lock().loss_unreported = true;
    assert!(hold_unsaved(&inner));
    // While this test has the list, the report can't get there.
    let list = lost_while_closed().lock();
    let (mover, begun) = (Arc::clone(&inner), Arc::new(AtomicBool::new(false)));
    let says = Arc::clone(&begun);
    let closes = std::thread::spawn(move || {
        says.store(true, Ordering::SeqCst);
        let_go_if_saved(&mover);
    });
    while !begun.load(Ordering::SeqCst) {
        std::thread::yield_now();
    }
    let until = Instant::now() + Duration::from_millis(200);
    while Instant::now() < until {
        if let Some(g) = inner.try_lock_until(Instant::now() + Duration::from_millis(5)) {
            assert!(g.loss_unreported || list.contains(&place(&g)), "a flush would say OK now");
        }
    }
    drop(list);
    closes.join().unwrap();
    assert!(!inner.lock().loss_unreported);
    assert!(matches!(db.flush(), Err(VfsError::Fenced)), "nobody has said it");
    assert!(db.flush().is_ok(), "it is said once");
}

/// The variable and `tenant_key_id` of a connection. Its key is worked out only when somebody needs it.
fn own_key(text: &str) -> OwnKey {
    OwnKey::new(KeyTexts([Some(text.to_string()), None]), None)
}

/// Work in the background can hold a database for a while after its last connection. That refuses nobody.
#[test]
fn a_database_that_nobody_has_open_any_more_is_taken_or_left_behind() {
    let [right, wrong, new] = ["5a", "a5", "77"].map(|byte| own_key(&byte.repeat(32)));
    wrong.get().unwrap();
    let store = Arc::<MemStore>::default();
    let opts = S3VfsOptions {
        encryption_key: right.get().unwrap().cloned(),
        sync_mode: SyncMode::Batched,
        write_lease: true,
        ..S3VfsOptions::new("left-behind")
    };
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id)").unwrap();
    let background = Arc::clone(&db.state.inner);
    let asks = |key: &OwnKey| join(Arc::clone(&background), key, Some(&None));
    assert!(matches!(asks(&wrong), Join::No(_)), "it's open");
    drop(db);
    background.lock().unsettled_commits.push((1, 1, CommitFate::default(), Instant::now()));
    assert!(matches!(asks(&wrong), Join::No(_)), "a commit that said OK still waits");
    background.lock().unsettled_commits.clear();

    let Join::Yes(taken) = asks(&right) else { panic!("the right key takes it") };
    assert!(matches!(asks(&wrong), Join::No(_)), "it's open again");
    assert!(matches!(asks(&new), Join::WorkOutTheirKey));
    // Another text for the same key has to be worked out once, and then it's known.
    let in_capitals = "5A".repeat(32);
    assert!(matches!(asks(&own_key(&in_capitals)), Join::WorkOutTheirKey));
    let other_text = own_key(&in_capitals);
    other_text.get().unwrap();
    assert!(matches!(asks(&other_text), Join::Yes(_)));
    drop(other_text);
    assert!(matches!(asks(&own_key(&in_capitals)), Join::Yes(_)));
    assert!(matches!(asks(&wrong), Join::No(_)), "asking again doesn't help");
    drop(taken);
    assert!(!background.lock().given_up.load(Ordering::SeqCst));
    assert!(matches!(asks(&wrong), Join::WasALeftover));
    assert!(background.lock().given_up.load(Ordering::SeqCst));
    assert!(matches!(asks(&right), Join::WasALeftover), "nobody joins it any more");
}

#[test]
fn compactions_that_go_on_failing_wait_longer_and_longer() {
    let db = S3SqliteDb::open_with_store(Arc::new(MemStore::default()), S3VfsOptions::new("waits-longer")).unwrap();
    db.conn().execute_batch("CREATE TABLE t(v)").unwrap();
    let fails = || Err(VfsError::S3(S3Error::Status { status: 503, key: "manifest.json".into(), body: String::new() }));
    let mut growing = GrowingBucket::default();
    (0..10).for_each(|_| growing.after("app", &fails()));
    assert!(growing.may_try(), "that can be over in a moment");
    growing.since = Instant::now().checked_sub(Duration::from_secs(5));
    for pause in [30, 60, 120, 240, 480, 960, 1_920, 3_600, 3_600] {
        growing.after("app", &fails());
        let waits = growing.not_before.unwrap() - Instant::now();
        assert!(!growing.may_try() && waits <= Duration::from_secs(pause) && waits > Duration::from_secs(pause - 20), "{pause}: {waits:?}");
    }
    growing.after("app", &db.compact_and_gc());
    assert!(growing.may_try());
    // From now on it begins anew: the next failures wait 30 seconds, not an hour.
    (0..3).for_each(|_| growing.after("app", &fails()));
    assert!(growing.may_try());
    growing.since = Instant::now().checked_sub(Duration::from_secs(5));
    growing.after("app", &fails());
    assert_eq!(growing.pause, Duration::from_secs(30));
}

/// Somebody else may have the database open by now. So a compaction that is under way ends like in a process that was
/// killed: it publishes nothing and deletes nothing.
#[test]
fn a_compaction_stops_when_its_database_is_left_behind() {
    // Every eighth commit starts one, and only the second one has something to delete. It's left behind before that one's
    // first piece, or while it publishes.
    for (left_behind_at, newest, cleaned_up) in [("nowhere", 24, true), ("/snapshots/", 8, false), ("/manifest.json", 16, false)] {
        let store = Arc::new(Held { mem: Arc::default(), others: Mutex::default() });
        let opts = S3VfsOptions { async_compact: true, compact_every_txids: 8, retain_txids: 1, ..S3VfsOptions::new("left-behind") };
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        let (compacting, given_up) = {
            let g = db.state.inner.lock();
            (Arc::clone(&g.compacting_in_flight), Arc::clone(&g.given_up))
        };
        db.conn().execute_batch("CREATE TABLE t (id)").unwrap();
        for txid in 2..=24 {
            if txid == 16 && left_behind_at != "nowhere" {
                let given_up = Arc::clone(&given_up);
                *store.others.lock() = Some((left_behind_at, Box::new(move || given_up.store(true, Ordering::SeqCst))));
            }
            db.conn().execute("INSERT INTO t VALUES (?1)", [txid]).unwrap();
            let until = Instant::now() + Duration::from_secs(30);
            while compacting.load(Ordering::SeqCst) && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        assert!(store.others.lock().is_none(), "{left_behind_at}: it began");
        let published = live_manifest(store.mem.as_ref(), "left-behind/").unwrap().unwrap().snapshot_txid;
        let commits = store.list_prefix("left-behind/ltx/").unwrap().len();
        assert_eq!((published, commits < 24), (newest, cleaned_up), "{left_behind_at}: {commits} commits");
    }
}

/// On a slow line, all of its pieces can take hours.
#[test]
fn a_compaction_that_is_left_behind_uploads_no_more_pieces() {
    let store = Arc::new(Held { mem: Arc::default(), others: Mutex::default() });
    let opts = S3VfsOptions { async_compact: true, compact_every_txids: 20, snapshot_chunk_pages: 64, ..S3VfsOptions::new("left-behind") };
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    let (compacting, given_up) = {
        let g = db.state.inner.lock();
        (Arc::clone(&g.compacting_in_flight), Arc::clone(&g.given_up))
    };
    db.conn().execute_batch("CREATE TABLE t (v)").unwrap();
    let (began, puts_before) = std::sync::mpsc::channel();
    let mem = Arc::clone(&store.mem);
    *store.others.lock() = Some(("/snapshots/", Box::new(move || {
        given_up.store(true, Ordering::SeqCst);
        began.send(mem.metrics_snapshot().put_requests).unwrap();
    })));
    // The twentieth commit starts one, with 14 pieces or more. A commit of more than 64 pages would upload pieces by itself.
    for _ in 2..=20 {
        db.conn().execute_batch("INSERT INTO t WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 50) SELECT randomblob(4000) FROM n").unwrap();
    }
    let until = Instant::now() + Duration::from_secs(30);
    while compacting.load(Ordering::SeqCst) && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(1));
    }
    let pieces = store.mem.metrics_snapshot().put_requests - puts_before.try_recv().expect("it began");
    assert!((1..=CHUNKS_AT_ONCE as u64).contains(&pieces), "{pieces} of at least 14");
}

/// 700,000 rounds, so once for all who ask at the same time. Afterwards, nobody remembers the words.
#[test]
fn a_passphrase_is_worked_out_once_for_all_who_wait_for_it() {
    let [a, b, other] = ["pass:the words", "pass:the words", "pass:other words"].map(own_key);
    assert!(Arc::ptr_eq(&a.worked_out, &b.worked_out) && a.id == b.id);
    assert!(!Arc::ptr_eq(&a.worked_out, &other.worked_out) && a.id != other.id);
    let customers = OwnKey::new(KeyTexts([Some("pass:the words".into()), None]), Some("acme".into()));
    let rotated = OwnKey::new(KeyTexts(["pass:the words", "pass:other words"].map(|text| Some(text.into()))), None);
    assert!(a.id != customers.id && a.id != rotated.id);
    let before = Arc::downgrade(&a.worked_out);
    drop((a, b));
    assert!(before.upgrade().is_none());
}

/// An application goes through a result set and changes each row on the same connection, one commit
/// per row. Returns the rows it saw, or what stopped it.
fn change_while_reading(conn: &Connection, change: &str) -> Result<Vec<(i64, String)>, String> {
    let mut stmt = conn.prepare("SELECT id, v FROM t WHERE id <= 300 ORDER BY id").unwrap();
    let mut query = stmt.query([]).unwrap();
    let mut seen = Vec::new();
    while let Some(row) = query.next().map_err(|e| format!("reading after {}: {e}", seen.len()))? {
        let id: i64 = row.get(0).unwrap();
        seen.push((id, row.get(1).unwrap()));
        conn.execute(change, [id]).map_err(|e| format!("change {}: {e}", seen.len()))?;
    }
    Ok(seen)
}

/// Plain SQLite allows it, and gives the same rows and the same table.
#[test]
fn a_connection_writes_while_its_own_query_is_open() {
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
         WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 400)
         INSERT INTO t SELECT i, printf('%0400d', i) FROM s;";
    let all = |conn: &Connection| {
        let sum = "SELECT count(*), group_concat(id || v) FROM (SELECT * FROM t ORDER BY id)";
        conn.query_row(sum, [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))).unwrap()
    };
    let changes = [
        "UPDATE t SET v = v || 'seen' WHERE id = ?1",
        "UPDATE t SET v = hex(zeroblob(1500)) WHERE id = ?1 + 1",
        "DELETE FROM t WHERE id = ?1 + 1",
        "INSERT INTO t SELECT ?1 + 1000, 'new'",
    ];
    let mut wrong = Vec::new();
    for change in changes {
        let plain = Connection::open_in_memory().unwrap();
        plain.execute_batch(table).unwrap();
        let expected = change_while_reading(&plain, change);
        for (sync_mode, write_lease, pooled) in [SyncMode::Strict, SyncMode::Batched]
            .into_iter()
            .flat_map(|sync| [false, true].map(|lease| (sync, lease)))
            .flat_map(|(sync, lease)| [false, true].map(|pooled| (sync, lease, pooled)))
        {
            let store = Arc::new(MemStore::default());
            let mut opts = S3VfsOptions::new("write-while-reading");
            (opts.sync_mode, opts.write_lease) = (sync_mode, write_lease);
            let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
            db.conn().execute_batch(table).unwrap();
            let other = db.open_pooled_conn().unwrap();
            let conn = if pooled { &other } else { db.conn() };
            conn.busy_timeout(Duration::from_millis(100)).unwrap();
            let got = change_while_reading(conn, change);
            if got != expected {
                let said = got.map(|seen| format!("saw {} rows", seen.len()));
                wrong.push(format!("{sync_mode:?} lease={write_lease} pooled={pooled} `{change}`: {said:?}"));
                continue;
            }
            db.flush().unwrap();
            let cold = S3SqliteDb::open_with_store(store, S3VfsOptions::new("write-while-reading")).unwrap();
            for conn in [db.conn(), &other, cold.conn()] {
                assert_eq!(all(conn), all(&plain), "{sync_mode:?} lease={write_lease} pooled={pooled} `{change}`");
            }
        }
    }
    assert!(wrong.is_empty(), "{} of 32: {wrong:#?}", wrong.len());
}

/// Small commits that wait for the readers are kept whole. No matter how many there are: together, they are never more than 1 MB.
#[test]
fn what_waits_for_the_readers_never_needs_more_than_the_limit() {
    let store = Arc::new(MemStore::default());
    let open = |refresh| {
        let mut opts = S3VfsOptions::new("waits");
        (opts.auto_refresh_on_lock, opts.refresh_interval_ms, opts.sync_mode) = (refresh, 1, SyncMode::Strict);
        S3SqliteDb::open_with_store(store.clone(), opts).unwrap()
    };
    let other = open(false);
    other.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, x)").unwrap();
    let app = open(true);
    let idle = app.open_pooled_conn().unwrap();
    idle.execute_batch("BEGIN; SELECT count(*) FROM t").unwrap();
    for commits in 1..=20 {
        other.conn().execute_batch("INSERT INTO t (x) VALUES (randomblob(100000))").unwrap();
        let end = Instant::now() + Duration::from_secs(10);
        loop {
            app.conn().query_row("SELECT count(*) FROM t", [], |_| Ok(())).unwrap();
            let whole: Vec<usize> = app.state.inner.lock().waiting_commits().values().map(|(.., body, _)| body.as_ref().map_or(0, |b| b.len())).collect();
            if whole.len() == commits {
                let sum: usize = whole.iter().sum();
                assert!(sum <= INLINE_LTX_TOTAL_BUDGET as usize, "{sum} bytes after {commits} commits");
                assert!(sum >= 100_000 * commits.min(9), "{sum} bytes after {commits} commits");
                break;
            }
            assert!(Instant::now() < end, "{} of {commits} commits wait", whole.len());
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}
