//! Comprehensive safety & regression suite for zero-egress verified local compaction (#194):
//!   1. Symlinked DB repointed to another file + restart (zero bytes read from the other file).
//!   2. Small/empty local DB under an existing large compacted prefix (refused by default; clean
//!      replacement with `replace_larger_backup`, never mixing old & new pages).
//!   3. Two replicators on one prefix (sequential, concurrent, and killed mid-compaction).
//!   4. Per-tenant key isolation, failed/late manifest upload, and restart with 200 uncompacted
//!      uploads waiting (with RSS memory & restore-time measurements).
//!
//! Every check compares EVERY row of EVERY table against the live SQLite database.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    EncryptionKey, VfsError, WalReplicator, WalReplicatorConfig, pull_sqlite_file_with_store,
    pull_sqlite_file_with_store_opts,
};
use parking_lot::Mutex;
use rusqlite::{Connection, types::ValueRef};

struct FaultBucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    seq: AtomicUsize,
    scope: String,
    fail_next_manifest_put: AtomicBool,
    fail_after_first_snapshot_chunk: AtomicBool,
    chunk_kill_fired: AtomicBool,
    land_then_fail_next_ltx_put: AtomicBool,
    snapshot_chunk_puts: AtomicUsize,
    snapshot_range_gets: AtomicUsize,
}

impl FaultBucket {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            objects: Mutex::new(BTreeMap::new()),
            seq: AtomicUsize::new(1),
            scope: uuid::Uuid::new_v4().to_string(),
            fail_next_manifest_put: AtomicBool::new(false),
            fail_after_first_snapshot_chunk: AtomicBool::new(false),
            chunk_kill_fired: AtomicBool::new(false),
            land_then_fail_next_ltx_put: AtomicBool::new(false),
            snapshot_chunk_puts: AtomicUsize::new(0),
            snapshot_range_gets: AtomicUsize::new(0),
        })
    }

    fn put_raw(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.seq.fetch_add(1, Ordering::SeqCst));
        self.objects
            .lock()
            .insert(key.to_string(), (Bytes::from(body), etag.clone()));
        etag
    }
}

impl BlockingObjectStore for FaultBucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let found = self.objects.lock().get(key).cloned();
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        if key.contains("/snapshots/") {
            self.snapshot_range_gets.fetch_add(1, Ordering::SeqCst);
        }
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if key.contains("/snapshots/c") {
            let n = self.snapshot_chunk_puts.fetch_add(1, Ordering::SeqCst);
            if n >= 1 && self.fail_after_first_snapshot_chunk.swap(false, Ordering::SeqCst) {
                self.chunk_kill_fired.store(true, Ordering::SeqCst);
                return Err(S3Error::Status {
                    status: 503,
                    key: key.into(),
                    body: "simulated kill mid-compaction".into(),
                });
            }
        }
        Ok(self.put_raw(key, body))
    }

    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if key.ends_with("/manifest.json")
            && self.fail_next_manifest_put.swap(false, Ordering::SeqCst)
        {
            return Err(S3Error::Status {
                status: 503,
                key: key.into(),
                body: "simulated manifest upload failure".into(),
            });
        }
        if key.contains("/snapshots/c") {
            let n = self.snapshot_chunk_puts.fetch_add(1, Ordering::SeqCst);
            if n >= 1 && self.fail_after_first_snapshot_chunk.swap(false, Ordering::SeqCst) {
                self.chunk_kill_fired.store(true, Ordering::SeqCst);
                return Err(S3Error::Status {
                    status: 503,
                    key: key.into(),
                    body: "simulated kill mid-compaction".into(),
                });
            }
        }
        let mut g = self.objects.lock();
        if g.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.seq.fetch_add(1, Ordering::SeqCst));
        g.insert(key.to_string(), (Bytes::from(body), etag.clone()));
        drop(g);
        if key.contains("/ltx/") && self.land_then_fail_next_ltx_put.swap(false, Ordering::SeqCst) {
            return Err(S3Error::Status {
                status: 503,
                key: key.into(),
                body: "simulated lost response after PUT landed".into(),
            });
        }
        Ok(etag)
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if key.ends_with("/manifest.json")
            && self.fail_next_manifest_put.swap(false, Ordering::SeqCst)
        {
            return Err(S3Error::Status {
                status: 503,
                key: key.into(),
                body: "simulated manifest upload failure".into(),
            });
        }
        let mut g = self.objects.lock();
        if g.get(key).is_none_or(|(_, cur)| cur != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let new_etag = format!("\"{}\"", self.seq.fetch_add(1, Ordering::SeqCst));
        g.insert(key.to_string(), (Bytes::from(body), new_etag.clone()));
        Ok(new_etag)
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.objects.lock();
        Ok(g.range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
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
            get_requests: 0,
            range_requests: 0,
            put_requests: 0,
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
        }
    }

    fn reset_metrics(&self) {}

    fn bucket_scope(&self) -> Option<String> {
        Some(self.scope.clone())
    }
}

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("lb-194-{tag}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Dump EVERY row of EVERY user table in deterministic order plus `PRAGMA integrity_check`.
fn dump_all_rows(db_path: &Path) -> String {
    let conn = Connection::open(db_path).unwrap();
    let ic: String = conn
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ic, "ok", "integrity_check failed for {}", db_path.display());
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY 1")
        .unwrap();
    let tables: Vec<String> = stmt
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    let mut out = String::new();
    for tbl in tables {
        writeln!(out, "== {tbl} ==").unwrap();
        let mut q = conn.prepare(&format!("SELECT * FROM \"{tbl}\" ORDER BY 1")).unwrap();
        let cols = q.column_count();
        let mut rows = q.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            for c in 0..cols {
                if c > 0 {
                    out.push('|');
                }
                match row.get_ref(c).unwrap() {
                    ValueRef::Null => out.push_str("NULL"),
                    ValueRef::Integer(i) => write!(out, "I:{i}").unwrap(),
                    ValueRef::Real(f) => write!(out, "R:{f}").unwrap(),
                    ValueRef::Text(t) => write!(out, "T:{}", String::from_utf8_lossy(t)).unwrap(),
                    ValueRef::Blob(b) => write!(out, "B:{}", b.len()).unwrap(),
                }
            }
            out.push('\n');
        }
    }
    out
}

fn pull_and_compare(
    store: &Arc<dyn BlockingObjectStore>,
    prefix: &str,
    live_db: &Path,
    dest: &Path,
    key: Option<&EncryptionKey>,
) {
    let _ = std::fs::remove_file(dest);
    pull_sqlite_file_with_store_opts(Arc::clone(store), prefix, dest, None, key.cloned()).unwrap();
    assert_eq!(
        dump_all_rows(dest),
        dump_all_rows(live_db),
        "restored DB rows differed from live DB for prefix {prefix}"
    );
}

fn seed_db(path: &Path, count: i64, label: &str) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA wal_autocheckpoint = 0;
         CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL, payload TEXT NOT NULL);",
    )
    .unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    for i in 1..=count {
        tx.execute(
            "INSERT INTO items VALUES (?1, ?2, ?3)",
            rusqlite::params![i, format!("{label}-{i}"), format!("{label}-{}", "X".repeat(800))],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    conn
}

fn read_proc_kib(field: &str) -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix(field) {
            return rest.split_whitespace().next()?.parse::<u64>().ok();
        }
    }
    None
}

fn read_rss_kib() -> Option<u64> {
    read_proc_kib("VmRSS:")
}

fn read_hwm_kib() -> Option<u64> {
    read_proc_kib("VmHWM:")
}

/// Case 1: The database file is a symlink. Replicate through the link, let it compact, move the
/// link to another file, restart. Local compaction must NEVER read pages from another file, and
/// bookmark hydration on restart must detect the inode swap.
#[cfg(unix)]
#[test]
fn case1_symlink_db_swap_never_reads_local_pages_from_other_file() {
    let dir = TempDir::new("symlink");
    let file_a = dir.path().join("file_a.sqlite3");
    let file_b = dir.path().join("file_b.sqlite3");
    let link = dir.path().join("app.sqlite3");

    let conn_a = seed_db(&file_a, 180, "alpha");
    std::os::unix::fs::symlink(&file_a, &link).unwrap();

    let bucket = FaultBucket::new();
    let store: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket) as _;

    let cfg = WalReplicatorConfig {
        compact_every_txids: 2,
        snapshot_chunk_pages: 16,
        async_compact: false,
        ..Default::default()
    };

    let mut rep = WalReplicator::with_config(Arc::clone(&store), &link, "sym/main", None, cfg.clone());
    rep.sync_once().unwrap();
    conn_a
        .execute("UPDATE items SET label = 'alpha-v2' WHERE id = 1", [])
        .unwrap();
    rep.sync_once().unwrap();
    assert!(rep.compaction_count() >= 1, "initial compaction through symlink must run");
    assert!(
        rep.local_compaction_count() >= 1,
        "local compaction should work on the original symlink target"
    );

    // P0 #1 regression: live symlink swap WHILE replicator is running from large `file_a` to tiny
    // `file_b` MUST refuse (and MUST keep refusing on repeated ticks of the same running replicator!).
    let _conn_b = seed_db(&file_b, 5, "beta");
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&file_b, &link).unwrap();
    let live_err1 = rep.sync_once().unwrap_err();
    assert!(
        live_err1.to_string().contains("refusing to overwrite"),
        "live symlink swap to tiny DB must refuse, got: {live_err1}"
    );
    let live_err2 = rep.sync_once().unwrap_err();
    assert!(
        live_err2.to_string().contains("refusing to overwrite"),
        "repeated sync after live symlink swap must STILL refuse, got: {live_err2}"
    );
    // Remote backup MUST still equal `file_a` row-for-row!
    pull_and_compare(&store, "sym/main", &file_a, &dir.path().join("after_live_swap.sqlite3"), None);

    // Point back to `file_a`, stop replicator, then test cold-restart symlink swap to `file_b`.
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&file_a, &link).unwrap();
    drop(conn_a);
    drop(rep);

    // Verify restored backup equals file_a row-for-row.
    let restored_a = dir.path().join("restored_a.sqlite3");
    pull_and_compare(&store, "sym/main", &file_a, &restored_a, None);

    // Move the symlink `app.sqlite3` -> `file_b` while stopped and restart!
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&file_b, &link).unwrap();

    // Restart replicator with default `replace_larger_backup = false`:
    // 1. Inode identity check MUST reject `file_a`'s persisted position (`resumed_from_position_count == 0`).
    // 2. Replicator MUST refuse to overwrite `file_a`'s larger backup with tiny `file_b`!
    let mut rep_after_swap =
        WalReplicator::with_config(Arc::clone(&store), &link, "sym/main", None, cfg.clone());
    let err = rep_after_swap.sync_once().unwrap_err();
    assert!(
        err.to_string().contains("refusing to overwrite"),
        "expected refusal when symlink moved to tiny file_b, got: {err}"
    );
    assert_eq!(
        rep_after_swap.resumed_from_position_count(),
        0,
        "inode swap must invalidate the persisted position bookmark"
    );
    // Remote backup MUST still equal `file_a` row-for-row!
    let restored_still_a = dir.path().join("restored_still_a.sqlite3");
    pull_and_compare(&store, "sym/main", &file_a, &restored_still_a, None);

    // Also verify swapping to an equal-size DB with different rows never hydrates stale bookmark:
    let file_c = dir.path().join("file_c.sqlite3");
    let _conn_c = seed_db(&file_c, 180, "gamma");
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&file_c, &link).unwrap();
    let mut rep_same_size =
        WalReplicator::with_config(Arc::clone(&store), &link, "sym/main", None, cfg.clone());
    rep_same_size.sync_once().unwrap();
    assert_eq!(
        rep_same_size.resumed_from_position_count(),
        0,
        "swapping symlink to equal-size different file must invalidate bookmark"
    );
    pull_and_compare(&store, "sym/main", &file_c, &dir.path().join("restored_c.sqlite3"), None);
    drop(rep_same_size);

    // Move symlink to tiny `file_b` with `allow_destructive_shrink = true`: uploads `file_b` anew
    // and NEVER mixes pages from `file_a` or `file_c`!
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&file_b, &link).unwrap();
    let mut cfg_replace = cfg;
    cfg_replace.allow_destructive_shrink = true;
    let mut rep_replace =
        WalReplicator::with_config(Arc::clone(&store), &link, "sym/main", None, cfg_replace);
    rep_replace.sync_once().unwrap();
    let restored_b = dir.path().join("restored_b.sqlite3");
    pull_and_compare(&store, "sym/main", &file_b, &restored_b, None);
}

/// Case 2: New empty or small DB under an old prefix with a large compacted history.
/// Must refuse by default, or upload anew with `replace_larger_backup = true`, never mixing pieces.
#[test]
fn case2_small_or_empty_db_under_large_compacted_prefix_never_mixes() {
    let dir = TempDir::new("small-over-large");
    let big_db = dir.path().join("big.sqlite3");
    let conn_big = seed_db(&big_db, 400, "big");

    let bucket = FaultBucket::new();
    let store: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket) as _;

    let cfg = WalReplicatorConfig {
        compact_every_txids: 2,
        snapshot_chunk_pages: 16,
        async_compact: false,
        ..Default::default()
    };

    let mut rep_big = WalReplicator::with_config(Arc::clone(&store), &big_db, "old/prefix", None, cfg.clone());
    rep_big.sync_once().unwrap();
    conn_big
        .execute("UPDATE items SET label = 'big-v2' WHERE id = 10", [])
        .unwrap();
    rep_big.sync_once().unwrap();
    assert!(rep_big.compaction_count() >= 1);
    drop(conn_big);
    drop(rep_big);

    // 1A. Genuinely 0-byte empty file under the same prefix -> refused & large backup intact!
    let zero_byte_db = dir.path().join("zero_byte.sqlite3");
    std::fs::write(&zero_byte_db, b"").unwrap();
    let mut rep_zero =
        WalReplicator::with_config(Arc::clone(&store), &zero_byte_db, "old/prefix", None, cfg.clone());
    assert!(rep_zero.sync_once().is_err(), "0-byte empty file must be refused");
    assert!(rep_zero.sync_once().is_err(), "repeated sync on 0-byte file must still refuse");
    pull_and_compare(&store, "old/prefix", &big_db, &dir.path().join("check_big_zero.sqlite3"), None);

    // 1B. Initialized empty SQLite DB (0 rows) -> refused repeatedly on the same running replicator!
    let empty_init_db = dir.path().join("empty_init.sqlite3");
    {
        let c = Connection::open(&empty_init_db).unwrap();
        c.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE empty_t (id INTEGER PRIMARY KEY);")
            .unwrap();
    }
    let mut rep_empty =
        WalReplicator::with_config(Arc::clone(&store), &empty_init_db, "old/prefix", None, cfg.clone());
    assert!(rep_empty.sync_once().is_err(), "initialized empty DB must be refused");
    assert!(rep_empty.sync_once().is_err(), "repeated sync on initialized empty DB must still refuse");
    pull_and_compare(&store, "old/prefix", &big_db, &dir.path().join("check_big_empty.sqlite3"), None);

    // 1C. Fresh tiny DB (3 rows) under the same prefix -> refused repeatedly!
    let tiny_db = dir.path().join("tiny.sqlite3");
    let conn_tiny = seed_db(&tiny_db, 3, "tiny");
    let mut rep_refuse = WalReplicator::with_config(Arc::clone(&store), &tiny_db, "old/prefix", None, cfg.clone());
    assert!(rep_refuse.sync_once().is_err());
    assert!(rep_refuse.sync_once().is_err());
    pull_and_compare(&store, "old/prefix", &big_db, &dir.path().join("check_big.sqlite3"), None);

    // 1b. Failed first sync without bookmark (`synced_file_id == None`): if the local DB is
    // replaced by a tiny DB before the retry, the shrink guard MUST still refuse it!
    let retry_db = dir.path().join("retry_shrink.sqlite3");
    let conn_retry_big = seed_db(&retry_db, 300, "retry-big");
    let mut cfg_no_pos = cfg.clone();
    cfg_no_pos.persist_position = false;
    let mut rep_failed_first = WalReplicator::with_config(
        Arc::clone(&store),
        &retry_db,
        "old/prefix",
        None,
        cfg_no_pos,
    );
    bucket
        .fail_after_first_snapshot_chunk
        .store(true, Ordering::SeqCst);
    assert!(
        rep_failed_first.sync_once().is_err(),
        "first full sync must fail on injected snapshot chunk error"
    );
    drop(conn_retry_big);
    let _ = std::fs::remove_file(&retry_db);
    let _ = std::fs::remove_file(format!("{}-wal", retry_db.display()));
    let _ = std::fs::remove_file(format!("{}-shm", retry_db.display()));
    let _conn_retry_tiny = seed_db(&retry_db, 3, "retry-tiny");
    let err_after_swap = rep_failed_first
        .sync_once()
        .expect_err("replacing DB with tiny DB after a failed first sync must still be refused");
    assert!(
        err_after_swap.to_string().contains("refusing to overwrite"),
        "expected destructive-shrink refusal, got: {err_after_swap}"
    );
    pull_and_compare(&store, "old/prefix", &big_db, &dir.path().join("check_big_after_retry.sqlite3"), None);

    // 2. With `allow_destructive_shrink = true`, uploads anew and compacts cleanly with zero mixed pages.
    let mut cfg_replace = cfg;
    cfg_replace.allow_destructive_shrink = true;
    let mut rep_replace =
        WalReplicator::with_config(Arc::clone(&store), &tiny_db, "old/prefix", None, cfg_replace);
    rep_replace.sync_once().unwrap();
    conn_tiny
        .execute("INSERT INTO items VALUES (4, 'tiny-4', 'payload')", [])
        .unwrap();
    rep_replace.sync_once().unwrap();
    pull_and_compare(&store, "old/prefix", &tiny_db, &dir.path().join("check_tiny.sqlite3"), None);
}

/// Case 3: Two replicators on one prefix (concurrent, sequential, and killed mid-compaction).
/// Local compaction must notice remote writes and never lose or corrupt any committed row.
#[test]
fn case3_two_replicators_concurrent_sequential_and_killed_mid_compaction() {
    let dir = TempDir::new("two-reps");
    let db1 = dir.path().join("rep1.sqlite3");
    let conn1 = seed_db(&db1, 160, "r1");

    let bucket = FaultBucket::new();
    let store: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket) as _;

    let cfg = WalReplicatorConfig {
        compact_every_txids: 2,
        snapshot_chunk_pages: 16,
        async_compact: false,
        ..Default::default()
    };

    let mut rep1 = WalReplicator::with_config(Arc::clone(&store), &db1, "shared/db", None, cfg.clone());
    rep1.sync_once().unwrap();
    conn1.execute("UPDATE items SET label = 'r1-step2' WHERE id = 1", []).unwrap();
    rep1.sync_once().unwrap();
    assert!(rep1.compaction_count() >= 1);

    // Sequential handoff: pull into db2, start rep2, write and compact!
    let db2 = dir.path().join("rep2.sqlite3");
    pull_sqlite_file_with_store(Arc::clone(&store), "shared/db", &db2, None).unwrap();
    let conn2 = Connection::open(&db2).unwrap();
    conn2.execute_batch("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;").unwrap();
    let mut rep2 = WalReplicator::with_config(Arc::clone(&store), &db2, "shared/db", None, cfg.clone());
    rep2.sync_once().unwrap();
    conn2.execute("INSERT INTO items VALUES (161, 'r2-row', 'from-rep2')", []).unwrap();
    rep2.sync_once().unwrap();

    // Concurrent conflict: rep1 tries to write while rep2 already advanced remote txid -> MUST be fenced!
    conn1.execute("INSERT INTO items VALUES (999, 'stale-r1', 'must-not-win')", []).unwrap();
    let fenced = rep1.sync_once();
    assert!(
        matches!(fenced, Err(VfsError::Fenced)),
        "stale replicator must be fenced when another replicator advanced the prefix, got: {fenced:?}"
    );
    // Remote backup MUST match rep2 row-for-row (rep1's stale row 999 must NOT appear!).
    pull_and_compare(&store, "shared/db", &db2, &dir.path().join("after_fence.sqlite3"), None);

    // Killed mid-compaction: fail snapshot chunk upload halfway through rep2's next compaction,
    // asserting the injected 503 fault actually fired!
    bucket.snapshot_chunk_puts.store(0, Ordering::SeqCst);
    bucket.chunk_kill_fired.store(false, Ordering::SeqCst);
    bucket.fail_after_first_snapshot_chunk.store(true, Ordering::SeqCst);
    conn2.execute("UPDATE items SET label = 'r2-step3' WHERE id = 2", []).unwrap();
    rep2.sync_once().unwrap();
    // Touch row 150 too so >= 2 snapshot chunks are dirty and chunk #2 hits the injected kill!
    conn2.execute("UPDATE items SET label = 'r2-step4' WHERE id = 150", []).unwrap();
    rep2.sync_once().unwrap();
    assert!(
        bucket.chunk_kill_fired.load(Ordering::SeqCst),
        "injected mid-compaction chunk upload failure must have actually fired"
    );
    pull_and_compare(&store, "shared/db", &db2, &dir.path().join("after_kill.sqlite3"), None);

    // Restart replicator from the interrupted state + concurrent overlapping compaction check:
    drop(rep2);
    let mut rep2_restarted =
        WalReplicator::with_config(Arc::clone(&store), &db2, "shared/db", None, cfg);
    conn2.execute("INSERT INTO items VALUES (162, 'r2-recovered', 'ok')", []).unwrap();
    rep2_restarted.sync_once().unwrap();
    // Run overlapping compaction from a separate thread against the same prefix while rep2 syncs,
    // asserting the concurrent compaction itself succeeds!
    let store_bg = Arc::clone(&store);
    let bg = std::thread::spawn(move || {
        let mut opts = litebucket_vfs::S3VfsOptions::new("shared/db");
        opts.snapshot_chunk_pages = 16;
        let db = litebucket_vfs::S3SqliteDb::open_with_store(store_bg, opts).unwrap();
        db.compact_and_gc().unwrap()
    });
    conn2.execute("INSERT INTO items VALUES (163, 'r2-overlap', 'ok')", []).unwrap();
    let _ = rep2_restarted.sync_once();
    let bg_report = bg.join().unwrap();
    assert!(bg_report.manifest.snapshot_txid >= 1, "concurrent compaction must succeed");
    let _ = rep2_restarted.sync_once();
    pull_and_compare(&store, "shared/db", &db2, &dir.path().join("after_recover.sqlite3"), None);
}

/// Case 4: Per-tenant encryption key isolation, failed manifest upload, and restart with 200
/// waiting uploads (measuring replicator RSS memory & restore time).
#[test]
fn case4_per_tenant_keys_failed_manifest_and_200_waiting_uploads_restart() {
    let dir = TempDir::new("case4");
    let bucket = FaultBucket::new();
    let store: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket) as _;

    // 4A. Per-tenant key isolation: two tenants under distinct derived keys.
    let master = EncryptionKey::from_bytes([0x42u8; 32]);
    let key_a = master.derive_for_tenant("tenant-a").unwrap();
    let key_b = master.derive_for_tenant("tenant-b").unwrap();

    let db_a = dir.path().join("tenant_a.sqlite3");
    let db_b = dir.path().join("tenant_b.sqlite3");
    let conn_a = seed_db(&db_a, 80, "secret-a");
    let conn_b = seed_db(&db_b, 80, "secret-b");

    let cfg = WalReplicatorConfig {
        compact_every_txids: 2,
        snapshot_chunk_pages: 16,
        async_compact: false,
        ..Default::default()
    };

    let mut rep_a = WalReplicator::with_config(Arc::clone(&store), &db_a, "tenants/a", Some(key_a.clone()), cfg.clone());
    let mut rep_b = WalReplicator::with_config(Arc::clone(&store), &db_b, "tenants/b", Some(key_b.clone()), cfg.clone());
    rep_a.sync_once().unwrap();
    rep_b.sync_once().unwrap();
    conn_a.execute("UPDATE items SET label = 'secret-a-v2' WHERE id = 1", []).unwrap();
    conn_b.execute("UPDATE items SET label = 'secret-b-v2' WHERE id = 1", []).unwrap();
    rep_a.sync_once().unwrap();
    rep_b.sync_once().unwrap();

    pull_and_compare(&store, "tenants/a", &db_a, &dir.path().join("pull_a.sqlite3"), Some(&key_a));
    pull_and_compare(&store, "tenants/b", &db_b, &dir.path().join("pull_b.sqlite3"), Some(&key_b));
    assert!(
        pull_sqlite_file_with_store_opts(
            Arc::clone(&store),
            "tenants/a",
            &dir.path().join("wrong_key.sqlite3"),
            None,
            Some(key_b.clone()),
        )
        .is_err(),
        "tenant-b key must NOT decrypt tenant-a compacted backup"
    );

    // Local compaction key-continuity check: compacting encrypted `tenants/a` with WRONG `key_b`
    // MUST fail with a crypto error BEFORE writing any chunks under `key_b`!
    {
        let mut wrong_opts = litebucket_vfs::S3VfsOptions::new("tenants/a");
        wrong_opts.encryption_key = Some(key_b.clone());
        wrong_opts.snapshot_chunk_pages = 16;
        let open_or_compact_err = litebucket_vfs::S3SqliteDb::open_with_store(
            Arc::clone(&store),
            wrong_opts,
        )
        .and_then(|db| db.compact_and_gc());
        assert!(
            open_or_compact_err.is_err(),
            "wrong tenant key must fail before compacting an encrypted prefix"
        );
        pull_and_compare(&store, "tenants/a", &db_a, &dir.path().join("pull_a_after_wrong_writer.sqlite3"), Some(&key_a));

        // Positive control: legitimate restart with `key_a` on compacted encrypted prefix (c0.txid > 1)!
        drop(rep_a);
        rep_a = WalReplicator::with_config(
            Arc::clone(&store),
            &db_a,
            "tenants/a",
            Some(key_a.clone()),
            cfg.clone(),
        );
        rep_a.sync_once().unwrap();
        conn_a.execute("UPDATE items SET label = 'secret-a-after-restart' WHERE id = 7", []).unwrap();
        rep_a.sync_once().unwrap();
        pull_and_compare(&store, "tenants/a", &db_a, &dir.path().join("pull_a_after_right_writer.sqlite3"), Some(&key_a));
    }

    // P1 #3 regression: delayed/ambiguous LTX PUT whose upload actually landed on S3 despite a
    // lost 503 response -> next tick settles it cleanly via CRC64 and keeps syncing!
    // (Together with `secret-a-after-restart` above, this reaches `compact_every_txids = 2` so
    // the compaction cycle resets cleanly to 0 before 4B!)
    bucket.land_then_fail_next_ltx_put.store(true, Ordering::SeqCst);
    conn_a.execute("UPDATE items SET label = 'secret-a-ambig' WHERE id = 5", []).unwrap();
    assert!(
        rep_a.sync_once().is_err(),
        "simulated lost response after landed PUT must return error on first try"
    );
    rep_a.sync_once().unwrap();
    pull_and_compare(&store, "tenants/a", &db_a, &dir.path().join("pull_a_after_ambig.sqlite3"), Some(&key_a));

    // 4B. Failed AND late-arriving manifest upload during local compaction:
    // First snapshot the current manifest & etag so we can replay it late after newer compactions.
    let stale_manifest = bucket.get_object("tenants/a/manifest.json").unwrap();
    let compactions_before = rep_a.compaction_count();
    bucket.fail_next_manifest_put.store(true, Ordering::SeqCst);
    // Advance commits until the compaction cycle triggers and consumes `fail_next_manifest_put`
    // (non-fatal; LTX durable, compaction_count must NOT advance!).
    let mut triggered = false;
    for step in 0..3 {
        conn_a
            .execute(
                "UPDATE items SET label = ?1 WHERE id = ?2",
                rusqlite::params![format!("secret-a-v3-{step}"), 2 + step],
            )
            .unwrap();
        rep_a.sync_once().unwrap();
        if !bucket.fail_next_manifest_put.load(Ordering::SeqCst) {
            triggered = true;
            break;
        }
    }
    assert!(triggered, "expected compaction to attempt manifest PUT and hit injected 503");
    assert_eq!(
        rep_a.compaction_count(),
        compactions_before,
        "failed manifest PUT must not advance compaction count"
    );
    pull_and_compare(&store, "tenants/a", &db_a, &dir.path().join("pull_a_fail_manifest.sqlite3"), Some(&key_a));
    // Next tick retries compaction cleanly and advances `manifest.json` etag!
    conn_a.execute("UPDATE items SET label = 'secret-a-v5' WHERE id = 6", []).unwrap();
    rep_a.sync_once().unwrap();
    assert!(
        rep_a.compaction_count() > compactions_before,
        "compaction must recover on the next sync after manifest PUT failure"
    );
    pull_and_compare(&store, "tenants/a", &db_a, &dir.path().join("pull_a_after_manifest.sqlite3"), Some(&key_a));
    // Simulate a late-arriving CAS manifest write carrying the stale etag -> MUST be rejected (412)!
    assert!(
        matches!(
            bucket.put_if_match(
                "tenants/a/manifest.json",
                stale_manifest.body.to_vec(),
                &stale_manifest.etag,
            ),
            Err(S3Error::PreconditionFailed(_))
        ),
        "late-arriving stale manifest CAS must fail with PreconditionFailed"
    );
    pull_and_compare(&store, "tenants/a", &db_a, &dir.path().join("pull_a_after_late_manifest.sqlite3"), Some(&key_a));

    // 4C. Restart with 200 waiting uncompacted uploads: measure RSS & restore time + verify every row!
    let db_200 = dir.path().join("waiting200.sqlite3");
    let conn_200 = seed_db(&db_200, 120, "w200");
    let cfg_200 = WalReplicatorConfig {
        compact_every_txids: 256,
        compact_max_txids: 256,
        snapshot_chunk_pages: 16,
        async_compact: false,
        ..Default::default()
    };

    let rss_before = read_rss_kib();
    let mut rep_200 = WalReplicator::with_config(Arc::clone(&store), &db_200, "wait/200", None, cfg_200.clone());
    rep_200.sync_once().unwrap();
    for i in 1..=200i64 {
        conn_200
            .execute(
                "INSERT INTO items VALUES (?1, ?2, ?3)",
                rusqlite::params![1000 + i, format!("tx-{i}"), "Y".repeat(512)],
            )
            .unwrap();
        rep_200.sync_once().unwrap();
    }
    assert_eq!(rep_200.compaction_count(), 0, "200 uploads should wait uncompacted before threshold 256");
    drop(rep_200);

    // Restart replicator with 200 uncompacted uploads waiting on S3.
    let mut rep_restarted =
        WalReplicator::with_config(Arc::clone(&store), &db_200, "wait/200", None, cfg_200);
    rep_restarted.sync_once().unwrap();
    let rss_after_restart = read_rss_kib();
    let hwm_after_restart = read_hwm_kib();

    let t0 = Instant::now();
    pull_and_compare(&store, "wait/200", &db_200, &dir.path().join("pull_200.sqlite3"), None);
    let restore_ms = t0.elapsed().as_millis();

    // Push remaining 56 uploads to reach `compact_every_txids = 256` -> compaction MUST fire!
    for i in 201..=256i64 {
        conn_200
            .execute(
                "INSERT INTO items VALUES (?1, ?2, ?3)",
                rusqlite::params![1000 + i, format!("tx-{i}"), "Z".repeat(512)],
            )
            .unwrap();
        rep_restarted.sync_once().unwrap();
    }
    assert!(
        rep_restarted.compaction_count() >= 1,
        "remaining 56 uploads after restart must trigger compaction at threshold 256"
    );
    pull_and_compare(&store, "wait/200", &db_200, &dir.path().join("pull_256.sqlite3"), None);
    let hwm_after_compact = read_hwm_kib();
    if let (Some(before), Some(after)) = (rss_before, rss_after_restart) {
        assert!(
            after.saturating_sub(before) < 64 * 1024,
            "restarting with 200 waiting uploads must not blow up RSS (delta={} KiB)",
            after.saturating_sub(before)
        );
    }
    eprintln!(
        "[case4c-200-waiting] rss_before_kib={rss_before:?} rss_after_restart_kib={rss_after_restart:?} hwm_after_restart_kib={hwm_after_restart:?} hwm_after_compact_kib={hwm_after_compact:?} restore_200_uncompacted_ms={restore_ms}"
    );
}

/// Parity check with v0.8.1's `push_sqlite_file`: bootstrapping a damaged local SQLite file
/// MUST fail `PRAGMA quick_check(1)` identically whether `compact_every_txids` is 0 or 64,
/// uploading zero frames to S3.
#[test]
fn case5_damaged_local_file_refused_at_bootstrap_like_v081() {
    use std::io::{Seek, SeekFrom, Write};

    let dir = TempDir::new("damaged-boot");
    let db_path = dir.path().join("corrupt.sqlite3");
    {
        let conn = seed_db(&db_path, 40, "corrupt");
        let _: (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
    }
    // Corrupt the interior B-tree page 2 (valid SQLite header on page 1, broken B-tree payload!).
    {
        let mut f = std::fs::OpenOptions::new().write(true).open(&db_path).unwrap();
        f.seek(SeekFrom::Start(4096)).unwrap();
        f.write_all(&[0xFFu8; 4096]).unwrap();
        f.sync_all().unwrap();
    }

    for compact_every in [0u64, 64u64] {
        let bucket = FaultBucket::new();
        let store: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket) as _;
        let cfg = WalReplicatorConfig {
            compact_every_txids: compact_every,
            ..Default::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&store),
            &db_path,
            format!("damaged/{compact_every}"),
            None,
            cfg,
        );
        let err = rep.sync_once().unwrap_err();
        let msg = err.to_string().to_lowercase();
        assert!(
            msg.contains("quick_check") || msg.contains("integrity") || msg.contains("malformed") || msg.contains("corrupt"),
            "expected integrity refusal for compact_every={compact_every}, got: {err}"
        );
        assert!(
            bucket.objects.lock().is_empty(),
            "damaged DB must upload 0 objects for compact_every={compact_every}"
        );
    }
}

/// P1-1 regression: healthy databases that fail `PRAGMA quick_check(1)` (e.g. legacy NULL in a
/// `NOT NULL` column, or an app-defined collation) MUST still bootstrap cleanly in passive shadow
/// mode AND when live WAL frames exist (matching v0.8.1's exact quick_check scope).
#[test]
fn case6_quick_check_warning_db_bootstraps_in_passive_and_live_wal_modes() {
    let dir = TempDir::new("quickcheck-scope-boot");

    let make_legacy_null_db = |path: &std::path::Path, checkpoint_truncate: bool| -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT);
             INSERT INTO t VALUES (1, NULL), (2, 'ok');
             PRAGMA writable_schema = ON;
             UPDATE sqlite_master
                SET sql = 'CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT NOT NULL)'
              WHERE type = 'table' AND name = 't';
             PRAGMA writable_schema = OFF;",
        )
        .unwrap();
        // Re-open so SQLite parses the updated schema and verify `quick_check(1)` actually fails!
        drop(conn);
        let conn = Connection::open(path).unwrap();
        conn.execute_batch("PRAGMA wal_autocheckpoint = 0;").unwrap();
        let qc: String = conn.query_row("PRAGMA quick_check(1);", [], |r| r.get(0)).unwrap();
        assert_ne!(qc.to_ascii_lowercase(), "ok", "setup expected quick_check(1) to flag legacy NULL");
        if checkpoint_truncate {
            let _: (i64, i64, i64) = conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })
                .unwrap();
        } else {
            // Closing the initial connection above auto-checkpointed the WAL; write a fresh row
            // while holding `conn` open so the WAL genuinely has live uncheckpointed frames!
            conn.execute("INSERT INTO t VALUES (3, 'live-wal')", []).unwrap();
        }
        conn
    };

    // 6A: Passive shadow mode on a truncated-WAL DB whose schema fails `quick_check(1)`.
    let passive_db = dir.path().join("passive_legacy_null.sqlite3");
    drop(make_legacy_null_db(&passive_db, true));
    let bucket_p = FaultBucket::new();
    let store_p: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket_p) as _;
    let cfg_p = WalReplicatorConfig {
        passive_shadow: true,
        async_compact: false,
        ..Default::default()
    };
    let mut rep_p = WalReplicator::with_config(Arc::clone(&store_p), &passive_db, "qc/passive", None, cfg_p);
    let r_p = rep_p.sync_once().expect("passive mode must not refuse legacy-NULL DB at bootstrap");
    assert_eq!(r_p.txid, 1);

    // 6B: Non-passive mode with live uncheckpointed WAL frames whose schema fails `quick_check(1)`.
    let live_db = dir.path().join("live_wal_legacy_null.sqlite3");
    let _keep_conn = make_legacy_null_db(&live_db, false);
    let bucket_l = FaultBucket::new();
    let store_l: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket_l) as _;
    let cfg_l = WalReplicatorConfig {
        passive_shadow: false,
        async_compact: false,
        ..Default::default()
    };
    let mut rep_l = WalReplicator::with_config(Arc::clone(&store_l), &live_db, "qc/live", None, cfg_l);
    let r_l = rep_l.sync_once().expect("live-WAL bootstrap must not refuse legacy-NULL DB");
    assert_eq!(r_l.txid, 1);
}

/// P2-2 regression: an encrypted long-lived VFS handle whose cached page-1 object was GC'd by a
/// peer compactor MUST recover via `#166`'s 404 reindex and re-authenticate page 1 on retry
/// (instead of failing permanently before `reindex_for_compaction`), while still rejecting a
/// wrong tenant key!
#[test]
fn case7_encrypted_compaction_recovers_after_page1_object_is_gc_deleted() {
    use litebucket_vfs::{S3SqliteDb, S3VfsOptions};

    let dir = TempDir::new("enc-page1-404-reindex");
    let db_path = dir.path().join("app.sqlite3");
    let prefix = "enc/page1-gc";
    let key = EncryptionKey::from_bytes([0x42u8; 32]);
    let wrong_key = EncryptionKey::from_bytes([0x99u8; 32]);

    let writer = Connection::open(&db_path).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT);
             INSERT INTO kv VALUES (1, 'v1');",
        )
        .unwrap();

    let bucket = FaultBucket::new();
    let store: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket) as _;

    let cfg = WalReplicatorConfig {
        compact_every_txids: 0,
        async_compact: false,
        ..Default::default()
    };
    let mut rep = WalReplicator::with_config(
        Arc::clone(&store),
        &db_path,
        prefix,
        Some(key.clone()),
        cfg,
    );
    // txid=1: bootstrap (contains page 1).
    assert_eq!(rep.sync_once().unwrap().txid, 1);

    // txid=2, 3, 4: WAL incremental updates (data pages only; page 1 stays in ltx/0001!).
    writer.execute("INSERT INTO kv VALUES (2, 'v2')", []).unwrap();
    assert_eq!(rep.sync_once().unwrap().txid, 2);
    writer.execute("INSERT INTO kv VALUES (3, 'v3')", []).unwrap();
    assert_eq!(rep.sync_once().unwrap().txid, 3);
    // Open peer handle B at txid=3 BEFORE txid=4 arrives so B can create base-3 first.
    let mut opts_b3 = S3VfsOptions::new(prefix);
    opts_b3.encryption_key = Some(key.clone());
    opts_b3.retain_txids = 1;
    opts_b3.retain_duration_secs = 0;
    let peer_b3 = S3SqliteDb::open_with_store(Arc::clone(&store), opts_b3).unwrap();

    writer.execute("INSERT INTO kv VALUES (4, 'v4')", []).unwrap();
    assert_eq!(rep.sync_once().unwrap().txid, 4);

    // Open long-lived encrypted VFS handle A at txid=4 BEFORE any compaction (its index points
    // page 1 at ltx/0001!).
    let mut opts_a = S3VfsOptions::new(prefix);
    opts_a.encryption_key = Some(key.clone());
    opts_a.retain_txids = 1;
    opts_a.retain_duration_secs = 0;
    let handle_a = S3SqliteDb::open_with_store(Arc::clone(&store), opts_a).unwrap();

    // Peer compacts at txid=3 (creates base-3), then at txid=4 with retain_txids=1 (cutoff=3,
    // floor=base-3) -> GC deletes ltx/0001 (where handle A's page 1 lived!).
    assert_eq!(peer_b3.compact_and_gc().unwrap().manifest.snapshot_txid, 3);
    let mut opts_b4 = S3VfsOptions::new(prefix);
    opts_b4.encryption_key = Some(key.clone());
    opts_b4.retain_txids = 1;
    opts_b4.retain_duration_secs = 0;
    let peer_b4 = S3SqliteDb::open_with_store(Arc::clone(&store), opts_b4).unwrap();
    let peer_rep = peer_b4.compact_and_gc().unwrap();
    assert_eq!(peer_rep.manifest.snapshot_txid, 4);
    assert!(
        !bucket.objects.lock().contains_key(&format!("{prefix}/ltx/0000000000000001.ltx")),
        "peer GC must have deleted ltx/0001 so handle A's cached page-1 location is 404"
    );

    // Handle A compacts with its stale index: pass 1 hits 404 on page 1, #166 reindexes from
    // manifest.json, and pass 2 authenticates page 1 from the snapshot chunk and succeeds!
    let a_rep = handle_a
        .compact_and_gc()
        .expect("encrypted handle must recover from GC'd page-1 object via 404 reindex");
    assert_eq!(a_rep.manifest.snapshot_txid, 4);

    // Verify wrong key STILL fails closed (never accepts or rewrites encrypted history).
    let mut opts_bad = S3VfsOptions::new(prefix);
    opts_bad.encryption_key = Some(wrong_key);
    assert!(
        S3SqliteDb::open_with_store(Arc::clone(&store), opts_bad).is_err(),
        "wrong tenant key must still fail closed"
    );
}

/// P0-1 regression: a legacy on-disk `LBPH0001` `.hashes` file loaded across restart has no
/// cryptographic binding to the remote bucket/history, so it MUST NEVER authorize local
/// compaction pages (even after a subsequent incremental upload produces a matching `last_uploaded_ltx` CRC).
#[test]
fn case8_legacy_persisted_hashes_never_authorize_local_compaction_across_recreated_prefix() {
    let dir = TempDir::new("p0-1-legacy-hashes-provenance");
    let db_a = dir.path().join("app.sqlite3");
    let db_b = dir.path().join("other.sqlite3");
    let prefix = "p0-1/reused";

    let conn_a = seed_db(&db_a, 8, "from-db-a");
    let conn_b = seed_db(&db_b, 8, "from-db-b");

    // 1. Replicate DB A into bucket 1 in passive_shadow mode so `.hashes` is written for txid=1.
    let bucket_1 = FaultBucket::new();
    let store_1: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket_1) as _;
    {
        let cfg = WalReplicatorConfig {
            passive_shadow: true,
            persist_position: true,
            compact_every_txids: 0,
            async_compact: false,
            ..Default::default()
        };
        let mut rep1 = WalReplicator::with_config(Arc::clone(&store_1), &db_a, prefix, None, cfg);
        assert_eq!(rep1.sync_once().unwrap().txid, 1);
    }

    // 2. Populate bucket 2 under the SAME prefix with DB B (identical page count & page size!).
    let bucket_2 = FaultBucket::new();
    let store_2: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket_2) as _;
    {
        let cfg = WalReplicatorConfig {
            passive_shadow: true,
            persist_position: false,
            compact_every_txids: 0,
            async_compact: false,
            ..Default::default()
        };
        let mut rep_b = WalReplicator::with_config(Arc::clone(&store_2), &db_b, prefix, None, cfg);
        assert_eq!(rep_b.sync_once().unwrap().txid, 1);
    }

    // 3. Cross-bucket provenance check: restart passive replicator on DB A against bucket 2
    // (same prefix, txid=1, identical page_size/commit_pages -> bookmark hydrates & `.hashes`
    // loads from disk with `verified_in_session = false`). Do 1 incremental commit + compaction:
    // compaction MUST NOT authorize local pages from DB A using unverified on-disk `.hashes`!
    conn_a
        .execute("UPDATE items SET label = 'a-inc' WHERE id = 1", [])
        .unwrap();
    let mut rep_cross = WalReplicator::with_config(
        Arc::clone(&store_2),
        &db_a,
        prefix,
        None,
        WalReplicatorConfig {
            passive_shadow: true,
            persist_position: true,
            compact_every_txids: 1,
            async_compact: false,
            ..Default::default()
        },
    );
    let r_cross = rep_cross.sync_once().unwrap();
    assert_eq!(r_cross.mode, "incremental_wal");
    assert_eq!(rep_cross.compaction_count(), 1);
    assert_eq!(
        rep_cross.local_compaction_count(),
        0,
        "legacy on-disk LBPH0001 hashes loaded across restart must NEVER authorize local compaction across a reused prefix/bucket"
    );
    // Verify unchanged row 8 in bucket 2 STILL holds DB B's data (compacted from S3, not DB A's local file)!
    let restored_b = dir.path().join("restored_b.sqlite3");
    pull_sqlite_file_with_store_opts(Arc::clone(&store_2), prefix, &restored_b, None, None)
        .unwrap();
    let label_8: String = Connection::open(&restored_b)
        .unwrap()
        .query_row("SELECT label FROM items WHERE id = 8", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        label_8, "from-db-b-8",
        "unchanged pages in bucket 2 must NOT be overwritten by DB A's local file via unverified disk .hashes"
    );

    // 4. Same-bucket restart check: restore bucket 1's position + `.hashes` on a fresh DB C and
    // verify that on-disk `.hashes` alone NEVER authorizes local compaction after restart.
    let db_c = dir.path().join("app_c.sqlite3");
    let conn_c = seed_db(&db_c, 8, "from-db-c");
    let bucket_3 = FaultBucket::new();
    let store_3: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket_3) as _;
    {
        let mut rep_c1 = WalReplicator::with_config(
            Arc::clone(&store_3),
            &db_c,
            "p0-1/same-bucket",
            None,
            WalReplicatorConfig {
                passive_shadow: true,
                persist_position: true,
                compact_every_txids: 0,
                async_compact: false,
                ..Default::default()
            },
        );
        assert_eq!(rep_c1.sync_once().unwrap().txid, 1);
    }
    conn_c
        .execute("UPDATE items SET label = 'c-after-restart' WHERE id = 1", [])
        .unwrap();
    let mut rep_c2 = WalReplicator::with_config(
        Arc::clone(&store_3),
        &db_c,
        "p0-1/same-bucket",
        None,
        WalReplicatorConfig {
            passive_shadow: true,
            persist_position: true,
            compact_every_txids: 1,
            async_compact: false,
            ..Default::default()
        },
    );
    let r_c2 = rep_c2.sync_once().unwrap();
    assert_eq!(r_c2.mode, "incremental_wal");
    assert_eq!(rep_c2.compaction_count(), 1);
    assert_eq!(
        rep_c2.local_compaction_count(),
        0,
        "legacy on-disk LBPH0001 hashes loaded across restart must NEVER authorize local compaction"
    );
    pull_and_compare(
        &store_3,
        "p0-1/same-bucket",
        &db_c,
        &dir.path().join("restored_c.sqlite3"),
        None,
    );
    drop((conn_a, conn_b, conn_c));
}

/// P0-3 + P1-4 regression: default production bootstrap (`compact_every_txids: 64`, empty WAL)
/// MUST preserve `#226`'s `nothing_there` envelope-manifest fencing AND full `PRAGMA integrity_check`
/// (catching secondary-index corruption that `quick_check(1)` skips).
#[test]
fn case9_production_bootstrap_fences_envelope_manifest_and_rejects_corrupt_index() {
    use litebucket_vfs::{SnapshotManifest, VfsError};

    let dir = TempDir::new("p0-3-p1-4-bootstrap");

    // 9A (P0-3): Pre-existing zero-txid envelope manifest must fence production bootstrap!
    let db_env = dir.path().join("env.sqlite3");
    let conn_env = seed_db(&db_env, 4, "env");
    let _: (i64, i64, i64) = conn_env
        .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    drop(conn_env);

    let bucket_env = FaultBucket::new();
    let prefix_env = "p0-3/envelope";
    let key = EncryptionKey::from_bytes([0x55u8; 32]);
    let envelope_manifest = SnapshotManifest {
        snapshot_txid: 0,
        snapshot_key: String::new(),
        page_size: 4096,
        commit_pages: 0,
        updated_at_ms: 1,
        chunk_pages: 4096,
        chunks: Vec::new(),
        inline_chunk_b64: None,
        hot_page_ranges: Vec::new(),
        db_checksum: None,
        boot_pack_key: None,
        parent_prefixes: Vec::new(),
        expires_at_ms: None,
        wrapped_dek: Some(litebucket_vfs::WrappedDek {
            version: 1,
            kek_id: Some("test-kek".into()),
            nonce_b64: "BBBB".into(),
            ciphertext_b64: "AAAA".into(),
        }),
        fork_parent_prefix: None,
        fork_txid: None,
        last_ltx: None,
        life: None,
    };
    bucket_env
        .put_object(
            &format!("{prefix_env}/manifest.json"),
            serde_json::to_vec(&envelope_manifest).unwrap(),
        )
        .unwrap();
    let store_env: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket_env) as _;
    let mut rep_env = WalReplicator::with_config(
        Arc::clone(&store_env),
        &db_env,
        prefix_env,
        Some(key),
        WalReplicatorConfig::production(),
    );
    let err = rep_env
        .sync_once()
        .expect_err("production bootstrap must fence pre-existing zero-txid envelope manifest");
    assert!(
        matches!(err, VfsError::Fenced),
        "expected VfsError::Fenced, got {err:?}"
    );
    assert!(
        bucket_env
            .list_prefix(&format!("{prefix_env}/ltx/"))
            .unwrap()
            .is_empty(),
        "fenced bootstrap must not upload any ltx/ files"
    );

    // 9B (P1-4): Secondary-index corruption caught by `PRAGMA integrity_check` (missed by
    // `PRAGMA quick_check(1)`) must be rejected on default production empty-WAL bootstrap!
    let db_idx = dir.path().join("corrupt_idx.sqlite3");
    {
        let conn = Connection::open(&db_idx).unwrap();
        conn.execute_batch(
            "PRAGMA page_size = 4096;
             PRAGMA journal_mode = WAL;
             CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT);
             CREATE INDEX idx_k ON t(k);
             INSERT INTO t VALUES (1, 'alpha'), (2, 'beta');
             PRAGMA wal_checkpoint(TRUNCATE);",
        )
        .unwrap();
    }
    // Corrupt the secondary index's stored key text in the main DB file so the B-tree structure
    // stays valid (`quick_check(1)` = ok) while `integrity_check` catches the table/index mismatch!
    let mut raw = std::fs::read(&db_idx).unwrap();
    let needle = b"alpha";
    let mut hits = Vec::new();
    for i in 0..=raw.len() - needle.len() {
        if &raw[i..i + needle.len()] == needle {
            hits.push(i);
        }
    }
    assert!(hits.len() >= 2, "expected 'alpha' in both table and index pages");
    let last_hit = *hits.last().unwrap();
    raw[last_hit..last_hit + needle.len()].copy_from_slice(b"zzzzz");
    std::fs::write(&db_idx, &raw).unwrap();
    {
        let check = Connection::open(&db_idx).unwrap();
        let qc: String = check.query_row("PRAGMA quick_check(1);", [], |r| r.get(0)).unwrap();
        let ic: String = check.query_row("PRAGMA integrity_check;", [], |r| r.get(0)).unwrap();
        assert_eq!(qc, "ok", "test setup expects quick_check(1) to miss index/table mismatch");
        assert_ne!(ic, "ok", "test setup expects integrity_check to catch index/table mismatch");
    }

    let bucket_idx = FaultBucket::new();
    let store_idx: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket_idx) as _;
    let mut rep_idx = WalReplicator::with_config(
        Arc::clone(&store_idx),
        &db_idx,
        "p1-4/corrupt-idx",
        None,
        WalReplicatorConfig::production(),
    );
    assert!(
        rep_idx.sync_once().is_err(),
        "default production bootstrap must run full PRAGMA integrity_check and reject corrupt index"
    );
}
