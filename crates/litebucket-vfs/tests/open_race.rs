//! An open reads the manifest and lists the commits in two requests. Another node's compaction can land
//! in between and delete commits the open still needs. It must start over, never skip them.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{EncryptionKey, S3SqliteDb, SharedRamCache, S3VfsOptions, VfsError, list_ltx_history_with_store};
use parking_lot::Mutex;

type Hook = Box<dyn FnOnce() + Send>;

/// Runs a hook just before the n-th LIST of `ltx/` answers, once the manifest has been read, or just
/// before the first commit is fetched.
#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    serial: bool,
    manifest_reads: AtomicUsize,
    lists: AtomicUsize,
    list_hook: Mutex<Option<(usize, Hook)>>,
    frame_hook: Mutex<Option<Hook>>,
    /// Runs once a commit is there, before whoever has uploaded it hears of that.
    uploaded_hook: Mutex<Option<Hook>>,
}

impl Bucket {
    fn on_list(&self, n: usize, hook: impl FnOnce() + Send + 'static) {
        self.lists.store(0, SeqCst);
        self.manifest_reads.store(0, SeqCst);
        *self.list_hook.lock() = Some((n, Box::new(hook)));
    }
    fn on_frame(&self, hook: impl FnOnce() + Send + 'static) {
        *self.frame_hook.lock() = Some(Box::new(hook));
    }
    fn hooks_ran(&self) -> bool {
        self.list_hook.lock().is_none() && self.frame_hook.lock().is_none()
    }
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let found = self.objects.lock().get(key).cloned();
        if key.ends_with("/manifest.json") {
            self.manifest_reads.fetch_add(1, SeqCst);
        }
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        if key.contains("/ltx/") {
            let hook = self.frame_hook.lock().take();
            if let Some(run) = hook {
                run();
            }
        }
        let (body, _) = self.objects.lock().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.put(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = self.put(key, body);
        let hook = self.uploaded_hook.lock().take_if(|_| key.contains("/ltx/"));
        hook.into_iter().for_each(|run| run());
        Ok(etag)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        if prefix.ends_with("/ltx/") {
            let n = self.lists.fetch_add(1, SeqCst) + 1;
            let mut hook = self.list_hook.lock();
            if hook.as_ref().is_some_and(|(at, _)| *at == n) {
                let (_, run) = hook.take().unwrap();
                drop(hook);
                while self.manifest_reads.load(SeqCst) == 0 {
                    std::thread::yield_now();
                }
                run();
            }
        }
        let objects = self.objects.lock();
        let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        !self.serial
    }
}

fn open(bucket: &Arc<Bucket>, change: impl FnOnce(&mut S3VfsOptions)) -> Result<S3SqliteDb, VfsError> {
    let mut opts = S3VfsOptions::new("db");
    change(&mut opts);
    S3SqliteDb::open_with_store(Arc::clone(bucket) as Arc<dyn BlockingObjectStore>, opts)
}

/// A writer that never cleans up, with the table there: txid 1.
fn writer(bucket: &Arc<Bucket>) -> S3SqliteDb {
    let db = open(bucket, |o| o.retain_txids = 1_000).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    assert_eq!(db.current_txid(), 1);
    db
}

/// One row per commit, so a missing commit is a missing row.
fn commit(db: &S3SqliteDb, n: u64) {
    for _ in 0..n {
        let id = db.current_txid() as i64;
        db.conn().execute("INSERT INTO t VALUES (?1, hex(randomblob(700)))", [id]).unwrap();
    }
}

/// How many rows there are, if they are the first n and the database is sound.
fn whole(db: &S3SqliteDb) -> Result<i64, String> {
    let row = |sql: &str| db.conn().query_row(sql, [], |r| r.get::<_, String>(0)).map_err(|e| e.to_string());
    let check = row("PRAGMA integrity_check")?;
    let rows = row("SELECT count(*) || ' of ' || max(id) FROM t")?;
    match rows.split_once(" of ") {
        Some((n, max)) if n == max && check == "ok" => Ok(n.parse().unwrap()),
        _ => Err(format!("rows {rows}, integrity_check {check}")),
    }
}

/// Another node compacts, keeps `retain` commits, and adds one more.
fn compact_and_commit(bucket: &Arc<Bucket>, retain: u64) -> impl FnOnce() + Send + 'static {
    let peer = open(bucket, |o| o.retain_txids = retain).unwrap();
    move || {
        peer.compact().unwrap(); // Cleanup deletes up to an older snapshot.
        commit(&peer, retain);
        peer.compact_and_gc().unwrap();
        commit(&peer, 1);
    }
}

/// (commits another node's cleanup keeps, commits since the last compaction). 32 is the default.
const KEPT_AND_TAIL: [(u64, u64); 2] = [(32, 40), (1, 9)];

#[test]
fn a_compaction_between_the_manifest_and_the_listing_leaves_no_hole() {
    let mut wrong = vec![];
    for (kept, tail) in KEPT_AND_TAIL {
        for serial in [false, true] {
            for compacted_before in [true, false] {
                let bucket = Arc::new(Bucket { serial, ..Default::default() });
                let db = writer(&bucket);
                commit(&db, 9);
                if compacted_before {
                    db.compact_and_gc().unwrap();
                }
                commit(&db, tail);
                bucket.on_list(1, compact_and_commit(&bucket, kept));
                let cold = open(&bucket, |_| {}).map_err(|e| e.to_string()).and_then(|db| whole(&db));
                assert!(bucket.hooks_ran());
                if cold != Ok((tail + 10 + kept) as i64) {
                    wrong.push(format!("kept={kept} serial={serial} compacted_before={compacted_before}: {cold:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_compaction_between_the_listing_and_the_commits_does_not_fail_the_open() {
    for (kept, tail) in KEPT_AND_TAIL {
        let bucket = Arc::new(Bucket::default());
        let db = writer(&bucket);
        commit(&db, 9);
        db.compact_and_gc().unwrap();
        commit(&db, tail);
        bucket.on_frame(compact_and_commit(&bucket, kept));
        let cold = open(&bucket, |_| {}).unwrap();
        assert!(bucket.hooks_ran());
        assert_eq!(whole(&cold), Ok((tail + 10 + kept) as i64), "kept={kept}");
    }
}

/// It refused the gap before, but gave up at once.
#[test]
fn a_point_in_time_open_starts_over_too() {
    let bucket = Arc::new(Bucket::default());
    let db = writer(&bucket);
    commit(&db, 9);
    db.compact_and_gc().unwrap();
    commit(&db, 9);
    bucket.on_list(1, compact_and_commit(&bucket, 1));
    let then = open(&bucket, |o| o.pin_txid = Some(19)).unwrap();
    assert!(bucket.hooks_ran());
    assert_eq!((then.current_txid(), whole(&then)), (19, Ok(18)));
}

/// A node that fell behind lists, finds a gap, and loads everything again: the 2nd listing.
#[test]
fn a_compaction_during_a_reload_leaves_no_hole() {
    for background in [false, true] {
        let bucket = Arc::new(Bucket::default());
        let db = writer(&bucket);
        commit(&db, 9);
        let mut behind = open(&bucket, |o| {
            o.auto_refresh_on_lock = background;
            o.refresh_interval_ms = 20;
        })
        .unwrap();
        commit(&db, 8);
        db.compact().unwrap(); // Cleanup deletes up to an older snapshot.
        commit(&db, 1);
        open(&bucket, |o| o.retain_txids = 1).unwrap().compact_and_gc().unwrap();
        commit(&db, 9);
        bucket.on_list(2, compact_and_commit(&bucket, 1));
        if background {
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                match whole(&behind) {
                    Ok(29) => break,
                    Ok(9) => {}
                    // The commits its old version was made of are gone.
                    Err(e) if e.contains("disk I/O error") || e.contains("locked") => {}
                    other => panic!("background: {other:?}"),
                }
                assert!(Instant::now() < deadline, "never caught up");
                std::thread::sleep(Duration::from_millis(10));
            }
        } else {
            behind.catch_up().unwrap();
            assert_eq!(whole(&behind), Ok(29));
        }
        assert!(bucket.hooks_ran());
    }
}

#[test]
fn commits_that_are_really_gone_fail_the_open_after_one_more_try() {
    let bucket = Arc::new(Bucket::default());
    let db = writer(&bucket);
    commit(&db, 3);
    db.compact_and_gc().unwrap();
    commit(&db, 9);
    for txid in [7, 8] {
        bucket.delete_object(&format!("db/ltx/{txid:016x}.ltx")).unwrap();
    }
    bucket.lists.store(0, SeqCst);
    let err = open(&bucket, |_| {}).err().expect("it must not skip txid 7 and 8").to_string();
    assert!(err.contains("no commits for txid 7..=8"), "{err}");
    // Two tries, and one look for a database below this one that could be the reason.
    assert_eq!(bucket.lists.load(SeqCst), 3);
    // Everything before the hole can still be read.
    assert_eq!(whole(&open(&bucket, |o| o.pin_txid = Some(6)).unwrap()), Ok(5));
}

/// `litebucket history` and `--at` first list the commits, and then read each one's time.
#[test]
fn a_cleanup_does_not_fail_the_history() {
    let bucket = Arc::new(Bucket::default());
    let db = writer(&bucket);
    commit(&db, 9);
    db.compact_and_gc().unwrap();
    commit(&db, 9);
    let list = || list_ltx_history_with_store(Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>, "db");
    assert_eq!(list().unwrap().last().unwrap().txid, 19);
    bucket.on_frame(compact_and_commit(&bucket, 1));
    let history = list().unwrap();
    assert!(bucket.hooks_ran());
    assert_eq!(history.last().unwrap().txid, 21);
}

/// `a.n + b.n` is 100 in every version. No commit is large enough for chunks of its own.
fn accounts(db: &S3SqliteDb) {
    db.conn()
        .execute_batch(
            "CREATE TABLE a (n INT, pad BLOB); INSERT INTO a VALUES (100, randomblob(3000));
             CREATE TABLE b (n INT, pad BLOB); INSERT INTO b VALUES (0, randomblob(3000));
             CREATE TABLE f (id INTEGER PRIMARY KEY, pad BLOB);",
        )
        .unwrap();
    for _ in 0..20 {
        db.conn().execute("INSERT INTO f (pad) VALUES (randomblob(3000))", []).unwrap();
    }
}

/// Another process moves 30 from one to the other, and cleans up all uploads from before that.
fn transfer_and_clean_up(bucket: &Arc<Bucket>) {
    let other = open(bucket, |o| (o.snapshot_chunk_pages, o.retain_txids) = (16, 1)).unwrap();
    other.compact().unwrap(); // Cleanup deletes up to an older snapshot.
    other.conn().execute_batch("BEGIN IMMEDIATE; UPDATE a SET n = n - 30; UPDATE b SET n = n + 30; COMMIT").unwrap();
    other.compact_and_gc().unwrap();
}

/// One connection is in the middle of a transaction, and has found everything in SQLite's own cache so far. Another one
/// begins to read. Other databases share the memory cache, so page 1 isn't there any more, nor in the bucket.
#[test]
fn nobody_loads_a_newer_version_under_a_transaction() {
    let mut wrong = Vec::new();
    for refresh in [false, true] {
        let bucket = Arc::new(Bucket::default());
        let memory = SharedRamCache::new(64 * 4096);
        let set = |o: &mut S3VfsOptions| {
            (o.retain_txids, o.snapshot_chunk_pages, o.compact_every_txids) = (1_000, 16, 0);
            (o.shared_ram_cache, o.disk_cache_bytes) = (Some(memory.clone()), 0);
            (o.auto_refresh_on_lock, o.refresh_interval_ms) = (refresh, 0);
        };
        let app = open(&bucket, set).unwrap();
        accounts(&app);
        let (reader, second) = (app.open_pooled_conn().unwrap(), app.open_pooled_conn().unwrap());
        let n = |c: &rusqlite::Connection, table: &str| {
            c.query_row(&format!("SELECT n FROM {table}"), [], |r| r.get::<_, i64>(0)).map_err(|e| e.to_string())
        };
        assert_eq!(n(&reader, "a"), Ok(100)); // now it is in SQLite's own cache
        reader.execute_batch("BEGIN").unwrap();
        let a = n(&reader, "a").unwrap();
        transfer_and_clean_up(&bucket);
        let tenants: Vec<_> = (0..8)
            .map(|tenant| {
                let db = open(&Arc::new(Bucket::default()), |o| {
                    set(o);
                    o.prefix = format!("tenant-{tenant}");
                });
                db.inspect(accounts).unwrap()
            })
            .collect();
        assert_eq!(app.stats().cached_pages, 0, "the others need the memory");
        let other = (n(&second, "a"), n(&second, "b"));
        let b = n(&reader, "b");
        println!("refresh {refresh}: a = {a}, b = {b:?}; the second connection reads {other:?}");
        if b.as_ref().is_ok_and(|b| a + b != 100) {
            wrong.push(format!("refresh {refresh}: a = {a} and b = {b:?} in one transaction"));
        }
        let _ = reader.execute_batch("COMMIT");
        drop(tenants);
        // Once nobody is in the middle of anything, everybody can go on.
        for c in [&reader, &second] {
            let now = (n(c, "a"), n(c, "b"));
            if !matches!(now, (Ok(a), Ok(b)) if a + b == 100) {
                wrong.push(format!("refresh {refresh}: afterwards {now:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Several begin at the same moment, and what they need first is gone. None of them has read anything yet, so the first
/// one loads the newer version, and all go on. If each of them waited for the others, none would ever get through under
/// load.
#[test]
fn those_who_begin_together_all_get_the_newer_version() {
    for refresh in [false, true] {
        let bucket = Arc::new(Bucket::default());
        let memory = SharedRamCache::new(64 * 4096);
        let set = |o: &mut S3VfsOptions| {
            (o.retain_txids, o.snapshot_chunk_pages, o.compact_every_txids) = (1_000, 16, 0);
            (o.shared_ram_cache, o.disk_cache_bytes) = (Some(memory.clone()), 0);
            (o.auto_refresh_on_lock, o.refresh_interval_ms) = (refresh, 60_000);
        };
        let app = open(&bucket, set).unwrap();
        accounts(&app);
        let sum = |c: &rusqlite::Connection| {
            c.query_row("SELECT (SELECT n FROM a) || '+' || (SELECT n FROM b)", [], |r| r.get::<_, String>(0)).map_err(|e| e.to_string())
        };
        let (first, second) = (app.open_pooled_conn().unwrap(), app.open_pooled_conn().unwrap());
        assert_eq!((sum(&first), sum(&second)), (Ok("100+0".into()), Ok("100+0".into())));
        transfer_and_clean_up(&bucket);
        let tenants: Vec<_> = (0..8)
            .map(|tenant| {
                let db = open(&Arc::new(Bucket::default()), |o| {
                    set(o);
                    o.prefix = format!("tenant-{tenant}");
                });
                db.inspect(accounts).unwrap()
            })
            .collect();
        assert_eq!(app.stats().cached_pages, 0, "the others need the memory");
        // While the first one waits for the answer to its first request, the second one begins.
        let (began, begins) = std::sync::mpsc::channel();
        let meanwhile = std::thread::spawn(move || {
            begins.recv().unwrap();
            second.query_row("SELECT n FROM b", [], |r| r.get::<_, i64>(0)).map_err(|e| e.to_string())
        });
        bucket.on_frame(move || {
            began.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(200));
        });
        let now = sum(&first);
        assert!(bucket.hooks_ran(), "it has asked for nothing");
        assert_eq!((meanwhile.join().unwrap(), now), (Ok(30), Ok("70+30".into())), "refresh {refresh}");
        drop(tenants);
    }
}

/// `write_with_retry` was too late, and tries again on the newer version. Another connection is in the middle of a
/// transaction: it must not get into that version, and least of all write something that comes from both.
#[test]
fn a_second_try_waits_for_open_transactions() {
    let bucket = Arc::new(Bucket::default());
    let memory = SharedRamCache::new(64 * 4096);
    let set = |o: &mut S3VfsOptions| {
        (o.retain_txids, o.snapshot_chunk_pages, o.compact_every_txids) = (1_000, 16, 0);
        (o.shared_ram_cache, o.disk_cache_bytes) = (Some(memory.clone()), 0);
    };
    let mut app = open(&bucket, set).unwrap();
    accounts(&app);
    app = open(&bucket, set).unwrap(); // nothing is in SQLite's cache
    app.conn().busy_timeout(Duration::from_secs(10)).unwrap();
    let mut reader = Some(app.open_pooled_conn().unwrap());
    let n = |c: &rusqlite::Connection, table: &str| c.query_row(&format!("SELECT n FROM {table}"), [], |r| r.get::<_, i64>(0));
    assert_eq!(n(reader.as_ref().unwrap(), "a").unwrap(), 100);
    let (mut reading, mut tenants) = (None, Vec::new());
    let mut tries = 0;
    let done = app.write_with_retry(5, |c| {
        tries += 1;
        if let Some(reader) = reader.take() {
            reader.execute_batch("BEGIN").unwrap();
            let a = n(&reader, "a").unwrap(); // from SQLite's own cache
            transfer_and_clean_up(&bucket);
            for tenant in 0..8 {
                let db = open(&Arc::new(Bucket::default()), |o| {
                    set(o);
                    o.prefix = format!("tenant-{tenant}");
                });
                tenants.push(db.inspect(accounts).unwrap()); // the others need the memory
            }
            reading = Some(std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(500)); // the other one tries again by now, if it doesn't wait
                let b = n(&reader, "b").map_err(|e| e.to_string());
                let _ = reader.execute_batch("COMMIT");
                (a, b)
            }));
        }
        let b = n(c, "b")?;
        c.execute("UPDATE b SET n = ?1", [b + 1])
    });
    let (a, b) = reading.unwrap().join().unwrap();
    assert!(tries > 1, "the first one was in time");
    assert!(b == Ok(0) || b.is_err(), "a = {a} and b = {b:?} in one transaction; the write said {done:?} after {tries} tries");
    done.unwrap();
    assert_eq!((n(app.conn(), "a").unwrap(), n(app.conn(), "b").unwrap()), (70, 31));
}

/// Another connection has a transaction open and forgets about it. Catching up waits for it for five seconds, and then
/// says so. Everything else goes on.
#[test]
fn catching_up_does_not_wait_forever() {
    let bucket = Arc::new(Bucket::default());
    let mut app = open(&bucket, |_| ()).unwrap();
    accounts(&app);
    let reader = app.open_pooled_conn().unwrap();
    let n = |c: &rusqlite::Connection| c.query_row("SELECT n FROM a", [], |r| r.get::<_, i64>(0)).map_err(|e| e.to_string());
    reader.execute_batch("BEGIN").unwrap();
    assert_eq!(n(&reader), Ok(100));
    app.conn().busy_timeout(Duration::from_millis(300)).unwrap();
    let (said, says) = std::sync::mpsc::channel();
    let waiting = std::thread::spawn(move || {
        let insert = |c: &rusqlite::Connection| c.execute("INSERT INTO f (pad) VALUES (randomblob(10))", []);
        said.send((app.catch_up().map_err(|e| e.to_string()), app.write_with_retry(3, insert).map_err(|e| e.to_string()))).unwrap();
        app
    });
    let got = says.recv_timeout(Duration::from_secs(60)).expect("it waits forever");
    let busy = |e: &String| e.contains("another connection reads");
    assert!(matches!(&got, (Err(a), Err(b)) if busy(a) && busy(b)), "{got:?}");
    let mut app = waiting.join().unwrap();
    assert_eq!((n(&reader), n(app.conn())), (Ok(100), Ok(100)));
    reader.execute_batch("COMMIT").unwrap();
    app.catch_up().unwrap();
    app.write_with_retry(3, |c| c.execute("INSERT INTO f (pad) VALUES (randomblob(10))", [])).unwrap();
}

/// A `COMMIT` is in the bucket, but its answer is slow. Meanwhile another process commits on top of it, and this one
/// catches up. Then the answer must not set this process back to the version of that commit.
#[test]
fn a_late_answer_does_not_bring_back_an_older_version() {
    let mut wrong = Vec::new();
    for large in [false, true] {
        for clean_up in [false, true] {
            let bucket = Arc::new(Bucket::default());
            let mut app = open(&bucket, |o| (o.retain_txids, o.snapshot_chunk_pages, o.compact_every_txids) = (1_000, 16, 0)).unwrap();
            accounts(&app);
            let (writer, second) = (app.open_pooled_conn().unwrap(), app.open_pooled_conn().unwrap());
            let state = |c: &rusqlite::Connection| {
                let sql = "SELECT (SELECT n FROM a) || ' ' || (SELECT n FROM b) || ' ' || (SELECT count(*) || ' ' || sum(length(pad)) FROM f) || ' '
                           || (SELECT group_concat(integrity_check) FROM pragma_integrity_check)";
                c.query_row(sql, [], |r| r.get::<_, String>(0)).map_err(|e| e.to_string())
            };
            assert_eq!(state(&second).unwrap(), "100 0 20 60000 ok");
            let (there, is_there) = std::sync::mpsc::channel();
            let (answer, answered) = std::sync::mpsc::channel::<()>();
            *bucket.uploaded_hook.lock() = Some(Box::new(move || {
                there.send(()).unwrap();
                answered.recv().unwrap();
            }));
            let rows = if large { 100 } else { 1 };
            let commit = std::thread::spawn(move || {
                let sql = format!(
                    "BEGIN; UPDATE a SET n = n - 10; UPDATE b SET n = n + 10;
                     WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) INSERT INTO f (pad) SELECT randomblob(3000) FROM n; COMMIT"
                );
                (writer.execute_batch(&sql).map_err(|e| e.to_string()), writer)
            });
            is_there.recv_timeout(Duration::from_secs(20)).unwrap();
            if clean_up {
                transfer_and_clean_up(&bucket);
            } else {
                open(&bucket, |_| ()).unwrap().conn().execute_batch("BEGIN; UPDATE a SET n = n - 30; UPDATE b SET n = n + 30; COMMIT").unwrap();
            }
            let caught_up = app.catch_up().map_err(|e| e.to_string());
            answer.send(()).unwrap();
            let (committed, writer) = commit.join().unwrap();
            let in_bucket = |bucket| state(open(bucket, |_| ()).unwrap().conn());
            let truth = in_bucket(&bucket);
            let what = format!("large {large}, clean up {clean_up}: catch_up {caught_up:?}, COMMIT {committed:?}");
            println!("{what}; {truth:?}");
            assert_eq!(truth, Ok(format!("60 40 {} {} ok", 20 + rows, (20 + rows) * 3000)));
            if !writer.is_autocommit() {
                writer.execute_batch("ROLLBACK").unwrap();
            }
            let now = [state(&second), state(&writer), state(app.conn())];
            // If the others have cleaned up its file, nobody can prove any more that the commit is a part of the history.
            let unclear = clean_up && committed.is_err();
            if (committed.is_err() && !unclear) || now.iter().any(|now| *now != truth) {
                wrong.push(format!("{what}, now {now:?} instead of {truth:?}"));
            }
            // And the next one is made on top of both.
            let sql = "BEGIN IMMEDIATE; UPDATE a SET n = n + 1; UPDATE b SET n = n - 1; COMMIT";
            if unclear {
                app.catch_up().unwrap(); // as always after a refused one
            }
            let next = writer.execute_batch(sql);
            let now = [state(&second), state(&writer), in_bucket(&bucket)];
            if next.is_err() || now.iter().any(|now| !now.as_ref().is_ok_and(|now| now.starts_with("61 39 ") && now.ends_with(" ok"))) {
                wrong.push(format!("{what}, then {next:?} and {now:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// SQLite reads page 1 again only when a transaction begins. Not in the middle of one either, if it has next to no cache,
/// or has to give it away: then somebody who was left behind would pass for one who has just begun.
#[test]
fn page_1_is_not_read_again_in_the_middle() {
    let mut wrong = Vec::new();
    let mut refused = 0;
    for cache in ["cache_size = 1000", "cache_size = 1", "cache_size = 0", "mmap_size = 100000000"] {
        for between in ["SELECT 1", "PRAGMA shrink_memory", "PRAGMA schema_version", "SELECT count(*) FROM sqlite_schema", "PRAGMA integrity_check", "SAVEPOINT s; ROLLBACK TO s"] {
            for after in [false, true] {
                let bucket = Arc::new(Bucket::default());
                let memory = SharedRamCache::new(64 * 4096);
                let set = |o: &mut S3VfsOptions| {
                    (o.retain_txids, o.snapshot_chunk_pages, o.compact_every_txids) = (1_000, 16, 0);
                    (o.shared_ram_cache, o.disk_cache_bytes) = (Some(memory.clone()), 0);
                };
                let app = open(&bucket, set).unwrap();
                accounts(&app);
                let (reader, second) = (app.open_pooled_conn().unwrap(), app.open_pooled_conn().unwrap());
                let n = |c: &rusqlite::Connection, table: &str| {
                    c.query_row(&format!("SELECT n FROM {table}"), [], |r| r.get::<_, i64>(0)).map_err(|e| e.to_string())
                };
                let run = |sql: &str| {
                    for sql in sql.split(';') {
                        let mut statement = reader.prepare(sql).unwrap();
                        let mut rows = statement.query([]).unwrap();
                        while let Ok(Some(_)) = rows.next() {}
                    }
                };
                run(&format!("PRAGMA {cache}"));
                n(&reader, "a").unwrap();
                reader.execute_batch("BEGIN").unwrap();
                let a = n(&reader, "a").unwrap();
                if !after {
                    run(between);
                }
                transfer_and_clean_up(&bucket);
                let _tenants: Vec<_> = (0..8)
                    .map(|tenant| {
                        let db = open(&Arc::new(Bucket::default()), |o| {
                            set(o);
                            o.prefix = format!("tenant-{tenant}");
                        });
                        db.inspect(accounts).unwrap()
                    })
                    .collect();
                let other = n(&second, "b");
                if after {
                    run(between);
                }
                // An error ends the transaction, and what comes next is a new one.
                let ended = reader.is_autocommit();
                let b = n(&reader, "b");
                refused += usize::from(ended || b.is_err());
                if !ended && b.as_ref().is_ok_and(|b| a + b != 100) {
                    wrong.push(format!("{cache}, {between}, after {after}: a = {a}, second reads {other:?}, b = {b:?}"));
                }
                let _ = reader.execute_batch("ROLLBACK");
                assert_eq!((n(&reader, "a"), n(&reader, "b")), (Ok(70), Ok(30)), "afterwards");
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(refused > 10, "only {refused}");
}

/// A statement can go on after its transaction has lost the write lock with `ROLLBACK`. It must not read on in the version
/// that was loaded meanwhile, also if that is in memory.
#[test]
fn a_statement_that_goes_on_after_rollback_reads_one_version() {
    let mut wrong = Vec::new();
    for end in ["COMMIT", "ROLLBACK"] {
        for in_memory in [false, true] {
            let bucket = Arc::new(Bucket::default());
            let mut app = open(&bucket, |o| (o.retain_txids, o.snapshot_chunk_pages, o.compact_every_txids) = (1_000, 16, 0)).unwrap();
            accounts(&app);
            let (writer, second) = (app.open_pooled_conn().unwrap(), app.open_pooled_conn().unwrap());
            let both = "SELECT n FROM a UNION ALL SELECT n FROM b";
            writer.execute_batch("BEGIN IMMEDIATE").unwrap();
            let mut statement = writer.prepare(both).unwrap();
            let mut rows = statement.query([]).unwrap();
            let a: i64 = rows.next().unwrap().unwrap().get(0).unwrap();
            transfer_and_clean_up(&bucket);
            app.catch_up().unwrap();
            let ended = writer.execute_batch(end).map_err(|e| e.to_string());
            if in_memory {
                let now: Vec<i64> = second.prepare(both).unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
                assert_eq!(now, [70, 30]);
            }
            let b = rows.next().map(|row| row.unwrap().get::<_, i64>(0).unwrap()).map_err(|e| e.to_string());
            if b.as_ref().is_ok_and(|b| a + b != 100) {
                wrong.push(format!("{end} {ended:?}, in memory {in_memory}: one statement reads {a} and {b:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The late answer is for a commit that makes the database smaller. SQLite then also cuts the file, but others have written
/// on top of it meanwhile, and made it larger again.
#[test]
fn a_late_answer_to_vacuum() {
    let bucket = Arc::new(Bucket::default());
    let mut app = open(&bucket, |o| (o.retain_txids, o.snapshot_chunk_pages, o.compact_every_txids) = (1_000, 1_000, 0)).unwrap();
    accounts(&app);
    app.conn().execute_batch("DELETE FROM f WHERE id > 2").unwrap();
    let (writer, second) = (app.open_pooled_conn().unwrap(), app.open_pooled_conn().unwrap());
    let (there, is_there) = std::sync::mpsc::channel();
    let (answer, answered) = std::sync::mpsc::channel::<()>();
    *bucket.uploaded_hook.lock() = Some(Box::new(move || {
        there.send(()).unwrap();
        answered.recv().unwrap();
    }));
    let vacuum = std::thread::spawn(move || (writer.execute_batch("VACUUM").map_err(|e| e.to_string()), writer));
    is_there.recv_timeout(Duration::from_secs(20)).unwrap();
    let more = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 40) INSERT INTO f (pad) SELECT randomblob(3000) FROM n";
    open(&bucket, |_| ()).unwrap().conn().execute_batch(more).unwrap();
    assert!(app.catch_up().unwrap() > 0);
    answer.send(()).unwrap();
    let (done, writer) = vacuum.join().unwrap();
    assert_eq!(done, Ok(()), "it is in the bucket");
    let state = |c: &rusqlite::Connection| {
        let sql = "SELECT count(*) || ' ' || sum(length(pad)) || ' ' || (SELECT group_concat(integrity_check) FROM pragma_integrity_check) FROM f";
        c.query_row(sql, [], |r| r.get::<_, String>(0)).unwrap()
    };
    for c in [&second, &writer, open(&bucket, |_| ()).unwrap().conn()] {
        assert_eq!(state(c), "42 126000 ok");
    }
    writer.execute_batch("INSERT INTO f (pad) VALUES (randomblob(3000))").unwrap();
    for c in [&second, &writer, open(&bucket, |_| ()).unwrap().conn()] {
        assert_eq!(state(c), "43 129000 ok");
    }
}

/// A handle has no `busy_timeout` by default. Somebody who only reads for a moment is waited for all the same.
#[test]
fn catching_up_waits_for_a_short_query() {
    let bucket = Arc::new(Bucket::default());
    let mut app = open(&bucket, |_| ()).unwrap();
    accounts(&app);
    for _ in 0..3 {
        let reader = app.open_pooled_conn().unwrap();
        reader.execute_batch("BEGIN; SELECT * FROM a").unwrap();
        let reading = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            reader.execute_batch("COMMIT").unwrap();
        });
        app.write_with_retry(3, |c| c.execute("INSERT INTO f (pad) VALUES (x'00')", [])).unwrap();
        reading.join().unwrap();
    }
}

/// A transaction larger than a snapshot chunk writes whole chunks, with the old pages around what it changed.
/// Another process has cleaned up: this one still knows those pages by uploads that are gone.
#[test]
fn a_large_transaction_works_after_somebody_else_cleaned_up() {
    // The packages refresh before a transaction, the Rust library doesn't by default.
    for (encrypted, refresh) in [(false, false), (false, true), (true, false)] {
        let bucket = Arc::new(Bucket::default());
        let set = |o: &mut S3VfsOptions, retain| {
            o.snapshot_chunk_pages = 16;
            o.compact_every_txids = 0;
            o.retain_txids = retain;
            o.encryption_key = encrypted.then(|| EncryptionKey::from_bytes([7; 32]));
        };
        let app = open(&bucket, |o| {
            set(o, 1_000);
            (o.auto_refresh_on_lock, o.refresh_interval_ms) = (refresh, 0);
        })
        .unwrap();
        app.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        commit(&app, 59);
        open(&bucket, |o| set(o, 1)).unwrap().compact().unwrap(); // Cleanup deletes up to an older snapshot.
        commit(&app, 1);
        open(&bucket, |o| set(o, 1)).unwrap().compact_and_gc().unwrap();
        let large = "WITH RECURSIVE n(i) AS (SELECT 61 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
                     INSERT INTO t SELECT i, hex(randomblob(700)) FROM n";
        app.conn().execute_batch(large).unwrap_or_else(|e| panic!("encrypted={encrypted} refresh={refresh}: {e}"));
        assert_eq!(whole(&app), Ok(200), "encrypted={encrypted} refresh={refresh}");
        assert_eq!(whole(&open(&bucket, |o| set(o, 1)).unwrap()), Ok(200), "encrypted={encrypted} refresh={refresh}");
    }
}

/// The same, but the other process has also committed. Its commit must not be lost.
#[test]
fn a_large_transaction_is_refused_if_somebody_else_committed_too() {
    let bucket = Arc::new(Bucket::default());
    let set = |o: &mut S3VfsOptions, retain| {
        o.snapshot_chunk_pages = 16;
        o.compact_every_txids = 0;
        o.retain_txids = retain;
    };
    let app = open(&bucket, |o| {
        set(o, 1_000);
        (o.auto_refresh_on_lock, o.refresh_interval_ms) = (true, 0);
    })
    .unwrap();
    app.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    commit(&app, 60);
    let large = "WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < 250)
                 INSERT INTO t SELECT i, hex(randomblob(700)) FROM n;";
    app.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
    app.conn().execute_batch(large).unwrap();
    let other = open(&bucket, |o| set(o, 1)).unwrap();
    other.compact().unwrap(); // Cleanup deletes up to an older snapshot.
    commit(&other, 1);
    other.compact_and_gc().unwrap();
    app.conn().execute_batch("COMMIT").unwrap_err();
    app.conn().execute_batch("ROLLBACK").unwrap();
    app.conn().execute_batch(&format!("BEGIN IMMEDIATE; {large} COMMIT")).unwrap();
    for db in [&app, &open(&bucket, |o| set(o, 1)).unwrap()] {
        let count = |sql: &str| db.conn().query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
        assert_eq!((count("SELECT count(*) FROM t WHERE id < 100"), count("SELECT count(*) FROM t")), (61, 212));
    }
}

/// The same for our own compactions. They would fail for as long as this process runs, and nothing would be merged.
#[test]
fn a_compaction_works_after_somebody_else_cleaned_up() {
    for detached in [true, false] {
        let bucket = Arc::new(Bucket::default());
        let set = |o: &mut S3VfsOptions, retain| {
            o.snapshot_chunk_pages = 16;
            o.compact_every_txids = 0;
            o.retain_txids = retain;
        };
        let app = open(&bucket, |o| set(o, 1_000)).unwrap();
        app.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        commit(&app, 59);
        open(&bucket, |o| set(o, 1)).unwrap().compact().unwrap(); // Cleanup deletes up to an older snapshot.
        commit(&app, 1);
        open(&bucket, |o| set(o, 1)).unwrap().compact_and_gc().unwrap();
        commit(&app, 3);
        let compacted = if detached { app.compact_and_gc().map(|r| r.manifest.snapshot_txid) } else { app.compact().map(|m| m.snapshot_txid) };
        assert_eq!(compacted.unwrap_or_else(|e| panic!("detached={detached}: {e}")), 64);
        assert_eq!(whole(&app), Ok(63));
        assert_eq!(whole(&open(&bucket, |_| {}).unwrap()), Ok(63));
    }
}

/// With the shipped settings, in a server that has only followed so far and read everything in between. It
/// knows the pages by the other one's uploads, and the other one's cleanup deletes all but the last 32.
#[test]
fn a_server_that_only_followed_can_write_much_and_compact() {
    for what in ["a large transaction", "compact", "compact and clean up"] {
        let bucket = Arc::new(Bucket::default());
        let set = |o: &mut S3VfsOptions| {
            (o.snapshot_chunk_pages, o.compact_every_txids) = (16, 0);
            (o.auto_refresh_on_lock, o.refresh_interval_ms) = (true, 0);
        };
        let other = open(&bucket, set).unwrap();
        other.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        let follower = open(&bucket, set).unwrap();
        for n in 1..=6 {
            commit(&other, 10);
            assert_eq!(whole(&follower), Ok(n * 10));
            if n == 2 {
                other.compact().unwrap(); // Cleanup deletes up to an older snapshot.
            }
        }
        other.compact_and_gc().unwrap();
        let uploads = bucket.objects.lock().keys().filter(|k| k.contains("/ltx/")).count();
        assert!((40..=41).contains(&uploads), "{uploads} of 61 uploads are left");

        let rows = match what {
            "a large transaction" => {
                let large = "WITH RECURSIVE n(i) AS (SELECT 61 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
                             INSERT INTO t SELECT i, hex(randomblob(700)) FROM n";
                follower.conn().execute_batch(large).unwrap_or_else(|e| panic!("{what}: {e}"));
                200
            }
            _ => {
                let done = if what == "compact" { follower.compact().map(|_| ()) } else { follower.compact_and_gc().map(|_| ()) };
                done.unwrap_or_else(|e| panic!("{what}: {e}"));
                60
            }
        };
        for db in [&follower, &other, &open(&bucket, set).unwrap()] {
            assert_eq!(whole(db), Ok(rows), "{what}");
        }
    }
}

/// Our own compaction finds an upload gone. One connection is in the middle of a transaction, another one waits.
#[test]
fn a_compaction_loads_nothing_newer_under_a_transaction() {
    for refresh in [false, true] {
        for detached in [false, true] {
            for others_commit in [false, true] {
                let what = format!("refresh {refresh}, detached {detached}, others commit {others_commit}");
                let bucket = Arc::new(Bucket::default());
                let app = open(&bucket, |o| {
                    (o.retain_txids, o.snapshot_chunk_pages, o.compact_every_txids) = (1_000, 16, 0);
                    (o.auto_refresh_on_lock, o.refresh_interval_ms) = (refresh, 0);
                })
                .unwrap();
                accounts(&app);
                open(&bucket, |o| (o.snapshot_chunk_pages, o.retain_txids) = (16, 1)).unwrap().compact().unwrap(); // Cleanup deletes up to an older snapshot.
                app.conn().execute_batch("INSERT INTO f (pad) VALUES (x'00')").unwrap();
                let (reader, second) = (app.open_pooled_conn().unwrap(), app.open_pooled_conn().unwrap());
                let n = |c: &rusqlite::Connection, table: &str| {
                    c.query_row(&format!("SELECT n FROM {table}"), [], |r| r.get::<_, i64>(0)).map_err(|e| e.to_string())
                };
                assert_eq!(n(&reader, "a"), Ok(100)); // now it is in SQLite's own cache
                reader.execute_batch("BEGIN").unwrap();
                assert_eq!(n(&reader, "a"), Ok(100));
                if others_commit {
                    transfer_and_clean_up(&bucket);
                } else {
                    open(&bucket, |o| (o.snapshot_chunk_pages, o.retain_txids) = (16, 1)).unwrap().compact_and_gc().unwrap();
                }
                let done = if detached { app.compact_and_gc().map(drop) } else { app.compact().map(drop) };
                assert_eq!(done.is_err(), others_commit, "{what}: {done:?}");
                let b = n(&reader, "b");
                assert!(b == Ok(0) || others_commit && b.is_err(), "{what}: a = 100 and b = {b:?} in one transaction");
                let _ = reader.execute_batch("COMMIT");
                for c in [&reader, &second, app.conn()] {
                    let now = (n(c, "a"), n(c, "b"));
                    assert!(matches!(now, (Ok(a), Ok(b)) if a + b == 100), "{what}: afterwards {now:?}");
                }
            }
        }
    }
}
