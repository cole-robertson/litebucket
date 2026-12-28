//! A batched commit that another writer fenced off is gone. Nothing may report it as durable, no
//! matter who noticed the loss first: usually the background uploader, before the caller's flush.

use std::collections::HashMap;
use std::sync::Arc;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3Metrics, S3MetricsSnapshot};
use litebucket_vfs::{
    S3SqliteDb, S3VfsOptions, SyncMode, VfsError, flush_all_open_dbs, flush_prefix, flush_staged_dbs,
    flush_staged_prefix_or_all, try_flush_all_open_dbs,
};
use parking_lot::{Mutex, RwLock};

const UP: u8 = 0;
const DOWN: u8 = 1;
/// The background's uploads fail, and a commit that uploads itself works: so a rival can be first.
const DOWN_FOR_THE_UPLOADER: u8 = 2;

#[derive(Default)]
struct Bucket {
    objects: Mutex<HashMap<String, (Vec<u8>, String)>>,
    metrics: S3Metrics,
    etags: AtomicU64,
    /// Which uploads fail: [`UP`], [`DOWN`] or [`DOWN_FOR_THE_UPLOADER`].
    outage: AtomicU8,
}

impl Bucket {
    fn store(&self, map: &mut HashMap<String, (Vec<u8>, String)>, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.etags.fetch_add(1, Ordering::Relaxed));
        map.insert(key.to_string(), (body, etag.clone()));
        etag
    }
}

impl BlockingObjectStore for Bucket {
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let in_background = std::thread::current().name().is_some_and(|n| n.starts_with("litebucket-"));
        let outage = self.outage.load(Ordering::SeqCst);
        if outage == DOWN || outage == DOWN_FOR_THE_UPLOADER && in_background {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "down".into() });
        }
        let mut map = self.objects.lock();
        if map.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        Ok(self.store(&mut map, key, body))
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let mut map = self.objects.lock();
        if map.get(key).is_none_or(|(_, current)| current != etag) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        Ok(self.store(&mut map, key, body))
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut map = self.objects.lock();
        Ok(self.store(&mut map, key, body))
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let map = self.objects.lock();
        let (body, etag) = map.get(key).ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        Ok(ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() })
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice(start as usize..body.len().min(end_inclusive as usize + 1)))
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let map = self.objects.lock();
        let found = map.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found
            .map(|(key, (body, etag))| ListedObject {
                key: key.clone(),
                size: body.len() as u64,
                etag: etag.clone(),
            })
            .collect())
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }

    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.metrics.snapshot()
    }

    fn reset_metrics(&self) {
        self.metrics.reset();
    }

    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
}

/// A batched database with its background uploader running, and its table already in the bucket.
fn open(name: &str) -> (Arc<Bucket>, String, S3SqliteDb) {
    open_with(name, 10)
}

fn open_with(name: &str, flush_interval_ms: u64) -> (Arc<Bucket>, String, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let prefix = format!("lost-{name}-{}", std::process::id());
    let mut opts = S3VfsOptions::new(&prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = flush_interval_ms;
    opts.flush_max_pages = 16;
    opts.snapshot_chunk_pages = 64;
    let db = S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY);").unwrap();
    db.flush().unwrap();
    (bucket, prefix, db)
}

/// Another process takes over: it publishes the transaction that this one would publish next.
fn take_over(bucket: &Arc<Bucket>, prefix: &str) {
    let rival = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(prefix)).unwrap();
    rival.conn().execute_batch("INSERT INTO t SELECT max(ifnull(max(id), 0), 999) + 1 FROM t").unwrap();
}

/// Commit a row, and wait until the background uploader has hit the fence and dropped it.
fn commit_and_lose(db: &S3SqliteDb, id: i64) {
    db.conn().execute("INSERT INTO t VALUES (?1)", [id]).unwrap();
    wait_until_lost(db);
}

fn wait_until_lost(db: &S3SqliteDb) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !db.was_fenced() {
        assert!(Instant::now() < deadline, "the uploader never noticed");
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(db.stats().staged_commits, 0, "the commit is gone");
}

/// `try_flush_all_open_dbs` also flushes the databases of tests that run at the same time. It can find a loss before they
/// do. So whoever calls it writes, and all others read.
static ALL_DATABASES: RwLock<()> = RwLock::new(());

fn rows_in_bucket(bucket: &Arc<Bucket>, prefix: &str) -> Vec<i64> {
    let cold = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(prefix)).unwrap();
    let mut rows = cold.conn().prepare("SELECT id FROM t ORDER BY id").unwrap();
    rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

#[test]
fn flush_pragma_reports_a_commit_the_background_uploader_lost() {
    let _others = ALL_DATABASES.read();
    let (bucket, prefix, db) = open("pragma");
    take_over(&bucket, &prefix);
    commit_and_lose(&db, 1);

    for attempt in ["first", "retried"] {
        let err = db.conn().execute_batch("PRAGMA litebucket_flush;").expect_err(attempt);
        // Not "busy": code that repeats on a conflict would write its last row twice.
        assert_eq!(err.sqlite_error_code(), Some(rusqlite::ErrorCode::OperationAborted), "{attempt}");
        assert!(err.to_string().starts_with("LITEBUCKET_LOST_COMMIT: "), "{attempt}: {err}");
    }
    db.conn().execute_batch("PRAGMA litebucket_compact;").expect_err("compaction flushes first");
    assert_eq!(rows_in_bucket(&bucket, &prefix), [1000]);
}

#[test]
fn every_flush_by_handle_or_prefix_reports_it() {
    let _others = ALL_DATABASES.read();
    type Flush = fn(&S3SqliteDb, &str) -> Result<(), VfsError>;
    let ways: [(&str, Flush); 5] = [
        ("handle", |db, _| db.flush().map(drop)),
        ("bookmark", |db, _| db.flush_and_bookmark().map(drop)),
        ("compact", |db, _| db.compact_and_gc().map(drop)),
        ("prefix", |_, prefix| flush_prefix(prefix).map(drop)),
        ("staged", |_, prefix| flush_staged_prefix_or_all(Some(prefix)).map(drop)),
    ];
    let mut silent = Vec::new();
    for (name, flush) in ways {
        let (bucket, prefix, db) = open(name);
        take_over(&bucket, &prefix);
        commit_and_lose(&db, 1);
        for attempt in ["first", "retried"] {
            if !matches!(flush(&db, &prefix), Err(VfsError::Fenced)) {
                silent.push(format!("{name} ({attempt})"));
            }
        }
    }
    assert!(silent.is_empty(), "reported a lost commit as durable: {silent:?}");
}

#[test]
fn shutdown_reports_it() {
    let _alone = ALL_DATABASES.write();
    let (bucket, prefix, db) = open("shutdown");
    take_over(&bucket, &prefix);
    commit_and_lose(&db, 1);
    // Other tests' databases are open in this process too, so look for this one.
    let failed = try_flush_all_open_dbs().expect_err("a commit was lost");
    assert!(failed.iter().any(|(p, e)| *p == prefix && matches!(e, VfsError::Fenced)), "{failed:?}");
}

#[test]
fn each_thread_and_connection_answers_for_its_own_commit() {
    let _others = ALL_DATABASES.read();
    let (bucket, prefix, db) = open("threads");
    let (safe, lost) = (db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap());
    let (committed, wait_for_commit) = std::sync::mpsc::channel();
    let (noticed, wait_for_loss) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        let prefix = &prefix;
        // One thread's commit reaches the bucket, and then another writer takes over.
        safe.execute("INSERT INTO t VALUES (1)", []).unwrap();
        flush_prefix(prefix).unwrap();
        take_over(&bucket, prefix);
        s.spawn(move || {
            lost.execute("INSERT INTO t VALUES (2)", []).unwrap();
            committed.send(()).unwrap();
            wait_for_loss.recv().unwrap();
            assert!(matches!(flush_prefix(prefix), Err(VfsError::Fenced)));
            lost.execute_batch("PRAGMA litebucket_flush;").expect_err("this connection lost its commit");
        });
        wait_for_commit.recv().unwrap();
        wait_until_lost(&db);
        safe.execute_batch("PRAGMA litebucket_flush;").expect("this connection did not");
        flush_prefix(prefix).expect("nor did this thread");
        noticed.send(()).unwrap();
    });
    assert_eq!(rows_in_bucket(&bucket, &prefix), [1, 1000]);
}

#[test]
fn a_thread_that_flushes_for_others_hears_of_a_loss_once() {
    let _alone = ALL_DATABASES.write();
    let (bucket, prefix, db) = open("other-thread");
    take_over(&bucket, &prefix);
    commit_and_lose(&db, 1);
    std::thread::scope(|s| {
        s.spawn(|| {
            assert!(matches!(flush_prefix(&prefix), Err(VfsError::Fenced)));
            flush_prefix(&prefix).expect("a periodic flush must not fail forever");
        });
    });
}

#[test]
fn the_next_transaction_is_only_about_itself() {
    let _others = ALL_DATABASES.read();
    for flush in ["pragma", "handle"] {
        let (bucket, prefix, mut db) = open(&format!("recover-{flush}"));
        take_over(&bucket, &prefix);
        commit_and_lose(&db, 1);
        db.conn().execute_batch("PRAGMA litebucket_flush;").expect_err("lost");
        db.catch_up().unwrap();

        // Reading starts from what is in the bucket. The loss has been reported, by either way.
        let n: i64 = db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1);
        db.flush().expect("told already");
        db.conn().execute_batch("PRAGMA litebucket_flush;").expect("told already");

        db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
        match flush {
            "pragma" => db.conn().execute_batch("PRAGMA litebucket_flush;").unwrap(),
            _ => drop(db.flush().unwrap()),
        }
        assert_eq!(rows_in_bucket(&bucket, &prefix), [2, 1000]);
    }
}

/// Lose row 1 without anybody asking about it, then commit row 2 on the same connection and thread,
/// and wait until row 2 is in the bucket.
fn lose_one_then_commit_another(db: &mut S3SqliteDb, bucket: &Arc<Bucket>, prefix: &str) {
    take_over(bucket, prefix);
    commit_and_lose(db, 1);
    db.conn().execute_batch("PRAGMA litebucket_catch_up;").unwrap();
    db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while rows_in_bucket(bucket, prefix) != [2, 1000] {
        assert!(Instant::now() < deadline, "row 2 never arrived");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// A flush that succeeds means: everything committed here since the last flush is in the bucket. A
/// commit that arrived must not hide an earlier one that didn't.
#[test]
fn a_later_commit_does_not_hide_a_lost_one() {
    type Flush = fn(&S3SqliteDb, &str) -> bool;
    let ways: [(&str, Flush); 8] = [
        ("pragma", |db, _| db.conn().execute_batch("PRAGMA litebucket_flush;").is_ok()),
        ("compact pragma", |db, _| db.conn().execute_batch("PRAGMA litebucket_compact;").is_ok()),
        ("handle", |db, _| db.flush().is_ok()),
        ("bookmark", |db, _| db.flush_and_bookmark().is_ok()),
        ("prefix", |_, prefix| flush_prefix(prefix).is_ok()),
        ("staged", |_, prefix| flush_staged_prefix_or_all(Some(prefix)).is_ok()),
        ("prefix, another thread", |_, prefix| {
            std::thread::scope(|s| s.spawn(|| flush_prefix(prefix).is_ok()).join().unwrap())
        }),
        ("shutdown", |_, prefix| match try_flush_all_open_dbs() {
            Ok(_) => true,
            Err(failed) => !failed.iter().any(|(p, _)| p == prefix),
        }),
    ];
    let _alone = ALL_DATABASES.write();
    let mut silent = Vec::new();
    for (i, (name, flush)) in ways.into_iter().enumerate() {
        let (bucket, prefix, mut db) = open(&format!("hidden-{i}"));
        lose_one_then_commit_another(&mut db, &bucket, &prefix);
        if flush(&db, &prefix) {
            silent.push(name);
        }
    }
    assert!(silent.is_empty(), "row 1 is gone, and these said that everything is safe: {silent:?}");
}

#[test]
fn a_reported_loss_does_not_fail_a_later_commit() {
    let _others = ALL_DATABASES.read();
    let (bucket, prefix, mut db) = open("old-loss");
    take_over(&bucket, &prefix);
    commit_and_lose(&db, 1);
    db.conn().execute_batch("PRAGMA litebucket_flush;").expect_err("row 1 is lost");
    db.catch_up().unwrap();
    db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
    db.conn().execute_batch("PRAGMA litebucket_flush;").expect("row 2 is safe");
    flush_prefix(&prefix).expect("row 2 is safe");
    assert_eq!(rows_in_bucket(&bucket, &prefix), [2, 1000]);
}

/// Many rows in one commit, which then uploads itself. From 64 pages on it goes up in chunks.
fn commit_many(db: &S3SqliteDb, pages: i64) -> rusqlite::Result<usize> {
    let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1 * 500)
                INSERT INTO t SELECT i + 10000 + (SELECT max(id) FROM t) FROM n";
    db.conn().execute(rows, [pages])
}

/// Only a flush that reports the loss may end it. Everything else that can happen in between must not.
#[test]
fn nothing_but_a_report_ends_a_loss() {
    type Between = fn(&mut S3SqliteDb, &Arc<Bucket>, &str);
    let cases: [(&str, Between); 7] = [
        ("a read", |_, _, _| {}),
        ("a commit that flushes at once", |db, _, _| assert!(commit_many(db, 20).is_ok())),
        ("a large commit", |db, _, _| assert!(commit_many(db, 80).is_ok())),
        ("a commit that fails", |db, bucket, prefix| {
            take_over(bucket, prefix);
            commit_many(db, 20).expect_err("another writer was faster");
            db.conn().execute_batch("PRAGMA litebucket_catch_up;").unwrap();
        }),
        ("the handle opens a new connection", |db, bucket, prefix| {
            take_over(bucket, prefix);
            assert!(db.catch_up().unwrap() > 0);
        }),
        ("a flush that only logs errors", |_, _, _| {
            flush_staged_dbs();
            flush_all_open_dbs();
        }),
        ("a loss reported for another database", |db, _, _| {
            let (bucket, prefix, other) = open("another-database");
            take_over(&bucket, &prefix);
            commit_and_lose(&other, 1);
            other.flush().expect_err("lost");
            db.conn().query_row("SELECT count(*) FROM t", [], |_| Ok(())).unwrap();
        }),
    ];
    type Flush = fn(&S3SqliteDb) -> bool;
    let ways: [(&str, Flush); 2] = [
        ("pragma", |db| db.conn().execute_batch("PRAGMA litebucket_flush;").is_ok()),
        ("handle", |db| db.flush().is_ok()),
    ];
    let _alone = ALL_DATABASES.write();
    let mut silent = Vec::new();
    for (i, (between_name, between)) in cases.into_iter().enumerate() {
        for (way, flush) in ways {
            let (bucket, prefix, mut db) = open(&format!("between-{i}-{way}"));
            take_over(&bucket, &prefix);
            commit_and_lose(&db, 1);
            db.conn().execute_batch("PRAGMA litebucket_catch_up;").unwrap();
            between(&mut db, &bucket, &prefix);
            db.conn().query_row("SELECT count(*) FROM t", [], |_| Ok(())).unwrap();
            if flush(&db) {
                silent.push(format!("{between_name} ({way})"));
            }
        }
    }
    assert!(silent.is_empty(), "row 1 is gone, and a flush said OK after: {silent:?}");
}

/// A report covers what was committed before it, not the transaction that is still open.
#[test]
fn a_loss_after_the_report_is_reported_too() {
    let _others = ALL_DATABASES.read();
    for way in ["pragma", "handle"] {
        let flush = |db: &S3SqliteDb| match way {
            "pragma" => db.conn().execute_batch("PRAGMA litebucket_flush;").map_err(VfsError::from),
            _ => db.flush().map(drop),
        };
        let (bucket, prefix, db) = open(&format!("open-transaction-{way}"));
        take_over(&bucket, &prefix);
        commit_and_lose(&db, 1);
        db.conn().execute_batch("PRAGMA litebucket_catch_up; BEGIN; INSERT INTO t VALUES (2);").unwrap();
        flush(&db).expect_err("row 1 is lost");
        take_over(&bucket, &prefix);
        db.conn().execute_batch("COMMIT").unwrap();
        wait_until_lost(&db);
        db.conn().query_row("SELECT count(*) FROM t", [], |_| Ok(())).unwrap();
        flush(&db).expect_err("row 2 is lost too");
    }
}

/// `catch_up()` is how a handle goes on after a loss. It uploads what waits, so it can be the first to
/// find the loss. It must neither get stuck on it nor use up the report.
#[test]
fn catching_up_works_after_a_loss_and_does_not_hide_it() {
    let _others = ALL_DATABASES.read();
    for way in ["pragma", "handle"] {
        let flush = |db: &S3SqliteDb| match way {
            "pragma" => db.conn().execute_batch("PRAGMA litebucket_flush;").map_err(VfsError::from),
            _ => db.flush().map(drop),
        };
        let (bucket, prefix, mut db) = open_with(&format!("catch-up-{way}"), 0); // nothing uploads by itself
        take_over(&bucket, &prefix);
        db.conn().execute("INSERT INTO t VALUES (1)", []).unwrap();
        let found = db.catch_up();
        assert!(matches!(found, Err(VfsError::Fenced)), "{way}: it finds the loss, but got {found:?}");
        assert_eq!(db.catch_up().unwrap(), 1, "{way}: and then goes on");
        db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
        db.catch_up().unwrap();
        assert_eq!(rows_in_bucket(&bucket, &prefix), [2, 1000]);
        flush(&db).expect_err("nobody has reported row 1 yet");

        db.catch_up().unwrap();
        db.conn().execute("INSERT INTO t VALUES (3)", []).unwrap();
        flush(&db).expect("row 1 was reported, and row 3 is safe");
        assert_eq!(rows_in_bucket(&bucket, &prefix), [2, 3, 1000]);
    }
}

/// What a process writes to stderr when commits that said OK are lost: one line for each loss, also if nobody
/// flushes. Nothing for a `COMMIT` that has told the app itself.
#[test]
fn a_loss_is_told_on_stderr() {
    if let Ok(scene) = std::env::var("LOST_COMMITS_SCENE") {
        return scene_for_stderr(&scene);
    }
    let scenes = [
        ("nobody flushes", 1),
        ("two losses", 2),
        ("the next write finds it", 1),
        ("closed", 1),
        ("a commit that uploads itself", 0),
        ("a strict commit", 0),
        ("an outage with many databases", 0),
    ];
    let mut wrong = Vec::new();
    for (scene, want) in scenes {
        let out = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_loss_is_told_on_stderr", "--nocapture"])
            .env("LOST_COMMITS_SCENE", scene)
            .stdout(Stdio::piped())
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        let line = |l: &&str| {
            l.starts_with("[litebucket] lost-")
                && l.contains(": commits that had not reached the bucket yet are lost: up to ")
                && l.ends_with(" s. Look for their rows before you write them again.")
        };
        let lines = stderr.lines().filter(line).count();
        if !out.status.success() || lines != want || stderr.matches("are lost").count() != want {
            wrong.push(format!("{scene}: {lines} lines instead of {want}, {}\n{stderr}", out.status));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

fn scene_for_stderr(scene: &str) {
    match scene {
        "nobody flushes" => {
            let (bucket, prefix, db) = open("a");
            let second = db.open_pooled_conn().unwrap();
            bucket.outage.store(DOWN_FOR_THE_UPLOADER, Ordering::SeqCst);
            for id in 1..=5 {
                db.conn().execute("INSERT INTO t VALUES (?1)", [id]).unwrap();
                second.execute("INSERT INTO t VALUES (?1)", [id + 100]).unwrap();
            }
            take_over(&bucket, &prefix);
            bucket.outage.store(UP, Ordering::SeqCst);
            wait_until_lost(&db);
            drop(second);
            std::thread::sleep(Duration::from_millis(100));
        }
        "two losses" => {
            let (bucket, prefix, db) = open("b");
            for id in 1..=2 {
                take_over(&bucket, &prefix);
                commit_and_lose(&db, id);
                db.conn().execute_batch("PRAGMA litebucket_catch_up;").unwrap();
            }
        }
        "the next write finds it" => {
            let bucket = Arc::new(Bucket::default());
            let mut opts = S3VfsOptions::new("lost-c");
            opts.sync_mode = SyncMode::Batched;
            opts.flush_interval_ms = 0;
            opts.write_lease = true;
            opts.write_lease_ttl_ms = 1_000;
            let db = S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap();
            db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
            db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY);").unwrap();
            db.flush().unwrap();
            db.conn().execute("INSERT INTO t VALUES (1)", []).unwrap();
            db.set_simulated_sigstop(true);
            std::thread::sleep(Duration::from_millis(1_200));
            take_over(&bucket, "lost-c");
            db.set_simulated_sigstop(false);
            let _ = db.conn().execute("INSERT INTO t VALUES (2)", []);
            let _ = db.flush();
            assert!(!rows_in_bucket(&bucket, "lost-c").contains(&1));
        }
        "closed" => {
            let (bucket, prefix, db) = open("d");
            bucket.outage.store(DOWN, Ordering::SeqCst);
            db.conn().execute("INSERT INTO t VALUES (1)", []).unwrap();
            drop(db);
            bucket.outage.store(DOWN_FOR_THE_UPLOADER, Ordering::SeqCst);
            take_over(&bucket, &prefix);
            bucket.outage.store(UP, Ordering::SeqCst);
            std::thread::sleep(Duration::from_secs(3));
            assert_eq!(rows_in_bucket(&bucket, &prefix), [1000]);
        }
        "a commit that uploads itself" => {
            let (bucket, prefix, db) = open("e");
            take_over(&bucket, &prefix);
            commit_many(&db, 20).expect_err("another writer was faster");
        }
        "a strict commit" => {
            let (bucket, prefix, _batched) = open("f");
            let db = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(&prefix)).unwrap();
            db.conn().execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (1)").unwrap();
            take_over(&bucket, &prefix);
            db.conn().execute_batch("COMMIT").expect_err("another writer was faster");
        }
        "an outage with many databases" => {
            let all: Vec<_> = (0..40).map(|i| open(&format!("g{i}"))).collect();
            all.iter().for_each(|(bucket, ..)| bucket.outage.store(DOWN, Ordering::SeqCst));
            let mut waiting = vec![Vec::new(); all.len()];
            let mut refused = 0;
            for id in 1..=5 {
                for ((_, _, db), waiting) in all.iter().zip(&mut waiting) {
                    match db.conn().execute("INSERT INTO t VALUES (?1)", [id]) {
                        Ok(_) => waiting.push(id),
                        Err(_) => refused += 1,
                    }
                    refused += usize::from(commit_many(db, 20).is_err());
                    let _ = db.conn().execute_batch("ROLLBACK");
                }
            }
            assert!(refused >= 200, "only {refused} commits have uploaded themselves");
            all.iter().for_each(|(bucket, ..)| bucket.outage.store(UP, Ordering::SeqCst));
            for ((bucket, prefix, db), waiting) in all.iter().zip(waiting) {
                let deadline = Instant::now() + Duration::from_secs(20);
                while db.flush().is_err() {
                    assert!(Instant::now() < deadline, "{prefix} can't be flushed");
                }
                assert!(waiting.iter().all(|id| rows_in_bucket(bucket, prefix).contains(id)), "{prefix} has lost {waiting:?}");
            }
        }
        other => panic!("{other}"),
    }
}
