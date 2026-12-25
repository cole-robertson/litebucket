//! Strict group commit: many connections share one PUT, and COMMIT still means "in the bucket".

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use rusqlite::{Connection, ErrorCode};

// ------------------------------------------------------------------------------------------------
// A bucket whose commit PUTs can be held, refused, lost or overtaken
// ------------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// 503, nothing stored.
    Refused,
    /// Stored, but the answer is a 503.
    LandedThen503,
    /// Another writer stores a real commit at this txid first.
    Rival,
}

type Objects = BTreeMap<String, (Vec<u8>, String)>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<Objects>,
    tag: AtomicU64,
}

impl Bucket {
    fn copy(&self) -> Arc<Bucket> {
        Arc::new(Bucket {
            objects: Mutex::new(self.objects.lock().unwrap().clone()),
            tag: AtomicU64::new(1 << 40),
        })
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|(_, tag)| tag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = format!("\"{}\"", self.tag.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body, tag.clone()));
        Ok(tag)
    }
}

/// One client of a [`Bucket`].
struct Client {
    bucket: Arc<Bucket>,
    rtt: Duration,
    /// Commit PUTs wait here while it is `true`.
    held: Mutex<bool>,
    held_changed: Condvar,
    waiting: AtomicU64,
    faults: Mutex<VecDeque<Fault>>,
    commit_puts: AtomicU64,
    requests: AtomicU64,
}

impl Client {
    fn new(bucket: &Arc<Bucket>, rtt_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            bucket: Arc::clone(bucket),
            rtt: Duration::from_millis(rtt_ms),
            held: Mutex::new(false),
            held_changed: Condvar::new(),
            waiting: AtomicU64::new(0),
            faults: Mutex::new(VecDeque::new()),
            commit_puts: AtomicU64::new(0),
            requests: AtomicU64::new(0),
        })
    }
    fn hold(&self, hold: bool) {
        *self.held.lock().unwrap() = hold;
        self.held_changed.notify_all();
    }
    fn fail_next(&self, faults: impl IntoIterator<Item = Fault>) {
        self.faults.lock().unwrap().extend(faults);
    }
    fn round_trip(&self) {
        self.requests.fetch_add(1, SeqCst);
        std::thread::sleep(self.rtt);
    }
}

impl BlockingObjectStore for Client {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.round_trip();
        let objects = self.bucket.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice(start as usize..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.round_trip();
        self.bucket.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut fault = None;
        if key.contains("/ltx/") {
            self.commit_puts.fetch_add(1, SeqCst);
            self.waiting.fetch_add(1, SeqCst);
            let mut held = self.held.lock().unwrap();
            while *held {
                let timeout;
                (held, timeout) = self.held_changed.wait_timeout(held, PATIENCE).unwrap();
                if timeout.timed_out() {
                    break; // the test failed: let its threads end
                }
            }
            drop(held);
            self.waiting.fetch_sub(1, SeqCst);
            fault = self.faults.lock().unwrap().pop_front();
        }
        self.round_trip();
        let unavailable = || S3Error::Status { status: 503, key: key.into(), body: "test".into() };
        match fault {
            Some(Fault::Refused) => return Err(unavailable()),
            Some(Fault::LandedThen503) => {
                self.bucket.put(key, body, |tag| tag.is_none())?;
                return Err(unavailable());
            }
            Some(Fault::Rival) => rival_commit(&self.bucket),
            None => {}
        }
        self.bucket.put(key, body, |tag| tag.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.round_trip();
        self.bucket.put(key, body, |tag| tag == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.round_trip();
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.round_trip();
        let objects = self.bucket.objects.lock().unwrap();
        Ok(objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, (body, etag))| ListedObject {
                key: key.clone(),
                size: body.len() as u64,
                etag: etag.clone(),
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
}

const PREFIX: &str = "group/db";

/// A process that ignores the write lease commits one row at the next free txid.
fn rival_commit(bucket: &Arc<Bucket>) {
    let db = S3SqliteDb::open_with_store(Client::new(bucket, 0), S3VfsOptions::new(PREFIX)).unwrap();
    db.conn().execute("INSERT INTO rival DEFAULT VALUES", []).unwrap();
}

// ------------------------------------------------------------------------------------------------
// Pools
// ------------------------------------------------------------------------------------------------

fn options() -> S3VfsOptions {
    let mut o = S3VfsOptions::new(PREFIX);
    o.sync_mode = SyncMode::Strict;
    o.strict_group_commit = Some(true);
    o.auto_refresh_on_lock = true;
    o.refresh_interval_ms = 500;
    o
}

fn seeded() -> Arc<Bucket> {
    let bucket = Arc::new(Bucket::default());
    let db = S3SqliteDb::open_with_store(Client::new(&bucket, 0), options()).unwrap();
    db.conn()
        .execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
             CREATE TABLE counter (id INTEGER PRIMARY KEY, n INTEGER NOT NULL);
             CREATE TABLE rival (id INTEGER PRIMARY KEY);
             INSERT INTO counter VALUES (1, 0);",
        )
        .unwrap();
    bucket
}

struct Pool {
    bucket: Arc<Bucket>,
    client: Arc<Client>,
    db: S3SqliteDb,
}

impl Pool {
    fn on(bucket: &Arc<Bucket>, rtt_ms: u64, options: S3VfsOptions) -> Self {
        let client = Client::new(bucket, rtt_ms);
        let db = S3SqliteDb::open_with_store(client.clone(), options).unwrap();
        db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
        Self { bucket: Arc::clone(bucket), client, db }
    }
    fn new() -> Self {
        Self::on(&seeded(), 0, options())
    }
    fn conn(&self) -> Connection {
        let c = self.db.open_pooled_conn().unwrap();
        c.busy_timeout(Duration::from_secs(10)).unwrap();
        c
    }
    /// Wait until `n` transactions are staged behind the PUT that is held.
    fn wait_staged(&self, n: u64) {
        until(|| self.client.waiting.load(SeqCst) == 1 && self.db.stats().staged_commits == n);
    }
}

const PATIENCE: Duration = Duration::from_secs(20);

/// Stops the other threads of a test when it is dropped, also by a failed assertion.
struct StopOnDrop<'a>(&'a AtomicBool);
impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

#[track_caller]
fn until(done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < PATIENCE, "timed out");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Run `f` on a thread that borrows the connection for the rest of the scope.
fn on_thread<'s, 'e>(
    s: &'s std::thread::Scope<'s, 'e>,
    c: &'e mut Connection,
    f: impl FnOnce(&Connection) + Send + 's,
) {
    s.spawn(move || f(c));
}

fn insert(c: &Connection, id: i64) -> rusqlite::Result<()> {
    c.execute("INSERT INTO t VALUES (?1, 'x')", [id]).map(|_| ())
}

fn ids(c: &Connection) -> Vec<i64> {
    c.prepare("SELECT id FROM t ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn one<T: rusqlite::types::FromSql>(c: &Connection, sql: &str) -> T {
    c.query_row(sql, [], |r| r.get(0)).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// What a new process finds.
fn cold(bucket: &Arc<Bucket>) -> S3SqliteDb {
    let db = S3SqliteDb::open_with_store(Client::new(bucket, 0), S3VfsOptions::new(PREFIX)).unwrap();
    db.verify_ltx_chain().unwrap();
    assert_eq!(one::<String>(db.conn(), "PRAGMA integrity_check"), "ok");
    db
}

#[track_caller]
fn assert_io_error<T: std::fmt::Debug>(r: rusqlite::Result<T>) {
    let e = r.expect_err("must fail");
    assert_eq!(e.sqlite_error_code(), Some(ErrorCode::SystemIoFailure), "{e}");
}

// ------------------------------------------------------------------------------------------------
// The win
// ------------------------------------------------------------------------------------------------

#[test]
fn one_put_carries_every_writer_that_is_waiting() {
    let pool = Pool::new();
    let conns: Vec<Connection> = (0..9).map(|_| pool.conn()).collect();
    let before = pool.client.commit_puts.load(SeqCst);
    pool.client.hold(true);
    std::thread::scope(|s| {
        for (i, c) in conns.into_iter().enumerate() {
            s.spawn(move || insert(&c, i as i64).unwrap());
            if i == 0 {
                pool.wait_staged(0);
            }
        }
        pool.wait_staged(8);
        pool.client.hold(false);
    });
    assert_eq!(pool.client.commit_puts.load(SeqCst) - before, 2);
    assert_eq!(ids(cold(&pool.bucket).conn()), (0..9).collect::<Vec<_>>());
}

#[test]
fn a_lone_writer_sends_what_it_sent_before() {
    let count = |group: bool| {
        let bucket = seeded();
        let mut o = options();
        o.strict_group_commit = Some(group);
        o.write_lease = true;
        o.write_lease_ttl_ms = 60_000;
        let pool = Pool::on(&bucket, 0, o);
        let c = pool.conn();
        insert(&c, 1000).unwrap();
        let (puts, all) = (pool.client.commit_puts.load(SeqCst), pool.client.requests.load(SeqCst));
        for i in 0..40 {
            insert(&c, i).unwrap();
        }
        (pool.client.commit_puts.load(SeqCst) - puts, pool.client.requests.load(SeqCst) - all)
    };
    let (off, on) = (count(false), count(true));
    assert_eq!(off.0, 40);
    assert_eq!(off.0, on.0);
    // The lease poller may add a request to either.
    assert!(on.1.abs_diff(off.1) <= 2, "requests: off {off:?}, on {on:?}");
}

#[test]
fn the_switch_turns_it_off() {
    let mut o = options();
    o.strict_group_commit = Some(false);
    let pool = Pool::on(&seeded(), 0, o);
    let (mut a, b) = (pool.conn(), pool.conn());
    b.busy_timeout(Duration::ZERO).unwrap();
    pool.client.hold(true);
    std::thread::scope(|s| {
        on_thread(s, &mut a, |c| insert(c, 1).unwrap());
        until(|| pool.client.waiting.load(SeqCst) == 1);
        let e = insert(&b, 2).unwrap_err();
        assert_eq!(e.sqlite_error_code(), Some(ErrorCode::DatabaseBusy));
        pool.client.hold(false);
    });
}

/// Without a lease, processes race for txids, and applications retry a lost race on `SQLITE_BUSY`.
/// That stays as it is. With a lease, commits are grouped.
#[test]
fn by_default_it_follows_the_lease() {
    for lease in [false, true] {
        let mut o = options();
        o.strict_group_commit = None;
        o.write_lease = lease;
        let pool = Pool::on(&seeded(), 0, o);
        let (c, _other) = (pool.conn(), pool.conn());
        insert(&c, 1).unwrap();
        pool.client.fail_next([Fault::Rival]);
        let e = insert(&c, 2).unwrap_err();
        let expected = if lease { ErrorCode::SystemIoFailure } else { ErrorCode::DatabaseBusy };
        assert_eq!(e.sqlite_error_code(), Some(expected), "lease={lease}: {e}");
        insert(&c, 3).unwrap();
        assert_eq!(ids(cold(&pool.bucket).conn()), [1, 3]);
    }
}

// ------------------------------------------------------------------------------------------------
// Nobody is told "ok" too early, and a failed COMMIT leaves nothing behind
// ------------------------------------------------------------------------------------------------

#[test]
fn commit_returns_only_after_the_put() {
    let pool = Pool::new();
    let mut c = pool.conn();
    let done = AtomicBool::new(false);
    pool.client.hold(true);
    std::thread::scope(|s| {
        on_thread(s, &mut c, |c| {
            insert(c, 1).unwrap();
            done.store(true, SeqCst);
        });
        until(|| pool.client.waiting.load(SeqCst) == 1);
        std::thread::sleep(Duration::from_millis(100));
        assert!(!done.load(SeqCst), "told ok while the PUT was still waiting");
        assert!(ids(cold(&pool.bucket.copy()).conn()).is_empty());
        pool.client.hold(false);
    });
    assert_eq!(ids(cold(&pool.bucket).conn()), [1]);
}

/// Every journal mode the VFS accepts, in both locking modes, for both ways a PUT can fail.
#[test]
fn a_failed_commit_leaves_nothing_behind_in_any_journal_mode() {
    let refused = [Fault::Refused; 4].as_slice();
    for locking in ["NORMAL", "EXCLUSIVE"] {
        for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"] {
            for faults in [refused, &[Fault::Rival]] {
                let what = format!("{locking} {journal} {faults:?}");
                let pool = Pool::new();
                let c = pool.conn();
                // Fill the page cache, so that keeping it would show.
                c.execute_batch("INSERT INTO t VALUES (1, 'old')").unwrap();
                assert_eq!(one::<String>(&c, "SELECT v FROM t"), "old", "{what}");
                assert_eq!(
                    one::<String>(&c, &format!("PRAGMA locking_mode={locking}")).to_uppercase(),
                    locking
                );
                assert_eq!(
                    one::<String>(&c, &format!("PRAGMA journal_mode={journal}")).to_uppercase(),
                    journal
                );
                pool.client.fail_next(faults.iter().copied());
                c.execute_batch(
                    "BEGIN IMMEDIATE; UPDATE t SET v = 'lost'; INSERT INTO t VALUES (2, 'lost');
                     UPDATE counter SET n = n + 1; CREATE TABLE lost (x);",
                )
                .unwrap();
                assert_io_error(c.execute_batch("COMMIT"));
                assert!(c.is_autocommit(), "{what}: the transaction must be over");
                if locking == "EXCLUSIVE" {
                    // Give the lock back, as an application has to after an I/O error.
                    let _: String = one(&c, "PRAGMA locking_mode=NORMAL");
                }

                let look = |c: &Connection, who: &str| {
                    assert_eq!(one::<String>(c, "SELECT group_concat(v) FROM t"), "old", "{what} {who}");
                    assert_eq!(one::<i64>(c, "SELECT n FROM counter"), 0, "{what} {who}");
                    let lost: i64 = one(c, "SELECT count(*) FROM sqlite_schema WHERE name = 'lost'");
                    assert_eq!(lost, 0, "{what} {who}");
                };
                look(&c, "same connection");
                look(&pool.conn(), "another connection");
                // The next transaction builds on what is in the bucket.
                c.execute_batch("UPDATE counter SET n = n + 1; UPDATE t SET v = v || '+'")
                    .unwrap_or_else(|e| panic!("{what}: {e}"));
                let after = cold(&pool.bucket);
                assert_eq!(one::<String>(after.conn(), "SELECT group_concat(v) FROM t"), "old+", "{what}");
                assert_eq!(one::<i64>(after.conn(), "SELECT n FROM counter"), 1, "{what}");
            }
        }
    }
}

#[test]
fn autocommit_and_savepoint_commits_fail_the_same_way() {
    for sql in [
        "INSERT INTO t VALUES (1, 'lost')",
        "SAVEPOINT a; INSERT INTO t VALUES (1, 'lost'); RELEASE a",
        "SAVEPOINT a; SAVEPOINT b; INSERT INTO t VALUES (1, 'lost'); RELEASE b; RELEASE a",
        "BEGIN; SAVEPOINT a; INSERT INTO t VALUES (1, 'lost'); RELEASE a; COMMIT",
        "BEGIN; INSERT INTO t VALUES (1, 'lost'); END",
    ] {
        let pool = Pool::new();
        let c = pool.conn();
        pool.client.fail_next([Fault::Refused; 4]);
        assert_io_error(c.execute_batch(sql));
        if !c.is_autocommit() {
            c.execute_batch("ROLLBACK").unwrap(); // SQLite leaves an outer savepoint open on errors
        }
        assert!(ids(&c).is_empty(), "{sql}");
        insert(&c, 2).unwrap();
        assert_eq!(ids(cold(&pool.bucket).conn()), [2], "{sql}");
    }
}

#[test]
fn a_lost_answer_is_a_commit() {
    let pool = Pool::new();
    let c = pool.conn();
    let before = pool.client.commit_puts.load(SeqCst);
    pool.client.fail_next([Fault::LandedThen503]);
    insert(&c, 1).unwrap();
    assert_eq!(pool.client.commit_puts.load(SeqCst) - before, 1);
    assert_eq!(ids(cold(&pool.bucket).conn()), [1]);
}

/// `COMMIT` that fails with `SQLITE_BUSY` may be run again, says SQLite. The pages were gone by
/// then, and the second one said "ok" (also before group commit).
#[test]
fn a_commit_that_was_fenced_never_succeeds_on_retry() {
    for connections in [0, 1] {
        let pool = Pool::new();
        let _others: Vec<Connection> = (0..connections).map(|_| pool.conn()).collect();
        let c = pool.db.conn();
        pool.client.fail_next([Fault::Rival]);
        c.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (1, 'x')").unwrap();
        c.execute_batch("COMMIT").unwrap_err();
        c.execute_batch("COMMIT").unwrap_err();
        let _ = c.execute_batch("ROLLBACK");
        assert!(ids(cold(&pool.bucket).conn()).is_empty());
        insert(c, 2).unwrap();
        assert_eq!(ids(cold(&pool.bucket).conn()), [2]);
    }
}

/// SQLite ignores errors from the second phase of a commit across databases, so both have to be
/// in the bucket before it. (The first can stay committed when the second fails. That is an error
/// for the caller, and was so before group commit.)
#[test]
fn a_commit_across_databases_is_answered_only_when_both_landed() {
    for journal in ["DELETE", "MEMORY"] {
        for failing in ["main", "other"] {
            let what = format!("{journal}, {failing} fails");
            let (one_pool, two_pool) = (Pool::new(), Pool::new());
            let c = one_pool.conn();
            let _busy = two_pool.conn();
            c.execute("ATTACH ?1 AS other", [two_pool.db.conn().path().unwrap()]).unwrap();
            for schema in ["main", "other"] {
                let _: String = one(&c, &format!("PRAGMA {schema}.journal_mode={journal}"));
            }
            let failing = if failing == "main" { &one_pool } else { &two_pool };
            failing.client.fail_next([Fault::Refused; 4]);
            c.execute_batch(
                "BEGIN IMMEDIATE; INSERT INTO main.t VALUES (1, 'x'); INSERT INTO other.t VALUES (1, 'x')",
            )
            .unwrap();
            assert!(c.execute_batch("COMMIT").is_err(), "{what}: told ok");
            let _ = c.execute_batch("ROLLBACK");
            assert!(ids(cold(&failing.bucket).conn()).is_empty(), "{what}");
            c.execute_batch(
                "BEGIN; INSERT INTO main.t VALUES (2, 'x'); INSERT INTO other.t VALUES (2, 'x'); COMMIT",
            )
            .unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(ids(cold(&failing.bucket).conn()), [2], "{what}");
            for pool in [&one_pool, &two_pool] {
                assert!(ids(cold(&pool.bucket).conn()).contains(&2), "{what}");
            }
        }
    }
}

/// Only one of the two databases is ours, and SQLite needs no super-journal.
#[test]
fn a_commit_next_to_a_database_in_memory_is_all_or_nothing() {
    let pool = Pool::new();
    let c = pool.conn();
    c.execute_batch("CREATE TEMP TABLE local (id INTEGER)").unwrap();
    pool.client.fail_next([Fault::Refused; 4]);
    c.execute_batch("BEGIN; INSERT INTO local VALUES (1); INSERT INTO t VALUES (1, 'x')").unwrap();
    assert!(c.execute_batch("COMMIT").is_err());
    let _ = c.execute_batch("ROLLBACK");
    assert_eq!(one::<i64>(&c, "SELECT count(*) FROM local"), 0);
    assert!(ids(&c).is_empty());
}

// ------------------------------------------------------------------------------------------------
// Nobody acts on a transaction that is not durable yet
// ------------------------------------------------------------------------------------------------

#[test]
fn readers_see_the_last_durable_state_and_do_not_wait() {
    let pool = Pool::new();
    let (mut a, mut b, warm) = (pool.conn(), pool.conn(), pool.conn());
    insert(&a, 1).unwrap();
    a.execute_batch("PRAGMA user_version = 7").unwrap();
    assert_eq!(ids(&warm), [1]);
    let pages: i64 = one(&warm, "PRAGMA page_count");
    let bookmark = pool.db.bookmark();
    let txid = pool.db.current_txid();

    pool.client.hold(true);
    std::thread::scope(|s| {
        on_thread(s, &mut a, |c| insert(c, 2).unwrap());
        pool.wait_staged(0);
        on_thread(s, &mut b, |b| {
            b.execute_batch(
                "BEGIN IMMEDIATE; CREATE TABLE fresh (x); INSERT INTO t VALUES (3, hex(randomblob(9000)));
                 UPDATE t SET v = 'changed' WHERE id = 1; PRAGMA user_version = 8; COMMIT",
            )
            .unwrap();
        });
        pool.wait_staged(1);

        let start = Instant::now();
        for reader in [&warm, &pool.conn(), pool.db.conn()] {
            assert_eq!(ids(reader), [1]);
            assert_eq!(one::<String>(reader, "SELECT v FROM t WHERE id = 1"), "x");
            // Page 1 answers these alone.
            assert_eq!(one::<i64>(reader, "PRAGMA user_version"), 7);
            assert_eq!(one::<i64>(reader, "SELECT count(*) FROM sqlite_schema WHERE name = 'fresh'"), 0);
            assert_eq!(one::<i64>(reader, "PRAGMA page_count"), pages);
            // A statement that writes elsewhere must not carry it out either.
            reader
                .execute_batch(
                    "CREATE TEMP TABLE seen AS SELECT name FROM main.sqlite_schema; DROP TABLE temp.seen",
                )
                .unwrap();
        }
        assert_eq!(pool.db.bookmark(), bookmark);
        assert_eq!(pool.db.current_txid(), txid);
        assert_eq!(pool.db.stats().current_txid, txid);
        assert!(start.elapsed() < Duration::from_secs(1), "a reader waited for the PUT");
        pool.client.hold(false);
    });
    for reader in [&warm, pool.db.conn()] {
        assert_eq!(ids(reader), [1, 2, 3]);
        assert_eq!(one::<i64>(reader, "PRAGMA user_version"), 8);
        assert_eq!(one::<i64>(reader, "SELECT count(*) FROM fresh"), 0);
    }
}

#[test]
fn a_reader_keeps_its_snapshot_while_groups_land() {
    let pool = Pool::on(&seeded(), 2, options());
    let writer = pool.conn();
    writer
        .execute_batch(
            "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 3000)
             INSERT INTO t SELECT i, '0' FROM s",
        )
        .unwrap();
    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        for _ in 0..3 {
            let c = pool.conn();
            let stop = &stop;
            s.spawn(move || {
                while !stop.load(SeqCst) {
                    c.execute("UPDATE t SET v = v + 1", []).unwrap();
                }
            });
        }
        let _stop = StopOnDrop(&stop);
        let reader = pool.conn();
        for _ in 0..60 {
            // Every row changes in every commit, so a torn scan shows two values.
            let (lo, hi): (i64, i64) = reader
                .query_row("SELECT min(v + 0), max(v + 0) FROM t", [], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap();
            assert_eq!(lo, hi, "torn read");
        }
    });
}

/// The next writer does read what is staged. It is told if that is lost, however it ends.
#[test]
fn a_writer_on_a_lost_base_finds_out() {
    for ending in ["SELECT count(*) FROM t", "COMMIT", "INSERT INTO t VALUES (9, 'x')"] {
        let pool = Pool::new();
        let (mut a, b) = (pool.conn(), pool.conn());
        pool.client.hold(true);
        pool.client.fail_next([Fault::Rival]);
        std::thread::scope(|s| {
            on_thread(s, &mut a, |c| assert_io_error(insert(c, 1)));
            pool.wait_staged(0);
            b.execute_batch("BEGIN IMMEDIATE").unwrap();
            assert_eq!(ids(&b), [1], "the next writer builds on the staged state");
            pool.client.hold(false);
        });
        let start = Instant::now();
        let ended = b.execute_batch(ending).and_then(|()| b.execute_batch("COMMIT"));
        assert!(ended.is_err(), "{ending}: told ok on a base that was lost");
        let _ = b.execute_batch("ROLLBACK");
        assert!(start.elapsed() < Duration::from_secs(1), "{ending}: retried what cannot succeed");
        assert!(ids(&b).is_empty(), "{ending}: kept pages of the lost base");
        insert(&b, 2).unwrap();
        assert_eq!(ids(cold(&pool.bucket).conn()), [2], "{ending}");
    }
}

/// ROLLBACK never waits for a reader: it may be on the same thread.
#[test]
fn a_rollback_on_a_staged_base_does_not_deadlock_with_a_reader() {
    let pool = Pool::new();
    let (mut a, b, reader) = (pool.conn(), pool.conn(), pool.conn());
    insert(&a, 1).unwrap();
    insert(&a, 2).unwrap();
    pool.client.hold(true);
    std::thread::scope(|s| {
        on_thread(s, &mut a, |c| insert(c, 3).unwrap());
        pool.wait_staged(0);
        let mut open = reader.prepare("SELECT id FROM t").unwrap();
        let mut rows = open.query([]).unwrap();
        rows.next().unwrap().unwrap();
        b.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (4, 'x')").unwrap();
        pool.client.hold(false);
        b.execute_batch("ROLLBACK").unwrap();
        assert_eq!(rows.next().unwrap().unwrap().get::<_, i64>(0).unwrap(), 2);
        assert!(rows.next().unwrap().is_none(), "the open scan must not see row 3");
    });
    assert_eq!(ids(&b), [1, 2, 3]);
}

/// A statement that is still open keeps reading after the commit of another one.
#[test]
fn writing_while_a_select_of_the_same_connection_is_open() {
    let pool = Pool::on(&seeded(), 1, options());
    let c = pool.conn();
    c.execute_batch(
        "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 40)
         INSERT INTO t SELECT i, hex(randomblob(800)) FROM s",
    )
    .unwrap();
    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        let (other, stop) = (pool.conn(), &stop);
        s.spawn(move || {
            while !stop.load(SeqCst) {
                other.execute("UPDATE counter SET n = n + 1", []).unwrap();
            }
        });
        let _stop = StopOnDrop(stop);
        for id in 1..=40i64 {
            until(|| {
                let mut select = c.prepare("SELECT id FROM t ORDER BY id").unwrap();
                let mut rows = select.query([]).unwrap();
                rows.next().unwrap().unwrap();
                // SQLite does not wait here: the connection holds a read lock.
                let done = c.execute("UPDATE t SET v = 'seen' WHERE id = ?1", [id]).is_ok();
                let mut rest = 0;
                while rows.next().unwrap().is_some() {
                    rest += 1;
                }
                assert_eq!(rest, 39);
                done
            });
        }
    });
    let after = cold(&pool.bucket);
    assert_eq!(one::<i64>(after.conn(), "SELECT count(*) FROM t WHERE v = 'seen'"), 40);
}

// ------------------------------------------------------------------------------------------------
// Failure and recovery
// ------------------------------------------------------------------------------------------------

#[test]
fn a_failed_put_fails_everything_on_top_and_the_pool_recovers_at_once() {
    for faults in [vec![Fault::Rival], vec![Fault::Refused; 4]] {
        for lease in [false, true] {
            let mut o = options();
            o.write_lease = lease;
            let pool = Pool::on(&seeded(), 0, o);
            let mut conns: Vec<Connection> = (0..8).map(|_| pool.conn()).collect();
            conns[0].execute_batch("UPDATE counter SET n = 100").unwrap();
            pool.client.hold(true);
            pool.client.fail_next(faults.iter().copied());
            let slowest = Mutex::new(Duration::ZERO);
            let gate = std::sync::Barrier::new(8);
            std::thread::scope(|s| {
                for (i, c) in conns.iter_mut().enumerate() {
                    let (gate, slowest) = (&gate, &slowest);
                    s.spawn(move || {
                        assert_io_error(c.execute_batch("UPDATE counter SET n = n + 1"));
                        gate.wait();
                        let start = Instant::now();
                        c.execute_batch("UPDATE counter SET n = n + 1").unwrap();
                        let mut slowest = slowest.lock().unwrap();
                        *slowest = (*slowest).max(start.elapsed());
                    });
                    if i == 0 {
                        pool.wait_staged(0);
                    }
                }
                pool.wait_staged(7);
                pool.client.hold(false);
            });
            let slowest = slowest.into_inner().unwrap();
            assert!(slowest < Duration::from_secs(1), "{faults:?} lease={lease}: {slowest:?} to recover");
            assert_eq!(one::<i64>(cold(&pool.bucket).conn(), "SELECT n FROM counter"), 108);
        }
    }
}

/// A process is killed at a random moment: every commit that was answered is in the bucket.
/// PUTs are refused, answered with a 503 after landing, and overtaken by a rival all the while.
#[test]
fn no_answered_commit_is_lost_at_any_moment() {
    let mut o = options();
    o.compact_every_txids = 16;
    o.async_compact = true;
    o.write_lease = true;
    let pool = Pool::on(&seeded(), 2, o);
    let next = AtomicI64::new(1);
    let answered: Mutex<BTreeSet<i64>> = Mutex::new(BTreeSet::new());
    let refused: Mutex<BTreeSet<i64>> = Mutex::new(BTreeSet::new());
    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        for w in 0..12 {
            let c = pool.conn();
            let (next, answered, refused, stop) = (&next, &answered, &refused, &stop);
            s.spawn(move || {
                while !stop.load(SeqCst) {
                    let id = next.fetch_add(1, SeqCst);
                    let sql = match (w + id) % 6 {
                        0 => format!("INSERT INTO t VALUES ({id}, 'auto')"),
                        1 => format!("BEGIN; INSERT INTO t VALUES ({id}, 'deferred'); COMMIT"),
                        2 => format!("SAVEPOINT s; INSERT INTO t VALUES ({id}, 'savepoint'); RELEASE s"),
                        3 => format!(
                            "BEGIN IMMEDIATE; CREATE TABLE x{id} (a); INSERT INTO t VALUES ({id}, 'ddl'); DROP TABLE x{id}; COMMIT"
                        ),
                        4 => format!(
                            "BEGIN IMMEDIATE; DELETE FROM t WHERE id = {id}; INSERT INTO t VALUES ({id}, hex(randomblob(6000))); COMMIT"
                        ),
                        _ => format!("BEGIN IMMEDIATE; INSERT INTO t VALUES ({id}, 'immediate'); COMMIT"),
                    };
                    match c.execute_batch(&sql) {
                        Ok(()) => answered.lock().unwrap().insert(id),
                        Err(_) => {
                            let _ = c.execute_batch("ROLLBACK");
                            refused.lock().unwrap().insert(id)
                        }
                    };
                }
            });
        }
        s.spawn(|| {
            let _stop = StopOnDrop(&stop);
            let faults = [
                vec![Fault::Refused],
                vec![Fault::LandedThen503],
                vec![Fault::Rival],
                vec![Fault::Refused; 4],
            ];
            for round in 0..24 {
                pool.client.fail_next(faults[round % faults.len()].iter().copied());
                until(|| pool.client.faults.lock().unwrap().is_empty());
                std::thread::sleep(Duration::from_millis(40));
                let answered = answered.lock().unwrap().clone();
                let found: BTreeSet<i64> = ids(cold(&pool.bucket.copy()).conn()).into_iter().collect();
                let lost: Vec<_> = answered.difference(&found).collect();
                assert!(lost.is_empty(), "round {round}: answered but not in the bucket: {lost:?}");
            }
        });
    });
    let answered = answered.into_inner().unwrap();
    let found: BTreeSet<i64> = ids(cold(&pool.bucket).conn()).into_iter().collect();
    let refused = refused.into_inner().unwrap();
    eprintln!("{} commits answered, {} refused", answered.len(), refused.len());
    assert!(answered.is_subset(&found));
    assert!(answered.len() > 100, "only {} commits", answered.len());
    // An error may hide a commit (the outcome of a PUT is not always known), but not here: every
    // PUT was either refused or found again.
    let ghosts: Vec<_> = refused.intersection(&found).copied().collect();
    assert!(ghosts.is_empty(), "told failed, but in the bucket: {ghosts:?}");
}

// ------------------------------------------------------------------------------------------------
// Everything else that writes
// ------------------------------------------------------------------------------------------------

/// A commit over 16 MB, VACUUM, a deferred upgrade and a connection with a temp table cannot join
/// a group. They get their turn while others keep it busy, and stay in order with it.
#[test]
fn transactions_that_cannot_join_a_group_get_their_turn() {
    let pool = Pool::on(&seeded(), 5, options());
    let stop = AtomicBool::new(false);
    let count = AtomicI64::new(0);
    std::thread::scope(|s| {
        for _ in 0..8 {
            let (c, stop, count) = (pool.conn(), &stop, &count);
            s.spawn(move || {
                while !stop.load(SeqCst) {
                    if c.execute("UPDATE counter SET n = n + 1", []).is_ok() {
                        count.fetch_add(1, SeqCst);
                    }
                }
            });
        }
        let _stop = StopOnDrop(&stop);
        let c = pool.conn();
        let timed = |what: &str, sql: &str| {
            let start = Instant::now();
            c.execute_batch(sql).unwrap_or_else(|e| panic!("{what}: {e}"));
            eprintln!("{what}: {:?}", start.elapsed());
        };
        timed(
            "20 MB",
            "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 5000)
             INSERT INTO t SELECT i, zeroblob(4000) FROM s",
        );
        timed("delete", "DELETE FROM t WHERE id > 10");
        timed("VACUUM", "VACUUM");
        timed("temp table", "CREATE TEMP TABLE local (x)");
        for i in 0..5 {
            timed("write next to a temp table", &format!("INSERT INTO t VALUES ({}, 'x')", 100 + i));
        }
    });
    let after = cold(&pool.bucket);
    assert_eq!(one::<i64>(after.conn(), "SELECT count(*) FROM t"), 15);
    assert_eq!(one::<i64>(after.conn(), "SELECT n FROM counter"), count.load(SeqCst));
}

#[test]
fn a_schema_change_reaches_the_other_writers() {
    let pool = Pool::on(&seeded(), 2, options());
    std::thread::scope(|s| {
        for w in 0..6i64 {
            let c = pool.conn();
            s.spawn(move || {
                for i in 0..8 {
                    c.execute_batch(&format!(
                        "CREATE TABLE w{w}_{i} (a); INSERT INTO w{w}_{i} VALUES (1);
                         ALTER TABLE w{w}_{i} ADD COLUMN b; UPDATE w{w}_{i} SET b = 2;
                         INSERT INTO t VALUES ({}, 'x')",
                        w * 100 + i
                    ))
                    .unwrap();
                }
            });
        }
    });
    let after = cold(&pool.bucket);
    assert_eq!(one::<i64>(after.conn(), "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'w%'"), 48);
    assert_eq!(one::<i64>(after.conn(), "SELECT count(*) FROM t"), 48);
}

#[test]
fn closing_connections_and_shutdown_while_others_wait() {
    let pool = Pool::on(&seeded(), 20, options());
    let (mut a, mut b, idle) = (pool.conn(), pool.conn(), pool.conn());
    pool.client.hold(true);
    std::thread::scope(|s| {
        on_thread(s, &mut a, |c| insert(c, 1).unwrap());
        pool.wait_staged(0);
        on_thread(s, &mut b, |c| insert(c, 2).unwrap());
        pool.wait_staged(1);
        let start = Instant::now();
        drop(idle);
        assert!(start.elapsed() < Duration::from_millis(500), "closing an idle connection waited");
        s.spawn(|| {
            std::thread::sleep(Duration::from_millis(50));
            pool.client.hold(false);
        });
        // Shutdown waits for commits that are on their way.
        litebucket_vfs::flush_all_open_dbs();
        assert_eq!(ids(cold(&pool.bucket).conn()), [1, 2]);
    });
}

// ------------------------------------------------------------------------------------------------
// The write lease
// ------------------------------------------------------------------------------------------------

fn lease_options(ttl_ms: i64) -> S3VfsOptions {
    let mut o = options();
    o.write_lease = true;
    o.write_lease_ttl_ms = ttl_ms;
    o
}

#[test]
fn two_pools_hand_the_lease_back_and_forth() {
    let bucket = seeded();
    let pools = [Pool::on(&bucket, 1, lease_options(1_000)), Pool::on(&bucket, 1, lease_options(1_000))];
    let answered = AtomicI64::new(0);
    std::thread::scope(|s| {
        for pool in &pools {
            for _ in 0..4 {
                let (c, answered) = (pool.conn(), &answered);
                c.busy_timeout(Duration::from_secs(20)).unwrap();
                s.spawn(move || {
                    for i in 0..60 {
                        c.execute("UPDATE counter SET n = n + 1", []).unwrap();
                        answered.fetch_add(1, SeqCst);
                        std::thread::sleep(Duration::from_millis(i % 7));
                    }
                });
            }
        }
    });
    assert_eq!(answered.load(SeqCst), 480);
    assert_eq!(one::<i64>(cold(&bucket).conn(), "SELECT n FROM counter"), 480);
    let handoffs: u64 = pools.iter().map(|p| p.db.stats().lease_handoffs).sum();
    assert!(handoffs > 0, "the lease never moved");
}

/// The holder stalls with a group in flight, its lease runs out, and another process takes over.
#[test]
fn a_lease_lost_with_a_group_in_flight() {
    let bucket = seeded();
    let (old, new) = (Pool::on(&bucket, 0, lease_options(1_000)), Pool::on(&bucket, 0, lease_options(1_000)));
    let (mut a, mut b) = (old.conn(), old.conn());
    insert(&a, 1).unwrap();
    old.client.hold(true);
    std::thread::scope(|s| {
        on_thread(s, &mut a, |c| assert_io_error(insert(c, 2)));
        old.wait_staged(0);
        on_thread(s, &mut b, |c| assert_io_error(insert(c, 3)));
        old.wait_staged(1);
        old.db.set_simulated_sigstop(true);
        insert(&new.conn(), 4).unwrap();
        old.db.set_simulated_sigstop(false);
        old.client.hold(false);
    });
    assert_eq!(ids(&a), [1, 4]);
    insert(&a, 5).unwrap();
    insert(&b, 6).unwrap();
    assert_eq!(ids(cold(&bucket).conn()), [1, 4, 5, 6]);
}
