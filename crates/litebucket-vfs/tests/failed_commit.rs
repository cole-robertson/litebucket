//! A COMMIT that fails with `SQLITE_BUSY` leaves the transaction open, and SQLite says it may be
//! tried again. LiteBucket has given the transaction up by then, so nothing may say OK to it any
//! more. Uses only the public API, so it also runs against older versions.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, branch_sqlite_prefix_with_store_keys, shred_prefix_with_store};
use rusqlite::{Connection, ErrorCode};

struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, u64)>>,
    tag: AtomicU64,
    /// Commit PUTs get a 503.
    down: AtomicBool,
    /// Whoever asks for the list of commits waits three seconds for the answer.
    silent: AtomicBool,
    /// Some servers and proxies don't send any.
    no_etags: AtomicBool,
    /// So many requests more get an answer.
    answers: AtomicI64,
}

impl Default for Bucket {
    fn default() -> Self {
        Self {
            objects: Default::default(),
            tag: Default::default(),
            down: Default::default(),
            silent: Default::default(),
            no_etags: Default::default(),
            answers: AtomicI64::new(i64::MAX),
        }
    }
}

impl Bucket {
    fn answer(&self, key: &str) -> Result<(), S3Error> {
        if self.answers.fetch_sub(1, SeqCst) > 0 { Ok(()) } else { Err(S3Error::Status { status: 503, key: key.into(), body: "test".into() }) }
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = self.tag.fetch_add(1, SeqCst) + 1;
        objects.insert(key.into(), (body.into(), tag));
        Ok(tag.to_string())
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.answer(key)?;
        let objects = self.objects.lock().unwrap();
        let (body, tag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: if self.no_etags.load(SeqCst) { String::new() } else { tag.to_string() } })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice(start as usize..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.down.load(SeqCst) && key.contains("/ltx/") {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "test".into() });
        }
        self.put(key, body, |tag| tag.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |tag| tag.is_some_and(|t| t.to_string() == etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.answer(prefix)?;
        for _ in 0..3_000 {
            if !self.silent.load(SeqCst) {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let objects = self.objects.lock().unwrap();
        Ok(objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, (body, tag))| ListedObject {
                key: key.clone(),
                size: body.len() as u64,
                etag: if self.no_etags.load(SeqCst) { String::new() } else { tag.to_string() },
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

const PREFIX: &str = "failed-commit/db";

/// How the first COMMIT comes to fail.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Cause {
    /// Strict: another process has taken the txid.
    Rival,
    /// Batched: `max_unflushed_pages` is reached, for example because the bucket is down.
    Backpressure,
    /// Strict: every attempt of the PUT fails. SQLite gets an I/O error, and rolls back by itself.
    Outage,
}

const PAGE_SIZES: [u32; 3] = [1024, 4096, 8192];

struct Case {
    cause: Cause,
    bucket: Arc<Bucket>,
    db: S3SqliteDb,
}

impl Case {
    /// Row 1 is in the bucket, and the next commit will fail.
    fn new(cause: Cause) -> Self {
        Self::with(cause, |_| ())
    }
    fn with(cause: Cause, options: impl Fn(&mut S3VfsOptions)) -> Self {
        let bucket = Arc::new(Bucket::default());
        let mut o = S3VfsOptions::new(PREFIX);
        o.auto_refresh_on_lock = true;
        if cause == Cause::Backpressure {
            o.sync_mode = SyncMode::Batched;
            o.flush_interval_ms = 0;
            o.flush_max_pages = 0;
            o.max_unflushed_pages = 1;
        }
        options(&mut o);
        let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
        db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
        db.conn()
            .execute_batch(
                "BEGIN; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); CREATE TABLE u (id INTEGER PRIMARY KEY); COMMIT",
            )
            .unwrap();
        db.flush().unwrap();
        db.conn().execute_batch("INSERT INTO t VALUES (1, 'first')").unwrap();
        db.flush().unwrap();
        Self { cause, bucket, db }
    }
    /// SQLite's pages can be smaller or larger than ours.
    fn with_pages_of(self, bytes: u32) -> Self {
        self.db.conn().execute_batch(&format!("PRAGMA page_size = {bytes}; VACUUM")).unwrap();
        self.db.flush().unwrap();
        self
    }
    /// Called with the transaction open, right before its COMMIT.
    fn spoil(&self) {
        match self.cause {
            Cause::Rival => rival_commit(&self.bucket),
            Cause::Outage => self.bucket.down.store(true, SeqCst),
            // The transaction in front of this one is still in RAM: see `begin`.
            Cause::Backpressure => {}
        }
    }
    fn begin(&self, c: &Connection, sql: &str) {
        if self.cause == Cause::Backpressure {
            c.execute_batch("UPDATE t SET v = 'waiting'").unwrap(); // staged, and not flushed
        }
        c.execute_batch(sql).unwrap();
    }
    /// What the application does next: let the buffer drain. A rival's commits load by themselves.
    fn recover(&self) {
        self.bucket.down.store(false, SeqCst);
        self.db.flush().unwrap();
    }
    fn in_bucket(&self) -> Vec<i64> {
        let cold = S3SqliteDb::open_with_store(self.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        cold.verify_ltx_chain().unwrap();
        let check: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(check, "ok");
        ids(cold.conn())
    }
}

/// A process that does not use the write lease, so it does not wait for ours either.
fn rival_commit(bucket: &Arc<Bucket>) {
    rival_commit_with(bucket, S3VfsOptions::new(PREFIX));
}

fn rival_commit_with(bucket: &Arc<Bucket>, o: S3VfsOptions) {
    let rival = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
    rival.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    rival.conn().execute_batch("CREATE TABLE rival (x)").unwrap();
}

fn ids(c: &Connection) -> Vec<i64> {
    c.prepare("SELECT id FROM t ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn pragma(c: &Connection, name: &str, value: &str) {
    let got: String = c.query_row(&format!("PRAGMA {name}={value}"), [], |r| r.get(0)).unwrap();
    assert_eq!(got.to_uppercase(), value);
}

const CAUSES: [Cause; 2] = [Cause::Rival, Cause::Backpressure];

/// SQLite's pages needn't be as large as ours. With 512 bytes, `t`, `u` and SQLite's own table are all on our page 1.
const JOURNALS: [(&str, u32); 9] = [
    ("DELETE", 4096),
    ("TRUNCATE", 4096),
    ("PERSIST", 4096),
    ("MEMORY", 4096),
    ("DELETE", 512),
    ("DELETE", 1024),
    ("DELETE", 2048),
    ("DELETE", 8192),
    ("DELETE", 65536),
];

/// Ways to end a transaction, and what the application may do in it between two attempts.
const ENDINGS: [(&str, &str, &str); 7] = [
    ("BEGIN; INSERT INTO t VALUES (2, 'lost')", "COMMIT", ""),
    ("BEGIN IMMEDIATE; INSERT INTO t VALUES (2, 'lost')", "END", ""),
    ("SAVEPOINT s; INSERT INTO t VALUES (2, 'lost')", "RELEASE s", ""),
    ("BEGIN; SAVEPOINT s; INSERT INTO t VALUES (2, 'lost'); RELEASE s", "COMMIT", ""),
    // More work in the transaction that has already failed.
    ("BEGIN; INSERT INTO t VALUES (2, 'lost')", "COMMIT", "INSERT INTO t VALUES (NULL, 'lost too')"),
    ("BEGIN; INSERT INTO t VALUES (2, 'lost')", "COMMIT", "INSERT INTO t VALUES (NULL, zeroblob(50000))"),
    (
        "BEGIN; INSERT INTO t VALUES (2, 'lost')",
        "COMMIT",
        "SAVEPOINT s; INSERT INTO t VALUES (NULL, zeroblob(9000)); ROLLBACK TO s; RELEASE s",
    ),
];

/// SQLite lets COMMIT run again after `SQLITE_BUSY`, but the pages are gone. The second attempt also
/// ends the transaction: otherwise the next one would end up inside it.
#[test]
fn a_repeated_commit_fails_and_ends_the_transaction() {
    let mut wrong = Vec::new();
    for (cause, lease) in CAUSES.into_iter().flat_map(|c| [(c, false), (c, true)]) {
        for (journal, page_size) in JOURNALS.into_iter().chain([("OFF", 4096)]) {
            // Closing a database with a lease is slow, so not all of them again.
            for (sql, end, between) in ENDINGS.into_iter().take(if lease { 1 } else { usize::MAX }) {
                if journal == "OFF" && between.contains("ROLLBACK TO") {
                    continue; // SQLite does not support that
                }
                let case = Case::with(cause, |o| o.write_lease = lease).with_pages_of(page_size);
                let c = case.db.conn();
                pragma(c, "journal_mode", journal);
                let what = format!("{cause:?} lease={lease} {journal} {page_size} `{sql}` {end} [{between:.30}]");
                case.begin(c, sql);
                case.spoil();
                let first = c.execute_batch(end).unwrap_err();
                assert_eq!(first.sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "{what}");
                c.execute_batch(between).unwrap();
                if c.execute_batch(end).is_ok() {
                    case.recover();
                    wrong.push(format!("{what}: said OK, in the bucket: {:?}", case.in_bucket()));
                    continue;
                }
                if end.starts_with("RELEASE") {
                    c.execute_batch("ROLLBACK").unwrap(); // SQLite keeps the savepoint open after any error
                }
                assert!(c.is_autocommit(), "{what}");

                // The connection has forgotten all of it, and works.
                case.recover();
                assert_eq!(ids(c), [1], "{what}");
                c.execute_batch("BEGIN; INSERT INTO t VALUES (3, 'next'); COMMIT")
                    .unwrap_or_else(|e| panic!("{what}: afterwards {e}"));
                case.recover();
                assert_eq!(ids(c), [1, 3], "{what}");
                assert_eq!(case.in_bucket(), [1, 3], "{what}");
            }
        }
    }
    assert!(wrong.is_empty(), "{} lost commits reported as OK:\n{}", wrong.len(), wrong.join("\n"));
}

/// Rails, Laravel, Django, peewee and others send ROLLBACK themselves when COMMIT fails. If that
/// fails too, its error hides the first one, and nobody runs the transaction again. So the first
/// error has to be "database is locked", and it has to leave the transaction open.
#[test]
fn a_library_that_sends_its_own_rollback_can_run_the_transaction_again() {
    for (cause, locking) in [
        (Cause::Rival, "NORMAL"),
        (Cause::Backpressure, "NORMAL"),
        (Cause::Backpressure, "EXCLUSIVE"),
    ] {
        for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"] {
            if (locking, journal) == ("EXCLUSIVE", "OFF") {
                continue; // nothing tells us that this ROLLBACK has ended, so the next commit fails too
            }
            let what = format!("{cause:?} {locking} {journal}");
            let case = Case::new(cause);
            let c = case.db.conn();
            pragma(c, "locking_mode", locking);
            pragma(c, "journal_mode", journal);
            case.begin(c, "BEGIN; INSERT INTO t VALUES (2, 'again')");
            case.spoil();
            let e = c.execute_batch("COMMIT").unwrap_err();
            assert_eq!(e.to_string(), "database is locked", "{what}");
            c.execute_batch("ROLLBACK").unwrap_or_else(|e| panic!("{what}: ROLLBACK {e}"));
            case.recover();
            c.execute_batch("BEGIN; INSERT INTO t VALUES (2, 'again'); COMMIT")
                .unwrap_or_else(|e| panic!("{what}: second attempt {e}"));
            case.recover();
            assert_eq!(case.in_bucket(), [1, 2], "{what}");
        }
    }
}

/// With exclusive locking, SQLite never unlocks after the rollback. An empty transaction is no repeated COMMIT, and the app goes on. (In
/// batched mode, later rows said OK, and only this connection ever saw them.) We only know that the rollback is over because SQLite asks for
/// the sector size there. If a later SQLite didn't, this test would be red.
#[test]
fn an_empty_transaction_after_a_failed_commit() {
    for (journal, page_size) in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"].into_iter().flat_map(|j| PAGE_SIZES.map(|p| (j, p))) {
        let empty = ["BEGIN IMMEDIATE; COMMIT", "DELETE FROM t WHERE id > 100", "BEGIN IMMEDIATE; ROLLBACK"];
        for (empty, cause) in empty.into_iter().flat_map(|e| [(e, Cause::Outage), (e, Cause::Backpressure)]) {
            let what = format!("{cause:?} {journal} {page_size} {empty}");
            let case = Case::new(cause).with_pages_of(page_size);
            let c = case.db.conn();
            pragma(c, "locking_mode", "EXCLUSIVE");
            pragma(c, "journal_mode", journal);
            case.begin(c, "BEGIN; INSERT INTO t VALUES (2, 'refused')");
            case.spoil();
            c.execute_batch("COMMIT").unwrap_err();
            if !c.is_autocommit() {
                c.execute_batch("ROLLBACK").unwrap();
            }
            case.recover();
            c.execute_batch(empty).unwrap_or_else(|e| panic!("{what}: {e}"));
            for id in 3..6 {
                c.execute_batch(&format!("INSERT INTO t VALUES ({id}, 'later')")).unwrap_or_else(|e| panic!("{what}, row {id}: {e}"));
                case.recover();
            }
            assert_eq!(case.in_bucket(), [1, 3, 4, 5], "{what}");
        }
    }
}

/// Two servers start with a new database, and both create their tables. The slower one runs its COMMIT again.
#[test]
fn the_first_commit_of_a_database_again() {
    for (journal, locking) in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"].into_iter().flat_map(|j| ["NORMAL", "EXCLUSIVE"].map(|l| (j, l))) {
        let what = format!("{journal} {locking}");
        let bucket = Arc::new(Bucket::default());
        let mut opts = S3VfsOptions::new(PREFIX);
        opts.auto_refresh_on_lock = true;
        let start = || S3SqliteDb::open_with_store(bucket.clone(), opts.clone()).unwrap();
        let (slower, faster) = (start(), start());
        let c = slower.conn();
        pragma(c, "locking_mode", locking);
        pragma(c, "journal_mode", journal);
        c.execute_batch("BEGIN; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (2, 'lost')").unwrap();
        faster.conn().execute_batch("BEGIN; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'first'); COMMIT").unwrap();
        c.execute_batch("COMMIT").unwrap_err();
        assert!(!c.is_autocommit(), "{what}");
        assert!(c.execute_batch("COMMIT").is_err(), "{what}: the same COMMIT again says OK");
        assert!(c.is_autocommit(), "{what}: the transaction is still open");
        let next = c.execute_batch("INSERT INTO t VALUES (3, 'next')");
        assert!(next.is_ok() || locking == "EXCLUSIVE", "{what}: {next:?}");
        assert_eq!(ids(start().conn()), if next.is_ok() { vec![1, 3] } else { vec![1] }, "{what}");
    }
}

/// rusqlite's `Savepoint` without a transaction around it. When its RELEASE fails, dropping it runs
/// ROLLBACK TO and RELEASE and ignores their errors. If those left a transaction open, all later
/// savepoints would end up inside it: they say OK, and nothing is ever saved.
#[test]
fn a_program_that_only_uses_savepoints_keeps_saving() {
    for cause in [Cause::Rival, Cause::Backpressure, Cause::Outage] {
        for (journal, page_size) in JOURNALS {
            let mut case = Case::new(cause).with_pages_of(page_size);
            pragma(case.db.conn(), "journal_mode", journal);
            case.begin(case.db.conn(), "SELECT 1");
            for id in 2..6 {
                let bucket = case.bucket.clone();
                let savepoint = case.db.conn_mut().savepoint().unwrap();
                savepoint.execute("INSERT INTO t VALUES (?1, 'x')", [id]).unwrap();
                if id == 2 && cause == Cause::Rival {
                    rival_commit(&bucket);
                }
                bucket.down.store(id == 2 && cause == Cause::Outage, SeqCst);
                assert_eq!(savepoint.commit().is_ok(), id != 2, "{cause:?} {journal} {page_size}: row {id}");
                case.recover();
            }
            assert_eq!(case.in_bucket(), [1, 3, 4, 5], "{cause:?} {journal} {page_size}: all but the first said OK");
        }
    }
}

/// How a savepoint without a BEGIN is rolled back, for example by rusqlite when a `Savepoint` could
/// not commit. The transaction is empty then, and has to end, or the connection is stuck in it.
#[test]
fn rolling_back_to_the_first_savepoint() {
    for cause in CAUSES {
        for (journal, page_size) in JOURNALS {
            // In place, with new pages, with a new table, and with pages that are freed.
            for sql in [
                "UPDATE t SET v = 'lost' WHERE id = 1",
                "INSERT INTO t VALUES (2, zeroblob(50000))",
                "CREATE TABLE lost (x); INSERT INTO lost VALUES (1)",
                "DROP TABLE u",
            ] {
                let what = format!("{cause:?} {journal} {page_size} {sql}");
                let case = Case::new(cause).with_pages_of(page_size);
                let c = case.db.conn();
                pragma(c, "journal_mode", journal);
                case.begin(c, &format!("SAVEPOINT s; {sql}"));
                case.spoil();
                c.execute_batch("RELEASE s").unwrap_err();
                c.execute_batch("ROLLBACK TO s; RELEASE s").unwrap_or_else(|e| panic!("{what}: {e}"));
                assert!(c.is_autocommit(), "{what}");
                case.recover();
                c.execute_batch("INSERT INTO t VALUES (3, 'next')").unwrap_or_else(|e| panic!("{what}: {e}"));
                case.recover();
                assert_eq!(case.in_bucket(), [1, 3], "{what}");
            }
        }
    }
}

/// `ROLLBACK TO` only puts back a part of these, so the rest is still lost.
#[test]
fn rolling_back_to_a_later_savepoint_is_not_enough() {
    for cause in CAUSES {
        for (journal, page_size) in JOURNALS {
            for (sql, end, again) in [
                ("BEGIN; UPDATE t SET v = 'lost'; SAVEPOINT s; INSERT INTO u VALUES (9)", "COMMIT", "ROLLBACK TO s"),
                ("SAVEPOINT s; INSERT INTO u VALUES (9)", "RELEASE s", "ROLLBACK TO s; UPDATE t SET v = 'lost'"),
            ] {
                let what = format!("{cause:?} {journal} {page_size} {sql} {again}");
                let case = Case::new(cause).with_pages_of(page_size);
                let c = case.db.conn();
                pragma(c, "journal_mode", journal);
                case.begin(c, sql);
                case.spoil();
                c.execute_batch(end).unwrap_err();
                c.execute_batch(again).unwrap();
                assert!(c.execute_batch(end).is_err(), "{what}: said OK");
                if !c.is_autocommit() {
                    c.execute_batch("ROLLBACK").unwrap();
                }
                case.recover();
                assert_eq!(case.in_bucket(), [1], "{what}");
            }
        }
    }
}

/// Everyone uses the lease, but ours ran out while the transaction was open. COMMIT does not get as
/// far as the upload then: it cannot have the lock.
#[test]
fn a_lease_that_ran_out() {
    let lease = |o: &mut S3VfsOptions| {
        o.write_lease = true;
        o.write_lease_ttl_ms = 300;
    };
    let case = Case::with(Cause::Rival, lease);
    let c = case.db.conn();
    c.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (2, 'lost')").unwrap();
    case.db.set_simulated_sigstop(true); // the process hangs, and renews nothing
    let mut o = S3VfsOptions::new(PREFIX);
    lease(&mut o);
    rival_commit_with(&case.bucket, o); // waits for the lease
    case.db.set_simulated_sigstop(false);
    c.busy_timeout(Duration::from_millis(50)).unwrap();
    c.execute_batch("COMMIT").unwrap_err();
    let retries = [(); 3].map(|_| c.execute_batch("COMMIT").is_ok());
    assert_eq!((retries, case.in_bucket()), ([false; 3], vec![1]), "(said OK, in the bucket)");
    c.execute_batch("ROLLBACK").unwrap();
    c.busy_timeout(Duration::from_secs(5)).unwrap();
    c.execute_batch("INSERT INTO t VALUES (3, 'next')").unwrap();
    assert_eq!(case.in_bucket(), [1, 3]);
}

/// Batched, and the COMMIT itself has to upload (`flush_max_pages`), and finds a rival's commit. That
/// fences the database, and catching up lifts it again.
#[test]
fn a_batched_commit_that_a_rival_beat() {
    for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"] {
        for lease in [false, true] {
            // LiteBucket's own retry helpers run this before they try again.
            for between in ["", "PRAGMA litebucket_catch_up"] {
                let what = format!("{journal} lease={lease} [{between}]");
                let case = Case::with(Cause::Rival, |o| {
                    o.write_lease = lease;
                    o.sync_mode = SyncMode::Batched;
                    o.flush_interval_ms = 0;
                    o.flush_max_pages = 1;
                });
                let c = case.db.conn();
                pragma(c, "journal_mode", journal);
                c.execute_batch("BEGIN; INSERT INTO t VALUES (2, 'lost')").unwrap();
                case.spoil();
                c.execute_batch("COMMIT").unwrap_err();
                let _ = c.execute_batch(between);
                assert!(c.execute_batch("COMMIT").is_err(), "{what}: said OK");
                if !c.is_autocommit() {
                    c.execute_batch("ROLLBACK").unwrap_or_else(|e| panic!("{what}: ROLLBACK {e}"));
                }
                assert!(c.is_autocommit(), "{what}");
                c.execute_batch("PRAGMA litebucket_catch_up").unwrap();
                c.execute_batch("INSERT INTO t VALUES (3, 'next')").unwrap_or_else(|e| panic!("{what}: {e}"));
                case.recover();
                assert_eq!(case.in_bucket(), [1, 3], "{what}");
            }
        }
    }
}

/// The first half was dropped when the buffer was full. The second half is on another page, and must
/// not get in alone once there is room again.
#[test]
fn a_buffer_that_drains_does_not_let_half_a_transaction_in() {
    for (journal, page_size) in JOURNALS.into_iter().chain([("OFF", 4096)]) {
        let case = Case::new(Cause::Backpressure).with_pages_of(page_size);
        let c = case.db.conn();
        pragma(c, "journal_mode", journal);
        case.begin(c, "BEGIN; INSERT INTO u VALUES (2)");
        c.execute_batch("COMMIT").unwrap_err();
        case.recover();
        c.execute_batch("UPDATE t SET v = 'second half' WHERE id = 1").unwrap();
        let said_ok = c.execute_batch("COMMIT").is_ok();
        if !c.is_autocommit() {
            c.execute_batch("ROLLBACK").unwrap();
        }
        case.recover();
        let cold = S3SqliteDb::open_with_store(case.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        let halves: (i64, i64) = cold
            .conn()
            .query_row("SELECT (SELECT count(*) FROM u), (SELECT count(*) FROM t WHERE v = 'second half')", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!((said_ok, halves), (false, (0, 0)), "{journal} {page_size}: (said OK, halves in the bucket)");
    }
}

/// In this mode SQLite never unlocks the file, so nothing but the rollback itself ends the failed
/// transaction. Whatever says OK afterwards has to be true.
#[test]
fn exclusive_locking_mode_never_says_ok_for_a_lost_commit() {
    let mut wrong = Vec::new();
    for cause in [Cause::Rival, Cause::Backpressure, Cause::Outage] {
        for (journal, page_size) in JOURNALS {
            let case = Case::new(cause).with_pages_of(page_size);
            let c = case.db.conn();
            pragma(c, "locking_mode", "EXCLUSIVE");
            pragma(c, "journal_mode", journal);
            case.begin(c, "BEGIN; INSERT INTO t VALUES (2, 'lost')");
            case.spoil();
            c.execute_batch("COMMIT").unwrap_err();
            for _ in 0..3 {
                if c.execute_batch("COMMIT").is_ok() {
                    wrong.push(format!("{cause:?} {journal} {page_size}: a retry said OK"));
                }
            }
            if !c.is_autocommit() {
                c.execute_batch("ROLLBACK").unwrap();
            }
            case.recover();
            for id in 10..13 {
                let said_ok = c.execute("INSERT INTO t VALUES (?1, 'later')", [id]).is_ok();
                case.recover();
                if said_ok && !case.in_bucket().contains(&id) {
                    wrong.push(format!("{cause:?} {journal} {page_size}: a later transaction said OK and is lost"));
                }
                // After a rival's commit, the connection has to give up its lock first.
                if cause != Cause::Rival && !said_ok {
                    wrong.push(format!("{cause:?} {journal} {page_size}: a later transaction failed for no reason"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The line on stderr promises both, and names the way out (`explain_exclusive`).
#[test]
fn exclusive_locking_is_stuck_after_a_rivals_commit_until_it_is_normal_again() {
    let case = Case::new(Cause::Rival);
    let c = case.db.conn();
    let write = |id: i64| c.execute("INSERT INTO t VALUES (?1, 'ours')", [id]).map_err(|e| e.sqlite_error_code());
    pragma(c, "locking_mode", "EXCLUSIVE");
    assert_eq!(litebucket_vfs::last_vfs_error(), None, "it's no error");
    write(2).unwrap();
    let rival = S3SqliteDb::open_with_store(case.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
    rival.conn().execute_batch("INSERT INTO t VALUES (3, 'theirs')").unwrap();
    for _ in 0..3 {
        assert_eq!((write(4), ids(c)), (Err(Some(ErrorCode::DatabaseBusy)), vec![1, 2]));
    }
    pragma(c, "locking_mode", "NORMAL");
    ids(c);
    write(4).unwrap();
    assert_eq!((ids(c), case.in_bucket()), (vec![1, 2, 3, 4], vec![1, 2, 3, 4]));
}

/// A statement on its own is a whole transaction: SQLite rolls it back by itself, and running it
/// again is right.
#[test]
fn an_autocommit_statement_can_simply_run_again() {
    for cause in CAUSES {
        for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"] {
            let what = format!("{cause:?} {journal}");
            let mut case = Case::new(cause);
            if cause == Cause::Rival {
                // The rival commits after our lock and before our PUT.
                let mut bucket = Some(case.bucket.clone());
                let hook = move || {
                    bucket.take().iter().for_each(rival_commit);
                    false
                };
                case.db.conn_mut().commit_hook(Some(hook)).unwrap();
            }
            let c = case.db.conn();
            pragma(c, "journal_mode", journal);
            if cause == Cause::Backpressure {
                case.begin(c, "SELECT 1");
            }
            let insert = || c.execute("INSERT INTO t VALUES (2, 'again')", []);
            let e = insert().unwrap_err();
            assert_eq!(e.sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "{what}");
            assert!(c.is_autocommit(), "{what}");
            case.recover();
            assert_eq!(ids(c), [1], "{what}");
            insert().unwrap_or_else(|e| panic!("{what}: {e}"));
            case.recover();
            assert_eq!(case.in_bucket(), [1, 2], "{what}");
        }
    }
}

const ALL_PAGE_SIZES: [u32; 8] = [512, 1024, 2048, 4096, 8192, 16384, 32768, 65536];

/// SQLite's cache lets go of a page that is lost, and reads the old one again. If `ROLLBACK TO` writes that one back, it's the same as in the
/// database, but the change from before the savepoint is gone. The app reads the whole table in between, or changes all of it.
#[test]
fn a_lost_page_that_is_read_again_does_not_count_as_put_back() {
    let one = |page_size: u32, cause: Cause, cache: i32, between: [&str; 2]| {
        let case = Case::new(cause).with_pages_of(page_size);
        let c = case.db.conn();
        // SQLite's own cache has 2 MB. The table is larger than that, or than the small one. Several rows are on each page.
        let (rows, bytes) = if cache == -2000 { (3_500, 1_000) } else { (900, 100) };
        let fill = format!("WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) INSERT INTO t SELECT i, printf('%0{bytes}d', 0) FROM n");
        c.execute_batch(&fill).unwrap();
        case.db.flush().unwrap();
        c.execute_batch(&format!("PRAGMA cache_size = {cache}")).unwrap();
        if cause == Cause::Backpressure {
            c.execute_batch("INSERT INTO u VALUES (99)").unwrap(); // staged, and not flushed
        }
        // Of the same length, so nothing moves.
        let to = |digit: u8, which: &str| format!("UPDATE t SET v = printf('%0{bytes}d', {digit}) WHERE {which}");
        c.execute_batch(&format!("BEGIN; {}; SAVEPOINT a", to(1, "id = 700"))).unwrap();
        case.spoil();
        c.execute_batch("COMMIT").unwrap_err();
        for sql in between {
            let _ = c.execute_batch(&sql.replace("LATER", &to(2, "")));
        }
        let _ = c.execute_batch("ROLLBACK TO a");
        let said_ok = c.execute_batch("COMMIT").is_ok();
        if !c.is_autocommit() {
            c.execute_batch("ROLLBACK").unwrap();
        }
        case.recover();
        let cold = S3SqliteDb::open_with_store(case.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        let there: String = cold.conn().query_row("SELECT v FROM t WHERE id = 700", [], |r| r.get(0)).unwrap();
        (said_ok && !there.ends_with('1')).then(|| format!("{cause:?}, pages of {page_size}, cache_size {cache}, {}", between[0]))
    };
    let orders = [["SELECT sum(length(v)) FROM t", "LATER id = 701"], ["LATER id <> 700", "SELECT 1"], ["LATER id > 0", "SELECT 1"]];
    let wrong: Vec<String> = std::thread::scope(|scope| {
        let runs = ALL_PAGE_SIZES.map(|page_size| {
            scope.spawn(move || {
                let cases = CAUSES.into_iter().flat_map(|c| [3, 8, -64, -2000].map(|n| (c, n)));
                cases.flat_map(|(cause, cache)| orders.map(|between| one(page_size, cause, cache, between))).flatten().collect::<Vec<_>>()
            })
        });
        runs.into_iter().flat_map(|run| run.join().unwrap()).collect()
    });
    assert!(wrong.is_empty(), "said OK, and the first change is lost: {}\n{}", wrong.len(), wrong.join("\n"));
}

/// SQLite's page is larger than ours. After `ROLLBACK TO`, everything is put back, and then the app changes something in the second half of a page.
/// SQLite writes the page again, and its first half is as in the database. That proves nothing about the rest, and this change can't be saved.
#[test]
fn a_larger_page_is_only_put_back_if_all_of_it_is() {
    let mut wrong = Vec::new();
    for (cause, page_size) in CAUSES.into_iter().flat_map(|c| [8192, 16384, 32768, 65536].map(|p| (c, p))) {
        let case = Case::new(cause).with_pages_of(page_size);
        let c = case.db.conn();
        // The first rows of a page are at its end. With the same length, nothing else on it changes.
        c.execute_batch("INSERT INTO t VALUES (2, 'aaaa'), (3, 'aaaa')").unwrap();
        case.db.flush().unwrap();
        case.begin(c, "BEGIN; SAVEPOINT a; CREATE TABLE lost (x)");
        case.spoil();
        c.execute_batch("COMMIT").unwrap_err();
        c.execute_batch("ROLLBACK TO a; UPDATE t SET v = 'more' WHERE id = 3").unwrap();
        let said_ok = c.execute_batch("COMMIT").is_ok();
        if !c.is_autocommit() {
            c.execute_batch("ROLLBACK").unwrap();
        }
        case.recover();
        let cold = S3SqliteDb::open_with_store(case.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        let there: String = cold.conn().query_row("SELECT v FROM t WHERE id = 3", [], |r| r.get(0)).unwrap();
        if said_ok && there != "more" {
            wrong.push(format!("{cause:?}, pages of {page_size}"));
        }
    }
    assert!(wrong.is_empty(), "said OK, and the change is lost:\n{}", wrong.join("\n"));
}

/// The upload buffer is full, and the app takes everything back with `ROLLBACK TO`. Its COMMIT is right to say OK. With exclusive locking, the
/// connection keeps its lock after that, and has to be able to write once there is room again.
#[test]
fn after_rolling_back_to_the_first_savepoint_the_connection_writes_again() {
    let mut wrong = Vec::new();
    for (locking, page_size) in ["NORMAL", "EXCLUSIVE"].into_iter().flat_map(|l| ALL_PAGE_SIZES.map(|p| (l, p))) {
        let what = format!("{locking}, pages of {page_size}");
        let case = Case::new(Cause::Backpressure).with_pages_of(page_size);
        let c = case.db.conn();
        pragma(c, "locking_mode", locking);
        case.begin(c, "BEGIN; SAVEPOINT a; INSERT INTO u VALUES (5)");
        c.execute_batch("COMMIT").unwrap_err();
        c.execute_batch("ROLLBACK TO a; COMMIT").unwrap_or_else(|e| panic!("{what}: {e}"));
        case.recover();
        for id in 10..13 {
            let said_ok = c.execute("INSERT INTO t VALUES (?1, 'later')", [id]);
            case.db.flush().unwrap();
            if said_ok.is_err() || !case.in_bucket().contains(&id) {
                wrong.push(format!("{what}: row {id} {said_ok:?}, in the bucket {:?}", case.in_bucket()));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The same, but another server has committed, and that version is loaded while the connection keeps its lock. What it has in its cache is the old
/// state. So its next COMMIT has to be refused, or it would take the other server's commit back.
#[test]
fn after_rolling_back_over_a_newer_version_the_next_commit_is_refused() {
    let mut wrong = Vec::new();
    for (batched, page_size) in [false, true].into_iter().flat_map(|b| ALL_PAGE_SIZES.map(|p| (b, p))) {
        for loads in ["nothing", "PRAGMA litebucket_catch_up", "another connection"] {
            let what = format!("batched {batched}, pages of {page_size}, {loads}");
            let case = Case::with(Cause::Rival, |o| if batched { uploads_itself(o) }).with_pages_of(page_size);
            let (c, second) = (case.db.open_pooled_conn().unwrap(), case.db.open_pooled_conn().unwrap());
            c.busy_timeout(Duration::from_millis(50)).unwrap();
            second.busy_timeout(Duration::from_millis(50)).unwrap();
            pragma(&c, "locking_mode", "EXCLUSIVE");
            c.execute_batch("BEGIN; SAVEPOINT a; INSERT INTO u VALUES (5)").unwrap();
            case.spoil();
            c.execute_batch("COMMIT").unwrap_err();
            let _ = match loads {
                "nothing" => Ok(()),
                "another connection" => second.execute_batch("PRAGMA litebucket_catch_up"),
                catch_up => c.execute_batch(catch_up),
            };
            let _ = c.execute_batch("ROLLBACK TO a; COMMIT");
            if !c.is_autocommit() {
                c.execute_batch("ROLLBACK").unwrap();
            }
            let next = c.execute_batch("INSERT INTO t VALUES (3, 'on the old state')");
            let cold = S3SqliteDb::open_with_store(case.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
            let rival: i64 = cold.conn().query_row("SELECT count(*) FROM sqlite_schema WHERE name = 'rival'", [], |r| r.get(0)).unwrap();
            if next.is_ok() || rival != 1 || case.in_bucket() != [1] {
                wrong.push(format!("{what}: {next:?}, the other server's table is there: {}, rows {:?}", rival == 1, case.in_bucket()));
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

/// Nothing fails here. VACUUM has made pages of another size, and with exclusive locking the connection never reads page 1 again. Its next COMMIT
/// is over two databases, so it is one, whatever the counter in page 1 says.
#[test]
fn a_commit_over_two_databases_after_a_vacuum_to_another_page_size() {
    let mut wrong = Vec::new();
    for (mode, locking) in [SyncMode::Strict, SyncMode::Batched].into_iter().flat_map(|m| ["NORMAL", "EXCLUSIVE"].map(|l| (m, l))) {
        for (from, to) in ALL_PAGE_SIZES.into_iter().flat_map(|a| [512, 4096, 8192, 65536].map(|b| (a, b))).filter(|(a, b)| a != b) {
            let what = format!("{mode:?} {locking}, from {from} to {to}");
            let new = |size| Case::with(Cause::Outage, |o| if mode == SyncMode::Batched { uploads_itself(o) }).with_pages_of(size);
            let (main, other) = (new(from), new(4096));
            let c = main.db.conn();
            c.execute("ATTACH ?1 AS other", [other.db.conn().path().unwrap()]).unwrap();
            pragma(c, "locking_mode", locking);
            c.execute_batch(&format!("PRAGMA main.page_size = {to}; VACUUM")).unwrap();
            for id in 2..5 {
                let said_ok = c.execute_batch(&format!("BEGIN; INSERT INTO main.t VALUES ({id}, 'x'); INSERT INTO other.t VALUES ({id}, 'x'); COMMIT")).is_ok();
                if !c.is_autocommit() {
                    c.execute_batch("ROLLBACK").unwrap();
                }
                let there = [&main, &other].map(|case| case.in_bucket().contains(&id));
                if there != [said_ok; 2] {
                    wrong.push(format!("{what}: row {id} said OK {said_ok}, in the bucket {there:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

/// SQLite uses a super-journal here, and its rollback takes another path through the pager.
#[test]
fn a_retried_commit_across_databases_fails_too() {
    let mut wrong = Vec::new();
    for (journal, page_size) in JOURNALS {
        let (main, other) = (Case::new(Cause::Rival).with_pages_of(page_size), Case::new(Cause::Rival).with_pages_of(page_size));
        let c = main.db.conn();
        c.execute("ATTACH ?1 AS other", [other.db.conn().path().unwrap()]).unwrap();
        pragma(c, "main.journal_mode", journal);
        pragma(c, "other.journal_mode", journal);
        c.execute_batch(
            "BEGIN IMMEDIATE; INSERT INTO main.t VALUES (2, 'x'); INSERT INTO other.t VALUES (2, 'x')",
        )
        .unwrap();
        other.spoil();
        c.execute_batch("COMMIT").unwrap_err();
        for retry in 1..=3 {
            if c.execute_batch("COMMIT").is_ok() {
                wrong.push(format!("{journal} {page_size}: retry {retry} said OK, other has {:?}", other.in_bucket()));
                break;
            }
        }
        if !c.is_autocommit() {
            c.execute_batch("ROLLBACK").unwrap_or_else(|e| panic!("{journal} {page_size}: ROLLBACK {e}"));
        }
        assert!(c.is_autocommit(), "{journal} {page_size}");
        assert_eq!(other.in_bucket(), [1], "{journal} {page_size}");
        c.execute_batch("INSERT INTO other.t VALUES (3, 'next')").unwrap();
        assert_eq!(other.in_bucket(), [1, 3], "{journal} {page_size}");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The transaction reaches a second database only after its first COMMIT has failed.
#[test]
fn a_failed_transaction_that_spreads_to_another_database() {
    for (journal, page_size) in JOURNALS {
        let (main, other) = (Case::new(Cause::Rival).with_pages_of(page_size), Case::new(Cause::Rival).with_pages_of(page_size));
        let c = main.db.conn();
        c.execute("ATTACH ?1 AS other", [other.db.conn().path().unwrap()]).unwrap();
        pragma(c, "main.journal_mode", journal);
        pragma(c, "other.journal_mode", journal);
        c.execute_batch("BEGIN; INSERT INTO main.t VALUES (2, 'lost')").unwrap();
        main.spoil();
        c.execute_batch("COMMIT").unwrap_err();
        c.execute_batch("INSERT INTO other.t VALUES (2, 'lost')").unwrap();
        for _ in 0..3 {
            assert!(c.execute_batch("COMMIT").is_err(), "{journal} {page_size}: told ok");
        }
        if !c.is_autocommit() {
            c.execute_batch("ROLLBACK").unwrap_or_else(|e| panic!("{journal} {page_size}: ROLLBACK {e}"));
        }
        assert!(c.is_autocommit(), "{journal} {page_size}");
        c.execute_batch("INSERT INTO main.t VALUES (3, 'next')").unwrap_or_else(|e| panic!("{journal} {page_size}: {e}"));
        assert_eq!(main.in_bucket(), [1, 3], "{journal} {page_size}");
    }
}

/// The pages of the failed transaction are nobody else's problem.
#[test]
fn others_can_write_while_nobody_rolls_back() {
    for cause in CAUSES {
        let case = Case::new(cause);
        let other = case.db.open_pooled_conn().unwrap();
        other.busy_timeout(Duration::from_secs(5)).unwrap();
        let failed = case.db.open_pooled_conn().unwrap();
        case.begin(&failed, "BEGIN IMMEDIATE; INSERT INTO t VALUES (2, 'lost')");
        case.spoil();
        failed.execute_batch("COMMIT").unwrap_err();
        failed.execute_batch("COMMIT").unwrap_err();
        drop(failed); // SQLite rolls back on close
        case.recover();
        other.execute("INSERT INTO t VALUES (3, 'next')", []).unwrap();
        case.recover();
        assert_eq!(ids(&other), [1, 3], "{cause:?}");
        assert_eq!(case.in_bucket(), [1, 3], "{cause:?}");
    }
}

/// Batched, without the lease: nobody else looks into the bucket for such an app before it writes again.
fn without_the_lease(auto: bool, interval: Option<u64>) -> impl Fn(&mut S3VfsOptions) {
    move |o| {
        (o.sync_mode, o.write_lease, o.flush_interval_ms, o.flush_max_pages) = (SyncMode::Batched, false, 0, 1);
        o.auto_refresh_on_lock = auto;
        o.refresh_interval_ms = interval.unwrap_or(o.refresh_interval_ms);
    }
}

/// After a refused commit, the app may only write on what is in the bucket. With one server, nobody else ever writes, so it has to
/// find out by itself that nothing has changed. It didn't, and got "database is locked" until it was started again.
#[test]
fn a_batched_app_without_the_lease_writes_again() {
    for (cause, auto) in [Cause::Outage, Cause::Rival].into_iter().flat_map(|cause| [(cause, true), (cause, false)]) {
        for (interval, reads) in [(None, false), (None, true), (Some(0), false), (Some(60_000), true)] {
            let what = format!("{cause:?}, automatic refresh {auto}, every {interval:?} ms, reads in between: {reads}");
            let case = Case::with(cause, without_the_lease(auto, interval));
            let c = case.db.open_pooled_conn().unwrap(); // and the one of `case.db` stays open
            c.busy_timeout(Duration::ZERO).unwrap();
            c.execute_batch("BEGIN; INSERT INTO t VALUES (2, 'refused')").unwrap();
            case.spoil();
            c.execute_batch("COMMIT").unwrap_err();
            let _ = c.execute_batch("ROLLBACK");
            case.bucket.down.store(false, SeqCst);
            let since = std::time::Instant::now();
            while let Err(e) = c.execute_batch("INSERT INTO t VALUES (3, 'next')") {
                assert!(since.elapsed() < Duration::from_secs(5), "{what}: still {e}");
                if reads {
                    assert!([&[1][..], &[1, 2]].contains(&&ids(&c)[..]), "{what}");
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            c.execute_batch("INSERT INTO t VALUES (4, 'and on')").unwrap_or_else(|e| panic!("{what}: {e}"));
            case.db.flush().unwrap_or_else(|e| panic!("{what}: {e}"));
            // An upload without an answer can still have arrived. Nothing else may be missing or too much.
            let there = case.in_bucket();
            assert!([&[1, 3, 4][..], &[1, 2, 3, 4]].contains(&&there[..]) && there == ids(&c), "{what}: {there:?}, here {:?}", ids(&c));
            let cold = S3SqliteDb::open_with_store(case.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
            let rival: i64 = cold.conn().query_row("SELECT count(*) FROM sqlite_schema WHERE name = 'rival'", [], |r| r.get(0)).unwrap();
            assert_eq!(rival, i64::from(cause == Cause::Rival), "{what}: the rival's commit");
        }
    }
}

/// It looks in the background. While the bucket says nothing, the app can still read what it has.
///
/// The first read after a pause of a second waits for the look, but only for a second (`WAITS_FOR_A_LOOK`). The `COMMIT` before it takes half of that, so on a
/// busy machine, there can be such a pause. The look here takes three seconds, so whoever waits for its answer is easy to tell from that.
#[test]
fn reads_go_on_while_it_looks() {
    // (With an interval of 0, the automatic refresh asks before each read, and that has to wait.)
    for (auto, interval, busy_ms) in [(true, Some(100), 0), (true, Some(100), 700), (true, Some(60_000), 0), (false, None, 0)] {
        let case = Case::with(Cause::Outage, without_the_lease(auto, interval));
        let c = case.db.open_pooled_conn().unwrap();
        c.busy_timeout(Duration::ZERO).unwrap();
        case.spoil();
        c.execute_batch("INSERT INTO t VALUES (2, 'refused')").unwrap_err();
        case.bucket.silent.store(true, SeqCst);
        std::thread::sleep(Duration::from_millis(busy_ms));
        let mut longest = Duration::ZERO;
        for _ in 0..60 {
            let asked = std::time::Instant::now();
            assert_eq!(ids(&c), [1]);
            longest = longest.max(asked.elapsed());
            assert!(c.execute_batch("INSERT INTO t VALUES (3, 'too early')").is_err(), "nobody can know yet if others have written");
            std::thread::sleep(Duration::from_millis(5));
        }
        case.bucket.silent.store(false, SeqCst);
        case.bucket.down.store(false, SeqCst);
        assert!(longest < Duration::from_secs(2), "a read has waited {longest:?}");
        let since = std::time::Instant::now();
        while c.execute_batch("INSERT INTO t VALUES (4, 'now')").is_err() {
            assert!(since.elapsed() < Duration::from_secs(5), "automatic refresh {auto}: locked");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

/// Somebody else's commit is only in the snapshot, because its file is gone: v0.8.0 compacts it, and its writer, which has
/// got no answer yet, finds no proof in there and deletes it. The list then looks as if nobody had written. Whoever
/// believed it would say OK to each small commit, and lose it.
#[test]
fn a_snapshot_can_be_newer_than_the_list() {
    for (auto, interval) in [(true, Some(0)), (true, Some(20)), (true, Some(1_000)), (false, None)] {
        let what = format!("automatic refresh {auto}, every {interval:?} ms");
        let case = Case::with(Cause::Outage, without_the_lease(auto, interval));
        let c = case.db.open_pooled_conn().unwrap();
        c.busy_timeout(Duration::ZERO).unwrap();
        case.spoil();
        c.execute_batch("INSERT INTO t VALUES (2, 'refused')").unwrap_err();
        case.bucket.down.store(false, SeqCst);
        let rival = S3SqliteDb::open_with_store(case.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        rival.conn().execute_batch("INSERT INTO t VALUES (9, 'theirs')").unwrap();
        rival.compact().unwrap();
        let file = case.bucket.list_prefix(&format!("{PREFIX}/ltx/")).unwrap().pop().unwrap().key;
        assert!(file.ends_with(&format!("{:016x}.ltx", rival.current_txid())), "{file}");
        case.bucket.delete_object(&file).unwrap();
        drop(rival);
        let mut said_ok = Vec::new();
        let since = std::time::Instant::now();
        while said_ok.len() < 5 {
            assert!(since.elapsed() < Duration::from_secs(5), "{what}: OK only for {said_ok:?}");
            let id = 10 + said_ok.len() as i64;
            if c.execute("INSERT OR REPLACE INTO t VALUES (?1, 'small')", [id]).is_ok() {
                said_ok.push(id);
                case.db.flush().unwrap_or_else(|e| panic!("{what}: row {id} had said OK: {e}"));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        // (`verify_ltx_chain` complains about the file that is gone.)
        let cold = S3SqliteDb::open_with_store(case.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        assert_eq!(ids(cold.conn()), [1, 9, 10, 11, 12, 13, 14], "{what}");
        let check: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(check, "ok", "{what}");
    }
}

/// A new branch has no commits of its own, so its list is empty, and its snapshot isn't newer than what the app has.
#[test]
fn a_new_branch_writes_again_too() {
    for interval in [0, 100] {
        let case = Case::with(Cause::Outage, |o| o.retain_txids = 0);
        case.db.compact_and_gc().unwrap();
        let commits = |prefix: &str| case.bucket.list_prefix(&format!("{prefix}/ltx/")).unwrap().len();
        let name = format!("{PREFIX}-branch");
        branch_sqlite_prefix_with_store_keys(case.bucket.clone(), PREFIX, &name, None, false, None, None, true).unwrap();
        assert_eq!(commits(&name), 0);
        let mut o = S3VfsOptions::new(&name);
        without_the_lease(true, Some(interval))(&mut o);
        let db = S3SqliteDb::open_with_store(case.bucket.clone(), o).unwrap();
        let c = db.conn();
        c.busy_timeout(Duration::ZERO).unwrap();
        case.spoil();
        c.execute_batch("INSERT INTO t VALUES (2, 'refused')").unwrap_err();
        case.bucket.down.store(false, SeqCst);
        let since = std::time::Instant::now();
        while let Err(e) = c.execute_batch("INSERT INTO t VALUES (3, 'next')") {
            assert!(since.elapsed() < Duration::from_secs(5), "every {interval} ms: still {e}");
            std::thread::sleep(Duration::from_millis(5));
        }
        db.flush().unwrap();
        assert_eq!(ids(c), [1, 3]);
    }
}

/// An app whose last commit was refused, and that hasn't looked into the bucket since.
fn a_refused_app(bucket: &Arc<Bucket>, prefix: &str, auto: bool) -> (S3SqliteDb, Connection) {
    let mut o = S3VfsOptions::new(prefix);
    without_the_lease(auto, Some(20))(&mut o);
    let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
    let c = db.open_pooled_conn().unwrap();
    c.busy_timeout(Duration::ZERO).unwrap();
    bucket.down.store(true, SeqCst);
    c.execute_batch("CREATE TABLE IF NOT EXISTS refused (x)").unwrap_err();
    (db, c)
}

fn numbers(bucket: &Arc<Bucket>, prefix: &str) -> Vec<String> {
    bucket.list_prefix(&format!("{prefix}/ltx/")).unwrap().into_iter().map(|o| o.key).collect()
}

/// Somebody deletes or replaces the database while an app is refused. If there is a new one, the app goes on there, with all that is
/// in it. It never writes pages of the old one into it, and never brings a deleted one back.
#[test]
fn a_refused_app_goes_on_in_the_database_that_replaced_its_own() {
    let new = |bucket: &Arc<Bucket>, prefix: &str, commits: i64| {
        let db = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(prefix)).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        for id in 1..commits {
            db.conn().execute("INSERT INTO t VALUES (?1, 'new')", [100 + id]).unwrap();
        }
        assert_eq!(db.current_txid(), commits as u64);
    };
    for how in ["shred", "fewer commits", "as many commits", "more commits", "branch, fewer commits", "branch, as many commits", "branch, more commits"] {
        for ((auto, every), before) in
            [(true, 0), (true, 20), (false, 0)].into_iter().flat_map(|refresh| [(refresh, true), (refresh, false)])
        {
            let what = format!("{how}, automatic refresh {auto}, every {every} ms, before the refused commit {before}");
            let bucket = Arc::new(Bucket::default());
            {
                let old = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
                old.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
                for id in 1..5 {
                    old.conn().execute("INSERT INTO t VALUES (?1, 'old')", [id]).unwrap(); // and is at 5
                }
            }
            let replace = || {
                let commits = if how.contains("fewer") { 3 } else if how.contains("as many") { 5 } else { 8 };
                if how.starts_with("branch") {
                    new(&bucket, "other", commits);
                    // Then it shares the pieces, and starts at the same number. `branch --force` did that up to v0.8.3.
                    S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("other")).unwrap().compact().unwrap();
                    for old in bucket.list_prefix(&format!("{PREFIX}/")).unwrap() {
                        bucket.delete_object(&old.key).unwrap();
                    }
                    branch_sqlite_prefix_with_store_keys(bucket.clone(), "other", PREFIX, None, false, None, None, true).unwrap();
                } else {
                    shred_prefix_with_store(bucket.clone(), PREFIX).unwrap();
                    if how != "shred" {
                        new(&bucket, PREFIX, commits);
                    }
                }
            };
            let (db, c) = {
                let mut o = S3VfsOptions::new(PREFIX);
                without_the_lease(auto, Some(every))(&mut o);
                let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
                let c = db.open_pooled_conn().unwrap();
                c.busy_timeout(Duration::ZERO).unwrap();
                assert_eq!(ids(&c), [1, 2, 3, 4]);
                if before {
                    replace();
                }
                bucket.down.store(true, SeqCst);
                c.execute_batch("CREATE TABLE refused (x)").unwrap_err();
                bucket.down.store(false, SeqCst);
                if !before {
                    replace();
                }
                (db, c)
            };
            let there = |prefix: &str| {
                let cold = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(prefix)).unwrap();
                let check: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
                assert_eq!(check, "ok", "{what}");
                (cold.current_txid(), ids(cold.conn()))
            };
            let (at, expected) = if how == "shred" { (0, Vec::new()) } else { there(PREFIX) };
            assert_eq!(at > 5, how.contains("more"), "{what}: {at}");
            let mut confirmed = Vec::new();
            for id in 1_000..1_050 {
                if c.execute("INSERT INTO t VALUES (?1, 'mine')", [id]).is_ok() && db.flush().is_ok() {
                    confirmed.push(id);
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(c);
            drop(db);
            if how == "shred" {
                assert_eq!((confirmed, numbers(&bucket, PREFIX)), (vec![], vec![]), "{what}");
                continue;
            }
            assert!(!confirmed.is_empty(), "{what}: it never wrote again");
            assert_eq!(there(PREFIX).1, [expected, confirmed].concat(), "{what}");
        }
    }
}

/// And nothing healthy may look like a replaced one: such an app would never write again.
#[test]
fn a_refused_app_knows_its_own_database_again() {
    let edit = |bucket: &Arc<Bucket>, gone: &[&str]| {
        let key = format!("{PREFIX}/manifest.json");
        let mut manifest: serde_json::Value = serde_json::from_slice(&bucket.get_object(&key).unwrap().body).unwrap();
        for name in gone {
            manifest.as_object_mut().unwrap().remove(*name);
        }
        bucket.put_object(&key, serde_json::to_vec(&manifest).unwrap()).unwrap();
    };
    let compact = |bucket: &Arc<Bucket>| {
        let mut o = S3VfsOptions::new(PREFIX);
        o.retain_txids = 0;
        S3SqliteDb::open_with_store(bucket.clone(), o).unwrap().compact_and_gc().unwrap();
    };
    for how in ["plain", "compacted before", "compacted by an old version before", "compacted afterwards", "compacted by an old version afterwards",
        "a branch", "a branch, compacted by an old version before", "a branch, compacted by an old version afterwards", "a large commit of somebody else", "new", "no ETags"] {
        for auto in [true, false] {
            let what = format!("{how}, automatic refresh {auto}");
            let bucket = Arc::new(Bucket::default());
            if how != "new" {
                let at = if how.starts_with("a branch") { "parent" } else { PREFIX };
                let mut o = S3VfsOptions::new(at);
                o.snapshot_chunk_pages = 16;
                let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
                db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'x')").unwrap();
                if at == "parent" {
                    db.compact().unwrap();
                    branch_sqlite_prefix_with_store_keys(bucket.clone(), "parent", PREFIX, None, false, None, None, true).unwrap();
                }
            }
            let old = ["last_ltx", "life"];
            if how.ends_with("before") {
                compact(&bucket);
            }
            if how.ends_with("compacted by an old version before") {
                edit(&bucket, &old);
            }
            bucket.no_etags.store(how == "no ETags", SeqCst);
            let (db, c) = if how == "a large commit of somebody else" {
                let mut o = S3VfsOptions::new(PREFIX);
                without_the_lease(auto, Some(20))(&mut o);
                let mut db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
                let c = db.open_pooled_conn().unwrap();
                let mut o = S3VfsOptions::new(PREFIX);
                (o.snapshot_chunk_pages, o.dirty_spill_pages) = (16, 64);
                let other = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
                other.conn().execute_batch("CREATE TABLE large AS SELECT zeroblob(40000000) AS x").unwrap();
                let at = other.current_txid();
                drop(other);
                // Its pieces are uploaded on their own, and the commit only names them. The writer dies before the manifest does, too.
                let commit = bucket.list_prefix(&format!("{PREFIX}/ltx/")).unwrap().pop().unwrap();
                assert!(commit.size < 1_000_000, "{what}: {} bytes", commit.size);
                bucket.delete_object(&format!("{PREFIX}/manifest.json")).unwrap();
                if !auto {
                    db.catch_up().unwrap();
                }
                for _ in 0..1_000 {
                    if db.current_txid() == at {
                        break;
                    }
                    ids(&c); // it loads in the background
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert_eq!(db.current_txid(), at, "{what}");
                c.busy_timeout(Duration::ZERO).unwrap();
                bucket.down.store(true, SeqCst);
                c.execute_batch("CREATE TABLE refused (x)").unwrap_err();
                (db, c)
            } else {
                a_refused_app(&bucket, PREFIX, auto)
            };
            if how.ends_with("afterwards") {
                compact(&bucket);
            }
            if how.ends_with("compacted by an old version afterwards") {
                edit(&bucket, &old);
            }
            bucket.down.store(false, SeqCst);
            let since = std::time::Instant::now();
            while let Err(e) = c.execute_batch("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (3, 'next')") {
                assert!(since.elapsed() < Duration::from_secs(5), "{what}: still {e}");
                std::thread::sleep(Duration::from_millis(5));
            }
            db.flush().unwrap_or_else(|e| panic!("{what}: {e}"));
            let cold = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
            assert_eq!(ids(cold.conn()), if how == "new" { vec![3] } else { vec![1, 3] }, "{what}");
        }
    }
}

/// Somebody replaces it between the look, which has just lifted the block, and the next commit. Nobody can close that gap, but the
/// upload is still conditional: it never overwrites a commit of the new one.
#[test]
fn after_the_look_a_commit_never_overwrites_another() {
    let bucket = Arc::new(Bucket::default());
    let write = |commits: i64| {
        let db = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        for id in 1..commits {
            db.conn().execute("INSERT INTO t VALUES (?1, 'theirs')", [id]).unwrap();
        }
    };
    write(3);
    let (db, c) = a_refused_app(&bucket, PREFIX, false);
    bucket.down.store(false, SeqCst);
    let since = std::time::Instant::now();
    while db.was_fenced() {
        assert!(since.elapsed() < Duration::from_secs(5));
        ids(&c);
        std::thread::sleep(Duration::from_millis(5));
    }
    shred_prefix_with_store(bucket.clone(), PREFIX).unwrap();
    write(6);
    let refused = db.stats().fenced_events;
    for _ in 0..5 {
        // The first try can also just tell SQLite to read its cache again.
        assert!(c.execute_batch("INSERT INTO t VALUES (100, 'mine')").is_err(), "it uploads itself, and the number is taken");
    }
    assert!(db.stats().fenced_events > refused, "no upload was tried");
    let cold = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
    assert_eq!(ids(cold.conn()), [1, 2, 3, 4, 5]);
}

/// Two databases with the same number, change counter and schema version, but not the same schema. Every connection has to notice that
/// all pages are different ones, also with a statement that was prepared before. An open transaction reads the old one to its end.
#[test]
fn every_connection_notices_that_it_is_another_database() {
    let make = |bucket: &Arc<Bucket>, columns: &str, word: &str| {
        let db = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        db.conn().execute_batch(&format!("CREATE TABLE t ({columns})")).unwrap();
        for id in 1..=300 {
            db.conn().execute("INSERT INTO t (id, v) VALUES (?1, ?2)", (id, format!("{word} {id}"))).unwrap();
        }
        let version: i64 = db.conn().query_row("PRAGMA schema_version", [], |r| r.get(0)).unwrap();
        (db.current_txid(), version)
    };
    for auto in [true, false] {
        let bucket = Arc::new(Bucket::default());
        let old = make(&bucket, "id INTEGER PRIMARY KEY, v TEXT", "old");
        let mut o = S3VfsOptions::new(PREFIX);
        without_the_lease(auto, Some(20))(&mut o);
        let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
        let open = || {
            let c = db.open_pooled_conn().unwrap();
            c.busy_timeout(Duration::ZERO).unwrap();
            c
        };
        let (writes, reads, holds) = (open(), open(), open());
        let sql = "SELECT count(*), min(v), max(v) FROM t";
        let row = |r: &rusqlite::Row| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?));
        let mut prepared = reads.prepare(sql).unwrap();
        let before = prepared.query_row([], row).unwrap();
        assert_eq!(before, (300, "old 1".into(), "old 99".into()));
        bucket.down.store(true, SeqCst);
        writes.execute_batch("CREATE TABLE refused (x)").unwrap_err();
        bucket.answers.store(0, SeqCst);
        holds.execute_batch("BEGIN").unwrap();
        assert_eq!(holds.query_row(sql, [], row).unwrap(), before);
        assert!(db.was_fenced());
        bucket.answers.store(i64::MAX, SeqCst);
        bucket.down.store(false, SeqCst);
        shred_prefix_with_store(bucket.clone(), PREFIX).unwrap();
        assert_eq!(make(&bucket, "v TEXT, extra TEXT DEFAULT 'x', id INTEGER PRIMARY KEY", "new"), old, "the same number and version");
        for _ in 0..60 {
            let _ = writes.execute_batch("INSERT INTO t (id, v) VALUES (1000, 'too early')");
            assert_eq!(holds.query_row(sql, [], row).unwrap(), before, "in the middle of its transaction");
            assert_eq!(prepared.query_row([], row).unwrap(), before, "nothing changes while a transaction is open");
            std::thread::sleep(Duration::from_millis(5));
        }
        holds.execute_batch("COMMIT").unwrap();
        let after = (300, "new 1".to_string(), "new 99".to_string());
        let since = std::time::Instant::now();
        loop {
            let got = prepared.query_row([], row).unwrap();
            assert!([&before, &after].contains(&&got), "a mix: {got:?}");
            if got == after {
                break;
            }
            assert!(since.elapsed() < Duration::from_secs(5), "automatic refresh {auto}: {got:?}, blocked {}, txid {}, others {:?}", db.was_fenced(), db.current_txid(), holds.query_row(sql, [], row));
            std::thread::sleep(Duration::from_millis(5));
        }
        for c in [&writes, &reads, &holds] {
            assert_eq!(c.query_row(sql, [], row).unwrap(), after);
            assert_eq!(c.query_row("SELECT extra FROM t WHERE id = 7", [], |r| r.get::<_, String>(0)).unwrap(), "x");
        }
        assert!((0..20).any(|_| writes.execute_batch("INSERT INTO t (id, v) VALUES (1000, 'mine')").is_ok()));
        db.flush().unwrap();
        let cold = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        assert_eq!(cold.conn().query_row("SELECT count(*), max(id) FROM t", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap(), (301, 1000));
        let check: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(check, "ok");
    }
}

/// The bucket goes away again while the app loads everything. Then nothing of it counts, whichever request fails.
#[test]
fn it_starts_over_whole_or_not_at_all() {
    for fails in 0..12 {
        let bucket = Arc::new(Bucket::default());
        let other = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        other.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'x')").unwrap();
        let (db, c) = a_refused_app(&bucket, PREFIX, false);
        assert_eq!(ids(&c), [1]);
        bucket.down.store(false, SeqCst);
        other.conn().execute_batch("INSERT INTO t VALUES (2, 'x')").unwrap();
        other.compact().unwrap();
        other.conn().execute_batch("INSERT INTO t VALUES (3, 'x')").unwrap();
        bucket.answers.store(fails, SeqCst);
        for _ in 0..40 {
            // Each is a version that there was.
            assert!([&[1][..], &[1, 2], &[1, 2, 3]].contains(&&ids(&c)[..]), "after {fails} answers");
            std::thread::sleep(Duration::from_millis(5));
        }
        bucket.answers.store(i64::MAX, SeqCst);
        let since = std::time::Instant::now();
        while c.execute_batch("INSERT INTO t VALUES (4, 'mine')").is_err() {
            assert!(since.elapsed() < Duration::from_secs(5), "after {fails} answers");
            std::thread::sleep(Duration::from_millis(5));
        }
        db.flush().unwrap();
        let cold = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        assert_eq!(ids(cold.conn()), [1, 2, 3, 4]);
    }
}

/// Commits that waited are lost at the refusal, and that is said once: not again after everything has been loaded.
#[test]
fn a_loss_is_said_once_when_it_starts_over() {
    let case = Case::with(Cause::Rival, |o| {
        without_the_lease(true, Some(20))(o);
        o.flush_max_pages = 1_000;
    });
    let c = case.db.open_pooled_conn().unwrap();
    c.execute_batch("INSERT INTO t VALUES (2, 'waits')").unwrap();
    case.spoil();
    assert!(case.db.flush().is_err(), "it is lost, and that is said");
    let since = std::time::Instant::now();
    while c.execute_batch("INSERT INTO t VALUES (3, 'next')").is_err() {
        assert!(since.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(5));
    }
    case.db.flush().expect("nothing else is lost");
    c.execute_batch("PRAGMA litebucket_flush").unwrap();
    assert_eq!(case.in_bucket(), [1, 3]);
}

/// `shred` deletes the manifest first, and all commits can still be there. The app mustn't take that for a whole database.
#[test]
fn it_writes_nothing_while_somebody_deletes_the_database() {
    let bucket = Arc::new(Bucket::default());
    let other = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
    other.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'x')").unwrap();
    other.compact().unwrap();
    drop(other);
    let (db, c) = a_refused_app(&bucket, PREFIX, true);
    let manifest = format!("{PREFIX}/manifest.json");
    let was = bucket.get_object(&manifest).unwrap().body;
    bucket.delete_object(&manifest).unwrap();
    let before = numbers(&bucket, PREFIX);
    bucket.down.store(false, SeqCst);
    for _ in 0..80 {
        assert!(c.execute_batch("INSERT INTO t VALUES (2, 'mine')").is_err());
        assert_eq!(ids(&c), [1], "it can still read");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(numbers(&bucket, PREFIX), before);
    // And if it is there again, it goes on.
    bucket.put_object(&manifest, was.to_vec()).unwrap();
    let since = std::time::Instant::now();
    while c.execute_batch("INSERT INTO t VALUES (2, 'mine')").is_err() {
        assert!(since.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(5));
    }
    db.flush().unwrap();
}

/// Batched, and every commit uploads itself.
fn uploads_itself(o: &mut S3VfsOptions) {
    (o.sync_mode, o.flush_interval_ms, o.flush_max_pages) = (SyncMode::Batched, 0, 1);
}

/// One transaction changes two databases, and only one of the two uploads works. SQLite takes both back, and first cuts the file of the
/// one that is already saved. That cut may not get into the bucket: without its last pages, nobody can read the database.
#[test]
fn a_commit_over_two_databases_where_one_fails() {
    let settings = [SyncMode::Batched, SyncMode::Strict].into_iter().flat_map(|m| ["NORMAL", "EXCLUSIVE"].map(|l| (m, l)));
    let settings: Vec<_> = settings.flat_map(|(m, l)| ["DELETE", "PERSIST", "MEMORY"].map(|j| (m, l, j))).collect();
    let wrong: Vec<String> = std::thread::scope(|scope| {
        let runs: Vec<_> = settings.into_iter().map(|(m, l, j)| scope.spawn(move || two_databases(m, l, j))).collect();
        runs.into_iter().flat_map(|run| run.join().unwrap()).collect()
    });
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

fn two_databases(mode: SyncMode, locking: &str, journal: &str) -> Vec<String> {
    let mut wrong = Vec::new();
    let grows = "UPDATE {}.t SET v = v || printf('%0300d', id) WHERE id >= 100";
    let more_rows = "INSERT INTO {}.t SELECT id + 1000, v FROM {}.t WHERE id >= 100";
    let cases = [(grows, true, false), (grows, true, true), (grows, false, false), (grows, false, true), (more_rows, true, true), (more_rows, false, true)];
    for (change, main_fails, repeat) in cases {
        let what = format!("{mode:?} {locking} {journal}, main fails: {main_fails}, COMMIT again: {repeat}, {change}");
        let new = || Case::with(Cause::Outage, |o| if mode == SyncMode::Batched { uploads_itself(o) });
        let (main, other) = (new(), new());
        for case in [&main, &other] {
            let fill = "WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < 299) INSERT INTO t SELECT i, printf('%0500d', i) FROM n";
            case.db.conn().execute_batch(fill).unwrap();
            case.db.flush().unwrap();
        }
        let c = main.db.open_pooled_conn().unwrap();
        c.busy_timeout(Duration::from_millis(50)).unwrap();
        c.execute("ATTACH ?1 AS other", [other.db.conn().path().unwrap()]).unwrap();
        c.execute_batch("PRAGMA main.cache_size = 8; PRAGMA other.cache_size = 8").unwrap();
        pragma(&c, "locking_mode", locking);
        pragma(&c, "main.journal_mode", journal);
        pragma(&c, "other.journal_mode", journal);
        c.execute_batch(&format!("BEGIN IMMEDIATE; {}; {}", change.replace("{}", "main"), change.replace("{}", "other"))).unwrap();
        let failing = if main_fails { &main } else { &other };
        failing.bucket.down.store(true, SeqCst);
        c.execute_batch("COMMIT").unwrap_err();
        for _ in 0..if repeat { 3 } else { 0 } {
            if !c.is_autocommit() && c.execute_batch("COMMIT").is_ok() {
                wrong.push(format!("{what}: a repeated COMMIT said OK"));
            }
        }
        if !c.is_autocommit() {
            let _ = c.execute_batch("ROLLBACK");
        }
        failing.bucket.down.store(false, SeqCst);
        for (name, id) in [("main", 3), ("other", 3), ("main", 4), ("other", 4)] {
            let _ = c.execute_batch(&format!("INSERT INTO {name}.t VALUES ({id}, 'later')"));
        }
        drop(c);
        for (name, case) in [("main", &main), ("other", &other)] {
            let _ = case.db.flush();
            if let Err(e) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| case.in_bucket())) {
                let e = e.downcast_ref::<String>().map_or("?", |e| e);
                wrong.push(format!("{what}: {name} is damaged: {}", e.chars().take(90).collect::<String>()));
            }
        }
    }
    wrong
}

/// SQLite cuts the file after the `xSync` of a commit that makes the database smaller. By then the commit has to have the new size:
/// also if the transaction has grown first, and written those pages out.
#[test]
fn a_transaction_that_grows_and_then_shrinks() {
    let settings = [SyncMode::Batched, SyncMode::Strict].into_iter().flat_map(|m| ["NORMAL", "EXCLUSIVE"].map(|l| (m, l)));
    let settings = settings.flat_map(|(m, l)| [0, 1, 2].map(|a| (m, l, a)));
    for ((mode, locking, auto_vacuum), page_size) in settings.flat_map(|s| [1024, 4096, 8192].map(|p| (s, p))) {
        let what = format!("{mode:?} {locking} auto_vacuum {auto_vacuum} page_size {page_size}");
        let case = Case::with(Cause::Outage, |o| if mode == SyncMode::Batched { uploads_itself(o) });
        let c = case.db.open_pooled_conn().unwrap();
        c.execute_batch(&format!("PRAGMA cache_size = 8; PRAGMA page_size = {page_size}; PRAGMA auto_vacuum = {auto_vacuum}; VACUUM")).unwrap();
        pragma(&c, "locking_mode", locking);
        let grow = "WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < 499) INSERT INTO t SELECT i, printf('%0900d', i) FROM n";
        for (step, sql) in [
            ("grows and shrinks", format!("BEGIN; {grow}; DELETE FROM t WHERE id >= 100; PRAGMA incremental_vacuum; COMMIT")),
            ("grows", grow.to_string()),
            // Small pages don't always fill one of ours, and then SQLite cuts to the size that we have already.
            ("shrinks", "DELETE FROM t WHERE id >= 450; PRAGMA incremental_vacuum(1)".to_string()),
            ("shrinks by a page", "PRAGMA incremental_vacuum(1)".to_string()),
            ("shrinks by another page", "PRAGMA incremental_vacuum(1)".to_string()),
            ("shrinks further", "DELETE FROM t WHERE id >= 151".to_string()),
            ("vacuum", "VACUUM".to_string()),
            ("small", "INSERT INTO t VALUES (3, 'small')".to_string()),
        ] {
            c.execute_batch(&sql).unwrap_or_else(|e| panic!("{what}, {step}: {e}"));
            case.db.flush().unwrap();
            let count = |c: &Connection| c.query_row("PRAGMA page_count", [], |r| r.get::<_, i64>(0)).unwrap();
            let cold = S3SqliteDb::open_with_store(case.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
            let pages = (count(&c) * page_size + 4095) / 4096;
            assert_eq!(pages, i64::from(cold.stats().commit_pages), "{what}, {step}: pages here and in the bucket");
            assert_eq!(ids(&c), case.in_bucket(), "{what}, {step}");
        }
    }
}

/// VACUUM can make the pages smaller. If that fails, SQLite writes the old ones back, and nothing is lost. With this locking, only the next
/// commit shows whether we know that.
#[test]
fn a_vacuum_to_smaller_pages_that_failed() {
    for cause in [Cause::Backpressure, Cause::Outage] {
        for (before, after) in [(1024, 512), (4096, 512), (4096, 1024), (8192, 512), (8192, 4096), (65536, 1024)] {
            let what = format!("{cause:?}, from {before} to {after}");
            let case = Case::new(cause).with_pages_of(before);
            let c = case.db.conn();
            pragma(c, "locking_mode", "EXCLUSIVE");
            case.begin(c, "SELECT 1");
            case.spoil();
            c.execute_batch(&format!("PRAGMA page_size = {after}; VACUUM")).unwrap_err();
            case.recover();
            c.execute_batch("BEGIN IMMEDIATE; COMMIT").unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(case.in_bucket(), [1], "{what}");
        }
    }
}

/// The app is in the middle of a result. Its COMMIT is locked, and it rolls back. SQLite lets it read on, so we must not throw its pages away.
#[test]
fn an_open_query_goes_on_after_the_rollback() {
    let settings = CAUSES.into_iter().flat_map(|c| ["NORMAL", "EXCLUSIVE"].map(|l| (c, l))).flat_map(|x| ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"].map(|j| (x, j)));
    for (((cause, locking), journal), page_size) in settings.flat_map(|s| PAGE_SIZES.map(|p| (s, p))) {
        let what = format!("{cause:?}, {locking}, {journal}, pages of {page_size}");
        let case = Case::new(cause).with_pages_of(page_size);
        let c = case.db.conn();
        c.execute_batch("WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < 400) INSERT INTO t SELECT i, printf('%0400d', i) FROM n").unwrap();
        case.db.flush().unwrap();
        c.execute_batch(&format!("PRAGMA cache_size = 8; PRAGMA locking_mode = {locking}; PRAGMA journal_mode = {journal}")).unwrap();
        case.begin(c, "BEGIN");
        let mut query = c.prepare("SELECT id FROM t ORDER BY id").unwrap();
        let mut result = query.query([]).unwrap();
        let mut seen = vec![result.next().unwrap().unwrap().get::<_, i64>(0).unwrap()];
        c.execute_batch("UPDATE u SET id = id; INSERT INTO u SELECT id FROM t").unwrap();
        case.spoil();
        assert_eq!(c.execute_batch("COMMIT").unwrap_err().sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "{what}");
        c.execute_batch("ROLLBACK").unwrap();
        while let Some(row) = result.next().unwrap_or_else(|e| panic!("{what}: after {} rows: {e}", seen.len())) {
            seen.push(row.get(0).unwrap());
        }
        assert_eq!(seen.len(), 302, "{what}");
    }
}

/// SQLite has written pages of a large transaction out, and puts the old ones back. With exclusive locking, it only touches page 1 in the first
/// commit, so nothing in the pages says that this isn't one. It must not upload anything, and never hear "locked".
#[test]
fn a_large_rollback_with_exclusive_locking_uploads_nothing() {
    for (journal, page_size) in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"].into_iter().flat_map(|j| PAGE_SIZES.map(|p| (j, p))) {
        for (batched, faster) in [(false, false), (false, true), (true, false), (true, true)] {
            let what = format!("{journal}, pages of {page_size}, batched {batched}, another one was faster {faster}");
            let case = Case::with(Cause::Rival, |o| {
                if batched {
                    (o.sync_mode, o.flush_interval_ms, o.flush_max_pages) = (SyncMode::Batched, 0, 1);
                }
            })
            .with_pages_of(page_size);
            let c = case.db.conn();
            c.execute_batch("WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < 400) INSERT INTO t SELECT i, printf('%0400d', i) FROM n").unwrap();
            c.execute_batch(&format!("PRAGMA cache_size = 8; PRAGMA locking_mode = EXCLUSIVE; PRAGMA journal_mode = {journal}")).unwrap();
            for id in 1000..1003 {
                c.execute_batch(&format!("INSERT INTO t VALUES ({id}, 'before'); DELETE FROM t WHERE id = {id}")).unwrap();
            }
            case.db.flush().unwrap();
            let before = ids(c);
            if faster {
                case.spoil();
            }
            let objects = || case.bucket.objects.lock().unwrap().len();
            let there = objects();
            c.execute_batch("BEGIN; UPDATE t SET v = v || 'failed'; ROLLBACK").unwrap();
            assert_eq!(objects(), there, "{what}: something was uploaded");
            assert_eq!(ids(c), before, "{what}");
            let next = c.execute_batch("UPDATE t SET v = 'next' WHERE id = 1").map_err(|e| e.sqlite_error_code().unwrap());
            assert_eq!(next, if faster { Err(ErrorCode::DatabaseBusy) } else { Ok(()) }, "{what}: the next commit");
        }
    }
}

/// A batched commit has made the database larger, and then it's lost. With exclusive locking, SQLite still goes by the old size. If the next
/// change is taken back, it writes behind our end, as a COMMIT can do. The connection must be able to read after that.
#[test]
fn a_rollback_after_a_commit_that_was_lost() {
    let steps = ["INSERT INTO t VALUES (5001, 'next')", "BEGIN; UPDATE t SET v = v || 'next'; ROLLBACK", "BEGIN; UPDATE t SET v = v || 'next'; COMMIT", "DROP TABLE more", "SAVEPOINT s; DELETE FROM t; RELEASE s"];
    for (locking, journal) in ["NORMAL", "EXCLUSIVE"].into_iter().flat_map(|l| ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"].map(|j| (l, j))) {
        for ((step, page_size), cache) in steps.into_iter().flat_map(|s| [1024, 4096, 8192].map(|p| (s, p))).flat_map(|x| [8, -2000].map(|c| (x, c))) {
            let what = format!("{locking} {journal}, pages of {page_size}, cache {cache}, {step}");
            let case = Case::with(Cause::Rival, |o| (o.sync_mode, o.flush_interval_ms, o.flush_max_pages) = (SyncMode::Batched, 0, 0)).with_pages_of(page_size);
            let c = case.db.conn();
            c.execute_batch("WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < 400) INSERT INTO t SELECT i, printf('%0400d', i) FROM n").unwrap();
            case.db.flush().unwrap();
            c.execute_batch(&format!("PRAGMA cache_size = {cache}; PRAGMA locking_mode = {locking}; PRAGMA journal_mode = {journal}")).unwrap();
            c.execute_batch("CREATE TABLE more AS SELECT * FROM t").unwrap();
            case.spoil();
            case.db.flush().unwrap_err();
            let _ = c.execute_batch(step);
            if !c.is_autocommit() {
                c.execute_batch("ROLLBACK").unwrap();
            }
            let read = || c.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).err().and_then(|e| e.sqlite_error_code());
            read();
            // Old rows, or a mix of old and new ones, that's what exclusive locking is like. But not an error that never ends.
            assert!(matches!(read(), None | Some(ErrorCode::DatabaseCorrupt)), "{what}: {:?}", read());
            let _ = case.db.flush();
            if locking == "EXCLUSIVE" {
                pragma(c, "locking_mode", "NORMAL");
                read();
                c.execute_batch("PRAGMA litebucket_catch_up").unwrap_or_else(|e| panic!("{what}: catching up: {e}"));
            }
            assert_eq!(ids(c), case.in_bucket(), "{what}");
            c.execute_batch("INSERT INTO t VALUES (6001, 'later')").unwrap_or_else(|e| panic!("{what}: later: {e}"));
            case.db.flush().unwrap();
            assert_eq!(ids(c), case.in_bucket(), "{what}");
        }
    }
}

/// An app goes through a result and changes something on the same connection. The change fails, so the rest of the result is
/// what it was. SQLite still has the changed pages in its cache, all or some of them, and has to put the old ones back.
#[test]
fn an_open_query_does_not_see_the_change_that_failed() {
    let changes = ["UPDATE t SET v = v || 'failed'", "DELETE FROM t WHERE id % 2 = 0", "INSERT INTO t SELECT id + 1000, v FROM t"];
    for (cause, mode) in [Cause::Outage, Cause::Rival].into_iter().flat_map(|c| [(c, SyncMode::Batched), (c, SyncMode::Strict)]) {
        for (cache, change) in [8, -2000].into_iter().flat_map(|cache| changes.map(|change| (cache, change))) {
            let what = format!("{mode:?}, {cause:?}, cache {cache}, {change}");
            let case = Case::with(cause, |o| {
                (o.sync_mode, o.flush_interval_ms, o.flush_max_pages) = (mode, 0, 1); // every commit uploads itself
            });
            let c = case.db.conn();
            c.execute_batch(&format!("PRAGMA cache_size = {cache}")).unwrap();
            c.execute_batch(
                "WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM n WHERE i < 400)
                 INSERT INTO t SELECT i, printf('%0500d', i) FROM n; UPDATE t SET v = printf('%0500d', id)",
            )
            .unwrap();
            let mut query = c.prepare("SELECT id, v FROM t ORDER BY id").unwrap();
            let mut rows = query.query([]).unwrap();
            rows.next().unwrap().unwrap();
            case.spoil();
            c.execute_batch(change).unwrap_err();
            for id in 2..=400 {
                let row = rows.next().unwrap_or_else(|e| panic!("{what}: row {id}: {e}")).expect(&what);
                let got: (i64, String) = (row.get(0).unwrap(), row.get(1).unwrap());
                assert_eq!(got, (id, format!("{id:0500}")), "{what}");
            }
            assert!(rows.next().unwrap().is_none(), "{what}");
            drop(rows);
            case.bucket.down.store(false, SeqCst);
            c.execute_batch("PRAGMA litebucket_catch_up").unwrap();
            c.execute_batch("INSERT INTO t VALUES (5000, 'next')").unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(case.in_bucket(), (1..=400).chain([5000]).collect::<Vec<_>>(), "{what}");
        }
    }
}

/// The change has failed, the query is still open, and the app begins something new. Then the database catches up through
/// another handle. The new transaction was never saved, so nothing may say OK to it.
#[test]
fn a_new_transaction_under_the_open_query_is_not_ignored() {
    let mut wrong = Vec::new();
    for (cause, lease) in [(Cause::Rival, false), (Cause::Rival, true), (Cause::Outage, false), (Cause::Outage, true)] {
        let mut case = Case::with(cause, |o| {
            (o.sync_mode, o.flush_interval_ms, o.flush_max_pages, o.write_lease) = (SyncMode::Batched, 0, 1, lease);
        });
        let c = case.db.open_pooled_conn().unwrap();
        c.busy_timeout(Duration::from_millis(50)).unwrap();
        let mut query = c.prepare("SELECT t.id FROM t, (VALUES (1), (2), (3))").unwrap();
        let mut rows = query.query([]).unwrap();
        rows.next().unwrap().unwrap();
        case.spoil();
        c.execute_batch("INSERT INTO t VALUES (2, 'failed')").unwrap_err();
        // It may be refused at once, or at its end.
        c.execute_batch("BEGIN").unwrap();
        let begun = c.execute_batch("INSERT INTO t VALUES (3, 'new')").is_ok();
        assert!(!(begun && c.execute_batch("COMMIT").is_ok()), "{cause:?} lease={lease}: COMMIT said OK while fenced");
        case.bucket.down.store(false, SeqCst);
        if !begun {
            continue; // the transaction is empty, and its COMMIT may say OK
        }
        case.db.catch_up().unwrap(); // it doesn't wait for a writer
        let said_ok = !c.is_autocommit() && c.execute_batch("COMMIT").is_ok();
        if said_ok && !case.in_bucket().contains(&3) {
            wrong.push(format!("{cause:?} lease={lease}: COMMIT said OK, in the bucket: {:?}", case.in_bucket()));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// rusqlite's `savepoint()` sends `ROLLBACK TO` and `RELEASE` after a failed `RELEASE`. If one of them fails, the transaction
/// stays open, and every later savepoint is only a part of it: its `RELEASE` says OK, and nothing is saved.
#[test]
fn savepoints_after_a_failed_batched_release() {
    for cause in [Cause::Rival, Cause::Outage] {
        for (journal, lease) in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"].into_iter().flat_map(|j| [(j, false), (j, true)]) {
            let what = format!("{cause:?} {journal} lease={lease}");
            let mut case = Case::with(cause, |o| {
                uploads_itself(o);
                o.write_lease = lease;
            });
            pragma(case.db.conn(), "journal_mode", journal);
            let mut said_ok = vec![1];
            for id in 2..=6 {
                let bucket = case.bucket.clone();
                let savepoint = case.db.conn_mut().savepoint().unwrap();
                savepoint.execute("INSERT INTO t VALUES (?1, 'x')", [id]).unwrap();
                if id == 2 && cause == Cause::Rival {
                    rival_commit(&bucket);
                }
                bucket.down.store(id == 2 && cause == Cause::Outage, SeqCst);
                if savepoint.commit().is_ok() {
                    said_ok.push(id);
                }
                bucket.down.store(false, SeqCst);
                assert!(case.db.conn().is_autocommit(), "{what}: row {id} left its transaction open");
                let _ = case.db.conn().execute_batch("PRAGMA litebucket_catch_up");
            }
            assert_eq!(said_ok, [1, 3, 4, 5, 6], "{what}: said OK");
            assert_eq!(case.in_bucket(), said_ok, "{what}: in the bucket");
        }
    }
}

/// Commits of ours wait. The next transaction has already written pages out when their upload finds a rival's commit.
/// How it goes on: `end`, and what others do before that.
fn fenced_in_the_middle(locking: &str, catch_up: bool, end: &str) {
    // One that keeps the size, and one that grows: for its rollback, SQLite first cuts the file.
    let changes = ["UPDATE t SET v = replace(v, '0', 'y') WHERE id >= 100", "UPDATE t SET v = v || printf('%0300d', id) WHERE id >= 100"];
    let settings = ["DELETE", "PERSIST", "MEMORY"].into_iter().flat_map(|j| [8, -2000].map(|cache| (j, cache)));
    for ((journal, cache), change) in settings.flat_map(|s| changes.map(|change| (s, change))) {
        let what = format!("{locking} {journal} cache {cache} catch_up={catch_up} {end}, {change}");
        let mut case = Case::with(Cause::Rival, |o| (o.sync_mode, o.flush_interval_ms, o.flush_max_pages) = (SyncMode::Batched, 0, 0));
        let c = case.db.open_pooled_conn().unwrap();
        c.busy_timeout(Duration::from_millis(50)).unwrap();
        c.execute_batch(&format!("PRAGMA cache_size = {cache}")).unwrap();
        c.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < 499)
             INSERT INTO t SELECT i, printf('%0500d', i) FROM n",
        )
        .unwrap();
        case.db.flush().unwrap();
        pragma(&c, "locking_mode", locking);
        pragma(&c, "journal_mode", journal);
        c.execute_batch("INSERT INTO u VALUES (1)").unwrap(); // waits for its upload
        let mut query = c.prepare("SELECT id, v FROM t WHERE id >= 100 ORDER BY id").unwrap();
        let mut rows = query.query([]).unwrap();
        rows.next().unwrap().unwrap();
        c.execute_batch(&format!("BEGIN; {change}; INSERT INTO t VALUES (2, 'x')")).unwrap();
        rival_commit(&case.bucket);
        case.db.flush().unwrap_err();
        assert!(case.db.was_fenced(), "{what}: this has to happen in the middle");
        if catch_up {
            case.db.catch_up().unwrap_or_else(|e| panic!("{what}: {e}"));
        }
        let said_ok = c.execute_batch(end).is_ok();
        assert_eq!(said_ok, end == "ROLLBACK", "{what}");
        if !c.is_autocommit() {
            c.execute_batch("ROLLBACK").unwrap_or_else(|e| panic!("{what}: {e}"));
        }
        // After catching up, the query may end with an error. It may never show the change that was undone.
        for id in 101..=499 {
            match rows.next() {
                Ok(row) => {
                    let row = row.expect(&what);
                    assert_eq!((row.get(0).unwrap(), row.get(1).unwrap()), (id, format!("{id:0500}")), "{what}");
                }
                Err(_) if catch_up => break,
                Err(e) => panic!("{what}: row {id}: {e}"),
            }
        }
        drop(rows);
        drop(query);
        // Nothing may say OK now and be gone, and an error has to end some time.
        let mut later = vec![];
        for id in 3..=8 {
            let _ = c.execute_batch("PRAGMA litebucket_catch_up"); // without the lease, nothing else lifts the fence
            if c.execute("INSERT INTO t VALUES (?1, 'later')", [id]).is_ok() && case.db.flush().is_ok() {
                later.push(id);
            }
        }
        drop(c);
        let there: Vec<i64> = case.in_bucket().into_iter().filter(|id| (2..100).contains(id)).collect();
        assert_eq!(there, later, "{what}: in the bucket, and what said OK");
        // With exclusive locking, this connection can't load what the rival wrote.
        assert!(locking == "EXCLUSIVE" || later.contains(&8), "{what}: no later write goes through");
    }
}

/// The rollback's own first write comes right after the upload failed. If that is refused, SQLite stops halfway.
#[test]
fn a_rollback_after_a_failed_upload_goes_through() {
    fenced_in_the_middle("NORMAL", false, "ROLLBACK");
    fenced_in_the_middle("EXCLUSIVE", false, "ROLLBACK");
}

#[test]
fn a_transaction_on_top_of_lost_commits_is_refused() {
    fenced_in_the_middle("NORMAL", false, "COMMIT");
    fenced_in_the_middle("EXCLUSIVE", false, "COMMIT");
}

/// Catching up through another handle lifts the fence. The open transaction was still made on the old version.
#[test]
fn catching_up_does_not_let_an_open_transaction_through() {
    fenced_in_the_middle("NORMAL", true, "COMMIT");
    fenced_in_the_middle("NORMAL", true, "ROLLBACK");
}

/// With `locking_mode = EXCLUSIVE`, SQLite may commit without writing page 1, once it has committed before. A big rollback
/// that has left page 1 alone looks the same to us. Nothing may be lost or mixed then, whether a query is open or not.
#[test]
fn a_big_rollback_that_leaves_page_1_alone_after_a_commit() {
    for (journal, open, fence) in ["DELETE", "PERSIST", "MEMORY"]
        .into_iter()
        .flat_map(|j| [(j, false, false), (j, false, true), (j, true, false), (j, true, true)])
    {
        let what = format!("{journal} query open: {open}, upload fails: {fence}");
        let case = Case::with(Cause::Rival, |o| (o.sync_mode, o.flush_interval_ms, o.flush_max_pages) = (SyncMode::Batched, 0, 0));
        let c = case.db.open_pooled_conn().unwrap();
        c.execute_batch(
            "PRAGMA cache_size = 8;
             WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < 499)
             INSERT INTO t SELECT i, printf('%0500d', i) FROM n",
        )
        .unwrap();
        case.db.flush().unwrap();
        pragma(&c, "locking_mode", "EXCLUSIVE");
        pragma(&c, "journal_mode", journal);
        c.execute_batch("INSERT INTO u VALUES (1)").unwrap(); // the first commit since the lock, waits for its upload
        let mut query = c.prepare("SELECT id, v FROM t WHERE id >= 100 ORDER BY id").unwrap();
        let mut rows = query.query([]).unwrap();
        if open {
            rows.next().unwrap().unwrap();
        }
        // The same size, so page 1 stays as it is. Far more pages than the cache holds, so they are written out.
        c.execute_batch("BEGIN; UPDATE t SET v = replace(v, '0', 'y') WHERE id >= 100").unwrap();
        if fence {
            rival_commit(&case.bucket);
            case.db.flush().unwrap_err();
            assert!(case.db.was_fenced(), "{what}: this has to happen in the middle");
        }
        c.execute_batch("ROLLBACK").unwrap_or_else(|e| panic!("{what}: {e}"));
        if open {
            for id in 101..=499 {
                let row = rows.next().unwrap_or_else(|e| panic!("{what}: row {id}: {e}")).expect(&what);
                assert_eq!((row.get(0).unwrap(), row.get(1).unwrap()), (id, format!("{id:0500}")), "{what}");
            }
        }
        let mut said_ok = vec![];
        for id in 3..=6 {
            if c.execute("INSERT INTO t VALUES (?1, 'later')", [id]).is_ok() && case.db.flush().is_ok() {
                said_ok.push(id);
            }
        }
        drop(rows);
        drop(query);
        drop(c);
        let there: Vec<i64> = case.in_bucket().into_iter().filter(|id| (2..100).contains(id)).collect();
        assert_eq!(there, said_ok, "{what}: in the bucket, and what said OK");
        assert!(fence || said_ok == [3, 4, 5, 6], "{what}: nothing has failed, but only {said_ok:?} said OK");
        let cold = S3SqliteDb::open_with_store(case.bucket.clone(), S3VfsOptions::new(PREFIX)).unwrap();
        let changed: i64 = cold.conn().query_row("SELECT count(*) FROM t WHERE v LIKE 'y%'", [], |r| r.get(0)).unwrap();
        assert_eq!(changed, 0, "{what}: the bucket has rows of the undone change");
    }
}
