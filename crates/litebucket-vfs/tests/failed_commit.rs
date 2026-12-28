//! A COMMIT that fails with `SQLITE_BUSY` leaves the transaction open, and SQLite says it may be
//! tried again. LiteBucket has given the transaction up by then, so nothing may say OK to it any
//! more. Uses only the public API, so it also runs against older versions.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, branch_sqlite_prefix_with_store_keys};
use rusqlite::{Connection, ErrorCode};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, u64)>>,
    tag: AtomicU64,
    /// Commit PUTs get a 503.
    down: AtomicBool,
    /// Whoever asks for the list of commits waits a second for the answer.
    silent: AtomicBool,
}

impl Bucket {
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
        let objects = self.objects.lock().unwrap();
        let (body, tag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: tag.to_string() })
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
        for _ in 0..1_000 {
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
                etag: tag.to_string(),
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
        for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"] {
            // Closing a database with a lease is slow, so not all of them again.
            for (sql, end, between) in ENDINGS.into_iter().take(if lease { 1 } else { usize::MAX }) {
                if journal == "OFF" && between.contains("ROLLBACK TO") {
                    continue; // SQLite does not support that
                }
                let case = Case::with(cause, |o| o.write_lease = lease);
                let c = case.db.conn();
                pragma(c, "journal_mode", journal);
                let what = format!("{cause:?} lease={lease} {journal} `{sql}` {end} [{between:.30}]");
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

/// rusqlite's `Savepoint` without a transaction around it. When its RELEASE fails, dropping it runs
/// ROLLBACK TO and RELEASE and ignores their errors. If those left a transaction open, all later
/// savepoints would end up inside it: they say OK, and nothing is ever saved.
#[test]
fn a_program_that_only_uses_savepoints_keeps_saving() {
    for cause in [Cause::Rival, Cause::Backpressure, Cause::Outage] {
        for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"] {
            let mut case = Case::new(cause);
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
                assert_eq!(savepoint.commit().is_ok(), id != 2, "{cause:?} {journal}: row {id}");
                case.recover();
            }
            assert_eq!(case.in_bucket(), [1, 3, 4, 5], "{cause:?} {journal}: all but the first said OK");
        }
    }
}

/// How a savepoint without a BEGIN is rolled back, for example by rusqlite when a `Savepoint` could
/// not commit. The transaction is empty then, and has to end, or the connection is stuck in it.
#[test]
fn rolling_back_to_the_first_savepoint() {
    for cause in CAUSES {
        for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"] {
            // In place, with new pages, with a new table, and with pages that are freed.
            for sql in [
                "UPDATE t SET v = 'lost' WHERE id = 1",
                "INSERT INTO t VALUES (2, zeroblob(50000))",
                "CREATE TABLE lost (x); INSERT INTO lost VALUES (1)",
                "DROP TABLE u",
            ] {
                let what = format!("{cause:?} {journal} {sql}");
                let case = Case::new(cause);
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
        for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"] {
            for (sql, end, again) in [
                ("BEGIN; UPDATE t SET v = 'lost'; SAVEPOINT s; INSERT INTO u VALUES (9)", "COMMIT", "ROLLBACK TO s"),
                ("SAVEPOINT s; INSERT INTO u VALUES (9)", "RELEASE s", "ROLLBACK TO s; UPDATE t SET v = 'lost'"),
            ] {
                let what = format!("{cause:?} {journal} {sql} {again}");
                let case = Case::new(cause);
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
    for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"] {
        let case = Case::new(Cause::Backpressure);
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
        assert_eq!((said_ok, halves), (false, (0, 0)), "{journal}: (said OK, halves in the bucket)");
    }
}

/// In this mode SQLite never unlocks the file, so nothing but the rollback itself ends the failed
/// transaction. Whatever says OK afterwards has to be true.
#[test]
fn exclusive_locking_mode_never_says_ok_for_a_lost_commit() {
    let mut wrong = Vec::new();
    for cause in [Cause::Rival, Cause::Backpressure, Cause::Outage] {
        for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"] {
            let case = Case::new(cause);
            let c = case.db.conn();
            pragma(c, "locking_mode", "EXCLUSIVE");
            pragma(c, "journal_mode", journal);
            case.begin(c, "BEGIN; INSERT INTO t VALUES (2, 'lost')");
            case.spoil();
            c.execute_batch("COMMIT").unwrap_err();
            for _ in 0..3 {
                if c.execute_batch("COMMIT").is_ok() {
                    wrong.push(format!("{cause:?} {journal}: a retry said OK"));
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
                    wrong.push(format!("{cause:?} {journal}: a later transaction said OK and is lost"));
                }
                // After a rival's commit, the connection has to give up its lock first.
                if cause != Cause::Rival && !said_ok {
                    wrong.push(format!("{cause:?} {journal}: a later transaction failed for no reason"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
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

/// SQLite uses a super-journal here, and its rollback takes another path through the pager.
#[test]
fn a_retried_commit_across_databases_fails_too() {
    let mut wrong = Vec::new();
    for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"] {
        let (main, other) = (Case::new(Cause::Rival), Case::new(Cause::Rival));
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
                wrong.push(format!("{journal}: retry {retry} said OK, other has {:?}", other.in_bucket()));
                break;
            }
        }
        if !c.is_autocommit() {
            c.execute_batch("ROLLBACK").unwrap_or_else(|e| panic!("{journal}: ROLLBACK {e}"));
        }
        assert!(c.is_autocommit(), "{journal}");
        assert_eq!(other.in_bucket(), [1], "{journal}");
        c.execute_batch("INSERT INTO other.t VALUES (3, 'next')").unwrap();
        assert_eq!(other.in_bucket(), [1, 3], "{journal}");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The transaction reaches a second database only after its first COMMIT has failed.
#[test]
fn a_failed_transaction_that_spreads_to_another_database() {
    for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"] {
        let (main, other) = (Case::new(Cause::Rival), Case::new(Cause::Rival));
        let c = main.db.conn();
        c.execute("ATTACH ?1 AS other", [other.db.conn().path().unwrap()]).unwrap();
        pragma(c, "main.journal_mode", journal);
        pragma(c, "other.journal_mode", journal);
        c.execute_batch("BEGIN; INSERT INTO main.t VALUES (2, 'lost')").unwrap();
        main.spoil();
        c.execute_batch("COMMIT").unwrap_err();
        c.execute_batch("INSERT INTO other.t VALUES (2, 'lost')").unwrap();
        for _ in 0..3 {
            assert!(c.execute_batch("COMMIT").is_err(), "{journal}: told ok");
        }
        if !c.is_autocommit() {
            c.execute_batch("ROLLBACK").unwrap_or_else(|e| panic!("{journal}: ROLLBACK {e}"));
        }
        assert!(c.is_autocommit(), "{journal}");
        c.execute_batch("INSERT INTO main.t VALUES (3, 'next')").unwrap_or_else(|e| panic!("{journal}: {e}"));
        assert_eq!(main.in_bucket(), [1, 3], "{journal}");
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
#[test]
fn reads_go_on_while_it_looks() {
    // (With an interval of 0, the automatic refresh asks before each read, and that has to wait.)
    for (auto, interval) in [(true, Some(100)), (true, Some(60_000)), (false, None)] {
        let case = Case::with(Cause::Outage, without_the_lease(auto, interval));
        let c = case.db.open_pooled_conn().unwrap();
        c.busy_timeout(Duration::ZERO).unwrap();
        case.spoil();
        c.execute_batch("INSERT INTO t VALUES (2, 'refused')").unwrap_err();
        case.bucket.silent.store(true, SeqCst);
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
        assert!(longest < Duration::from_millis(500), "a read has waited {longest:?}");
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
