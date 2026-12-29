//! While another process shares the write lease, OK means that the commit is in the bucket. `COMMIT` waited for that with SQLite's write lock, and
//! in Ruby with Ruby's lock, so the whole app stood still. A thread that promises to wait after its statement gets both locks back first. Until the
//! upload is confirmed, nobody else sees that commit: it can be refused, and then nobody may have done anything because of it.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError, statement_begins, statement_ends, upload_own_commits, wait_for_commit, wait_for_the_one_before};
use rusqlite::{Connection, ErrorCode};

/// The upload threads belong to the whole process: one test at a time. And none may hang: that would be a thread that waits for itself.
fn alone(test: impl FnOnce() + Send + 'static) {
    static ONE: Mutex<()> = Mutex::new(());
    let _one: MutexGuard<()> = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let (done, is_done) = channel::<()>();
    let test = std::thread::spawn(move || {
        let _done = done; // also if it panics
        test();
    });
    if is_done.recv_timeout(Duration::from_secs(60)) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
        eprintln!("HANGS");
        std::process::abort();
    }
    test.join().unwrap();
}

type Objects = Arc<Mutex<BTreeMap<String, (Bytes, u64)>>>;

/// One server's way to the bucket.
#[derive(Default)]
struct Server {
    objects: Objects,
    tag: Arc<AtomicU64>,
    delay_ms: AtomicU64,
    uploads: AtomicUsize,
    /// Uploads of commits wait: 1. After that: 2 they get an error and never arrive.
    held: AtomicU64,
    /// Only the next one gets an error.
    fails_once: AtomicBool,
    waiting: AtomicUsize,
    /// Whoever asks for anything gets no answer, for five seconds.
    silent: AtomicBool,
}

impl Server {
    fn new(objects: &Objects, tag: &Arc<AtomicU64>) -> Arc<Self> {
        Arc::new(Server { objects: objects.clone(), tag: tag.clone(), ..Default::default() })
    }
    fn wait(&self) {
        std::thread::sleep(Duration::from_millis(self.delay_ms.load(SeqCst)));
        for _ in 0..5_000 {
            if !self.silent.load(SeqCst) {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        self.wait();
        if key.contains("/ltx/") {
            self.uploads.fetch_add(1, SeqCst);
            self.waiting.fetch_add(1, SeqCst);
            while self.held.load(SeqCst) == 1 {
                std::thread::sleep(Duration::from_millis(1));
            }
            self.waiting.fetch_sub(1, SeqCst);
            if self.fails_once.swap(false, SeqCst) || self.held.load(SeqCst) == 2 {
                return Err(S3Error::Status { status: 503, key: key.into(), body: "test".into() });
            }
        }
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = self.tag.fetch_add(1, SeqCst) + 1;
        objects.insert(key.into(), (body.into(), tag));
        Ok(tag.to_string())
    }
    fn until_one_waits(&self) {
        let since = Instant::now();
        while self.waiting.load(SeqCst) == 0 {
            assert!(since.elapsed() < Duration::from_secs(10), "nothing is uploaded");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

impl BlockingObjectStore for Server {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.wait();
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
        self.wait();
        let objects = self.objects.lock().unwrap();
        let of = |(key, (body, tag)): (&String, &(Bytes, u64))| ListedObject { key: key.clone(), size: body.len() as u64, etag: tag.to_string() };
        Ok(objects.iter().filter(|(key, _)| key.starts_with(prefix)).map(of).collect())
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

/// As the Rails gem sets it.
fn open(server: &Arc<Server>) -> S3SqliteDb {
    let mut o = S3VfsOptions::new("db");
    (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, 30_000, 100);
    (o.auto_refresh_on_lock, o.refresh_interval_ms, o.compact_every_txids) = (true, 500, 0);
    let db = S3SqliteDb::open_with_store(server.clone(), o).unwrap();
    db.conn().busy_timeout(Duration::from_secs(20)).unwrap();
    db
}

/// Our database, with row 1 in the bucket, and somebody else has just shown that they write, too.
fn shared() -> (Objects, Arc<Server>, S3SqliteDb) {
    let (objects, tag) = (Objects::default(), Arc::default());
    let (ours, theirs) = (Server::new(&objects, &tag), Server::new(&objects, &tag));
    let db = open(&ours);
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'x')").unwrap();
    db.flush().unwrap();
    let other = open(&theirs);
    other.conn().execute_batch("BEGIN IMMEDIATE; COMMIT").unwrap();
    drop(other);
    db.conn().execute_batch("INSERT INTO t VALUES (2, 'x')").unwrap(); // the lease is ours again
    assert_eq!(in_the_bucket(&objects), [1, 2], "as long as it is shared, OK means that it is there");
    ours.uploads.store(0, SeqCst);
    (objects, ours, db)
}

fn ids(c: &Connection) -> rusqlite::Result<Vec<i64>> {
    c.prepare("SELECT id FROM t ORDER BY id")?.query_map([], |r| r.get(0))?.collect()
}

fn in_the_bucket(objects: &Objects) -> Vec<i64> {
    let db = S3SqliteDb::open_with_store(Server::new(objects, &Default::default()), S3VfsOptions::new("db")).unwrap();
    db.verify_ltx_chain().unwrap();
    let check: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(check, "ok");
    ids(db.conn()).unwrap()
}

fn is_turned_away<T>(got: &rusqlite::Result<T>) -> bool {
    matches!(got, Err(e) if e.sqlite_error_code() == Some(ErrorCode::DatabaseLocked))
}

/// As the Rails hook does it: wait before the statement if it's turned away, and after it for its own commit.
fn run<T>(writes: bool, statement: impl Fn() -> rusqlite::Result<T>) -> Result<T, String> {
    statement_begins(writes);
    let got = loop {
        let got = statement();
        if !is_turned_away(&got) {
            break got;
        }
        while !wait_for_the_one_before(Duration::from_millis(50)).expect("nobody has turned it away") {}
    };
    let waited = if statement_ends() { wait_for_commit() } else { Ok(()) };
    let got = got.map_err(|e| format!("the statement: {e}"))?;
    waited.map(|()| got).map_err(|e| if matches!(e, VfsError::Fenced) { "locked".into() } else { "unclear".into() })
}

fn write<T>(statement: impl Fn() -> rusqlite::Result<T>) -> Result<T, String> {
    run(true, statement)
}

fn read<T>(statement: impl Fn() -> rusqlite::Result<T>) -> Result<T, String> {
    run(false, statement)
}

/// A commit that this thread has yet to wait for.
fn begin_to_save(server: &Server, c: &Connection, id: i64) {
    server.held.store(1, SeqCst);
    let began = Instant::now();
    statement_begins(true);
    insert(c, id).unwrap();
    assert!(statement_ends(), "it has to wait");
    assert!(began.elapsed() < Duration::from_secs(1), "COMMIT waited itself: {:?}", began.elapsed());
    server.until_one_waits();
}

/// Somebody else saves something, without asking for the lease. So whatever is on its way to the bucket is refused.
fn somebody_is_faster(objects: &Objects, server: &Server) {
    let mut o = S3VfsOptions::new("db");
    o.sync_mode = SyncMode::Strict;
    let faster = S3SqliteDb::open_with_store(Server::new(objects, &server.tag), o).unwrap();
    insert(faster.conn(), 1_000).unwrap();
}

fn insert(c: &Connection, id: i64) -> rusqlite::Result<usize> {
    c.execute("INSERT INTO t VALUES (?1, 'x')", [id])
}

fn soon(what: &str, mut done: impl FnMut() -> bool) {
    let since = Instant::now();
    while !done() {
        assert!(since.elapsed() < Duration::from_secs(20), "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Eight threads write, and two read all the time. Whatever one of them hears or sees is in the bucket by then.
#[test]
fn whatever_somebody_hears_or_sees_is_in_the_bucket() {
    alone(|| {
        let (objects, server, db) = shared();
        server.delay_ms.store(5, SeqCst);
        let open = || {
            let c = db.open_pooled_conn().unwrap();
            c.busy_timeout(Duration::from_secs(20)).unwrap();
            c
        };
        let (writing, reads) = (AtomicUsize::new(8), AtomicUsize::new(0));
        std::thread::scope(|s| {
            let (objects, writing, reads) = (&objects, &writing, &reads);
            for (n, c) in (0..8).map(|_| open()).enumerate() {
                s.spawn(move || {
                    for i in 0..8 {
                        let id = 100 * (n as i64 + 1) + i;
                        write(|| insert(&c, id)).unwrap();
                        assert!(in_the_bucket(objects).contains(&id), "row {id} has said OK, and isn't in the bucket");
                    }
                    writing.fetch_sub(1, SeqCst);
                });
            }
            for c in [open(), open()] {
                s.spawn(move || {
                    while writing.load(SeqCst) > 0 {
                        let (seen, there) = (read(|| ids(&c)).unwrap(), in_the_bucket(objects));
                        assert!(seen.iter().all(|id| there.contains(id)), "it has seen {seen:?}, and there is only {there:?}");
                        reads.fetch_add(1, SeqCst);
                    }
                });
            }
        });
        assert_eq!(in_the_bucket(&objects).len(), 66);
        assert!(reads.load(SeqCst) > 20, "they hardly ever read: {reads:?}");
    });
}

/// The two locks are free during the upload, but nobody gets to see its row: neither who has promised to wait, nor who knows of none of this,
/// like a program that uses the `sqlite3` gem itself, without a `busy_timeout`.
#[test]
fn the_locks_are_free_and_nobody_sees_a_row_that_may_go() {
    alone(|| {
        let (objects, server, db) = shared();
        let (reader, raw, second) = (db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap());
        raw.busy_timeout(Duration::ZERO).unwrap();
        begin_to_save(&server, db.conn(), 3);
        assert_eq!(in_the_bucket(&objects), [1, 2]);
        statement_begins(false);
        assert!(is_turned_away(&ids(&reader)), "it has seen row 3, or waited with SQLite's lock");
        assert_eq!(wait_for_the_one_before(Duration::from_millis(20)), Some(false));
        statement_ends();
        assert_eq!(wait_for_the_one_before(Duration::ZERO), None, "it has given up");
        // Rails closes a connection whose request was cut off.
        let began = Instant::now();
        drop(db.open_pooled_conn().unwrap());
        assert!(began.elapsed() < Duration::from_secs(1), "closing a connection waited for the upload of another one");
        let released = AtomicU64::new(0);
        std::thread::scope(|s| {
            let released = &released;
            let promised = s.spawn(move || {
                assert!(read(|| ids(&reader)).unwrap().starts_with(&[1, 2, 3]));
                assert_eq!(released.load(SeqCst), 1);
            });
            let raw = s.spawn(move || {
                let mut got = ids(&raw);
                assert_eq!(released.load(SeqCst), 1, "it didn't wait: {got:?}");
                while matches!(&got, Err(e) if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy)) {
                    got = ids(&raw); // by then, 4 can be on its way through SQLite
                }
                assert!(got.unwrap().starts_with(&[1, 2, 3]));
            });
            let writer = s.spawn(move || {
                write(|| insert(&second, 4)).unwrap();
                assert_eq!(released.load(SeqCst), 1);
            });
            std::thread::sleep(Duration::from_millis(400));
            released.store(1, SeqCst);
            server.held.store(0, SeqCst);
            wait_for_commit().unwrap();
            [promised, raw, writer].into_iter().for_each(|thread| thread.join().unwrap());
        });
        assert_eq!(in_the_bucket(&objects), [1, 2, 3, 4]);
    });
}

/// Without the promise, everything stays as it was.
#[test]
fn who_does_not_promise_waits_inside_commit() {
    alone(|| {
        let (objects, server, db) = shared();
        server.delay_ms.store(50, SeqCst);
        let began = Instant::now();
        insert(db.conn(), 3).unwrap();
        assert!(began.elapsed() >= Duration::from_millis(90), "{:?}", began.elapsed());
        assert_eq!(in_the_bucket(&objects), [1, 2, 3]);
        assert!(!statement_ends());
        assert_eq!(wait_for_the_one_before(Duration::ZERO), None);
    });
}

/// A commit is refused, or gets no clear answer. Its thread hears that. Everybody else goes on as if it had never been there: no error, no count and
/// no row comes from it.
#[test]
fn nobody_hears_anything_that_rests_on_a_refused_commit() {
    alone(|| {
        for refused in [true, false] {
            let (objects, server, db) = shared();
            let conns: Vec<_> = (0..4).map(|_| db.open_pooled_conn().unwrap()).collect();
            conns.iter().for_each(|c| c.busy_timeout(Duration::from_secs(20)).unwrap());
            server.held.store(1, SeqCst);
            statement_begins(true);
            db.conn().execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (3, 'gone'); UPDATE t SET v = 'gone' WHERE id = 1; DELETE FROM t WHERE id = 2; COMMIT").unwrap();
            assert!(statement_ends());
            server.until_one_waits();
            std::thread::scope(|s| {
                let mut conns = conns.into_iter();
                let mut ask = |statement: fn(&Connection) -> rusqlite::Result<i64>, writes| {
                    let c = conns.next().unwrap();
                    s.spawn(move || {
                        // An upload can be refused once more: the fault is still there. Then the app repeats it.
                        for _ in 0..200 {
                            match run(writes, || statement(&c)) {
                                Err(e) if e == "locked" || e == "unclear" || e.contains("locked") || e.contains("I/O") => std::thread::sleep(Duration::from_millis(20)),
                                got => return got,
                            }
                        }
                        Err("never".into())
                    })
                };
                let all = [
                    ("the same key once more", ask(|c| c.execute("INSERT INTO t VALUES (3, 'mine')", []).map(|n| n as i64), true), 1),
                    ("a row that it has taken", ask(|c| c.execute("UPDATE t SET v = 'mine' WHERE id = 1 AND v = 'x'", []).map(|n| n as i64), true), 1),
                    ("a row that it has deleted", ask(|c| c.execute("UPDATE t SET v = 'mine' WHERE id = 2", []).map(|n| n as i64), true), 1),
                    ("its row", ask(|c| c.query_row("SELECT count(*) FROM t WHERE v = 'gone'", [], |r| r.get(0)), false), 0),
                ];
                let flush = s.spawn(|| litebucket_vfs::flush_prefix("db"));
                std::thread::sleep(Duration::from_millis(300));
                if refused {
                    somebody_is_faster(&objects, &server);
                } else {
                    server.fails_once.store(true, SeqCst);
                }
                server.held.store(0, SeqCst);
                assert_eq!(matches!(wait_for_commit(), Err(VfsError::Fenced)), refused);
                let flushed = flush.join().unwrap();
                assert!(flushed.is_ok(), "somebody else's flush speaks for it: {flushed:?}");
                for (what, got, expected) in all {
                    assert_eq!(got.join().unwrap(), Ok(expected), "refused: {refused}, {what}");
                }
            });
            let there = in_the_bucket(&objects);
            assert_eq!(there, if refused { vec![1, 2, 3, 1_000] } else { vec![1, 2, 3] });
            assert_eq!(read(|| ids(db.conn())).unwrap(), there);
        }
    });
}

/// While a transaction from before still reads, nobody can commit, as ever. So nobody has an older version open while a commit waits outside.
#[test]
fn an_open_transaction_from_before_keeps_the_commit_from_beginning() {
    alone(|| {
        let (objects, server, db) = shared();
        let c = db.open_pooled_conn().unwrap();
        db.conn().busy_timeout(Duration::from_millis(50)).unwrap();
        read(|| c.execute_batch("BEGIN")).unwrap();
        assert_eq!(read(|| ids(&c)).unwrap(), [1, 2]);
        statement_begins(true);
        let e = insert(db.conn(), 3).unwrap_err();
        assert_eq!(e.sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "{e}");
        assert_eq!(wait_for_the_one_before(Duration::ZERO), None, "the busy handler has waited for that already");
        assert!(!statement_ends());
        assert_eq!(read(|| ids(&c)).unwrap(), [1, 2]);
        write(|| insert(&c, 4)).unwrap();
        write(|| c.execute_batch("COMMIT")).unwrap();
        assert_eq!(in_the_bucket(&objects), [1, 2, 4]);
        begin_to_save(&server, db.conn(), 3);
        server.held.store(0, SeqCst);
        wait_for_commit().unwrap();
    });
}

/// SQLite takes back all databases of a transaction if one of them can't be saved, but only during `COMMIT`. So that one waits itself, in every
/// journal mode, and also if the other one is a file.
#[test]
fn with_a_second_database_the_commit_waits_itself() {
    alone(|| {
        let dir = std::env::temp_dir().join(format!("litebucket-wait-outside-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for mode in ["DELETE", "MEMORY", "OFF"] {
            let (objects, server, db) = shared();
            let c = db.conn();
            let file = dir.join(mode);
            c.execute_batch(&format!("PRAGMA journal_mode = {mode}; ATTACH 'file:{}?vfs=unix' AS other; CREATE TABLE other.o (id)", file.display())).unwrap();
            for (fails, ids_there) in [(true, vec![1, 2]), (false, vec![1, 2, 3])] {
                soon("it never wrote again", || c.execute_batch("BEGIN IMMEDIATE; COMMIT").is_ok());
                server.fails_once.store(fails, SeqCst);
                statement_begins(true);
                let said = c.execute_batch("BEGIN; INSERT INTO t VALUES (3, 'x'); INSERT INTO other.o VALUES (3); COMMIT");
                assert!(!statement_ends(), "{mode}: it waits outside");
                assert_eq!(said.is_err(), fails, "{mode}: {said:?}");
                if fails && !c.is_autocommit() {
                    c.execute_batch("ROLLBACK").unwrap();
                }
                assert_eq!(in_the_bucket(&objects), ids_there, "{mode}");
                let other: i64 = c.query_row("SELECT count(*) FROM other.o", [], |r| r.get(0)).unwrap();
                assert!(mode == "OFF" || other == i64::from(!fails), "{mode}: half of it is saved"); // without a journal, SQLite can take nothing back
            }
            // Without the other one, it waits outside again.
            c.execute_batch("DETACH other").unwrap();
            begin_to_save(&server, c, 4);
            server.held.store(0, SeqCst);
            wait_for_commit().unwrap();
        }
        std::fs::remove_dir_all(&dir).unwrap();
    });
}

/// A statement that is still running goes on in the version of this commit. If that was refused after `COMMIT`, it would show what is gone, and the
/// uploader would wait for its end, while the thread waits for the uploader.
#[test]
fn with_another_statement_running_the_commit_waits_itself() {
    alone(|| {
        for refused in [true, false] {
            let (objects, server, db) = shared();
            let c = db.conn();
            let mut cursor = c.prepare("SELECT id FROM t ORDER BY id").unwrap();
            let mut rows = cursor.query([]).unwrap();
            assert_eq!(rows.next().unwrap().unwrap().get::<_, i64>(0).unwrap(), 1);
            server.held.store(1, SeqCst);
            std::thread::scope(|s| {
                s.spawn(|| {
                    server.until_one_waits();
                    if refused {
                        somebody_is_faster(&objects, &server);
                    } else {
                        server.fails_once.store(true, SeqCst);
                    }
                    server.held.store(0, SeqCst);
                });
                statement_begins(true);
                assert!(insert(c, 3).is_err());
                assert!(!statement_ends(), "it waits outside, although a statement is running");
            });
            while let Ok(Some(row)) = rows.next() {
                assert_ne!(row.get::<_, i64>(0).unwrap(), 3, "the cursor shows what is gone");
            }
            drop(rows); // reset, but not closed
            soon("it never wrote again", || write(|| insert(c, 4)).is_ok());
            begin_to_save(&server, c, 5);
            server.held.store(0, SeqCst);
            wait_for_commit().unwrap();
            assert_eq!(in_the_bucket(&objects), if refused { vec![1, 2, 4, 5, 1_000] } else { vec![1, 2, 4, 5] });
        }
    });
}

/// By the end of `COMMIT`, SQLite has saved the temporary database for good. So a transaction that moves rows out of it would lose them.
#[test]
fn if_it_writes_into_the_temporary_database_the_commit_waits_itself() {
    alone(|| {
        for mode in ["DELETE", "MEMORY", "OFF"] {
            for moves in ["DELETE FROM import", "DROP TABLE import", "SAVEPOINT a; DELETE FROM import; ROLLBACK TO a; DELETE FROM import"] {
                if mode == "OFF" && moves.contains("ROLLBACK") {
                    continue; // SQLite can take nothing back then
                }
                let (objects, server, db) = shared();
                let c = db.conn();
                let what = format!("{moves}, journal mode {mode}");
                c.execute_batch(&format!("CREATE TEMP TABLE import (id); INSERT INTO import VALUES (3), (4); PRAGMA journal_mode = {mode}")).unwrap();
                let moves = format!("BEGIN IMMEDIATE; INSERT INTO t SELECT id, 'x' FROM import; {moves}; COMMIT");
                server.fails_once.store(true, SeqCst);
                statement_begins(true);
                assert!(c.execute_batch(&moves).is_err(), "{what}");
                assert!(!statement_ends(), "{what}: it waits outside");
                if !c.is_autocommit() {
                    c.execute_batch("ROLLBACK").unwrap();
                }
                assert_eq!(in_the_bucket(&objects), [1, 2], "{what}");
                if mode == "OFF" {
                    continue;
                }
                assert_eq!(c.query_row("SELECT count(*) FROM import", [], |r| r.get::<_, i64>(0)).unwrap(), 2, "{what}: the rows are gone, and saved nowhere");
                soon("it never wrote again", || write(|| c.execute_batch("BEGIN IMMEDIATE; COMMIT")).is_ok());
                write(|| c.execute_batch(&moves)).unwrap();
                assert_eq!(in_the_bucket(&objects), [1, 2, 3, 4], "{what}");
            }
        }
    });
}

/// `BEGIN IMMEDIATE` begins to write in the temporary database, too, as soon as somebody has looked into it. Rails does that whenever it asks for the
/// columns of a table.
#[test]
fn a_temporary_database_that_is_only_open_changes_nothing() {
    alone(|| {
        let (objects, server, db) = shared();
        let c = db.conn();
        let _: i64 = c.query_row("SELECT count(*) FROM sqlite_temp_master", [], |r| r.get(0)).unwrap();
        // Only the first one writes there: the page that every database begins with.
        write(|| c.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (100, 'x'); COMMIT")).unwrap();
        for (id, more) in [(3, ""), (4, "CREATE TEMP TABLE import (id); INSERT INTO import VALUES (1);"), (5, "")] {
            write(|| c.execute_batch(more)).unwrap();
            server.held.store(1, SeqCst);
            statement_begins(true);
            c.execute_batch(&format!("BEGIN IMMEDIATE; INSERT INTO t VALUES ({id}, 'x'); COMMIT")).unwrap();
            assert!(statement_ends(), "row {id} has waited itself");
            server.held.store(0, SeqCst);
            wait_for_commit().unwrap();
            assert!(in_the_bucket(&objects).contains(&id));
        }
    });
}

/// Full-text search and R*Tree remember things of their own, and SQLite has told them that the commit was fine. If it is refused after that, they have
/// to notice.
#[test]
fn tables_with_a_memory_of_their_own_forget_a_refused_commit() {
    alone(|| {
        for (kind, check) in [("fts5(a)", "INSERT INTO v(v, rank) VALUES ('integrity-check', 1)"), ("fts4(a)", "INSERT INTO v(v) VALUES ('integrity-check')"), ("rtree(id, a, b)", "SELECT 1 / (rtreecheck('v') = 'ok')")] {
            let (_objects, server, db) = shared();
            let c = db.conn();
            let rows = |ids: std::ops::Range<i64>| match kind {
                "rtree(id, a, b)" => ids.map(|i| format!("INSERT INTO v VALUES ({i}, {i}, {i});")).collect::<String>(),
                _ => ids.map(|i| format!("INSERT INTO v(rowid, a) VALUES ({i}, 'same');")).collect(),
            };
            let count = || c.query_row(if kind.starts_with("rtree") { "SELECT count(*) FROM v WHERE a >= 0" } else { "SELECT count(*) FROM v WHERE v MATCH 'same'" }, [], |r| r.get::<_, i64>(0)).unwrap();
            c.execute_batch(&format!("CREATE VIRTUAL TABLE v USING {kind}; BEGIN; {} COMMIT", rows(0..60))).unwrap();
            assert_eq!(count(), 60);
            server.fails_once.store(true, SeqCst);
            statement_begins(true);
            c.execute_batch(&format!("BEGIN IMMEDIATE; {} DELETE FROM v WHERE rowid = 7; COMMIT", rows(100..160))).unwrap();
            assert!(statement_ends() && wait_for_commit().is_err(), "{kind}");
            assert_eq!(count(), 60, "{kind}");
            soon("it never wrote again", || write(|| c.execute_batch(&format!("BEGIN IMMEDIATE; {} COMMIT", rows(200..300)))).is_ok());
            assert_eq!(count(), 160, "{kind}");
            c.execute_batch(check).unwrap();
        }
    });
}

/// A thread is stopped before it waits for its commit. The next statement on that thread belongs to somebody else.
#[test]
fn who_breaks_the_promise_leaves_nothing_for_the_next_one() {
    alone(|| {
        let (objects, server, db) = shared();
        begin_to_save(&server, db.conn(), 3);
        server.held.store(2, SeqCst);
        soon("it never heard no", || {
            statement_begins(false);
            let got = ids(db.conn());
            assert!(!statement_ends(), "somebody else hears of it");
            got.is_ok_and(|ids| ids == [1, 2])
        });
        assert_eq!(in_the_bucket(&objects), [1, 2]);
    });
}

/// It keeps its lock, and reads its own cache after a `COMMIT`, also if that was refused.
#[test]
fn with_exclusive_locking_the_commit_waits_itself() {
    alone(|| {
        let (objects, server, db) = shared();
        db.conn().execute_batch("PRAGMA locking_mode = EXCLUSIVE").unwrap();
        server.fails_once.store(true, SeqCst);
        statement_begins(true);
        assert!(insert(db.conn(), 3).is_err());
        assert!(!statement_ends());
        assert_eq!(ids(db.conn()).unwrap(), [1, 2]);
        assert_eq!(in_the_bucket(&objects), [1, 2]);
    });
}

/// Whoever waits for a commit stands in a line: those who read go first, and those who write come one after the other. If one of them has given up, or
/// is stuck, the others don't wait for it for good.
#[test]
fn who_waits_stands_in_a_line() {
    alone(|| {
        let (_objects, server, db) = shared();
        for (n, how) in ["it goes", "it gives up", "it is stuck"].into_iter().enumerate() {
            for reads in [true, false] {
                let id = 100 * (n as i64 + 1) + 10 * i64::from(reads);
                let (first, second, newcomer) = (db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap());
                begin_to_save(&server, db.conn(), id);
                let (say, said) = channel::<()>();
                let (go, goes) = channel::<()>();
                std::thread::scope(|s| {
                    s.spawn(move || {
                        let statement = || if reads { ids(&first).map(|_| ()) } else { insert(&first, id + 1).map(|_| ()) };
                        statement_begins(!reads);
                        assert!(is_turned_away(&statement()));
                        say.send(()).unwrap();
                        goes.recv().unwrap();
                        if how == "it goes" {
                            while !wait_for_the_one_before(Duration::from_millis(50)).unwrap() {}
                            statement().unwrap();
                        }
                        if how != "it is stuck" && statement_ends() {
                            wait_for_commit().unwrap();
                        }
                        say.send(()).unwrap();
                        let _ = goes.recv();
                        statement_ends();
                    });
                    said.recv().unwrap();
                    server.held.store(0, SeqCst);
                    wait_for_commit().unwrap();
                    // The commit is over, but the other one was there before.
                    let what = format!("{how}, reads: {reads}");
                    statement_begins(true);
                    assert!(is_turned_away(&insert(&second, id + 2)), "{what}: it went first");
                    assert_eq!(wait_for_the_one_before(Duration::ZERO), Some(false), "{what}");
                    go.send(()).unwrap();
                    said.recv().unwrap();
                    let began = Instant::now();
                    while !wait_for_the_one_before(Duration::from_millis(50)).unwrap() {}
                    assert!(began.elapsed() < Duration::from_millis(if how == "it is stuck" { 1_500 } else { 500 }), "{what}: {:?}", began.elapsed());
                    insert(&second, id + 2).unwrap();
                    assert!(statement_ends());
                    wait_for_commit().unwrap();
                    drop(go);
                });
                statement_begins(true);
                insert(&newcomer, id + 3).unwrap(); // nobody is left in the line
                assert!(statement_ends());
                wait_for_commit().unwrap();
            }
        }
    });
}

/// `with_durable_commit` in Ruby: the commit has said OK from memory, and then the app wants to be sure. An error there means "not yet", and not
/// "taken back": the row stays, and goes up once the bucket answers.
#[test]
fn a_flush_that_fails_keeps_its_commit() {
    alone(|| {
        let (objects, tag) = (Objects::default(), Arc::default());
        let server = Server::new(&objects, &tag);
        let db = open(&server);
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'x')").unwrap();
        db.flush().unwrap();
        server.held.store(2, SeqCst);
        write(|| insert(db.conn(), 2)).unwrap(); // nobody else is there, so it needn't wait
        assert!(upload_own_commits("db").is_err());
        assert_eq!(ids(db.conn()).unwrap(), [1, 2]);
        server.held.store(0, SeqCst);
        soon("it never went up", || in_the_bucket(&objects) == [1, 2]);
        upload_own_commits("db").unwrap();
        db.flush().unwrap();
    });
}

/// The upload fails, and after that the bucket says nothing at all. Whoever waits hears it, and all others go on reading: nobody asks the bucket
/// with the lock that they need.
#[test]
fn after_a_refused_commit_nobody_waits_for_a_silent_bucket() {
    alone(|| {
        let (objects, server, db) = shared();
        let reader = db.open_pooled_conn().unwrap();
        assert_eq!(ids(&reader).unwrap(), [1, 2]);
        begin_to_save(&server, db.conn(), 3);
        server.silent.store(true, SeqCst);
        server.held.store(2, SeqCst);
        assert!(matches!(wait_for_commit(), Err(e) if !matches!(e, VfsError::Fenced)));
        let began = Instant::now();
        let mut longest = Duration::ZERO;
        while began.elapsed() < Duration::from_millis(2_500) {
            let asked = Instant::now();
            assert_eq!(read(|| ids(&reader)).unwrap(), [1, 2]);
            longest = longest.max(asked.elapsed());
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(longest < Duration::from_millis(1_500), "a read waited {longest:?}");
        server.silent.store(false, SeqCst);
        server.held.store(0, SeqCst);
        soon("it never wrote again", || write(|| insert(db.conn(), 4)).is_ok());
        assert_eq!(in_the_bucket(&objects), [1, 2, 4]);
    });
}

/// The upload fails, then the bucket is well again, and others already wait for their turn to upload: nobody may upload what somebody has heard no
/// for.
#[test]
fn what_was_refused_is_not_uploaded_by_somebody_else() {
    alone(|| {
        let (objects, server, db) = shared();
        begin_to_save(&server, db.conn(), 3);
        std::thread::scope(|s| {
            s.spawn(|| litebucket_vfs::flush_prefix("db"));
            s.spawn(|| litebucket_vfs::flush_prefix("db"));
            std::thread::sleep(Duration::from_millis(200)); // they wait for their turn to upload
            server.fails_once.store(true, SeqCst);
            server.held.store(0, SeqCst);
            assert!(wait_for_commit().is_err());
            std::thread::sleep(Duration::from_millis(700)); // the uploads in the background go on, too
            assert_eq!(server.uploads.load(SeqCst), 1, "somebody else has uploaded it");
        });
        soon("it never wrote again", || write(|| insert(db.conn(), 5)).is_ok());
        assert_eq!(in_the_bucket(&objects), [1, 2, 5]);
    });
}

/// The process ends while a thread waits for its commit. It hasn't said OK, but somebody still waits for the answer. If the upload gets through, it
/// goes up once, and the thread hears yes. If the bucket says no, it hears no, and nobody tries it again behind its back. Either way, the end
/// doesn't have to wait long for it.
#[test]
fn the_process_ends_while_somebody_waits() {
    for fails in [false, true] {
        alone(move || {
            let (objects, server, db) = shared();
            begin_to_save(&server, db.conn(), 3);
            std::thread::scope(|s| {
                let end = s.spawn(|| {
                    litebucket_vfs::set_draining(true);
                    litebucket_vfs::flush_all_open_dbs();
                    Instant::now()
                });
                std::thread::sleep(Duration::from_millis(200));
                server.fails_once.store(fails, SeqCst);
                let let_go = Instant::now();
                server.held.store(0, SeqCst);
                let heard = wait_for_commit();
                assert_eq!(heard.is_ok(), !fails, "fails: {fails}: {heard:?}");
                let took = end.join().unwrap() - let_go;
                assert!(took < Duration::from_secs(2), "fails: {fails}: the end took {took:?}");
            });
            litebucket_vfs::set_draining(false);
            assert_eq!(server.uploads.load(SeqCst), 1, "fails: {fails}");
            let there: &[i64] = if fails { &[1, 2] } else { &[1, 2, 3] };
            assert_eq!(in_the_bucket(&objects), there, "fails: {fails}");
        });
    }
}
