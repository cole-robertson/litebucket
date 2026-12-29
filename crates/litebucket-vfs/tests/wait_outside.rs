//! While another process shares the write lease, OK means that the commit is in the bucket. `COMMIT` waited for that with SQLite's write lock, and
//! in Ruby with Ruby's lock, so the whole app stood still, and no two commits could share an upload. A thread that promises to wait after its
//! statement gets both locks back first.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError, statement_begins, statement_ends, upload_own_commits, wait_for_commits};
use rusqlite::Connection;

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

/// As the Rails hook does it: the statement, and then the wait.
fn waits<T>(statement: impl FnOnce() -> rusqlite::Result<T>) -> Result<T, String> {
    statement_begins();
    let got = statement();
    let has_to_wait = statement_ends(got.is_err());
    let waited = if has_to_wait { wait_for_commits() } else { Ok(()) };
    let got = got.map_err(|e| format!("the statement: {e}"))?;
    waited.map(|()| got).map_err(|e| if matches!(e.0, VfsError::Fenced) { "locked".into() } else { "unclear".into() })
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

#[test]
fn many_threads_share_their_uploads_and_ok_means_it_is_there() {
    alone(|| {
        let (objects, server, db) = shared();
        server.delay_ms.store(20, SeqCst);
        let conns: Vec<_> = (0..8).map(|_| db.open_pooled_conn().unwrap()).collect();
        let began = Instant::now();
        std::thread::scope(|s| {
            for (n, c) in conns.into_iter().enumerate() {
                let objects = &objects;
                c.busy_timeout(Duration::from_secs(20)).unwrap();
                s.spawn(move || {
                    for i in 0..10 {
                        let id = 100 * (n as i64 + 1) + i;
                        waits(|| insert(&c, id)).unwrap();
                        assert!(in_the_bucket(objects).contains(&id), "row {id} has said OK, and isn't in the bucket");
                    }
                });
            }
        });
        let (took, uploads) = (began.elapsed(), server.uploads.load(SeqCst));
        println!("80 commits in {uploads} uploads and {} ms", took.as_millis());
        assert!(uploads < 45, "{uploads} uploads for 80 commits");
        assert_eq!(in_the_bucket(&objects).len(), 82);
    });
}

/// The two locks are free during the upload. Whoever reads the row meanwhile waits, too: before the statement or after it.
#[test]
fn the_locks_are_free_and_nobody_acts_on_a_row_that_may_go() {
    alone(|| {
        let (objects, server, db) = shared();
        let (reader, raw, second) = (db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap());
        server.held.store(1, SeqCst);
        let began = Instant::now();
        statement_begins();
        insert(db.conn(), 3).unwrap();
        assert!(statement_ends(false), "it has to wait");
        assert!(began.elapsed() < Duration::from_secs(1), "COMMIT waited itself: {:?}", began.elapsed());
        server.until_one_waits();
        assert_eq!(in_the_bucket(&objects), [1, 2]);
        let released = AtomicU64::new(0);
        std::thread::scope(|s| {
            let released = &released;
            let promised = s.spawn(move || {
                assert!(waits(|| ids(&reader)).unwrap().starts_with(&[1, 2, 3]));
                assert_eq!(released.load(SeqCst), 1, "it acted on row 3, and that wasn't in the bucket");
            });
            // It doesn't know of any of this, like a program that uses the `sqlite3` gem itself.
            let raw = s.spawn(move || {
                assert!(ids(&raw).unwrap().starts_with(&[1, 2, 3])); // 4 can be there by then
                assert_eq!(released.load(SeqCst), 1, "it got row 3, and that wasn't in the bucket");
            });
            let writer = s.spawn(move || {
                let began = Instant::now();
                statement_begins();
                insert(&second, 4).unwrap();
                assert!(statement_ends(false) && began.elapsed() < Duration::from_secs(1), "the write lock wasn't free");
                wait_for_commits().unwrap();
                assert_eq!(released.load(SeqCst), 1);
            });
            std::thread::sleep(Duration::from_millis(400));
            released.store(1, SeqCst);
            server.held.store(0, SeqCst);
            wait_for_commits().unwrap();
            [promised, raw, writer].into_iter().for_each(|thread| thread.join().unwrap());
        });
        assert_eq!(in_the_bucket(&objects), [1, 2, 3, 4]);
        assert_eq!(server.uploads.load(SeqCst), 2);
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
        assert!(!statement_ends(false));
    });
}

/// Another server was faster. Everybody who waits for the upload hears it, and none of their rows is there. Among them: somebody inside an open
/// read transaction, for whose end the refusal itself has to wait.
#[test]
fn a_refused_group_hears_it_and_goes_on() {
    alone(|| {
        for how in ["refused", "unclear"] {
            let (objects, server, db) = shared();
            let conns: Vec<_> = (0..3).map(|_| Mutex::new(db.open_pooled_conn().unwrap())).collect();
            let reader = db.open_pooled_conn().unwrap();
            conns.iter().for_each(|c| c.lock().unwrap().busy_timeout(Duration::from_secs(20)).unwrap());
            server.held.store(1, SeqCst);
            let mut heard = Vec::new();
            std::thread::scope(|s| {
                let mut said = Vec::new();
                for (n, c) in conns.iter().enumerate() {
                    said.push(s.spawn(move || waits(|| insert(&c.lock().unwrap(), 10 + n as i64))));
                }
                server.until_one_waits();
                let in_a_transaction = s.spawn(move || {
                    reader.execute_batch("BEGIN").unwrap();
                    let got = waits(|| ids(&reader)).unwrap_err();
                    reader.execute_batch("ROLLBACK").unwrap();
                    got
                });
                std::thread::sleep(Duration::from_millis(300));
                if how == "refused" {
                    let mut o = S3VfsOptions::new("db");
                    o.sync_mode = SyncMode::Strict; // it doesn't ask for the lease
                    let faster = S3SqliteDb::open_with_store(Server::new(&objects, &server.tag), o).unwrap();
                    insert(faster.conn(), 1_000).unwrap();
                    server.held.store(0, SeqCst);
                } else {
                    server.held.store(2, SeqCst);
                }
                let expected = if how == "refused" { "locked" } else { "unclear" };
                heard = said.into_iter().map(|said| said.join().unwrap()).collect();
                assert_eq!(in_a_transaction.join().unwrap(), expected, "{how}: it has read rows that are gone");
            });
            server.held.store(0, SeqCst);
            let expected = if how == "refused" { "locked" } else { "unclear" };
            assert!(heard.iter().any(|said| said.as_ref().is_err_and(|e| e == expected)), "{how}: {heard:?}");
            // SQLite repeats a statement that finds the database busy, and that one can be saved after the refusal. What each one has heard is true.
            let there = in_the_bucket(&objects);
            for (n, said) in heard.iter().enumerate() {
                assert_eq!(there.contains(&(10 + n as i64)), said.is_ok(), "{how}, row {}: {heard:?}, in the bucket {there:?}", 10 + n);
            }
            assert_eq!(there.contains(&1_000), how == "refused");
            soon("it never wrote again", || waits(|| insert(&conns[0].lock().unwrap(), 5)).is_ok());
            assert!(in_the_bucket(&objects).contains(&5), "{how}");
            assert_eq!(waits(|| ids(db.conn())).unwrap(), in_the_bucket(&objects), "{how}");
        }
    });
}

/// A write transaction is open on top of commits that are refused then: it must not go on with a mix, nor save anything.
#[test]
fn a_transaction_on_top_of_a_refused_commit_is_refused_too() {
    alone(|| {
        let (objects, server, db) = shared();
        let c = db.open_pooled_conn().unwrap();
        c.busy_timeout(Duration::ZERO).unwrap();
        server.held.store(1, SeqCst);
        statement_begins();
        insert(db.conn(), 3).unwrap();
        assert!(statement_ends(false));
        server.until_one_waits();
        statement_begins();
        c.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (4, 'on top')").unwrap();
        statement_ends(false);
        let mut o = S3VfsOptions::new("db");
        o.sync_mode = SyncMode::Strict;
        let faster = S3SqliteDb::open_with_store(Server::new(&objects, &server.tag), o).unwrap();
        insert(faster.conn(), 1_000).unwrap();
        server.held.store(0, SeqCst);
        assert!(matches!(wait_for_commits(), Err((VfsError::Fenced, true))), "a commit of this thread is among them");
        assert!(waits(|| c.execute_batch("COMMIT")).is_err());
        let _ = c.execute_batch("ROLLBACK");
        assert_eq!(in_the_bucket(&objects), [1, 2, 1_000]);
        soon("it never wrote again", || waits(|| insert(&c, 5)).is_ok());
        assert_eq!(in_the_bucket(&objects), [1, 2, 5, 1_000]);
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
        waits(|| insert(db.conn(), 2)).unwrap(); // nobody else is there, so it needn't wait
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
fn after_a_refused_group_nobody_waits_for_a_silent_bucket() {
    alone(|| {
        let (objects, server, db) = shared();
        let reader = db.open_pooled_conn().unwrap();
        assert_eq!(ids(&reader).unwrap(), [1, 2]);
        server.held.store(1, SeqCst);
        statement_begins();
        insert(db.conn(), 3).unwrap();
        assert!(statement_ends(false));
        server.until_one_waits();
        server.silent.store(true, SeqCst);
        server.held.store(2, SeqCst);
        assert!(matches!(wait_for_commits(), Err((e, true)) if !matches!(e, VfsError::Fenced)));
        let began = Instant::now();
        let mut longest = Duration::ZERO;
        while began.elapsed() < Duration::from_millis(2_500) {
            let asked = Instant::now();
            assert_eq!(waits(|| ids(&reader)).unwrap(), [1, 2]);
            longest = longest.max(asked.elapsed());
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(longest < Duration::from_millis(1_500), "a read waited {longest:?}");
        server.silent.store(false, SeqCst);
        server.held.store(0, SeqCst);
        soon("it never wrote again", || waits(|| insert(db.conn(), 4)).is_ok());
        assert_eq!(in_the_bucket(&objects), [1, 2, 4]);
    });
}

/// The upload fails, and the commits can only be taken back once nobody reads any more. Meanwhile, the bucket is well again and others flush:
/// nobody may upload what somebody has heard no for.
#[test]
fn what_was_refused_is_not_uploaded_by_somebody_else() {
    alone(|| {
        let (objects, server, db) = shared();
        let (reader, other) = (db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap());
        server.held.store(1, SeqCst);
        for (c, id) in [(db.conn(), 3), (&other, 4)] {
            statement_begins();
            insert(c, id).unwrap();
            assert!(statement_ends(false));
        }
        server.until_one_waits();
        statement_begins();
        reader.execute_batch("BEGIN").unwrap();
        assert_eq!(ids(&reader).unwrap(), [1, 2, 3, 4]); // and it stays open
        assert!(statement_ends(false));
        std::thread::scope(|s| {
            s.spawn(|| litebucket_vfs::flush_prefix("db"));
            s.spawn(|| litebucket_vfs::flush_prefix("db"));
            std::thread::sleep(Duration::from_millis(200)); // they wait for their turn to upload
            server.fails_once.store(true, SeqCst);
            server.held.store(0, SeqCst);
            assert!(matches!(wait_for_commits(), Err((_, true))));
            std::thread::sleep(Duration::from_millis(700)); // the uploads in the background go on, too
            assert_eq!(server.uploads.load(SeqCst), 1, "somebody else has uploaded them");
            reader.execute_batch("COMMIT").unwrap();
        });
        soon("it never wrote again", || waits(|| insert(db.conn(), 5)).is_ok());
        assert_eq!(in_the_bucket(&objects), [1, 2, 5]);
    });
}

/// The process ends while a thread waits for its commit. It hasn't said OK, but somebody still waits for the answer. If the upload gets through, it
/// goes up once, and the thread hears yes. If the bucket says no, it hears no, and nobody tries it again behind its back. Either way, the end
/// doesn't have to wait long for it.
#[test]
fn the_process_ends_while_somebody_waits() {
    for (fails, reads_on) in [(false, false), (true, false), (true, true)] {
        alone(move || {
            let (objects, server, db) = shared();
            let reader = db.open_pooled_conn().unwrap();
            server.held.store(1, SeqCst);
            statement_begins();
            insert(db.conn(), 3).unwrap();
            assert!(statement_ends(false));
            server.until_one_waits();
            if reads_on {
                statement_begins();
                reader.execute_batch("BEGIN").unwrap();
                assert_eq!(ids(&reader).unwrap(), [1, 2, 3]); // what was refused can't be taken back meanwhile
                assert!(statement_ends(false));
            }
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
                let heard = wait_for_commits();
                assert_eq!(heard.is_ok(), !fails, "{fails} {reads_on}: {heard:?}");
                let took = end.join().unwrap() - let_go;
                assert!(took < Duration::from_secs(2), "{fails} {reads_on}: the end took {took:?}");
            });
            litebucket_vfs::set_draining(false);
            assert_eq!(server.uploads.load(SeqCst), 1, "{fails} {reads_on}");
            if reads_on {
                reader.execute_batch("COMMIT").unwrap();
            }
            let there: &[i64] = if fails { &[1, 2] } else { &[1, 2, 3] };
            assert_eq!(in_the_bucket(&objects), there, "{fails} {reads_on}");
        });
    }
}
