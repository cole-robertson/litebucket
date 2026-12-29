//! With the write lease, a `COMMIT` without an answer made the next read ask the bucket, with the lock that every other connection needs.
//! While the bucket said nothing, the whole app stood still. Now it looks in the background, and reads get the last certain version.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use rusqlite::Connection;

type Objects = Arc<Mutex<BTreeMap<String, (Bytes, u64)>>>;

/// One server's way to the bucket.
#[derive(Default)]
struct Server {
    /// Which bucket doesn't answer is remembered by this name, for the whole process. So each test has its own.
    name: String,
    objects: Objects,
    tag: Arc<AtomicU64>,
    /// The next upload of a commit gets an error. 1: it hasn't arrived. 2: it has.
    fails: AtomicU64,
    /// Afterwards, nothing gets an answer any more.
    then_silent: AtomicBool,
    silent: AtomicBool,
    /// Whoever wants to read gets an error at once.
    down: AtomicBool,
    delay_ms: AtomicU64,
    /// Answers with a part of the snapshot are held back, except for this thread. And how many are.
    hold: Mutex<Option<std::thread::ThreadId>>,
    held: AtomicU64,
    /// The same for the next upload of a piece of a snapshot.
    hold_snapshot: AtomicBool,
    /// This bucket gives no ETags for commits.
    no_tags: bool,
    parallel: bool,
}

impl Server {
    fn new(name: &str, bucket: &Objects, tag: &Arc<AtomicU64>) -> Arc<Self> {
        Arc::new(Server { name: name.into(), objects: bucket.clone(), tag: tag.clone(), ..Default::default() })
    }
    fn spell(&self, key: &str, tag: u64) -> String {
        if self.no_tags && key.contains("/ltx/") { String::new() } else { tag.to_string() }
    }
    fn wait(&self) {
        std::thread::sleep(Duration::from_millis(self.delay_ms.load(SeqCst)));
        for _ in 0..8_000 {
            if !self.silent.load(SeqCst) {
                break;
            }
            std::thread::sleep(Duration::from_millis(1)); // not for good, so that a red test ends
        }
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        self.wait();
        if key.contains("/snapshots/") && self.hold_snapshot.load(SeqCst) {
            self.held.fetch_add(1, SeqCst);
            until("nobody let the snapshot go", || !self.hold_snapshot.load(SeqCst));
        }
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let fails = if key.contains("/ltx/") { self.fails.swap(0, SeqCst) } else { 0 };
        let tag = self.tag.fetch_add(1, SeqCst) + 1;
        if fails != 1 {
            objects.insert(key.into(), (body.into(), tag));
        }
        if fails > 0 {
            self.silent.store(self.then_silent.load(SeqCst), SeqCst);
            return Err(S3Error::Status { status: 503, key: key.into(), body: "test".into() });
        }
        Ok(self.spell(key, tag))
    }
}

impl BlockingObjectStore for Server {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.wait();
        if self.down.load(SeqCst) {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "test".into() });
        }
        let objects = self.objects.lock().unwrap();
        let (body, tag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: self.spell(key, *tag) })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        if self.hold.lock().unwrap().is_some_and(|not| not != std::thread::current().id()) {
            self.held.fetch_add(1, SeqCst);
            until("nobody let it go", || self.hold.lock().unwrap().is_none());
        }
        Ok(body.slice(start as usize..(end as usize + 1).min(body.len())))
    }
    fn get_range_with_etag(&self, key: &str, start: u64, end: u64) -> Result<(Bytes, Option<String>), S3Error> {
        let ObjectData { body, etag } = self.get_object(key)?;
        Ok((body.slice(start as usize..(end as usize + 1).min(body.len())), Some(etag).filter(|etag| !etag.is_empty())))
    }
    fn get_range_once(&self, key: &str, start: u64, end: u64, limit: Duration) -> Result<(Bytes, Option<String>), S3Error> {
        if self.silent.load(SeqCst) {
            std::thread::sleep(limit);
            return Err(S3Error::Status { status: 503, key: key.into(), body: "no answer".into() });
        }
        Ok((self.get_range(key, start, end)?, None))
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
        self.wait();
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.wait();
        let objects = self.objects.lock().unwrap();
        let of = |(key, (body, tag)): (&String, &(Bytes, u64))| ListedObject { key: key.clone(), size: body.len() as u64, etag: self.spell(key, *tag) };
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
    fn supports_parallel_io(&self) -> bool {
        self.parallel
    }
    fn bucket_scope(&self) -> Option<String> {
        Some(self.name.clone())
    }
}

/// As the Rails and Laravel packages set it, but nothing is uploaded by itself.
fn open(server: &Arc<Server>, ttl_ms: i64) -> S3SqliteDb {
    let mut o = S3VfsOptions::new("silent/db");
    (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, ttl_ms, 0);
    (o.auto_refresh_on_lock, o.refresh_interval_ms) = (true, 500);
    let db = S3SqliteDb::open_with_store(server.clone(), o).unwrap();
    db.conn().busy_timeout(Duration::from_millis(300)).unwrap();
    db
}

fn open_without_the_lease(server: &Arc<Server>) -> S3SqliteDb {
    let mut o = S3VfsOptions::new("silent/db");
    (o.sync_mode, o.flush_interval_ms, o.auto_refresh_on_lock, o.refresh_interval_ms) = (SyncMode::Batched, 0, true, 500);
    o.readahead_pages = 1;
    let db = S3SqliteDb::open_with_store(server.clone(), o).unwrap();
    db.conn().busy_timeout(Duration::from_millis(300)).unwrap();
    db
}

const LARGE: &str = "INSERT INTO t VALUES (?1, zeroblob(400000))"; // it uploads itself

fn ids(c: &Connection) -> Vec<i64> {
    c.prepare("SELECT id FROM t ORDER BY id").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

fn cold(objects: &Objects) -> Vec<i64> {
    let db = S3SqliteDb::open_with_store(Server::new("cold", objects, &Default::default()), S3VfsOptions::new("silent/db")).unwrap();
    db.verify_ltx_chain().unwrap();
    let check: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(check, "ok");
    ids(db.conn())
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let since = Instant::now();
    while !done() {
        assert!(since.elapsed() < Duration::from_secs(10), "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// The `COMMIT` has looked for its upload for two seconds, and the bucket was silent. So nobody waits for it once more.
#[test]
fn fifty_connections_go_on_reading() {
    let objects = Objects::default();
    let server = Server::new("fifty", &objects, &Default::default());
    let db = open(&server, 60_000);
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES (1, 'x')").unwrap();
    db.flush().unwrap();
    let readers: Vec<_> = (0..50).map(|_| db.open_pooled_conn().unwrap()).collect();
    readers.iter().for_each(|c| assert_eq!(ids(c), [1]));
    server.then_silent.store(true, SeqCst);
    server.fails.store(1, SeqCst);
    db.conn().execute(LARGE, [2]).unwrap_err();
    let refused = Instant::now();
    let longest = AtomicU64::new(0);
    std::thread::scope(|s| {
        for c in readers {
            let longest = &longest;
            s.spawn(move || {
                // Also while the app tries to write all the time.
                while refused.elapsed() < Duration::from_millis(2_500) {
                    let asked = Instant::now();
                    assert_eq!(ids(&c), [1], "the refused row isn't there");
                    longest.fetch_max(asked.elapsed().as_millis() as u64, SeqCst);
                    std::thread::sleep(Duration::from_millis(5));
                }
            });
        }
        while refused.elapsed() < Duration::from_millis(2_500) {
            let asked = Instant::now();
            assert!(db.conn().execute("INSERT INTO t VALUES (3, 'x')", []).is_err(), "nobody can know yet if others have written");
            assert!(asked.elapsed() < Duration::from_millis(1_000), "a write waited {:?}, and its limit is 300 ms", asked.elapsed());
        }
    });
    assert!(longest.load(SeqCst) < 400, "a read waited {longest:?} ms");
    server.silent.store(false, SeqCst);
    until("it never wrote again", || db.conn().execute("INSERT INTO t VALUES (4, 'x')", []).is_ok());
    db.flush().unwrap();
    assert_eq!(cold(&objects), [1, 4]);
}

/// The upload has arrived, and nobody could tell. Our docs say to look for the rows before they are written again, both in one transaction.
/// Whenever that transaction begins after the silence, it has them.
#[test]
fn whoever_looks_and_writes_in_one_transaction_finds_rows_that_have_arrived() {
    for delay in [0, 20, 100] {
        let objects = Objects::default();
        let server = Server::new(&format!("arrived {delay}"), &objects, &Default::default());
        let db = open(&server, 60_000);
        db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES (1, 'x')").unwrap();
        db.flush().unwrap();
        server.then_silent.store(true, SeqCst);
        server.fails.store(2, SeqCst);
        db.conn().execute(LARGE, [2]).unwrap_err();
        server.delay_ms.store(delay, SeqCst);
        server.silent.store(false, SeqCst);
        db.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
        assert_eq!(ids(db.conn()), [1, 2], "with {delay} ms per request, it would write the row again");
        db.conn().execute_batch("INSERT INTO t VALUES (3, 'x'); COMMIT").unwrap();
        db.flush().unwrap();
        assert_eq!(cold(&objects), [1, 2, 3]);
    }
}

/// The bucket has only refused that one upload. Then the app goes on at once, also a program that reads with one statement and writes with
/// another on the same connection: SQLite doesn't wait there, so "locked" would be the answer.
#[test]
fn after_a_short_hiccup_the_app_goes_on_at_once() {
    for delay in [0, 20, 50] {
        let objects = Objects::default();
        let server = Server::new(&format!("hiccup {delay}"), &objects, &Default::default());
        let db = open(&server, 60_000);
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES (1, 'x')").unwrap();
        db.flush().unwrap();
        server.delay_ms.store(delay, SeqCst);
        server.fails.store(1, SeqCst);
        db.conn().execute(LARGE, [2]).unwrap_err();
        let mut open = db.conn().prepare("SELECT id FROM t").unwrap();
        let mut rows = open.query([]).unwrap();
        assert_eq!(rows.next().unwrap().unwrap().get(0), Ok(1));
        db.conn().execute("INSERT INTO t VALUES (3, 'x')", []).unwrap_or_else(|e| panic!("with {delay} ms per request: {e}"));
        drop(rows);
        db.flush().unwrap();
        assert_eq!(cold(&objects), [1, 3]);
    }
}

/// Somebody else was faster, and the bucket says so at once. Then there's no reason to leave it to the background: the very next read has
/// their rows, and the next write works.
#[test]
fn after_a_clear_answer_the_next_read_is_up_to_date() {
    let (objects, tag) = (Objects::default(), Arc::default());
    let (ours, theirs) = (Server::new("clear", &objects, &tag), Server::new("clear, theirs", &objects, &tag));
    let db = open(&ours, 1_000);
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES (1, 'x')").unwrap();
    db.flush().unwrap();
    // One COMMIT without an answer before it, which is over. It mustn't count any more.
    ours.then_silent.store(true, SeqCst);
    ours.fails.store(2, SeqCst);
    db.conn().execute(LARGE, [2]).unwrap_err();
    ours.silent.store(false, SeqCst);
    ours.then_silent.store(false, SeqCst);
    until("it never wrote again", || db.conn().execute("INSERT INTO t VALUES (3, 'x')", []).is_ok());
    db.flush().unwrap();
    db.conn().execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (4, zeroblob(400000))").unwrap();
    let mut opts = S3VfsOptions::new("silent/db");
    opts.sync_mode = SyncMode::Strict; // it doesn't ask for the lease
    let other = S3SqliteDb::open_with_store(theirs.clone(), opts).unwrap();
    other.conn().execute("INSERT INTO t VALUES (10, 'theirs')", []).unwrap();
    ours.delay_ms.store(20, SeqCst);
    db.conn().execute_batch("COMMIT").unwrap_err();
    let _ = db.conn().execute_batch("ROLLBACK");
    assert_eq!(ids(db.conn()), [1, 2, 3, 10]);
    db.conn().execute("INSERT INTO t VALUES (5, 'x')", []).unwrap();
    db.flush().unwrap();
    assert_eq!(cold(&objects), [1, 2, 3, 5, 10]);
}

/// Our time with the lease ends during the silence, and somebody else takes it and writes. We mustn't write on the old version.
#[test]
fn another_server_takes_over_during_the_silence() {
    let (objects, tag) = (Objects::default(), Arc::default());
    let (ours, theirs) = (Server::new("taken over", &objects, &tag), Server::new("taken over, theirs", &objects, &tag));
    let db = open(&ours, 1_000);
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES (1, 'x')").unwrap();
    db.flush().unwrap();
    ours.then_silent.store(true, SeqCst);
    ours.fails.store(1, SeqCst);
    db.conn().execute(LARGE, [2]).unwrap_err();
    let other = open(&theirs, 1_000);
    until("the other one never got the lease", || other.conn().execute("INSERT INTO t VALUES (10, 'theirs')", []).is_ok());
    other.flush().unwrap();
    assert_eq!(ids(db.conn()), [1], "the last certain version");
    assert!(db.conn().execute("INSERT INTO t VALUES (3, 'x')", []).is_err());
    ours.silent.store(false, SeqCst);
    drop(other);
    let mut said_ok = Vec::new();
    until("it never wrote again", || {
        let id = 4 + said_ok.len() as i64;
        if db.conn().execute("INSERT INTO t VALUES (?1, 'x')", [id]).is_ok() {
            db.flush().unwrap_or_else(|e| panic!("row {id} had said OK: {e}"));
            said_ok.push(id);
        }
        said_ok.len() == 3
    });
    assert_eq!(cold(&objects), [1, 4, 5, 6, 10]);
    assert_eq!(ids(db.conn()), [1, 4, 5, 6, 10]);
}

const ROWS: i64 = 150;

/// A table of which each row has a page of its own, and all of it is in memory.
fn in_memory(server: &Arc<Server>, lease: bool) -> S3SqliteDb {
    let db = if lease { open(server, 60_000) } else { open_without_the_lease(server) };
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); CREATE TABLE big (id INTEGER PRIMARY KEY, v TEXT, pad BLOB)").unwrap();
    db.conn().execute(&format!("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {ROWS}) INSERT INTO big SELECT i, 'first', zeroblob(3500) FROM n"), []).unwrap();
    db.flush().unwrap();
    assert_eq!(values(&db.open_pooled_conn().unwrap()).unwrap().len(), ROWS as usize);
    db
}

fn values(c: &Connection) -> rusqlite::Result<Vec<String>> {
    c.prepare("SELECT v || length(pad) FROM big ORDER BY id")?.query_map([], |r| r.get(0))?.collect()
}

/// What a server reads that begins now.
fn cold_values(objects: &Objects) -> Vec<String> {
    let db = S3SqliteDb::open_with_store(Server::new("cold", objects, &Default::default()), S3VfsOptions::new("silent/db")).unwrap();
    values(db.conn()).unwrap()
}

/// The upload of `COMMIT` fails, and the bucket is well again. Then the app looks.
fn refused_and_looked(server: &Arc<Server>, db: &S3SqliteDb, id: i64) {
    server.fails.store(1, SeqCst);
    db.conn().execute(LARGE, [id]).unwrap_err();
    assert_eq!(server.fails.load(SeqCst), 0, "it was refused before its upload");
    until("it never looked", || db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok());
}

/// Starting over must not forget what is in memory if it's still the same version: the bucket can be gone again a moment later, and then it's
/// all that the app has. What we have written and compacted ourselves belongs to that version.
#[test]
fn what_was_in_memory_can_be_read_in_the_next_outage() {
    for (compacts, lease) in [(false, true), (true, true), (true, false)] {
        let objects = Objects::default();
        let server = Server::new(&format!("memory {compacts} {lease}"), &objects, &Default::default());
        let db = in_memory(&server, lease);
        for i in 0..3 {
            db.conn().execute("INSERT INTO t VALUES (?1, 'x')", [10 + i]).unwrap();
            db.flush().unwrap();
            if compacts && i < 2 {
                db.compact_and_gc().unwrap();
            }
        }
        refused_and_looked(&server, &db, 2);
        server.silent.store(true, SeqCst);
        let asked = Instant::now();
        let got = values(&db.open_pooled_conn().unwrap()).unwrap(); // SQLite has nothing in its own memory here
        assert_eq!(got.len(), ROWS as usize);
        assert!(asked.elapsed() < Duration::from_millis(1_500), "it asked the bucket: {:?}", asked.elapsed());
        server.silent.store(false, SeqCst);
    }
}

/// Our own `COMMIT` was refused, and it has arrived all the same. That's one commit more, so it's another version.
#[test]
fn a_refused_commit_that_has_arrived_can_be_read_after_the_look() {
    let objects = Objects::default();
    let server = Server::new("one more", &objects, &Default::default());
    let mut o = S3VfsOptions::new("silent/db");
    (o.sync_mode, o.flush_interval_ms) = (SyncMode::Batched, 0); // no refresh that would find it later
    let db = S3SqliteDb::open_with_store(server.clone(), o).unwrap();
    db.conn().busy_timeout(Duration::from_millis(300)).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES (1, 'x')").unwrap();
    db.flush().unwrap();
    server.fails.store(2, SeqCst);
    server.then_silent.store(true, SeqCst); // so `COMMIT` can't find it itself
    db.conn().execute(LARGE, [2]).unwrap_err();
    server.silent.store(false, SeqCst);
    until("it never looked", || db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok());
    assert_eq!(ids(db.conn()), [1, 2]);
    db.conn().execute("INSERT INTO t VALUES (3, 'x')", []).unwrap();
    db.flush().unwrap();
    assert_eq!(cold(&objects), [1, 2, 3]);
}

/// But not if somebody else has written. Our `COMMIT` for number N is refused, and another server writes N.
#[test]
fn a_page_that_others_have_changed_is_not_taken_from_memory() {
    let (objects, tag) = (Objects::default(), Arc::default());
    let (ours, theirs) = (Server::new("changed", &objects, &tag), Server::new("changed, theirs", &objects, &tag));
    let db = in_memory(&ours, true);
    ours.then_silent.store(true, SeqCst);
    ours.fails.store(1, SeqCst);
    db.conn().execute("UPDATE big SET v = 'refused' WHERE id < 100", []).unwrap_err();
    let mut o = S3VfsOptions::new("silent/db");
    o.sync_mode = SyncMode::Strict; // it doesn't ask for the lease
    let other = S3SqliteDb::open_with_store(theirs, o).unwrap();
    other.conn().execute("UPDATE big SET v = 'theirs' WHERE id BETWEEN 50 AND 120", []).unwrap();
    ours.silent.store(false, SeqCst);
    until("it never looked", || db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok());
    let got = values(&db.open_pooled_conn().unwrap()).unwrap();
    assert_eq!(got, cold_values(&objects));
    assert_eq!(got.iter().filter(|v| v.starts_with("theirs")).count(), 71);
}

/// The name of a file and the place in it don't prove anything. Our commit N is in memory, and another file has taken its name since, with
/// the same pages at the same places. That's what happens if a cleanup frees a number, or somebody replaces the database.
#[test]
fn another_file_under_the_same_name_is_not_taken_from_memory() {
    let (objects, tag) = (Objects::default(), Arc::new(AtomicU64::default()));
    let server = Server::new("same name", &objects, &tag);
    let db = in_memory(&server, true);
    let before = Objects::new(Mutex::new(objects.lock().unwrap().clone()));
    let change = |v: &str| format!("UPDATE big SET v = '{v}' WHERE id < 100");
    db.conn().execute(&change("ours"), []).unwrap();
    db.flush().unwrap();
    assert!(values(&db.open_pooled_conn().unwrap()).unwrap()[..99].iter().all(|v| v.starts_with("ours")));
    // The same change on the same version, only with other rows.
    let mut o = S3VfsOptions::new("silent/db");
    o.sync_mode = SyncMode::Strict;
    let other = S3SqliteDb::open_with_store(Server::new("a copy", &before, &tag), o).unwrap();
    other.conn().execute(&change("else"), []).unwrap();
    let name = format!("silent/db/ltx/{:016x}.ltx", db.current_txid());
    let (ours, theirs) = (objects.lock().unwrap()[&name].clone(), before.lock().unwrap()[&name].clone());
    assert!(ours.0.len() == theirs.0.len() && ours.0.len() > 200_000, "the same places, and too large to be fetched along");
    objects.lock().unwrap().insert(name, (theirs.0, tag.fetch_add(1, SeqCst) + 1));
    refused_and_looked(&server, &db, 2);
    let got = values(&db.open_pooled_conn().unwrap()).unwrap();
    assert_eq!(got, cold_values(&objects), "it shows rows of a commit that doesn't exist any more");
    assert!(got[..99].iter().all(|v| v.starts_with("else")));
}

/// Our `COMMIT` for number N was refused, and the same name holds somebody else's now: the same pages, the same length, other rows. The bucket
/// goes away right after the look. Whoever reads gets their rows or an error, and never ours, from no memory and no disk.
#[test]
fn after_the_look_nobody_reads_the_rows_of_a_refused_commit() {
    let (objects, tag) = (Objects::default(), Arc::default());
    for disk_cache in [false, true] {
        objects.lock().unwrap().clear();
        let server = Server::new(&format!("refused {disk_cache}"), &objects, &tag);
        drop(in_memory(&server, true));
        let dir = std::env::temp_dir().join(format!("silent-outage-{}", std::process::id()));
        let mut o = S3VfsOptions::new("silent/db");
        (o.sync_mode, o.write_lease, o.flush_interval_ms) = (SyncMode::Batched, true, 0);
        (o.auto_refresh_on_lock, o.refresh_interval_ms) = (true, 500);
        if disk_cache {
            (o.disk_cache_bytes, o.disk_cache_dir) = (64 << 20, Some(dir.clone()));
        }
        let db = S3SqliteDb::open_with_store(server.clone(), o).unwrap();
        db.conn().busy_timeout(Duration::from_millis(300)).unwrap();
        assert_eq!(values(db.conn()).unwrap().len(), ROWS as usize);
        let before = Objects::new(Mutex::new(objects.lock().unwrap().clone()));
        let change = |v: &str| format!("UPDATE big SET v = '{v}' WHERE id < 100");
        // It arrives, and nobody could tell.
        server.then_silent.store(true, SeqCst);
        server.fails.store(2, SeqCst);
        db.conn().execute(&change("ours"), []).unwrap_err();
        let mut o = S3VfsOptions::new("silent/db");
        o.sync_mode = SyncMode::Strict;
        let other = S3SqliteDb::open_with_store(Server::new("another copy", &before, &tag), o).unwrap();
        other.conn().execute(&change("else"), []).unwrap();
        let name = format!("silent/db/ltx/{:016x}.ltx", db.current_txid() + 1);
        let (ours, theirs) = (objects.lock().unwrap()[&name].clone(), before.lock().unwrap()[&name].clone());
        assert_eq!(ours.0.len(), theirs.0.len());
        objects.lock().unwrap().insert(name, (theirs.0, tag.fetch_add(1, SeqCst) + 1));
        server.silent.store(false, SeqCst);
        until("it never looked", || db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok());
        server.down.store(true, SeqCst);
        let c = db.open_pooled_conn().unwrap();
        let read = |id: i64| c.query_row("SELECT v FROM big WHERE id = ?1", [id], |r| r.get::<_, String>(0));
        for id in [1, 50, 99] {
            assert!(read(id).map_or(true, |v| v == "else"), "row {id}: {:?}", read(id));
        }
        assert!(read(140).map_or(true, |v| v == "first"), "{:?}", read(140));
        server.down.store(false, SeqCst);
        assert_eq!(values(&db.open_pooled_conn().unwrap()).unwrap(), cold_values(&objects));
        drop((c, db));
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// The database is deleted while such a `COMMIT` is in doubt. A look has answered that, so nobody waits for another one, and it can't write.
#[test]
fn a_database_that_was_deleted_meanwhile_does_not_hold_up_the_reads() {
    let objects = Objects::default();
    let server = Server::new("deleted", &objects, &Default::default());
    let db = in_memory(&server, true);
    server.then_silent.store(true, SeqCst);
    server.fails.store(1, SeqCst);
    db.conn().execute(LARGE, [2]).unwrap_err();
    objects.lock().unwrap().clear();
    server.silent.store(false, SeqCst);
    let c = db.open_pooled_conn().unwrap();
    let _ = values(&c); // it can wait for the look
    let asked = Instant::now();
    for _ in 0..20 {
        assert_eq!(values(&c).unwrap().len(), ROWS as usize);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(asked.elapsed() < Duration::from_secs(2), "20 reads took {:?}", asked.elapsed());
    let asked = Instant::now();
    assert!(db.conn().execute("INSERT INTO t VALUES (3, 'x')", []).is_err(), "it wrote on top of a database that is gone");
    assert!(asked.elapsed() < Duration::from_secs(3), "its limit is 300 ms: {:?}", asked.elapsed());
    assert!(!objects.lock().unwrap().keys().any(|key| key.contains("/ltx/")));
}

/// Another database under the same name, with as many commits.
fn replace(objects: &Objects, tag: &Arc<AtomicU64>, page_size: i64, rows: i64, v: &str, commits: u64, snapshot_at: u64) {
    objects.lock().unwrap().clear();
    let db = S3SqliteDb::open_with_store(Server::new("whoever replaces it", objects, tag), S3VfsOptions::new("silent/db")).unwrap();
    db.conn().execute_batch(&format!("PRAGMA page_size = {page_size}")).unwrap();
    assert_eq!(db.conn().query_row("PRAGMA page_size", [], |r| r.get(0)), Ok(page_size));
    db.conn().execute_batch("CREATE TABLE big (id INTEGER PRIMARY KEY, v TEXT, pad BLOB); CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)").unwrap();
    let sql = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1) INSERT INTO big SELECT i, ?2, zeroblob(?3) FROM n";
    db.conn().execute(sql, (rows, v, page_size * 85 / 100)).unwrap();
    while db.current_txid() < commits {
        db.conn().execute("INSERT INTO t (v) VALUES ('x')", []).unwrap();
        if db.current_txid() == snapshot_at {
            db.compact().unwrap();
        }
    }
}

/// Somebody replaces the database while the app runs, which nobody should do. What is in memory proves nothing then, however the app has found
/// out: also if a page that it has just needed came from the new one already.
#[test]
fn nobody_sees_rows_of_both_if_the_database_is_replaced() {
    let cases = [(4096, 150, 12, 5, true), (4096, 150, 6, 5, true), (4096, 150, 12, 5, false), (4096, 150, 12, 12, true), (65536, 30, 12, 5, false), (65536, 30, 12, 12, true)];
    for (page_size, rows, commits, snapshot_at, touches) in cases {
        let (objects, tag) = (Objects::default(), Arc::default());
        replace(&objects, &tag, page_size, rows, "old", 12, 0);
        let server = Server::new(&format!("replaced {page_size} {commits} {snapshot_at} {touches}"), &objects, &tag);
        let db = open_without_the_lease(&server);
        let of = |c: &Connection, id: i64| c.query_row("SELECT v FROM big WHERE id = ?1", [id], |r| r.get::<_, String>(0));
        (1..=rows / 2).for_each(|id| assert_eq!(of(db.conn(), id).unwrap(), "old"));
        let _: i64 = db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap(); // what the next `INSERT` needs
        replace(&objects, &tag, page_size, rows, "new", commits, snapshot_at);
        if touches {
            let _ = of(&db.open_pooled_conn().unwrap(), rows - 3);
        }
        server.fails.store(1, SeqCst);
        db.conn().execute("INSERT INTO t VALUES (99, zeroblob(400000))", []).unwrap_err();
        assert_eq!(server.fails.load(SeqCst), 0, "it was refused before its upload");
        until("it never looked", || db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok());
        assert_eq!(values(&db.open_pooled_conn().unwrap()).unwrap(), cold_values(&objects), "{page_size} {commits} {snapshot_at} {touches}");
    }
}

/// The app reads ahead in the background, and that answer comes when it has started over with another database, which has as many commits.
#[test]
fn a_page_that_was_read_ahead_and_comes_too_late_is_dropped() {
    for lease in [true, false] {
        let (objects, tag) = (Objects::default(), Arc::default());
        replace(&objects, &tag, 4096, 3_000, "old", 6, 6);
        let server = Arc::new(Server { name: format!("too late {lease}"), objects: objects.clone(), tag: tag.clone(), parallel: true, ..Default::default() });
        let mut o = S3VfsOptions::new("silent/db");
        (o.sync_mode, o.write_lease, o.flush_interval_ms) = (SyncMode::Batched, lease, 0);
        (o.auto_refresh_on_lock, o.refresh_interval_ms, o.cache_pages) = (true, 500, 8_000);
        let db = S3SqliteDb::open_with_store(server.clone(), o).unwrap();
        db.conn().busy_timeout(Duration::from_millis(300)).unwrap();
        *server.hold.lock().unwrap() = Some(std::thread::current().id());
        let mut ids = (1..=2_000).step_by(20);
        while server.held.load(SeqCst) == 0 {
            let id = ids.next().expect("it never read ahead");
            let _: i64 = db.conn().query_row("SELECT count(v) FROM big WHERE id BETWEEN ?1 AND ?1 + 19", [id], |r| r.get(0)).unwrap();
            std::thread::sleep(Duration::from_millis(15)); // or the scan is faster than the background
        }
        replace(&objects, &tag, 4096, 3_000, "new", 6, 6);
        server.fails.store(1, SeqCst);
        db.conn().execute("INSERT INTO t VALUES (99, zeroblob(400000))", []).unwrap_err();
        until("it never looked", || db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok());
        *server.hold.lock().unwrap() = None;
        std::thread::sleep(Duration::from_millis(300)); // now it arrives
        assert_eq!(values(&db.open_pooled_conn().unwrap()).unwrap(), cold_values(&objects), "lease: {lease}");
    }
}

/// The app cleans up in the background, and meanwhile somebody replaces the database. A snapshot with the right number is no proof: the new
/// database can have one at the same number, or the app has loaded the new one before its own cleanup comes to an end.
#[test]
fn a_snapshot_with_the_right_number_proves_nothing() {
    for (snapshot_at, looks_before) in [(12, false), (0, true)] {
        let (objects, tag) = (Objects::default(), Arc::default());
        replace(&objects, &tag, 4096, 150, "old", 11, 0);
        let server = Server::new(&format!("cleanup {snapshot_at}"), &objects, &tag);
        let mut o = S3VfsOptions::new("silent/db");
        (o.sync_mode, o.flush_interval_ms, o.auto_refresh_on_lock, o.refresh_interval_ms) = (SyncMode::Batched, 0, true, 500);
        (o.compact_every_txids, o.async_compact) = (12, true);
        let db = S3SqliteDb::open_with_store(server.clone(), o).unwrap();
        db.conn().busy_timeout(Duration::from_millis(300)).unwrap();
        assert_eq!(values(&db.open_pooled_conn().unwrap()).unwrap().len(), 150);
        server.hold_snapshot.store(true, SeqCst);
        db.conn().execute("INSERT INTO t (v) VALUES ('the twelfth')", []).unwrap();
        db.flush().unwrap();
        until("it never cleaned up", || server.held.load(SeqCst) > 0);
        replace(&objects, &tag, 4096, 150, "new", 12, snapshot_at);
        let refused = |id: i64| {
            server.fails.store(1, SeqCst);
            db.conn().execute("INSERT INTO t VALUES (?1, zeroblob(400000))", [id]).unwrap_err();
            assert_eq!(server.fails.load(SeqCst), 0, "it was refused before its upload");
            until("it never looked", || db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok());
        };
        if looks_before {
            refused(98);
            assert!(values(&db.open_pooled_conn().unwrap()).unwrap().iter().all(|v| v.starts_with("new")));
        }
        let cleanups = db.stats().compactions;
        server.hold_snapshot.store(false, SeqCst);
        until("its cleanup never ended", || db.stats().compactions > cleanups);
        refused(99);
        assert_eq!(values(&db.open_pooled_conn().unwrap()).unwrap(), cold_values(&objects), "{snapshot_at} {looks_before}");
    }
}

/// A bucket without ETags for commits. If somebody replaces the database, our own cleanup can't notice that a commit's file is another one, and
/// takes pages from it. So its snapshot proves nothing about what is in memory.
#[test]
fn without_etags_nothing_is_proven_also_after_a_cleanup_of_our_own() {
    let (objects, tag) = (Objects::default(), Arc::default());
    replace(&objects, &tag, 4096, 150, "old", 11, 0);
    let server = Arc::new(Server { name: "no tags".into(), objects: objects.clone(), tag: tag.clone(), no_tags: true, ..Default::default() });
    let db = open_without_the_lease(&server);
    assert_eq!(values(&db.open_pooled_conn().unwrap()).unwrap().len(), 150);
    replace(&objects, &tag, 4096, 150, "new", 11, 0);
    db.compact_and_gc().unwrap();
    refused_and_looked(&server, &db, 99);
    assert_eq!(values(&db.open_pooled_conn().unwrap()).unwrap(), cold_values(&objects));
}
