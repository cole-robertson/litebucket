//! In batched mode a process can die, or shut down, while its last upload is still on its way. The
//! next process takes over the write lease and can't know about that upload. When it lands, it must not
//! cost the new process commits that it has already acknowledged.
//!
//! At the end: a process that comes back in the middle of a transaction, after another one has committed.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

type Hook = Box<dyn FnOnce(&Bucket) + Send>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    etags: AtomicUsize,
    ltx_puts: AtomicUsize,
    /// LTX PUTs without an answer. They are still on their way.
    late: Mutex<Vec<(String, Vec<u8>)>>,
    /// Run once, right before the next LTX PUT.
    before_put: Mutex<Option<Hook>>,
}

fn no_answer(what: &str) -> S3Error {
    S3Error::Status { status: 503, key: what.into(), body: "no answer".into() }
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }

    /// The oldest PUT under way arrives. Returns whether the bucket took it.
    fn arrive(&self) -> bool {
        let (key, body) = self.late.lock().unwrap().remove(0);
        self.put(&key, body, |there| there.is_none()).is_ok()
    }
}

/// What one process has to put up with.
#[derive(Default)]
struct Network {
    /// Its LTX PUTs get no answer.
    uploads_hang: AtomicBool,
    /// Nothing gets an answer.
    down: AtomicBool,
}

/// One process's way to the bucket.
struct Node {
    bucket: Arc<Bucket>,
    network: Arc<Network>,
}

impl Node {
    fn ask(&self, what: &str) -> Result<(), S3Error> {
        if self.network.down.load(SeqCst) {
            return Err(no_answer(what));
        }
        Ok(())
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.ask(key)?;
        let objects = self.bucket.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.ask(key)?;
        self.bucket.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if key.contains("/ltx/") {
            if self.network.uploads_hang.load(SeqCst) {
                self.bucket.late.lock().unwrap().push((key.into(), body));
                return Err(no_answer(key));
            }
            let hook = { self.bucket.before_put.lock().unwrap().take() };
            if let Some(hook) = hook {
                hook(&self.bucket);
            }
            self.bucket.ltx_puts.fetch_add(1, SeqCst);
        }
        self.ask(key)?;
        self.bucket.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.ask(key)?;
        self.bucket.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.ask(key)?;
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.ask(prefix)?;
        let objects = self.bucket.objects.lock().unwrap();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found
            .map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

const TTL_MS: i64 = 3_000;

fn start(bucket: &Arc<Bucket>, sync_mode: SyncMode) -> (S3SqliteDb, Arc<Network>) {
    start_with(bucket, sync_mode, sync_mode == SyncMode::Batched)
}

fn start_with(bucket: &Arc<Bucket>, sync_mode: SyncMode, write_lease: bool) -> (S3SqliteDb, Arc<Network>) {
    start_as(bucket, |opts| (opts.sync_mode, opts.write_lease) = (sync_mode, write_lease))
}

fn start_as(bucket: &Arc<Bucket>, set: impl Fn(&mut S3VfsOptions)) -> (S3SqliteDb, Arc<Network>) {
    let network = Arc::new(Network::default());
    let mut opts = S3VfsOptions::new("app");
    opts.snapshot_chunk_pages = 32;
    opts.write_lease_ttl_ms = TTL_MS;
    opts.flush_interval_ms = 0;
    set(&mut opts);
    let node = Node { bucket: Arc::clone(bucket), network: Arc::clone(&network) };
    let db = S3SqliteDb::open_with_store(Arc::new(node), opts).unwrap();
    db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
    (db, network)
}

fn first_process() -> (Arc<Bucket>, S3SqliteDb, Arc<Network>) {
    let bucket = Arc::new(Bucket::default());
    let (db, network) = start(&bucket, SyncMode::Batched);
    db.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    db.flush().unwrap();
    (bucket, db, network)
}

/// Its last upload is still on its way.
fn killed_process() -> Arc<Bucket> {
    let (bucket, db, network) = first_process();
    network.uploads_hang.store(true, SeqCst);
    insert(&db, "a").unwrap();
    db.flush().unwrap_err();
    network.down.store(true, SeqCst);
    db.set_simulated_sigstop(true);
    std::mem::forget(db);
    // Its lease runs out.
    std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 200));
    bucket
}

/// It closes the database and releases the lease, but its last upload is still on its way.
fn stopped_process() -> Arc<Bucket> {
    let (bucket, db, network) = first_process();
    network.uploads_hang.store(true, SeqCst);
    insert(&db, "a").unwrap();
    drop(db);
    bucket
}

fn insert(db: &S3SqliteDb, v: &str) -> Result<usize, String> {
    db.conn().execute("INSERT INTO t VALUES(?1)", [v]).map_err(|e| e.to_string())
}

/// What a process that starts now finds.
fn durable(bucket: &Arc<Bucket>) -> Vec<String> {
    let (db, _) = start(bucket, SyncMode::Strict);
    let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let mut stmt = db.conn().prepare("SELECT v FROM t ORDER BY v").unwrap();
    stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// The next process commits, the old upload lands, and the next process commits again.
fn lands_after_the_first_commit(bucket: Arc<Bucket>) {
    let (new, _) = start(&bucket, SyncMode::Batched);
    insert(&new, "b").unwrap();
    bucket.arrive();
    insert(&new, "c").unwrap();
    let flushed = new.flush();
    assert_eq!(durable(&bucket), ["b", "c"], "both were acknowledged. The flush said {flushed:?}");
}

/// The old upload lands just before the next process's first one.
fn lands_during_the_first_commit(bucket: Arc<Bucket>) {
    let (new, _) = start(&bucket, SyncMode::Batched);
    *bucket.before_put.lock().unwrap() = Some(Box::new(|b| assert!(b.arrive())));
    for v in ["b", "c"] {
        // The application tries again when it is told that a commit failed.
        assert!((0..10).any(|_| insert(&new, v).is_ok()), "{v} was never committed");
    }
    let flushed = new.flush();
    assert_eq!(durable(&bucket), ["a", "b", "c"], "all were acknowledged. The flush said {flushed:?}");
}

#[test]
fn killed_and_its_upload_lands_after_the_first_commit() {
    lands_after_the_first_commit(killed_process());
}

#[test]
fn killed_and_its_upload_lands_during_the_first_commit() {
    lands_during_the_first_commit(killed_process());
}

#[test]
fn stopped_and_its_upload_lands_after_the_first_commit() {
    lands_after_the_first_commit(stopped_process());
}

#[test]
fn stopped_and_its_upload_lands_during_the_first_commit() {
    lands_during_the_first_commit(stopped_process());
}

/// Nothing waits in the process that stops, but a commit it reported as failed is still on its way.
#[test]
fn stopped_after_a_failed_commit_that_lands_after_the_first_commit() {
    let (bucket, db, network) = first_process();
    network.uploads_hang.store(true, SeqCst);
    // Big enough to be uploaded at once.
    db.conn().execute("INSERT INTO t VALUES(hex(zeroblob(200000)))", []).unwrap_err();
    drop(db);
    lands_after_the_first_commit(bucket);
}

/// A process that took over, but wrote nothing, can't say that the old upload is settled either.
fn takes_the_lease_and_writes_nothing(bucket: &Arc<Bucket>) -> S3SqliteDb {
    let (db, _) = start(bucket, SyncMode::Batched);
    db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").unwrap();
    assert!(db.holds_write_lease());
    db
}

#[test]
fn killed_and_the_next_process_gives_the_lease_back_unused() {
    let bucket = killed_process();
    drop(takes_the_lease_and_writes_nothing(&bucket));
    lands_after_the_first_commit(bucket);
}

#[test]
fn killed_and_the_next_process_hands_the_lease_on_unused() {
    let bucket = killed_process();
    let _between = takes_the_lease_and_writes_nothing(&bucket);
    lands_after_the_first_commit(bucket);
}

/// What the old process is doing when it gives the lease back because it shuts down.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Busy {
    /// A `COMMIT` that uploads itself.
    Commit,
    /// The same, but it is larger than a snapshot chunk.
    LargeCommit,
}

/// The lease is given back while a `COMMIT` is about to upload. `lands_first`: before the first commit of the next
/// process, or only after its second one. One of the two gets the number, and the other one an error. Whatever
/// said OK is there in the end.
fn gives_the_lease_back_during_a_commit(busy: Busy, lands_first: bool) {
    let bucket = Arc::new(Bucket::default());
    let mode = if busy == Busy::Commit { SyncMode::Strict } else { SyncMode::Batched };
    let (old, _) = start_with(&bucket, mode, true);
    old.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    old.flush().unwrap();
    let writer = old.open_pooled_conn().unwrap();
    // About 100 pages, or one.
    let size = if busy == Busy::LargeCommit { 200_000 } else { 0 };
    let sql = format!("INSERT INTO t VALUES('a' || hex(zeroblob({size})))");
    let (at_the_upload, uploads) = mpsc::channel();
    let (go, may_go) = mpsc::channel::<()>();
    *bucket.before_put.lock().unwrap() = Some(Box::new(move |_| {
        at_the_upload.send(()).unwrap();
        let _ = may_go.recv();
    }));
    let commit = std::thread::spawn(move || writer.execute_batch(&sql).is_ok());
    uploads.recv().unwrap();
    old.release_write_lease();

    let (new, _) = start(&bucket, SyncMode::Batched);
    let mut said_ok = Vec::new();
    let landed = if lands_first {
        let (done, is_done) = mpsc::channel();
        *bucket.before_put.lock().unwrap() = Some(Box::new(move |_| {
            go.send(()).unwrap();
            done.send(commit.join().unwrap()).unwrap();
        }));
        // The application tries again when it is told that a commit failed.
        said_ok.extend(["b", "c"].into_iter().filter(|v| (0..10).any(|_| insert(&new, v).is_ok())));
        let _ = new.flush();
        is_done.recv().unwrap()
    } else {
        said_ok.extend(["b", "c"].into_iter().filter(|v| insert(&new, v).is_ok()));
        go.send(()).unwrap();
        commit.join().unwrap()
    };
    let flushed = new.flush();
    assert_eq!(said_ok, ["b", "c"], "the next process can write");
    if landed {
        said_ok.insert(0, "a");
    }
    assert_eq!(landed, lands_first, "one of the two gets an error");
    let there: Vec<String> = durable(&bucket).iter().map(|v| v[..1].into()).collect();
    assert_eq!(there, said_ok, "{busy:?} lands first: {lands_first}. The flush of the next process said {flushed:?}");
}

#[test]
fn the_lease_is_given_back_during_a_commit_that_lands_late() {
    gives_the_lease_back_during_a_commit(Busy::Commit, false);
}

#[test]
fn the_lease_is_given_back_during_a_commit_that_lands_first() {
    gives_the_lease_back_during_a_commit(Busy::Commit, true);
}

#[test]
fn the_lease_is_given_back_during_a_large_commit_that_lands_late() {
    gives_the_lease_back_during_a_commit(Busy::LargeCommit, false);
}

#[test]
fn the_lease_is_given_back_during_a_large_commit_that_lands_first() {
    gives_the_lease_back_during_a_commit(Busy::LargeCommit, true);
}

/// The price: the process before may not be gone, so each COMMIT waits for its own upload for ten seconds. After a clean hand-over, none does.
#[test]
fn after_an_unclean_takeover_each_commit_waits_for_its_upload() {
    let (clean, db, _) = first_process();
    drop(db);
    for (bucket, each) in [(clean, 0), (killed_process(), 1)] {
        let (new, _) = start(&bucket, SyncMode::Batched);
        let before = bucket.ltx_puts.load(SeqCst);
        for (n, v) in ["b", "c", "d"].into_iter().enumerate() {
            insert(&new, v).unwrap();
            assert_eq!(bucket.ltx_puts.load(SeqCst) - before, each * (n + 1), "{v}");
        }
    }
}

/// How long an app waits for a locked database here. Nobody may need that.
const WAITS_FOR: Duration = Duration::from_secs(20);

/// A process can't reach the bucket for a while, its write lease runs out, and another one commits.
fn another_commits(bucket: &Arc<Bucket>, network: &Network) {
    network.down.store(true, SeqCst);
    let (other, _) = start(bucket, SyncMode::Batched);
    insert(&other, "another process").unwrap();
    drop(other);
    network.down.store(false, SeqCst);
}

fn rows(db: &S3SqliteDb) -> Vec<String> {
    let reader = db.open_pooled_conn().unwrap();
    let mut stmt = reader.prepare("SELECT v FROM t ORDER BY v").unwrap();
    stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// It can never be saved, and has to say so at once: as long as SQLite keeps asking for the last lock, nobody else can use the database.
fn overtaken_in_a_transaction(sync_mode: SyncMode, large: bool, repeats: bool) {
    let bucket = Arc::new(Bucket::default());
    let (db, network) = start_with(&bucket, sync_mode, true);
    db.conn().execute_batch("CREATE TABLE t(v TEXT); INSERT INTO t VALUES ('old')").unwrap();
    db.flush().unwrap();
    let writer = db.open_pooled_conn().unwrap();
    writer.busy_timeout(WAITS_FOR).unwrap();
    writer.execute_batch("PRAGMA cache_size = 5; BEGIN IMMEDIATE; INSERT INTO t VALUES ('taken back')").unwrap();
    another_commits(&bucket, &network);

    let began = Instant::now();
    if large {
        // It doesn't fit into the cache, so SQLite writes pages out before the COMMIT.
        let many = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) SELECT hex(randomblob(500)) FROM n";
        writer.execute_batch(&format!("INSERT INTO t {many}")).unwrap();
    }
    let refused = writer.execute_batch("COMMIT").unwrap_err();
    assert!(began.elapsed() < WAITS_FOR / 2, "the database stood still for {:?}: {refused}", began.elapsed());
    assert_eq!(refused.sqlite_error_code(), Some(rusqlite::ErrorCode::DatabaseBusy), "{refused}");
    assert_eq!(rows(&db), ["old"], "others can read, although the app hasn't taken it back yet");
    for _ in 0..if repeats { 3 } else { 0 } {
        // Many apps do that after "locked". It must never say OK.
        let refused = writer.execute_batch("COMMIT").unwrap_err();
        assert_eq!(refused.sqlite_error_code(), Some(rusqlite::ErrorCode::DatabaseBusy), "{refused}");
    }
    assert!(began.elapsed() < WAITS_FOR / 2);
    writer.execute_batch("ROLLBACK").unwrap();
    assert_eq!(rows(&db), ["another process", "old"]);

    writer.execute("INSERT INTO t VALUES ('the next one')", []).unwrap();
    db.flush().unwrap();
    assert_eq!(durable(&bucket), ["another process", "old", "the next one"]);
}

#[test]
fn a_transaction_that_was_overtaken_does_not_block_the_database() {
    overtaken_in_a_transaction(SyncMode::Batched, false, false);
}

#[test]
fn a_transaction_that_was_overtaken_and_is_repeated_never_says_ok() {
    overtaken_in_a_transaction(SyncMode::Batched, false, true);
}

#[test]
fn a_strict_transaction_that_was_overtaken_does_not_block_the_database() {
    overtaken_in_a_transaction(SyncMode::Strict, false, false);
    overtaken_in_a_transaction(SyncMode::Strict, false, true);
}

#[test]
fn a_large_transaction_that_was_overtaken_does_not_block_the_database() {
    overtaken_in_a_transaction(SyncMode::Batched, true, false);
    overtaken_in_a_transaction(SyncMode::Batched, true, true);
}

/// The usual case: a single statement waits until a query ends, and is overtaken meanwhile.
#[test]
fn a_statement_that_was_overtaken_does_not_block_the_database() {
    let (bucket, db, network) = first_process();
    let conn = || {
        let conn = db.open_pooled_conn().unwrap();
        conn.busy_timeout(WAITS_FOR).unwrap();
        conn
    };
    insert(&db, "old").unwrap();
    db.flush().unwrap();
    let (writer, reader, probe) = (conn(), conn(), conn());
    probe.busy_timeout(Duration::ZERO).unwrap();
    let mut query = reader.prepare("SELECT v FROM t").unwrap();
    let mut open = query.query([]).unwrap();
    open.next().unwrap().unwrap();
    std::thread::scope(|s| {
        let writes = s.spawn(move || writer.execute("INSERT INTO t VALUES ('one statement')", []).map_err(|e| e.to_string()));
        // As soon as it waits for the query, nobody else may begin to read.
        while probe.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).is_ok() {
            std::thread::sleep(Duration::from_millis(5));
        }
        another_commits(&bucket, &network);
        let ended = Instant::now();
        drop(open);
        let refused = writes.join().unwrap().unwrap_err();
        assert!(ended.elapsed() < WAITS_FOR / 4, "the database stood still for {:?}: {refused}", ended.elapsed());
        assert_eq!(rows(&db), ["another process", "old"]);
    });
    insert(&db, "the next one").unwrap();
    db.flush().unwrap();
    assert_eq!(durable(&bucket), ["another process", "old", "the next one"]);
}

/// It notices that at its own upload of an earlier commit, in the middle of the next transaction.
#[test]
fn overtaken_with_a_commit_that_waits_does_not_block_the_database() {
    let (bucket, db, network) = first_process();
    let writer = db.open_pooled_conn().unwrap();
    writer.busy_timeout(WAITS_FOR).unwrap();
    insert(&db, "said ok, and is lost").unwrap();
    writer.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES ('taken back')").unwrap();
    another_commits(&bucket, &network);
    db.flush().unwrap_err();
    let began = Instant::now();
    let refused = writer.execute_batch("COMMIT").unwrap_err();
    assert!(began.elapsed() < WAITS_FOR / 2, "the database stood still for {:?}: {refused}", began.elapsed());
    writer.execute_batch("ROLLBACK; INSERT INTO t VALUES ('the next one')").unwrap();
    db.flush().unwrap();
    assert_eq!(durable(&bucket), ["another process", "the next one"]);
}

/// Two databases on one connection.
struct Two {
    buckets: [Arc<Bucket>; 2],
    networks: [Arc<Network>; 2],
    dbs: [S3SqliteDb; 2],
    conn: rusqlite::Connection,
}

const OURS: &str = "INSERT INTO main.t VALUES ('ours'); INSERT INTO other.t VALUES ('ours')";

impl Two {
    /// In batched mode, `at_once` uploads each commit before it says OK.
    fn new(sync_mode: SyncMode, at_once: bool) -> Self {
        let buckets = [(); 2].map(|()| Arc::new(Bucket::default()));
        let [(a, a_network), (b, b_network)] = [0, 1].map(|n| {
            start_as(&buckets[n], |opts| {
                (opts.sync_mode, opts.write_lease) = (sync_mode, true);
                if at_once {
                    opts.flush_max_pages = 1;
                }
            })
        });
        for db in [&a, &b] {
            db.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
            db.flush().unwrap();
        }
        let conn = a.open_pooled_conn().unwrap();
        conn.busy_timeout(WAITS_FOR).unwrap();
        conn.execute("ATTACH ?1 AS other", [b.conn().path().unwrap()]).unwrap();
        Two { buckets, networks: [a_network, b_network], dbs: [a, b], conn }
    }

    fn durable(&self) -> [Vec<String>; 2] {
        for db in &self.dbs {
            db.flush().unwrap();
        }
        self.buckets.each_ref().map(durable)
    }
}

/// One COMMIT over two databases, and the leases have run out before it. If somebody has written into one of them meanwhile, nothing of
/// it may be saved: also if the other one is all right, and wherever SQLite asks for the last lock first.
#[test]
fn a_transaction_over_two_databases_is_saved_as_a_whole_or_not_at_all() {
    #[derive(Clone, Copy, Debug)]
    struct Setup {
        sync_mode: SyncMode,
        at_once: bool,
        overtaken: [bool; 2],
        /// Writes so much that SQLite writes pages out before the COMMIT, and takes the last lock for that.
        large: Option<&'static str>,
        end: [&'static str; 2],
        locking: &'static str,
        /// Without a journal, SQLite rolls back in another way.
        journal: &'static str,
    }
    fn run(setup: Setup) {
        let Setup { sync_mode, at_once, overtaken, large, end: [begin, end], locking, journal } = setup;
        let two = Two::new(sync_mode, at_once);
        let c = &two.conn;
        for name in ["main", "other"] {
            c.query_row(&format!("PRAGMA {name}.journal_mode = {journal}"), [], |_| Ok(())).unwrap();
        }
        c.execute_batch(&format!("PRAGMA main.cache_size = 5; PRAGMA other.cache_size = 5; {begin}; {OURS}")).unwrap();
        two.networks.iter().for_each(|network| network.down.store(true, SeqCst));
        std::thread::scope(|s| {
            for n in [0, 1] {
                s.spawn(move || std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 200)));
                if overtaken[n] {
                    let (bucket, network) = (&two.buckets[n], &two.networks[n]);
                    s.spawn(move || another_commits(bucket, network));
                }
            }
        });
        two.networks.iter().for_each(|network| network.down.store(false, SeqCst));
        if locking == "EXCLUSIVE" {
            c.query_row("PRAGMA locking_mode = EXCLUSIVE", [], |_| Ok(())).unwrap();
        }
        let began = Instant::now();
        if let Some(name) = large {
            let many = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) SELECT hex(randomblob(500)) FROM n";
            c.execute_batch(&format!("CREATE TABLE {name}.large(v); INSERT INTO {name}.large {many}")).unwrap();
        }
        let nobody_wrote = overtaken == [false; 2];
        for _ in 0..if nobody_wrote { 1 } else { 4 } {
            let answer = c.execute_batch(end).map_err(|e| e.sqlite_error_code());
            assert_eq!(answer, if nobody_wrote { Ok(()) } else { Err(Some(rusqlite::ErrorCode::DatabaseBusy)) }, "{setup:?}");
        }
        assert!(began.elapsed() < WAITS_FOR / 2, "{setup:?}: the databases stood still for {:?}", began.elapsed());
        let expect = |rows: &[&'static str]| overtaken.map(|theirs| if theirs { [&["another process"], rows].concat() } else { rows.to_vec() });
        if nobody_wrote {
            assert_eq!(two.durable(), [["ours"]; 2], "{setup:?}");
            return;
        }
        c.execute_batch("ROLLBACK").unwrap();
        assert_eq!(two.durable(), expect(&[]), "{setup:?}: nothing was saved");
        if locking == "EXCLUSIVE" {
            // It keeps its locks, so it can't load what the others wrote. But it can still use the database that is all right.
            let healthy = if overtaken[0] { "other" } else { "main" };
            c.execute_batch(&format!("INSERT INTO {healthy}.t VALUES ('later')")).unwrap();
            return;
        }
        c.execute_batch(&format!("BEGIN; {OURS}; COMMIT")).unwrap();
        assert_eq!(two.durable(), expect(&["ours"]), "{setup:?}: running it again saves it once");
    }
    let modes = [(SyncMode::Batched, false), (SyncMode::Batched, true), (SyncMode::Strict, false)];
    let whose = [[false, false], [true, false], [false, true], [true, true]];
    let ends = [["BEGIN", "COMMIT"], ["SAVEPOINT s", "RELEASE s"]];
    let mut setups = vec![];
    for ((sync_mode, at_once), overtaken) in modes.into_iter().flat_map(|mode| whose.map(|w| (mode, w))) {
        let all = [None, Some("main"), Some("other")].into_iter().flat_map(|large| ends.map(|end| (large, end)));
        setups.extend(all.map(|(large, end)| Setup { sync_mode, at_once, overtaken, large, end, locking: "NORMAL", journal: "DELETE" }));
        let setup = Setup { sync_mode, at_once, overtaken, large: None, end: ends[0], locking: "NORMAL", journal: "OFF" };
        setups.push(setup);
        if overtaken[0] != overtaken[1] {
            setups.push(Setup { locking: "EXCLUSIVE", journal: "DELETE", ..setup });
        }
    }
    std::thread::scope(|s| setups.into_iter().map(|setup| s.spawn(move || run(setup))).collect::<Vec<_>>().into_iter().for_each(|run| run.join().unwrap()));
}

/// The lease of the second database runs out while the first one is uploaded. That alone changes nothing. If somebody writes into the second
/// one in exactly that time, nobody can take the first upload back: other processes may have read it already. But the answer says so.
#[test]
fn a_lease_that_runs_out_between_two_uploads_of_one_transaction() {
    for (sync_mode, somebody_writes) in [SyncMode::Batched, SyncMode::Strict].into_iter().flat_map(|mode| [false, true].map(|w| (mode, w))) {
        let what = format!("{sync_mode:?}, somebody writes: {somebody_writes}");
        let two = Two::new(sync_mode, true);
        two.conn.execute_batch(&format!("BEGIN; {OURS}")).unwrap();
        let (bucket, network) = (Arc::clone(&two.buckets[1]), Arc::clone(&two.networks[1]));
        *two.buckets[0].before_put.lock().unwrap() = Some(Box::new(move |_| {
            if somebody_writes {
                return another_commits(&bucket, &network);
            }
            network.down.store(true, SeqCst);
            std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 200));
            network.down.store(false, SeqCst);
        }));
        let answer = two.conn.execute_batch("COMMIT").map_err(|e| e.sqlite_error_code());
        assert!(two.conn.is_autocommit(), "{what}: the app must not go on with half of it");
        if somebody_writes {
            assert_eq!(answer, Err(Some(rusqlite::ErrorCode::SystemIoFailure)), "{what}");
            let said = litebucket_vfs::last_vfs_error().unwrap();
            assert!(said.contains("this database wasn't saved, but another one of the same COMMIT was"), "{what}: {said}");
            assert_eq!(two.durable(), [["ours"], ["another process"]], "{what}");
        } else {
            assert_eq!((answer, two.durable()), (Ok(()), [["ours"]; 2].map(|rows| rows.map(String::from).to_vec())), "{what}");
        }
    }
}
