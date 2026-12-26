//! In batched mode a process can die, or shut down, while its last upload is still on its way. The
//! next process takes over the write lease and can't know about that upload. When it lands, it must not
//! cost the new process commits that it has already acknowledged. The same goes for a transaction that is
//! still open when the old process gives the lease back.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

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
    let network = Arc::new(Network::default());
    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = sync_mode;
    opts.write_lease = write_lease;
    opts.snapshot_chunk_pages = 32;
    opts.write_lease_ttl_ms = TTL_MS;
    opts.flush_interval_ms = 0;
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

/// The transaction is open when the lease is given back, and commits right before the first upload of the next
/// process, or only after its second commit. After `BEGIN IMMEDIATE`, the `COMMIT` asks for the lease once more.
/// After `BEGIN EXCLUSIVE` it doesn't, and uploads.
fn gives_the_lease_back_during_a_transaction(begin: &str, lands_first: bool) {
    let (bucket, old, _) = first_process();
    let writer = old.open_pooled_conn().unwrap();
    writer.busy_timeout(Duration::from_millis(300)).unwrap();
    writer.execute_batch(&format!("{begin}; INSERT INTO t VALUES('a')")).unwrap();
    old.release_write_lease();

    let (new, _) = start(&bucket, SyncMode::Batched);
    let (done, is_done) = mpsc::channel();
    // Uploaded, as every `COMMIT` is while the process shuts down.
    let commit = move || done.send(writer.execute_batch("COMMIT; PRAGMA litebucket_flush").is_ok()).unwrap();
    let mut said_ok = Vec::new();
    if lands_first {
        *bucket.before_put.lock().unwrap() = Some(Box::new(move |_| commit()));
        said_ok.extend(["b", "c"].into_iter().filter(|v| (0..10).any(|_| insert(&new, v).is_ok())));
        let _ = new.flush();
    } else {
        said_ok.extend(["b", "c"].into_iter().filter(|v| insert(&new, v).is_ok()));
        commit();
    }
    assert_eq!(said_ok, ["b", "c"], "the next process can write");
    if is_done.recv().unwrap() {
        said_ok.insert(0, "a");
    }
    let flushed = new.flush();
    assert_eq!(durable(&bucket), said_ok, "{begin}, lands first: {lands_first}. The flush of the next process said {flushed:?}");
}

#[test]
fn the_lease_is_given_back_during_a_transaction_that_commits_late() {
    gives_the_lease_back_during_a_transaction("BEGIN IMMEDIATE", false);
    gives_the_lease_back_during_a_transaction("BEGIN EXCLUSIVE", false);
}

#[test]
fn the_lease_is_given_back_during_a_transaction_that_commits_first() {
    gives_the_lease_back_during_a_transaction("BEGIN IMMEDIATE", true);
    gives_the_lease_back_during_a_transaction("BEGIN EXCLUSIVE", true);
}

/// The price: one upload before the first COMMIT returns, and none after a clean hand-over.
#[test]
fn only_the_first_commit_after_an_unclean_takeover_waits_for_its_upload() {
    let (clean, db, _) = first_process();
    drop(db);
    for (bucket, waits) in [(clean, 0), (killed_process(), 1)] {
        let (new, _) = start(&bucket, SyncMode::Batched);
        let before = bucket.ltx_puts.load(SeqCst);
        for v in ["b", "c", "d"] {
            insert(&new, v).unwrap();
            assert_eq!(bucket.ltx_puts.load(SeqCst) - before, waits, "{v}");
        }
    }
}
