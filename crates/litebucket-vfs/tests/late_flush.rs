//! Batched commits are acknowledged before they are uploaded. When the upload gets no answer, the
//! writer doesn't know whether it landed, and it can still land later. Its own upload must never
//! cost it the commits it acknowledged afterwards.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError};

type Hook = Box<dyn FnOnce(&Bucket) + Send>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    etags: AtomicUsize,
    /// While set, an LTX PUT gets no answer and stays on its way in `late`.
    silent: AtomicBool,
    late: Mutex<Vec<(String, Vec<u8>)>>,
    /// While set, nothing gets an answer. An LTX PUT lands all the same.
    outage: AtomicBool,
    /// Run once, right before the next LTX PUT, or right before the next look at an LTX.
    before_put: Mutex<Option<Hook>>,
    before_look: Mutex<Option<Hook>>,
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

    fn run(&self, hook: &Mutex<Option<Hook>>) {
        let hook = { hook.lock().unwrap().take() };
        if let Some(hook) = hook {
            hook(self);
        }
    }
}

/// `faulty`: whether this node sees the faults and runs the hooks.
struct Node {
    bucket: Arc<Bucket>,
    faulty: bool,
}

impl Node {
    fn ask(&self, what: &str) -> Result<(), S3Error> {
        if self.faulty && self.bucket.outage.load(SeqCst) {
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
        if self.faulty && key.contains("/ltx/") {
            self.bucket.run(&self.bucket.before_look);
        }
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
        if self.faulty && key.contains("/ltx/") {
            self.bucket.run(&self.bucket.before_put);
            if self.bucket.silent.load(SeqCst) {
                self.bucket.late.lock().unwrap().push((key.into(), body));
                return Err(no_answer(key));
            }
            let res = self.bucket.put(key, body, |there| there.is_none());
            return self.ask(key).and(res);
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

/// For every database with a background uploader. While more than four of a process wait for their upload,
/// `COMMIT` uploads by itself, and fails when S3 doesn't answer. These tests are about the other case.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(|e| e.into_inner())
}

/// `flush_every_ms`: 0 leaves flushing to the test, anything else starts the background uploader.
fn open(bucket: &Arc<Bucket>, faulty: bool, sync_mode: SyncMode, write_lease: bool, flush_every_ms: u64) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = sync_mode;
    opts.write_lease = write_lease;
    opts.write_lease_ttl_ms = TTL_MS;
    opts.flush_interval_ms = flush_every_ms;
    let db = S3SqliteDb::open_with_store(Arc::new(Node { bucket: Arc::clone(bucket), faulty }), opts).unwrap();
    db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
    db
}

fn writer(write_lease: bool, flush_every_ms: u64) -> (Arc<Bucket>, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let db = open(&bucket, true, SyncMode::Batched, write_lease, flush_every_ms);
    db.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    db.flush().unwrap();
    (bucket, db)
}

/// Acknowledged, not uploaded yet.
fn commit(db: &S3SqliteDb, v: &str) {
    db.conn().execute("INSERT INTO t VALUES(?1)", [v]).unwrap();
}

fn wait_until(what: &str, done: impl Fn() -> bool) {
    let started = std::time::Instant::now();
    while !done() {
        assert!(started.elapsed() < Duration::from_secs(20), "waited too long until {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn rows(db: &S3SqliteDb) -> Vec<String> {
    let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let mut stmt = db.conn().prepare("SELECT v FROM t ORDER BY v").unwrap();
    stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// What a node that starts now finds.
fn durable(bucket: &Arc<Bucket>) -> Vec<String> {
    rows(&open(bucket, false, SyncMode::Strict, false, 0))
}

#[test]
fn flush_that_lands_before_the_next_one_looks_for_it() {
    let (bucket, db) = writer(false, 0);
    bucket.silent.store(true, SeqCst);
    commit(&db, "a");
    db.flush().unwrap_err();
    bucket.silent.store(false, SeqCst);
    commit(&db, "b");
    assert!(bucket.arrive());
    db.flush().unwrap();
    assert_eq!(rows(&db), ["a", "b"]);
    assert_eq!(durable(&bucket), ["a", "b"]);
}

#[test]
fn flush_that_lands_after_the_next_one_looked_for_it() {
    let (bucket, db) = writer(false, 0);
    bucket.silent.store(true, SeqCst);
    commit(&db, "a");
    db.flush().unwrap_err();
    bucket.silent.store(false, SeqCst);
    commit(&db, "b");
    *bucket.before_put.lock().unwrap() = Some(Box::new(|b| assert!(b.arrive())));
    db.flush().unwrap();
    assert!(!db.was_fenced(), "our own upload is no rival");
    assert_eq!(rows(&db), ["a", "b"]);
    assert_eq!(durable(&bucket), ["a", "b"]);
}

#[test]
fn flush_that_lands_after_a_later_one_failed_too() {
    let (bucket, db) = writer(false, 0);
    bucket.silent.store(true, SeqCst);
    commit(&db, "a");
    db.flush().unwrap_err();
    commit(&db, "b");
    db.flush().unwrap_err();
    bucket.silent.store(false, SeqCst);
    assert!(bucket.arrive(), "the older flush, without b");
    db.flush().unwrap();
    assert_eq!(rows(&db), ["a", "b"]);
    assert_eq!(durable(&bucket), ["a", "b"]);
}

/// An application that only commits, with the background uploader doing the rest. Returns what each
/// call told it about the last commit, and what is in the bucket at the end.
fn application_that_only_commits(write_lease: bool) -> (Result<usize, String>, Vec<String>) {
    let _alone = alone();
    let (bucket, db) = writer(write_lease, 50);
    bucket.silent.store(true, SeqCst);
    commit(&db, "a");
    wait_until("the uploader gave up on a", || !bucket.late.lock().unwrap().is_empty());
    // The uploader looks for its flush, finds nothing, and sends the next one. Now the first lands.
    *bucket.before_put.lock().unwrap() = Some(Box::new(|b| {
        assert!(b.arrive());
        b.silent.store(false, SeqCst);
    }));
    commit(&db, "b");
    wait_until("the uploader tried again", || bucket.before_put.lock().unwrap().is_none());
    let last = db.conn().execute("INSERT INTO t VALUES('c')", []).map_err(|e| e.to_string());
    let _ = db.flush();
    (last, durable(&bucket))
}

#[test]
fn application_with_the_write_lease_keeps_every_commit() {
    let (last, there) = application_that_only_commits(true);
    assert_eq!((last, there), (Ok(1), vec!["a".into(), "b".into(), "c".into()]));
}

#[test]
fn application_without_the_write_lease_keeps_every_commit() {
    let (last, there) = application_that_only_commits(false);
    assert_eq!((last, there), (Ok(1), vec!["a".into(), "b".into(), "c".into()]));
}

/// The flush landed, but its answer was lost, and the lease ran out before the next write.
#[test]
fn flush_without_an_answer_and_then_the_lease_runs_out() {
    let _alone = alone();
    let (bucket, db) = writer(true, 50);
    let frames = || bucket.objects.lock().unwrap().keys().filter(|key| key.contains("/ltx/")).count();
    let before = frames();
    bucket.outage.store(true, SeqCst);
    commit(&db, "a");
    wait_until("a landed", || frames() > before);
    commit(&db, "b");
    std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 500));
    bucket.outage.store(false, SeqCst);
    commit(&db, "c");
    db.flush().unwrap();
    assert_eq!(rows(&db), ["a", "b", "c"]);
    assert_eq!(durable(&bucket), ["a", "b", "c"]);
}

/// A big transaction is uploaded before COMMIT returns. This one was reported as failed, and lands
/// after a later commit was acknowledged. (Without the write lease the writer stays locked after such
/// a failure, so there is no later commit.)
#[test]
fn failed_big_commit_that_lands_after_a_later_commit() {
    let (bucket, db) = writer(true, 0);
    db.conn().busy_timeout(Duration::from_millis(500)).unwrap();
    bucket.silent.store(true, SeqCst);
    db.conn().execute("INSERT INTO t VALUES(hex(zeroblob(200000)))", []).unwrap_err();
    bucket.silent.store(false, SeqCst);
    // The application tries again when it is told that a commit failed.
    let acknowledged = |v: &str| {
        let told = (0..10).any(|_| db.conn().execute("INSERT INTO t VALUES(?1)", [v]).is_ok());
        assert!(told, "{v} was never committed");
    };
    acknowledged("b");
    bucket.arrive();
    acknowledged("c");
    let flushed = db.flush();
    let there: Vec<String> = durable(&bucket).into_iter().filter(|v| v.len() == 1).collect();
    assert_eq!(there, ["b", "c"], "both were acknowledged. The flush said {flushed:?}");
}

#[test]
fn rival_that_takes_the_txid_after_a_flush_without_an_answer_still_fences() {
    for before_look in [true, false] {
        let (bucket, db) = writer(false, 0);
        bucket.silent.store(true, SeqCst);
        commit(&db, "a");
        db.flush().unwrap_err();
        bucket.silent.store(false, SeqCst);
        let shared = Arc::clone(&bucket);
        let rival: Hook = Box::new(move |_| commit(&open(&shared, false, SyncMode::Strict, false, 0), "rival"));
        let when = if before_look { &bucket.before_look } else { &bucket.before_put };
        *when.lock().unwrap() = Some(rival);
        db.flush().unwrap_err();
        assert!(db.was_fenced(), "before_look={before_look}");
        assert!(!bucket.arrive(), "before_look={before_look}: the rival has the txid");
        assert_eq!(durable(&bucket), ["rival"], "before_look={before_look}");
    }
}

/// Catching up is refused while commits wait here, and they wait until their upload is settled. The
/// two must not wait for each other. `litebucket_catch_up` leaves the upload to the background,
/// `S3SqliteDb::catch_up` does it itself.
fn catch_up_while_a_flush_has_no_answer(pragma: bool, write_lease: bool, end: End) {
    let what = format!("pragma={pragma} write_lease={write_lease} end={end:?}");
    let _alone = pragma.then(alone);
    let (bucket, mut db) = writer(write_lease, if pragma { 50 } else { 0 });
    let catch_up = |db: &mut S3SqliteDb| match pragma {
        true => db.conn().execute_batch("PRAGMA litebucket_catch_up").map_err(|e| e.to_string()),
        false => db.catch_up().map(drop).map_err(|e| e.to_string()),
    };
    let no_answer = if end == End::BucketIsBack { &bucket.outage } else { &bucket.silent };
    no_answer.store(true, SeqCst);
    commit(&db, "a");
    if pragma {
        std::thread::sleep(Duration::from_millis(200));
    } else {
        db.flush().unwrap_err();
    }
    commit(&db, "b");
    // It says no, soon, and the application goes on reading and writing.
    for _ in 0..3 {
        let asked = std::time::Instant::now();
        catch_up(&mut db).expect_err(&what);
        assert!(asked.elapsed() < Duration::from_secs(5), "{what}: took {:?}", asked.elapsed());
        assert_eq!(rows(&db), ["a", "b"], "{what}");
    }
    commit(&db, "c");

    let expected: &[&str] = match end {
        End::OursLands => {
            assert!(bucket.arrive(), "{what}");
            &["a", "b", "c"]
        }
        End::RivalWasFirst => {
            commit(&open(&bucket, false, SyncMode::Strict, false, 0), "rival");
            assert!(!bucket.arrive(), "{what}");
            &["rival"]
        }
        End::NothingLands | End::BucketIsBack => &["a", "b", "c"],
    };
    no_answer.store(false, SeqCst);
    let started = std::time::Instant::now();
    let mut told = Vec::new();
    while let Err(e) = catch_up(&mut db) {
        told.push(e);
        assert!(started.elapsed() < Duration::from_secs(20), "{what}: still blocked: {told:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(rows(&db), expected, "{what}: {told:?}");
    assert_eq!(durable(&bucket), expected, "{what}: {told:?}");
    if !pragma {
        // Rust hears of the loss once, and of nothing else.
        let lost = usize::from(end == End::RivalWasFirst);
        assert_eq!(told.len(), lost, "{what}: {told:?}");
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    OursLands,
    RivalWasFirst,
    NothingLands,
    /// Every request failed in between, and the upload had landed all the same.
    BucketIsBack,
}

#[test]
fn catching_up_and_an_unanswered_flush_do_not_block_each_other() {
    std::thread::scope(|s| {
        for pragma in [true, false] {
            for write_lease in [true, false] {
                for end in [End::OursLands, End::RivalWasFirst, End::NothingLands, End::BucketIsBack] {
                    s.spawn(move || catch_up_while_a_flush_has_no_answer(pragma, write_lease, end));
                }
            }
        }
    });
}

/// Both fixes together. The older of two unanswered flushes lands. That says nothing about the commit
/// that only the newer one had, and a rival takes that one's txid.
#[test]
fn older_flush_that_lands_does_not_vouch_for_a_newer_commit() {
    let (bucket, db) = writer(false, 0);
    bucket.silent.store(true, SeqCst);
    commit(&db, "a");
    db.flush().unwrap_err();
    commit(&db, "b");
    db.flush().unwrap_err();
    assert!(bucket.arrive(), "a, without b");
    db.flush().unwrap_err();
    bucket.silent.store(false, SeqCst);
    commit(&open(&bucket, false, SyncMode::Strict, false, 0), "rival");
    db.flush().unwrap_err();
    db.conn().execute_batch("PRAGMA litebucket_flush").expect_err("b is lost, and the flush must say so");
    assert_eq!(durable(&bucket), ["a", "rival"]);
}

/// As Rails and Laravel open it. `flush_every_ms`: 0 leaves the flush to the test.
fn server(bucket: &Arc<Bucket>, faulty: bool, flush_every_ms: u64) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = SyncMode::Batched;
    opts.write_lease = true;
    opts.write_lease_ttl_ms = TTL_MS;
    opts.flush_interval_ms = flush_every_ms;
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 500;
    let db = S3SqliteDb::open_with_store(Arc::new(Node { bucket: Arc::clone(bucket), faulty }), opts).unwrap();
    db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
    db
}

/// S3 answers nothing, but the upload of `a` arrives. Then the lease runs out, another server takes over and
/// writes on top of it, and S3 is back. `gone` is never uploaded.
fn taken_over_during_an_outage(flush_every_ms: u64, gone: bool) -> (Arc<Bucket>, S3SqliteDb, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let db = server(&bucket, true, flush_every_ms);
    db.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    db.flush().unwrap();
    let frames = || bucket.objects.lock().unwrap().keys().filter(|key| key.contains("/ltx/")).count();
    let before = frames();
    bucket.outage.store(true, SeqCst);
    commit(&db, "a");
    if flush_every_ms == 0 {
        db.flush().unwrap_err();
    }
    wait_until("a landed", || frames() > before);
    if gone {
        commit(&db, "gone");
    }
    std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 500));
    let other = server(&bucket, false, flush_every_ms);
    commit(&other, "b");
    other.flush().unwrap();
    bucket.outage.store(false, SeqCst);
    (bucket, db, other)
}

/// An application that hears of a loss writes again. So nobody may hear of one when nothing is lost.
#[test]
fn no_loss_is_reported_when_the_upload_had_landed() {
    let (bucket, db, _other) = taken_over_during_an_outage(0, false);
    db.flush().expect("nothing is lost");
    commit(&db, "c");
    db.flush().unwrap();
    assert_eq!(durable(&bucket), ["a", "b", "c"]);
}

/// The background uploader finds out first, and the application hears of it from its next flush.
#[test]
fn no_loss_is_reported_when_the_uploader_finds_out_that_it_had_landed() {
    let _alone = alone();
    let (bucket, db, _other) = taken_over_during_an_outage(50, false);
    commit(&db, "c");
    db.flush().expect("nothing is lost");
    assert_eq!(durable(&bucket), ["a", "b", "c"]);
}

#[test]
fn a_newer_commit_that_is_gone_is_still_reported() {
    let _alone = alone();
    for flush_every_ms in [0, 50] {
        let (bucket, db, _other) = taken_over_during_an_outage(flush_every_ms, true);
        assert!(matches!(db.flush(), Err(VfsError::Fenced)), "flush_every_ms={flush_every_ms}");
        commit(&db, "c");
        db.flush().unwrap();
        assert_eq!(durable(&bucket), ["a", "b", "c"]);
    }
}
