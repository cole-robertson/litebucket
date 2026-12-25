//! A commit PUT that arrives after its client gave up on it. Whether a commit landed is decided by what
//! is in the bucket: the same bytes mean success, other bytes mean that a rival has the txid.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

type Hook = Box<dyn FnOnce(&Bucket) + Send>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    etags: AtomicUsize,
    /// While set, clients give up on every LTX PUT, which stays on its way in `late`.
    silent: AtomicBool,
    late: Mutex<Vec<(String, Vec<u8>)>>,
    /// While set, a look at an LTX gets no answer.
    deaf: AtomicBool,
    ltx_puts: AtomicUsize,
    /// Run once, right before the next LTX PUT, or right before the next look at an LTX.
    before_put: Mutex<Option<Hook>>,
    before_look: Mutex<Option<Hook>>,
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

    fn arrive_all(&self) -> Vec<bool> {
        let under_way = self.late.lock().unwrap().len();
        (0..under_way).map(|_| self.arrive()).collect()
    }

    fn go_silent(&self, silent: bool) {
        self.silent.store(silent, SeqCst);
    }

    fn look(&self, key: &str) -> Result<(), S3Error> {
        if key.contains("/ltx/") {
            let hook = { self.before_look.lock().unwrap().take() };
            if let Some(hook) = hook {
                hook(self);
            }
            if self.deaf.load(SeqCst) {
                return Err(S3Error::TimedOut { what: format!("GET {key}"), after_ms: 0 });
            }
        }
        Ok(())
    }
}

/// `faulty`: whether this node sees the silent spells and runs the hooks.
struct Node {
    bucket: Arc<Bucket>,
    faulty: bool,
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        if self.faulty {
            self.bucket.look(key)?;
        }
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
        self.bucket.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.faulty && key.contains("/ltx/") {
            let hook = { self.bucket.before_put.lock().unwrap().take() };
            if let Some(hook) = hook {
                hook(&self.bucket);
            }
            self.bucket.ltx_puts.fetch_add(1, SeqCst);
            if self.bucket.silent.load(SeqCst) {
                self.bucket.late.lock().unwrap().push((key.into(), body));
                return Err(S3Error::TimedOut { what: format!("PUT {key}"), after_ms: 0 });
            }
        }
        self.bucket.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.bucket.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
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

fn open(bucket: &Arc<Bucket>, faulty: bool, sync_mode: SyncMode) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = sync_mode;
    opts.flush_interval_ms = 0;
    opts.flush_max_pages = 1_000;
    let node = Node { bucket: Arc::clone(bucket), faulty };
    S3SqliteDb::open_with_store(Arc::new(node), opts).unwrap()
}

fn writer(sync_mode: SyncMode) -> (Arc<Bucket>, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let db = open(&bucket, true, sync_mode);
    db.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    db.flush().unwrap();
    bucket.ltx_puts.store(0, SeqCst);
    (bucket, db)
}

/// Commits one row and gets it into the bucket.
fn commit(db: &S3SqliteDb, v: &str) -> Result<(), String> {
    db.conn().execute("INSERT INTO t VALUES(?1)", [v]).map_err(|e| e.to_string())?;
    db.flush().map(drop).map_err(|e| e.to_string())
}

fn rows(db: &S3SqliteDb) -> Vec<String> {
    let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let mut stmt = db.conn().prepare("SELECT v FROM t ORDER BY v").unwrap();
    stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// What a node that starts now finds.
fn durable(bucket: &Arc<Bucket>) -> Vec<String> {
    rows(&open(bucket, false, SyncMode::Strict))
}

/// Another node commits one row at the next txid.
fn rival_commits(bucket: &Arc<Bucket>) -> Hook {
    let bucket = Arc::clone(bucket);
    Box::new(move |_| commit(&open(&bucket, false, SyncMode::Strict), "rival").unwrap())
}

const MODES: [SyncMode; 2] = [SyncMode::Strict, SyncMode::Batched];

/// The first PUT goes silent, the next ones work.
fn one_silent_put(bucket: &Bucket) {
    bucket.go_silent(true);
    *bucket.before_look.lock().unwrap() = Some(Box::new(|b| b.go_silent(false)));
}

#[test]
fn late_put_that_arrives_before_the_check_is_the_commit() {
    for mode in MODES {
        let (bucket, db) = writer(mode);
        bucket.go_silent(true);
        *bucket.before_look.lock().unwrap() = Some(Box::new(|b| {
            b.go_silent(false);
            assert_eq!(b.arrive_all(), [true]);
        }));
        commit(&db, "a").unwrap();
        assert_eq!(bucket.ltx_puts.load(SeqCst), 1, "{mode:?}: it landed, so nothing is sent again");
        commit(&db, "b").unwrap();
        assert!(!db.was_fenced(), "{mode:?}");
        assert_eq!(rows(&db), ["a", "b"], "{mode:?}");
        assert_eq!(durable(&bucket), ["a", "b"], "{mode:?}");
    }
}

#[test]
fn late_put_that_arrives_between_the_check_and_the_second_put_is_the_commit() {
    for mode in MODES {
        let (bucket, db) = writer(mode);
        one_silent_put(&bucket);
        // Armed by the first PUT, so that it runs before the second.
        *bucket.before_put.lock().unwrap() = Some(Box::new(|b| {
            *b.before_put.lock().unwrap() = Some(Box::new(|b| assert_eq!(b.arrive_all(), [true])));
        }));
        commit(&db, "a").unwrap();
        assert_eq!(bucket.ltx_puts.load(SeqCst), 2, "{mode:?}");
        commit(&db, "b").unwrap();
        assert!(!db.was_fenced(), "{mode:?}: our own PUT must not fence us");
        assert_eq!(rows(&db), ["a", "b"], "{mode:?}");
        assert_eq!(durable(&bucket), ["a", "b"], "{mode:?}");
    }
}

#[test]
fn late_put_that_arrives_after_the_second_put_changes_nothing() {
    for mode in MODES {
        let (bucket, db) = writer(mode);
        one_silent_put(&bucket);
        commit(&db, "a").unwrap();
        assert_eq!(bucket.arrive_all(), [false], "{mode:?}: the txid is taken");
        commit(&db, "b").unwrap();
        assert!(!db.was_fenced(), "{mode:?}");
        assert_eq!(rows(&db), ["a", "b"], "{mode:?}");
        assert_eq!(durable(&bucket), ["a", "b"], "{mode:?}");
    }
}

#[test]
fn rival_that_takes_the_txid_while_our_put_is_late_wins() {
    for mode in MODES {
        // Before the check, and between the check and the second PUT.
        for before_check in [true, false] {
            let (bucket, mut db) = writer(mode);
            one_silent_put(&bucket);
            let rival = rival_commits(&bucket);
            if before_check {
                *bucket.before_look.lock().unwrap() = Some(Box::new(|b| {
                    b.go_silent(false);
                    rival(b);
                }));
            } else {
                *bucket.before_put.lock().unwrap() =
                    Some(Box::new(|b| *b.before_put.lock().unwrap() = Some(rival)));
            }
            commit(&db, "ours").unwrap_err();
            assert!(db.was_fenced(), "{mode:?}");
            assert_eq!(bucket.arrive_all(), [false], "{mode:?}: the rival has the txid");
            assert_eq!(durable(&bucket), ["rival"], "{mode:?}");

            let _ = db.catch_up();
            commit(&db, "again").unwrap();
            assert_eq!(rows(&db), ["again", "rival"], "{mode:?}");
            assert_eq!(durable(&bucket), ["again", "rival"], "{mode:?}");
        }
    }
}

/// The commit was reported as failed, so its outcome is open: it may be there, whole, or not at all.
#[test]
fn strict_put_that_arrives_after_its_commit_failed_fences_the_next_commit() {
    let (bucket, mut db) = writer(SyncMode::Strict);
    bucket.go_silent(true);
    commit(&db, "a").unwrap_err();
    bucket.go_silent(false);
    assert_eq!(bucket.arrive_all(), [true, false, false, false]);

    commit(&db, "b").unwrap_err();
    let _ = db.catch_up();
    assert_eq!(rows(&db), ["a"], "the late commit is there, once");
    commit(&db, "b").unwrap();
    assert_eq!(durable(&bucket), ["a", "b"]);
}

#[test]
fn strict_put_that_arrives_behind_a_snapshot_is_ignored() {
    let (bucket, mut db) = writer(SyncMode::Strict);
    bucket.go_silent(true);
    commit(&db, "lost").unwrap_err();
    bucket.go_silent(false);

    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = SyncMode::Strict;
    opts.retain_txids = 0;
    let node = Node { bucket: Arc::clone(&bucket), faulty: false };
    let rival = S3SqliteDb::open_with_store(Arc::new(node), opts).unwrap();
    commit(&rival, "r1").unwrap();
    commit(&rival, "r2").unwrap();
    rival.compact_and_gc().unwrap();
    let freed = bucket.arrive_all();
    assert!(freed[0], "compaction freed the txid, so the bucket takes the late PUT: {freed:?}");

    assert_eq!(durable(&bucket), ["r1", "r2"]);
    commit(&rival, "r3").unwrap();
    assert_eq!(durable(&bucket), ["r1", "r2", "r3"]);
    let _ = commit(&db, "x");
    let _ = db.catch_up();
    assert_eq!(rows(&db), ["r1", "r2", "r3"]);
}

/// Batched commits are acknowledged before they are uploaded, so a flush that is only late must not
/// cost the commits that came after it.
#[test]
fn batched_flush_that_arrives_after_it_failed_keeps_newer_commits() {
    // Before the next flush looks for it, and between that look and its PUT.
    for before_look in [true, false] {
        let (bucket, db) = writer(SyncMode::Batched);
        bucket.go_silent(true);
        commit(&db, "a").unwrap_err();
        bucket.go_silent(false);
        db.conn().execute("INSERT INTO t VALUES('b')", []).unwrap();
        let arrive: Hook = Box::new(|b| assert!(b.arrive()));
        let when = if before_look { &bucket.before_look } else { &bucket.before_put };
        *when.lock().unwrap() = Some(arrive);
        commit(&db, "c").unwrap();
        assert!(!db.was_fenced(), "before_look={before_look}");
        assert_eq!(rows(&db), ["a", "b", "c"], "before_look={before_look}");
        assert_eq!(durable(&bucket), ["a", "b", "c"], "before_look={before_look}");
    }
}

#[test]
fn batched_flush_that_arrives_after_a_later_one_failed_too_keeps_newer_commits() {
    let (bucket, db) = writer(SyncMode::Batched);
    bucket.go_silent(true);
    commit(&db, "a").unwrap_err();
    commit(&db, "b").unwrap_err();
    bucket.go_silent(false);
    assert!(bucket.arrive(), "the older flush, without b");
    db.flush().unwrap();
    assert!(!db.was_fenced());
    assert_eq!(rows(&db), ["a", "b"]);
    assert_eq!(durable(&bucket), ["a", "b"]);
}

#[test]
fn batched_flush_is_fenced_when_a_rival_took_the_txid_after_it_failed() {
    for before_look in [true, false] {
        let (bucket, db) = writer(SyncMode::Batched);
        bucket.go_silent(true);
        commit(&db, "a").unwrap_err();
        bucket.go_silent(false);
        let when = if before_look { &bucket.before_look } else { &bucket.before_put };
        *when.lock().unwrap() = Some(rival_commits(&bucket));
        db.flush().unwrap_err();
        assert!(db.was_fenced(), "before_look={before_look}");
        assert!(bucket.arrive_all().iter().all(|taken| !taken), "before_look={before_look}");
        assert_eq!(durable(&bucket), ["rival"], "before_look={before_look}");
    }
}

/// Our PUT landed, the ones after it get a 412, and nobody can say who has the txid.
#[test]
fn batched_flush_with_an_unexplained_412_is_not_a_fence() {
    let (bucket, db) = writer(SyncMode::Batched);
    bucket.go_silent(true);
    bucket.deaf.store(true, SeqCst);
    *bucket.before_put.lock().unwrap() = Some(Box::new(|b| {
        *b.before_put.lock().unwrap() = Some(Box::new(|b| {
            b.go_silent(false);
            assert_eq!(b.arrive_all(), [true]);
        }));
    }));
    commit(&db, "a").unwrap_err();
    assert!(!db.was_fenced());
    bucket.deaf.store(false, SeqCst);
    commit(&db, "b").unwrap();
    assert!(!db.was_fenced());
    assert_eq!(rows(&db), ["a", "b"]);
    assert_eq!(durable(&bucket), ["a", "b"]);
}
