//! A holds the write lease and stands still for so long that it is over for everybody else, but its own clock doesn't
//! say so. Meanwhile, B has written on. Or B never uses the lease. Whatever A confirms after that must be in the
//! bucket, or its next flush says that it is lost.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicUsize,
}

/// The request, a way to say that it is there, and one to let it go on.
type Hold = (String, Sender<()>, Receiver<()>);

/// One process's way to the bucket.
#[derive(Default)]
struct Node {
    bucket: Arc<Bucket>,
    /// It gets no answer about the lease: that is still on its way.
    lease_is_silent: Mutex<bool>,
    hold: Mutex<Option<Hold>>,
}

impl Node {
    fn new(bucket: &Arc<Bucket>) -> Arc<Self> {
        Arc::new(Self { bucket: Arc::clone(bucket), ..Default::default() })
    }
    fn hold(&self, what: String) -> (Receiver<()>, Sender<()>) {
        let ((there, is_there), (go_on, may_go_on)) = (channel(), channel());
        *self.hold.lock().unwrap() = Some((what, there, may_go_on));
        (is_there, go_on)
    }
    fn ask(&self, what: &str, key: &str) -> Result<(), S3Error> {
        let asked = format!("{what} {key}");
        let held = self.hold.lock().unwrap().take_if(|(which, ..)| *which == asked);
        if let Some((_, there, go_on)) = held {
            there.send(()).unwrap();
            go_on.recv().unwrap();
        }
        if key.ends_with("write_lock.json") && *self.lease_is_silent.lock().unwrap() {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "no answer".into() });
        }
        Ok(())
    }
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        self.ask("put", key)?;
        let mut objects = self.bucket.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, e)| e.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.bucket.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.ask("get", key)?;
        let objects = self.bucket.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.ask("delete", key)?;
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.ask("list", prefix)?;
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

fn open(node: &Arc<Node>, set: impl FnOnce(&mut S3VfsOptions)) -> S3SqliteDb {
    let mut o = S3VfsOptions::new("app");
    o.disk_cache_bytes = 0;
    set(&mut o);
    let db = S3SqliteDb::open_with_store(node.clone(), o).unwrap();
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    db
}

fn insert(db: &S3SqliteDb, v: &str) -> rusqlite::Result<usize> {
    db.conn().execute("INSERT INTO t (v) VALUES (?1)", [v])
}

/// Everything that a new process reads.
fn durable(bucket: &Arc<Bucket>) -> Vec<String> {
    let db = open(&Node::new(bucket), |_| ());
    assert_eq!(db.conn().query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");
    let mut rows = db.conn().prepare("SELECT v FROM t ORDER BY id").unwrap();
    rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// When B writes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum When {
    /// While A has a transaction open.
    BeforeCommit,
    /// A's commit has been confirmed, and waits for its upload.
    BeforeUpload,
    /// A's upload is on its way.
    DuringUpload,
}

#[derive(Clone, Copy, Debug)]
struct Case {
    batched: bool,
    b_has_the_lease: bool,
    when: When,
    /// From 33 on, the number that A uploads to has been freed by a cleanup.
    b_commits: usize,
    /// With 7, as Rails and Laravel have it, a cleanup merges old commits. That frees their numbers too.
    retain_days: u64,
    refresh_ms: u64,
    /// The background uploads it, not the flush.
    in_background: bool,
}

/// The lease is over for everybody but A. B writes on, and cleans up.
fn b_writes(case: Case, bucket: &Arc<Bucket>, a: &Node, next: &str) -> Vec<String> {
    *a.lease_is_silent.lock().unwrap() = true;
    if case.b_has_the_lease {
        let mut objects = bucket.objects.lock().unwrap();
        let (body, etag) = objects.get_mut("app/write_lock.json").unwrap();
        let mut lease: serde_json::Value = serde_json::from_slice(body).unwrap();
        lease["expires_at_ms"] = 0.into();
        (*body, *etag) = (serde_json::to_vec(&lease).unwrap().into(), "\"over\"".into());
    }
    let b = open(&Node::new(bucket), |o| {
        o.write_lease = case.b_has_the_lease;
        o.retain_duration_secs = case.retain_days * 86_400;
    });
    let rows: Vec<_> = (0..case.b_commits).map(|i| format!("b{i}")).collect();
    for v in &rows {
        insert(&b, v).unwrap();
        if v == "b0" && case.b_commits > 32 {
            b.compact().unwrap(); // a cleanup keeps every commit that comes after the oldest snapshot
        }
    }
    if case.b_commits > 32 {
        b.compact_and_gc().unwrap();
        assert!(!bucket.objects.lock().unwrap().contains_key(next), "the number is not free");
    }
    rows
}

/// What went wrong, if anything.
fn run(case: Case) -> Option<String> {
    let bucket = Arc::new(Bucket::default());
    let node = Node::new(&bucket);
    let a = open(&node, |o| {
        o.write_lease = true;
        o.write_lease_ttl_ms = 60_000; // its own clock says that it still holds it
        o.auto_refresh_on_lock = case.refresh_ms > 0;
        o.refresh_interval_ms = case.refresh_ms;
        if case.batched {
            o.sync_mode = SyncMode::Batched;
            o.flush_interval_ms = if case.in_background { 1 } else { 0 };
        }
    });
    a.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    insert(&a, "before").unwrap();
    a.flush().unwrap();
    let next = format!("app/ltx/{:016x}.ltx", a.current_txid() + 1);

    a.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
    insert(&a, "mine").unwrap();
    let held = (case.when == When::DuringUpload).then(|| node.hold(format!("put {next}")));
    let (committed, flushed, from_b) = std::thread::scope(|s| {
        let mut from_b = Vec::new();
        if case.when == When::BeforeCommit {
            from_b = b_writes(case, &bucket, &node, &next);
        }
        let during = held.map(|(is_there, go_on)| {
            let (bucket, node, next) = (&bucket, &node, &next);
            s.spawn(move || {
                is_there.recv_timeout(Duration::from_secs(20)).unwrap();
                let rows = b_writes(case, bucket, node, next);
                go_on.send(()).unwrap();
                rows
            })
        });
        let committed = a.conn().execute_batch("COMMIT").map_err(|e| e.to_string());
        if committed.is_err() {
            let _ = a.conn().execute_batch("ROLLBACK");
        }
        if case.when == When::BeforeUpload {
            from_b = b_writes(case, &bucket, &node, &next);
        }
        let flushed = a.flush();
        if let Some(during) = during {
            from_b = during.join().unwrap();
        }
        (committed, flushed, from_b)
    });

    // A finds out about the lease, and writes on.
    *node.lease_is_silent.lock().unwrap() = false;
    let start = Instant::now();
    while insert(&a, "later").is_err() || a.flush().is_err() {
        if start.elapsed() > Duration::from_secs(10) {
            return Some(format!("{case:?}: A can't write any more"));
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let rows = durable(&bucket);
    let has = |v: &str| rows.iter().filter(|r| *r == v).count();
    let told = committed.is_err() || matches!(flushed, Err(VfsError::Fenced));
    let mut wrong = Vec::new();
    if has("mine") == 0 && !told {
        wrong.push("LOST AND NOT REPORTED".to_string());
    }
    if has("mine") > 1 || has("before") != 1 || has("later") == 0 || from_b.iter().any(|v| has(v) != 1) {
        wrong.push(format!("the bucket has {} of B's {} rows, 'mine' {}, 'later' {}", from_b.iter().filter(|v| has(v) == 1).count(), from_b.len(), has("mine"), has("later")));
    }
    (!wrong.is_empty()).then(|| format!("{case:?}: {}; COMMIT said {committed:?}, the flush {flushed:?}", wrong.join(", ")))
}

fn check(batched: bool) {
    let mut cases = Vec::new();
    for when in [When::BeforeCommit, When::BeforeUpload, When::DuringUpload] {
        for b_has_the_lease in [true, false] {
            for (b_commits, retain_days) in [(1, 0), (33, 0), (100, 7)] {
                for refresh_ms in [0, 1] {
                    for in_background in [false, true] {
                        if (batched || when != When::BeforeUpload && !in_background) && !(in_background && when == When::BeforeUpload) {
                            cases.push(Case { batched, b_has_the_lease, when, b_commits, retain_days, refresh_ms, in_background });
                        }
                    }
                }
            }
        }
    }
    let n = cases.len();
    let wrong: Vec<_> = cases.into_iter().filter_map(run).collect();
    assert!(wrong.is_empty(), "{} of {n} cases are wrong:\n{}", wrong.len(), wrong.join("\n"));
}

#[test]
fn a_strict_commit_after_a_pause() {
    check(false);
}

#[test]
fn a_batched_commit_after_a_pause() {
    check(true);
}
