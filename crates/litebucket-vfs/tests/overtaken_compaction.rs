//! A process compacts by itself after a commit. Meanwhile, another one commits on that and publishes a newer snapshot. The first
//! process stays at its own version until it loads the newer one. Until then, no query may see pages of both.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, WarmupMode};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    count: AtomicUsize,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"e{}\"", self.count.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
}

type Hook = Box<dyn FnOnce() + Send>;

/// One process's connection. The hook runs before its next upload of a piece of a snapshot.
struct Node(Arc<Bucket>, Mutex<Option<Hook>>);

impl Node {
    fn before(&self, key: &str) {
        let hook = if key.contains("/snapshots/c") { self.1.lock().unwrap().take() } else { None };
        if let Some(hook) = hook {
            hook();
        }
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let objects = self.0.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.before(key);
        self.0.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.before(key);
        self.0.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.0.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.0.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.0.objects.lock().unwrap();
        let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

fn open(bucket: &Arc<Bucket>, sync: SyncMode, compact_every: u64) -> (Arc<Node>, S3SqliteDb) {
    let mut o = S3VfsOptions::new("app");
    o.sync_mode = sync;
    o.flush_interval_ms = 0;
    o.retain_txids = 1;
    o.compact_every_txids = compact_every;
    o.auto_refresh_on_lock = false;
    o.refresh_interval_ms = 0;
    o.snapshot_chunk_pages = 2;
    o.warmup_mode = WarmupMode::Off;
    o.hotlist = false;
    let node = Arc::new(Node(Arc::clone(bucket), Mutex::default()));
    let db = S3SqliteDb::open_with_store(Arc::clone(&node) as Arc<dyn BlockingObjectStore>, o).unwrap();
    (node, db)
}

/// Every version has the same number in `x` and `y`, which are in different pages.
fn both(db: &rusqlite::Connection) -> Result<(i64, i64), String> {
    db.query_row("SELECT (SELECT n FROM x), (SELECT n FROM y)", [], |r| Ok((r.get(0)?, r.get(1)?))).map_err(|e| e.to_string())
}

const STEP: &str = "BEGIN IMMEDIATE; UPDATE x SET n = n + 1; UPDATE y SET n = n + 1; COMMIT";

#[test]
fn a_compaction_that_was_overtaken_mixes_no_versions() {
    let mut wrong = Vec::new();
    for sync in [SyncMode::Strict, SyncMode::Batched] {
        for writes in [false, true] {
            let name = format!("{sync:?}, {}", if writes { "a commit" } else { "a query" });
            let bucket = Arc::new(Bucket::default());
            let (_, b) = open(&bucket, SyncMode::Strict, 0);
            b.conn().execute_batch("BEGIN; CREATE TABLE x(n); CREATE TABLE p1(n); CREATE TABLE p2(n); CREATE TABLE y(n); CREATE TABLE pad(n);
                INSERT INTO x VALUES(0); INSERT INTO y VALUES(0); INSERT INTO pad VALUES(0); COMMIT").unwrap();
            for _ in 0..4 {
                b.conn().execute_batch(STEP).unwrap();
            }
            let (node, a) = open(&bucket, sync, 1);
            // A has the page of `x` in its memory, and not the one of `y`.
            assert_eq!(a.conn().query_row("SELECT n FROM x", [], |r| r.get::<_, i64>(0)).unwrap(), 4);
            // A commits, and compacts by itself. While it uploads the pieces, B commits on that and compacts faster.
            let done = Arc::new(Mutex::new(None));
            let slot = Arc::clone(&done);
            *node.1.lock().unwrap() = Some(Box::new(move || {
                let mut b = b;
                b.catch_up().unwrap();
                b.conn().execute_batch(STEP).unwrap();
                b.compact().unwrap();
                *slot.lock().unwrap() = Some(b.current_txid());
            }));
            a.conn().execute_batch("BEGIN IMMEDIATE; UPDATE pad SET n = 1; COMMIT; PRAGMA litebucket_flush").unwrap();
            let newer = done.lock().unwrap().take().expect("A has not compacted by itself");
            assert_eq!(a.current_txid() + 1, newer, "{name}: A is one version behind");
            let reader = a.open_pooled_conn().unwrap();
            if writes {
                let said = a.conn().execute_batch(STEP).and_then(|()| a.conn().execute_batch("PRAGMA litebucket_flush")).map_err(|e| e.to_string());
                let _ = a.conn().execute_batch("ROLLBACK");
                println!("{name}: said {said:?}");
            }
            let seen = both(&reader);
            println!("{name}: A is at txid {}, the bucket at {newer}, and a query of A sees {seen:?}", a.current_txid());
            if matches!(seen, Ok((x, y)) if x != y) {
                wrong.push(format!("{name}: A sees {seen:?}"));
            }
            for _ in 0..3 {
                let _ = a.conn().execute_batch("BEGIN IMMEDIATE; UPDATE pad SET n = n + 1; COMMIT; PRAGMA litebucket_flush");
                let _ = a.conn().execute_batch("ROLLBACK");
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            let later = both(&a.open_pooled_conn().unwrap());
            println!("{name}: after some more commits, A is at txid {} and sees {later:?}", a.current_txid());
            if matches!(later, Ok((x, y)) if x != y) {
                wrong.push(format!("{name}: A sees {later:?} after some more commits"));
            }
            let end = both(open(&bucket, SyncMode::Strict, 0).1.conn());
            println!("{name}: the bucket has {end:?}");
            if !matches!(end, Ok((x, y)) if x == y && x >= 5) {
                wrong.push(format!("{name}: the bucket has {end:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
