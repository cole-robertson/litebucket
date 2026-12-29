//! In batched mode, a process is paused past its write lease while a commit waits for its upload.
//! Another process writes on, compacts, and cleans up. The first one wakes up and takes the lease back.
//! Its old commit has no place any more, and the number it was meant for is free again. It must not go
//! there: S3 would take it, nobody would read it, and what is built on top would be lost too.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    etags: AtomicUsize,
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

    fn has(&self, txid: u64) -> bool {
        self.objects.lock().unwrap().contains_key(&format!("app/ltx/{txid:016x}.ltx"))
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let objects = self.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() })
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
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock().unwrap();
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

/// `flush_every_ms`: 0 leaves flushing to the test, anything else starts the background uploader.
fn start(bucket: &Arc<Bucket>, sync_mode: SyncMode, flush_every_ms: u64) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = sync_mode;
    opts.write_lease = sync_mode == SyncMode::Batched;
    opts.write_lease_ttl_ms = TTL_MS;
    opts.flush_interval_ms = flush_every_ms;
    // What Ruby on Rails gets by default.
    opts.compact_every_txids = 16;
    opts.retain_txids = 32;
    let db = S3SqliteDb::open_with_store(Arc::clone(bucket) as Arc<dyn BlockingObjectStore>, opts).unwrap();
    db.conn().busy_timeout(Duration::from_millis(200)).unwrap();
    db
}

fn insert(db: &S3SqliteDb, v: &str) -> Result<usize, String> {
    db.conn().execute("INSERT INTO t VALUES(?1)", [v]).map_err(|e| e.to_string())
}

/// The application tries again when it is told that the database is locked.
fn insert_until_acknowledged(db: &S3SqliteDb, v: &str) {
    let started = Instant::now();
    while let Err(e) = insert(db, v) {
        assert!(started.elapsed() < Duration::from_secs(20), "{v} was never acknowledged: {e}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// What a process that starts now finds, without the rows of the process that wrote in between.
fn durable(bucket: &Arc<Bucket>) -> Vec<String> {
    let db = start(bucket, SyncMode::Strict, 0);
    let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let others: i64 = db.conn().query_row("SELECT count(*) FROM t WHERE v LIKE 'other%'", [], |r| r.get(0)).unwrap();
    assert_eq!(others, 64, "the other process's commits");
    let mut stmt = db.conn().prepare("SELECT v FROM t WHERE v NOT LIKE 'other%' ORDER BY v").unwrap();
    stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// A process that has just woken up. The commit `old` still waits in it, and the number it was meant for
/// has been used and cleaned up.
fn woken_up(flush_every_ms: u64) -> (Arc<Bucket>, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let db = start(&bucket, SyncMode::Batched, flush_every_ms);
    db.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    db.flush().unwrap();
    db.set_simulated_sigstop(true);
    insert(&db, "old").unwrap();
    std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 200));

    let other = start(&bucket, SyncMode::Batched, 0);
    for i in 0..64 {
        insert(&other, &format!("other {i}")).unwrap();
        other.flush().unwrap();
    }
    other.compact_and_gc().unwrap();
    drop(other);
    assert!(!bucket.has(db.current_txid() + 1), "cleaned up");
    db.set_simulated_sigstop(false);
    (bucket, db)
}

#[test]
fn commits_after_waking_up_are_kept() {
    let (bucket, db) = woken_up(50);
    for v in ["new 1", "new 2", "new 3"] {
        insert_until_acknowledged(&db, v);
    }
    let flushed = db.flush();
    let there = durable(&bucket);
    assert_eq!(there, ["new 1", "new 2", "new 3"], "all were acknowledged. The flush said {flushed:?}");
}

#[test]
fn flush_after_waking_up_does_not_call_a_lost_commit_safe() {
    let (bucket, db) = woken_up(0);
    let number = db.current_txid() + 1;
    // A second try would begin an upload itself, and the flush has to find out alone.
    db.conn().busy_timeout(Duration::ZERO).unwrap();
    insert(&db, "new").expect_err("it takes the lease back, and has to catch up first");
    assert!(db.holds_write_lease());
    let flushed = db.flush();
    assert_eq!(durable(&bucket), [""; 0]);
    assert!(flushed.is_err(), "`old` is lost, and the flush said {flushed:?}");
    assert!(!bucket.has(number), "it was uploaded to a number that is in the past");
    // Nothing is in the way any more.
    insert_until_acknowledged(&db, "new");
    db.flush().unwrap();
    assert_eq!(durable(&bucket), ["new"]);
}
