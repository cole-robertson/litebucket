//! With `PRAGMA synchronous = OFF` SQLite never syncs, and a sync is what uploads a commit. `COMMIT` said
//! OK and nothing reached the bucket. LiteBucket now ignores the setting.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, u64)>>,
    tag: AtomicU64,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = self.tag.fetch_add(1, SeqCst) + 1;
        objects.insert(key.into(), (body.into(), tag));
        Ok(tag.to_string())
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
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
        let objects = self.objects.lock().unwrap();
        Ok(objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, (body, tag))| ListedObject {
                key: key.clone(),
                size: body.len() as u64,
                etag: tag.to_string(),
            })
            .collect())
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

fn open(bucket: &Arc<Bucket>, prefix: &str, mode: SyncMode) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.sync_mode = mode;
    S3SqliteDb::open_with_store(Arc::clone(bucket) as _, o).unwrap()
}

fn rows_in_bucket(bucket: &Arc<Bucket>, prefix: &str) -> i64 {
    let db = open(bucket, prefix, SyncMode::Strict);
    db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
}

fn synchronous(db: &S3SqliteDb) -> i64 {
    db.conn().query_row("PRAGMA synchronous", [], |r| r.get(0)).unwrap()
}

/// Every spelling SQLite takes for OFF: words in any case, and numbers modulo 8, where one that is too large counts as 0.
const OFF: [&str; 10] = ["OFF", "off", "No", "FALSE", "0", "'off'", "7", "8", "99999999999", "main.OFF"];

#[test]
fn commits_reach_the_bucket_whatever_the_setting() {
    for mode in [SyncMode::Strict, SyncMode::Batched] {
        for off in OFF {
            let bucket = Arc::new(Bucket::default());
            let db = open(&bucket, "db", mode);
            db.conn().execute_batch("CREATE TABLE t(v)").unwrap();
            let pragma = match off.strip_prefix("main.") {
                Some(value) => format!("PRAGMA main.synchronous = {value}"),
                None => format!("PRAGMA synchronous = {off}"),
            };
            db.conn().execute_batch(&pragma).unwrap();
            assert_ne!(synchronous(&db), 0, "{pragma} took effect");
            db.conn().execute("INSERT INTO t VALUES (1)", []).unwrap();
            db.flush().unwrap();
            assert_eq!(rows_in_bucket(&bucket, "db"), 1, "{mode:?}, {pragma}");
        }
    }
}

#[test]
fn an_attached_database_too() {
    let bucket = Arc::new(Bucket::default());
    let (main, other) = (open(&bucket, "a", SyncMode::Strict), open(&bucket, "b", SyncMode::Strict));
    for db in [&main, &other] {
        db.conn().execute_batch("CREATE TABLE t(v)").unwrap();
    }
    main.conn().execute("ATTACH ?1 AS other", [other.conn().path().unwrap()]).unwrap();
    main.conn().execute_batch("PRAGMA other.synchronous = OFF; INSERT INTO other.t VALUES (1)").unwrap();
    assert_eq!(rows_in_bucket(&bucket, "b"), 1);
}

#[test]
fn other_settings_still_work() {
    let bucket = Arc::new(Bucket::default());
    let db = open(&bucket, "db", SyncMode::Strict);
    db.conn().execute_batch("CREATE TABLE t(v)").unwrap();
    for (value, level) in [("NORMAL", 1), ("FULL", 2), ("EXTRA", 3), ("1", 1), ("2", 2), ("3", 3), ("on", 1)] {
        db.conn().execute_batch(&format!("PRAGMA synchronous = {value}")).unwrap();
        assert_eq!(synchronous(&db), level, "{value}");
        db.conn().execute("INSERT INTO t VALUES (1)", []).unwrap();
    }
    assert_eq!(rows_in_bucket(&bucket, "db"), 7);
}
