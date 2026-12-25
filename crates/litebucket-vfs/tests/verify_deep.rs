//! `verify --deep` must not say OK about a damaged database. Checksums don't show the damage: they were
//! computed when the damaged pages were uploaded, so they match.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, verify_prefix_streaming_with_store};
use parking_lot::RwLock;

#[derive(Default)]
struct Bucket {
    objects: RwLock<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicU64,
    downloaded: AtomicU64,
}

impl Bucket {
    fn insert(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = format!("\"{}\"", self.etags.fetch_add(1, Relaxed));
        self.objects.write().insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
    fn find(&self, key: &str) -> Result<(Bytes, String), S3Error> {
        self.objects.read().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))
    }
    fn download(&self, body: Bytes) -> Bytes {
        self.downloaded.fetch_add(body.len() as u64, Relaxed);
        body
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let (body, etag) = self.find(key)?;
        Ok(ObjectData { body: self.download(body), etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.find(key)?.0;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(self.download(body.slice((start as usize).min(end)..end)))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.insert(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        match self.find(key) {
            Ok(_) => Err(S3Error::PreconditionFailed(key.into())),
            Err(_) => self.insert(key, body),
        }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        match self.find(key) {
            Ok((_, current)) if current == etag => self.insert(key, body),
            _ => Err(S3Error::PreconditionFailed(key.into())),
        }
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.objects.read();
        let listed = g.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(listed
            .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() })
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

/// Three ways to a database that is wrong although every upload went well.
const DAMAGE: [(&str, &str); 3] = [
    (
        "two indexes swapped",
        "UPDATE sqlite_schema SET rootpage =
             (SELECT sum(rootpage) FROM sqlite_schema WHERE name IN ('t_a', 't_b')) - rootpage
         WHERE name IN ('t_a', 't_b')",
    ),
    ("an index that points into the table", "UPDATE sqlite_schema SET rootpage = (SELECT rootpage FROM sqlite_schema WHERE name = 't') WHERE name = 't_a'"),
    ("a table with an impossible root", "UPDATE sqlite_schema SET rootpage = 4000000 WHERE name = 't'"),
];

fn world(rows: u32, compacted: bool, damage: Option<&str>) -> Arc<Bucket> {
    let bucket = Arc::new(Bucket::default());
    let db = S3SqliteDb::open_with_store(Arc::clone(&bucket) as _, S3VfsOptions::new("db")).unwrap();
    db.conn()
        .execute_batch(&format!(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT, pad TEXT);
             WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<{rows})
                 INSERT INTO t SELECT n, hex(randomblob(16)), hex(randomblob(16)), hex(randomblob(100)) FROM i;
             CREATE INDEX t_a ON t(a);
             CREATE INDEX t_b ON t(b);"
        ))
        .unwrap();
    if let Some(sql) = damage {
        db.conn().execute_batch(&format!("PRAGMA writable_schema=ON; {sql};")).unwrap();
    }
    if compacted {
        db.compact_and_gc().unwrap();
    }
    bucket
}

#[test]
fn a_damaged_database_is_never_ok() {
    for compacted in [true, false] {
        for (what, sql) in DAMAGE {
            let bucket = world(2_000, compacted, Some(sql));
            // The last one can't even be opened. That is an error, and the command ends with one.
            if let Ok(report) = verify_prefix_streaming_with_store(bucket, "db", None, None) {
                assert!(!report.ok, "{what}, compacted: {compacted}: {report:?}");
                assert_ne!(report.integrity_check, "ok", "{what}");
            }
        }
    }
}

#[test]
fn a_sound_database_is_ok() {
    for compacted in [true, false] {
        let report = verify_prefix_streaming_with_store(world(2_000, compacted, None), "db", None, None).unwrap();
        assert!(report.ok, "{report:?}");
        assert_eq!(report.integrity_check, "ok");
    }
}

#[test]
fn a_sample_says_that_it_did_not_check_the_database() {
    let bucket = world(2_000, true, Some(DAMAGE[0].1));
    let report = verify_prefix_streaming_with_store(bucket, "db", Some(8), None).unwrap();
    assert!(report.integrity_check.starts_with("not checked"), "{report:?}");
}

/// The integrity check jumps around the file. It must not download everything again and again.
#[test]
fn it_downloads_the_database_about_once() {
    let bucket = world(60_000, true, None);
    bucket.downloaded.store(0, Relaxed);
    let report = verify_prefix_streaming_with_store(Arc::clone(&bucket) as _, "db", None, None).unwrap();
    assert!(report.ok);
    let (size, read) = (report.bytes_verified, bucket.downloaded.load(Relaxed));
    assert!(size > 16 << 20, "too small to tell: {size}");
    // Twice for what `verify_ltx_chain` and the page walk both read.
    assert!(read < size * 5 / 2, "{read} bytes downloaded for a database of {size}");
}
