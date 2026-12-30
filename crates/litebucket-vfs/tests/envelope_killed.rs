//! `rekey --envelope` encrypts a database with a new random key. If it is killed halfway, that key must
//! not be gone: the database has to open with the keys the user has, and a second run has to finish.
//!
//! The command dies before each of its requests in turn, one run for each.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, SyncMode, branch_sqlite_prefix_with_store_ttl,
    rekey_envelope_with_store,
};
use parking_lot::{Mutex, RwLock};

type Objects = BTreeMap<String, (Bytes, String)>;

struct Bucket {
    objects: RwLock<Objects>,
    etags: AtomicU64,
    /// Requests that still get through. After that the process counts as killed.
    left: Mutex<u64>,
}

impl Bucket {
    fn new(objects: Objects, left: u64) -> Arc<Self> {
        let etags = AtomicU64::new(objects.len() as u64 + 1_000);
        Arc::new(Self { objects: RwLock::new(objects), etags, left: Mutex::new(left) })
    }
    fn request(&self) -> Result<(), S3Error> {
        let mut left = self.left.lock();
        *left = left.checked_sub(1).ok_or_else(|| S3Error::Config("killed".into()))?;
        Ok(())
    }
    fn insert(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        self.objects.write().insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
    fn find(&self, key: &str) -> Result<(Bytes, String), S3Error> {
        self.request()?;
        self.objects.read().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let (body, etag) = self.find(key)?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.find(key)?.0;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.request()?;
        self.insert(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        match self.find(key) {
            Ok(_) => Err(S3Error::PreconditionFailed(key.into())),
            Err(S3Error::NotFound(_)) => self.insert(key, body),
            Err(e) => Err(e),
        }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        match self.find(key) {
            Ok((_, current)) if current == etag => self.insert(key, body),
            Ok(_) | Err(S3Error::NotFound(_)) => Err(S3Error::PreconditionFailed(key.into())),
            Err(e) => Err(e),
        }
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.request()?;
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.request()?;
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
    fn supports_parallel_io(&self) -> bool {
        false // one request after the other, so that every run counts them the same way
    }
}

fn dy(b: &Arc<Bucket>) -> Arc<dyn BlockingObjectStore> {
    Arc::clone(b) as _
}
fn old() -> EncryptionKey {
    EncryptionKey::from_bytes([1; 32])
}
fn new() -> EncryptionKey {
    EncryptionKey::from_bytes([2; 32])
}

fn open(b: &Arc<Bucket>, prefix: &str, key: EncryptionKey) -> Result<S3SqliteDb, String> {
    let mut o = S3VfsOptions::new(prefix);
    o.encryption_key = Some(key);
    o.sync_mode = SyncMode::Strict;
    o.snapshot_chunk_pages = 8;
    S3SqliteDb::open_with_store(dy(b), o).map_err(|e| e.to_string())
}

/// All rows are there and the file is sound.
fn read(b: &Arc<Bucket>, prefix: &str, key: EncryptionKey) -> Result<i64, String> {
    let db = open(b, prefix, key)?;
    let one = |sql: &str| db.conn().query_row(sql, [], |r| r.get::<_, String>(0)).map_err(|e| e.to_string());
    match one("PRAGMA integrity_check")?.as_str() {
        "ok" => one("SELECT CAST(count(*) AS TEXT) FROM t WHERE length(v) = 80").map(|n| n.parse().unwrap()),
        bad => Err(bad.to_string()),
    }
}

/// A database under the old key, with the last commits compacted or not.
fn seed(rows: i64, compacted: bool) -> Objects {
    let b = Bucket::new(Objects::new(), u64::MAX);
    let db = open(&b, "main", old()).unwrap();
    let insert = "INSERT INTO t(v) SELECT hex(randomblob(40)) FROM i;";
    db.conn()
        .execute_batch(&format!(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
             WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<{rows}) {insert}"
        ))
        .unwrap();
    db.compact_and_gc().unwrap();
    db.conn().execute_batch(&format!("WITH i(n) AS (VALUES (1),(2),(3)) {insert}")).unwrap();
    if compacted {
        db.compact_and_gc().unwrap();
    }
    drop(db);
    b.objects.read().clone()
}

#[test]
fn killed_at_any_request_the_database_still_opens_and_a_second_run_finishes() {
    for (rows, compacted) in [(5, true), (5, false), (2_000, true), (2_000, false)] {
        let objects = seed(rows, compacted);
        let mut wrong = Vec::new();
        let mut survived = 0;
        loop {
            let b = Bucket::new(objects.clone(), survived);
            let done = rekey_envelope_with_store(dy(&b), "main", old(), new(), Some("k2".into())).is_ok();
            let finished = done && *b.left.lock() > 0;
            *b.left.lock() = u64::MAX;

            // What a user has during a key change: the new key, and the old one as the previous key.
            let both = read(&b, "main", new().with_previous(old()));
            if both != Ok(rows + 3) {
                wrong.push(format!("killed before request {survived}: {both:?}"));
            } else if !done {
                // The lease of the first run. Otherwise each second one would wait until it has run out.
                b.objects.write().remove("main/write_lock.json");
                let again = rekey_envelope_with_store(dy(&b), "main", old(), new(), Some("k2".into()));
                let after = again.map_err(|e| e.to_string()).and_then(|_| read(&b, "main", new()));
                if after != Ok(rows + 3) {
                    wrong.push(format!("second run after a kill before request {survived}: {after:?}"));
                }
            }
            if finished {
                assert_eq!(read(&b, "main", new()), Ok(rows + 3));
                assert!(read(&b, "main", old()).is_err(), "the old key alone must not open it any more");
                break;
            }
            survived += 1;
        }
        assert!(survived > 5, "only {survived} requests");
        assert!(wrong.is_empty(), "{rows} rows, compacted: {compacted}, {survived} requests: {wrong:#?}");
    }
}

/// Killed right after the commit, the database is used as if nothing had happened: written to, compacted,
/// branched, and given yet another key.
#[test]
fn a_database_that_was_left_halfway_goes_on_working() {
    let objects = seed(2_000, true);
    let mut halfway = 0;
    let mut survived = 0;
    loop {
        let b = Bucket::new(objects.clone(), survived);
        let done = rekey_envelope_with_store(dy(&b), "main", old(), new(), None).is_ok();
        *b.left.lock() = u64::MAX;
        let in_manifest = {
            let g = b.objects.read();
            String::from_utf8_lossy(&g["main/manifest.json"].0).contains("wrapped_dek")
        };
        let committed = b.objects.read().keys().filter(|k| k.starts_with("main/ltx/")).count()
            > objects.keys().filter(|k| k.starts_with("main/ltx/")).count();
        if committed && !in_manifest {
            halfway += 1;
            let db = open(&b, "main", new().with_previous(old())).unwrap();
            db.conn().execute("INSERT INTO t(v) VALUES (hex(randomblob(40)))", []).unwrap();
            db.compact_and_gc().unwrap();
            drop(db);
            assert_eq!(read(&b, "main", new()), Ok(2_004), "after a commit and a compaction");
            branch_sqlite_prefix_with_store_ttl(
                dy(&b), "main", "br", None, false, Some(new()), Some(new()), true, None,
            )
            .unwrap();
            assert_eq!(read(&b, "br", new()), Ok(2_004), "a branch");
            let third = EncryptionKey::from_bytes([3; 32]);
            let r = rekey_envelope_with_store(dy(&b), "main", new(), third.clone(), None).unwrap();
            assert_eq!(r.chunks_rewritten, 0);
            assert_eq!(read(&b, "main", third), Ok(2_004), "the next key change");
        }
        if done {
            break;
        }
        survived += 1;
    }
    assert!(halfway > 0, "never stopped between the commit and the manifest");
}
