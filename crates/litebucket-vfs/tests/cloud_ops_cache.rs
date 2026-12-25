//! `promote`, `merge`, `restore`, `rekey` and `repair` look up every row through its indexes, which jumps
//! around the file. With too little cache they download the same pages again and again: 58 GB to check a
//! 100 MB database. Each of them may read the database a few times over, not dozens of times.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    EncryptionKey, LogicalMergeOptions, S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_ttl,
    merge_branch_with_store_opts, promote_branch_with_store, push_sqlite_file_with_store,
    rekey_prefix_with_store, repair_prefix_with_store, restore_in_place_with_store,
};
use parking_lot::RwLock;

#[derive(Default)]
struct Bucket {
    objects: RwLock<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicU64,
    requests: AtomicU64,
    downloaded: AtomicU64,
}

impl Bucket {
    fn insert(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = format!("\"{}\"", self.etags.fetch_add(1, Relaxed));
        self.objects.write().insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
    fn etag(&self, key: &str) -> Option<String> {
        self.objects.read().get(key).map(|(_, etag)| etag.clone())
    }
    fn count(&self, body: Bytes) -> Bytes {
        self.requests.fetch_add(1, Relaxed);
        self.downloaded.fetch_add(body.len() as u64, Relaxed);
        body
    }
    fn find(&self, key: &str) -> Result<(Bytes, String), S3Error> {
        self.objects.read().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let (body, etag) = self.find(key)?;
        Ok(ObjectData { body: self.count(body), etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.find(key)?.0;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(self.count(body.slice((start as usize).min(end)..end)))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.insert(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        match self.etag(key) {
            Some(_) => Err(S3Error::PreconditionFailed(key.into())),
            None => self.insert(key, body),
        }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        match self.etag(key) {
            Some(current) if current == etag => self.insert(key, body),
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

/// Rows in one order, two indexes and a foreign key in another.
fn seed(store: &Arc<dyn BlockingObjectStore>, mb: u64) -> u64 {
    let file = std::env::temp_dir().join(format!("cloud-ops-cache-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&file);
    let c = litebucket_vfs::rusqlite::Connection::open(&file).unwrap();
    let rows = mb * 2_600;
    c.execute_batch(&format!(
        "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
         CREATE TABLE parent(id INTEGER PRIMARY KEY, v TEXT);
         CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id),
                            a TEXT, b TEXT, body TEXT);
         WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<{rows}/5)
             INSERT INTO parent SELECT n, hex(randomblob(50)) FROM i;
         WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<{rows})
             INSERT INTO child SELECT n, abs(random()) % ({rows}/5) + 1, hex(randomblob(16)),
                                      hex(randomblob(16)), hex(randomblob(110)) FROM i;
         CREATE INDEX child_a ON child(a);
         CREATE INDEX child_b ON child(b);"
    ))
    .unwrap();
    drop(c);
    let size = std::fs::metadata(&file).unwrap().len();
    push_sqlite_file_with_store(Arc::clone(store), "t/main", &file, false).unwrap();
    std::fs::remove_file(&file).unwrap();
    size
}

#[test]
fn whole_database_operations_download_each_page_a_few_times_at_most() {
    // `CLOUD_OPS_CACHE_MB=100` measures a larger database.
    let mb = std::env::var("CLOUD_OPS_CACHE_MB").map_or(24, |v| v.parse().unwrap());
    let bucket = Arc::new(Bucket::default());
    let store = Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>;
    let size = seed(&store, mb);
    let sql = |prefix: &str, sql: &str| {
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new(prefix)).unwrap();
        db.conn().execute_batch(sql).unwrap();
    };
    let branch = |name: &str| {
        branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store), "t/main", name, None, false, None, None, true, None,
        )
        .unwrap();
        sql(name, "UPDATE child SET body='branch' WHERE id=7");
    };
    let mut too_much = Vec::new();
    let mut measure = |what: &str, op: &dyn Fn()| {
        bucket.requests.store(0, Relaxed);
        bucket.downloaded.store(0, Relaxed);
        let t = Instant::now();
        op();
        let (n, bytes) = (bucket.requests.load(Relaxed), bucket.downloaded.load(Relaxed));
        let line = format!(
            "{what}, {} MB: {n} requests, {} MB downloaded, {:.1} s without latency",
            size >> 20, bytes >> 20, t.elapsed().as_secs_f64()
        );
        eprintln!("{line}");
        if bytes > 4 * size {
            too_much.push(line);
        }
    };

    branch("t/promoted");
    measure("promote", &|| {
        promote_branch_with_store(Arc::clone(&store), "t/promoted", "t/main", None, false, None, None)
            .unwrap();
    });
    branch("t/merged");
    sql("t/main", "UPDATE child SET body='main' WHERE id=9");
    measure("merge", &|| {
        let opts = LogicalMergeOptions::default();
        merge_branch_with_store_opts(
            Arc::clone(&store), "t/merged", "t/main", None, None, &opts, None, None,
        )
        .unwrap();
    });
    let head = S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("t/main"))
        .unwrap()
        .current_txid();
    measure("restore", &|| {
        restore_in_place_with_store(Arc::clone(&store), "t/main", head, None).unwrap();
    });
    measure("repair", &|| {
        repair_prefix_with_store(Arc::clone(&store), "t/main").unwrap();
    });
    measure("rekey", &|| {
        rekey_prefix_with_store(Arc::clone(&store), "t/main", EncryptionKey::from_bytes([7; 32]), None)
            .unwrap();
    });
    assert!(too_much.is_empty(), "more than 4 times the database: {too_much:#?}");
}
