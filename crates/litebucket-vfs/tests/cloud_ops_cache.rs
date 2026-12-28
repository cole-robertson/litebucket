//! `restore` and `rekey` check the whole database first. That looks up every row through its indexes, which jumps around the file.
//! With too little cache they download the same pages again and again: `restore` of 219 MB made 974,735 requests. Each of them may
//! read the database a few times over, not dozens of times.

use std::collections::BTreeMap;
use std::sync::{Arc, Barrier};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, push_sqlite_file_with_store, rekey_prefix_with_store, restore_in_place_with_store,
};
use parking_lot::{Mutex, RwLock};

type Hook = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Bucket {
    /// Runs once, before the first new chunk is stored.
    before_chunk: Mutex<Option<Hook>>,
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
        let hook = if key.contains("/snapshots/") { self.before_chunk.lock().take() } else { None };
        if let Some(run) = hook {
            run();
        }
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
    let file = std::env::temp_dir().join(format!("cloud-ops-cache-{}.db", uuid::Uuid::new_v4()));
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

    let head = S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("t/main"))
        .unwrap()
        .current_txid();
    measure("restore", &|| {
        restore_in_place_with_store(Arc::clone(&store), "t/main", head, None).unwrap();
    });
    measure("rekey", &|| {
        rekey_prefix_with_store(Arc::clone(&store), "t/main", EncryptionKey::from_bytes([7; 32]), None)
            .unwrap();
    });
    assert!(too_much.is_empty(), "more than 4 times the database: {too_much:#?}");
}

/// Two customers in one process: the same name, the same commit numbers and the same pages, but other rows and another key. Both use
/// the same cache, one after the other and at the same moment.
#[test]
fn two_databases_with_the_same_name_keep_their_own_pages() {
    let key = |i: usize| EncryptionKey::from_bytes([i as u8 + 1; 32]);
    let rows = |store: &Arc<dyn BlockingObjectStore>, key: Option<EncryptionKey>| -> Result<String, String> {
        let mut opts = S3VfsOptions::new("t/main");
        opts.encryption_key = key;
        let db = S3SqliteDb::open_with_store(Arc::clone(store), opts).map_err(|e| e.to_string())?;
        let all = "SELECT group_concat(id || a || b || body) FROM (SELECT * FROM child ORDER BY id)";
        db.conn().query_row(all, [], |r| r.get(0)).map_err(|e| e.to_string())
    };
    for at_once in [false, true] {
        let stores = [0, 1].map(|_| {
            let store: Arc<dyn BlockingObjectStore> = Arc::new(Bucket::default());
            seed(&store, 1);
            store
        });
        let before = stores.each_ref().map(|store| rows(store, None).unwrap());
        assert_ne!(before[0], before[1]);
        let ready = Barrier::new(if at_once { 2 } else { 1 });
        let work = |i: usize| {
            ready.wait();
            restore_in_place_with_store(Arc::clone(&stores[i]), "t/main", 1, None).unwrap();
            ready.wait();
            rekey_prefix_with_store(Arc::clone(&stores[i]), "t/main", key(i), None).unwrap();
        };
        if at_once {
            std::thread::scope(|s| {
                let work = &work;
                [0, 1].map(|i| s.spawn(move || work(i))).map(|w| w.join().unwrap())
            });
        } else {
            work(0);
            work(1);
        }
        for i in [0, 1] {
            assert_eq!(rows(&stores[i], Some(key(i))).as_ref(), Ok(&before[i]), "customer {i}, at once: {at_once}");
            assert!(rows(&stores[i], Some(key(1 - i))).is_err(), "customer {i} can be read with the other key");
        }
    }
}

/// `rekey` has checked the database and builds the first chunk. Now another process compacts and cleans up, so the files that the other
/// chunks are read from are gone. The same pages are in the new snapshot.
#[test]
fn rekey_goes_on_when_somebody_cleans_up_meanwhile() {
    let bucket = Arc::new(Bucket::default());
    let store = Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>;
    let open = |key: Option<EncryptionKey>| {
        let mut opts = S3VfsOptions::new("t/main");
        (opts.encryption_key, opts.retain_txids) = (key, 1);
        S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap()
    };
    let rows = |db: &S3SqliteDb| -> String {
        db.conn().query_row("SELECT count(*) || ',' || sum(length(a)) || ',' || max(a) FROM child", [], |r| r.get(0)).unwrap()
    };
    seed(&store, 24);
    let app = open(None);
    for i in 0..4 {
        app.conn().execute("UPDATE child SET a = hex(randomblob(16)) WHERE id % 500 = ?1", [i]).unwrap();
    }
    let before = rows(&app);
    let commits: Vec<String> = bucket.objects.read().keys().filter(|key| key.contains("/ltx/")).cloned().collect();
    let cleans_up = Arc::clone(&bucket);
    *bucket.before_chunk.lock() = Some(Box::new(move || {
        app.compact_and_gc().unwrap();
        // The newest one always stays. The others go now, or with one of the next cleanups.
        for key in &commits[..commits.len() - 1] {
            cleans_up.delete_object(key).unwrap();
        }
    }));
    let key = EncryptionKey::from_bytes([7; 32]);
    rekey_prefix_with_store(Arc::clone(&store), "t/main", key.clone(), None).unwrap();
    assert!(bucket.before_chunk.lock().is_none(), "nobody has cleaned up");
    assert_eq!(rows(&open(Some(key))), before);
}
