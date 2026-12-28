//! `restore` and `rekey` check the whole database with a large cache, and then build all chunks anew. Both need memory, and both together
//! no longer fit into a small container. So the cache has to be gone before they build. Here, every byte is counted that is in use at
//! the same time. The bucket is on the disk, so it doesn't count.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, push_sqlite_file_with_store_opts, rekey_prefix_with_store, restore_in_place_with_store,
};

struct Counting;
static IN_USE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        PEAK.fetch_max(IN_USE.fetch_add(layout.size(), Relaxed) + layout.size(), Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        IN_USE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

struct Disk {
    dir: PathBuf,
    objects: Mutex<BTreeMap<String, (PathBuf, u64, String)>>,
    files: AtomicU64,
    /// Who has fetched something large.
    large: Mutex<Vec<ThreadId>>,
}

impl Drop for Disk {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Disk {
    fn put(&self, key: &str, body: &[u8], ok: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let n = self.files.fetch_add(1, Relaxed);
        let file = self.dir.join(n.to_string());
        std::fs::write(&file, body).unwrap();
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|(_, _, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{n}\"");
        objects.insert(key.into(), (file, body.len() as u64, etag.clone()));
        Ok(etag)
    }
    fn find(&self, key: &str) -> Result<(PathBuf, u64, String), S3Error> {
        self.objects.lock().unwrap().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))
    }
}

impl BlockingObjectStore for Disk {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    /// As with a real bucket: several chunks could be built at once.
    fn supports_parallel_io(&self) -> bool {
        true
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let (file, _, etag) = self.find(key)?;
        Ok(ObjectData { body: std::fs::read(file).unwrap().into(), etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        use std::io::{Read, Seek, SeekFrom};
        let (file, len, _) = self.find(key)?;
        let mut file = std::fs::File::open(file).unwrap();
        file.seek(SeekFrom::Start(start)).unwrap();
        let mut part = vec![0; (end_inclusive + 1).min(len).saturating_sub(start) as usize];
        file.read_exact(&mut part).unwrap();
        if part.len() > 2 * MB {
            self.large.lock().unwrap().push(std::thread::current().id());
        } else {
            // So the others have begun before the first one is done.
            std::thread::sleep(std::time::Duration::from_millis(3));
        }
        Ok(part.into())
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, &body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, &body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, &body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock().unwrap();
        let listed = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(listed.map(|(key, (_, size, etag))| ListedObject { key: key.clone(), size: *size, etag: etag.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

const MB: usize = 1 << 20;

#[test]
fn restore_and_rekey_let_go_of_the_cache_before_they_build() {
    let dir = std::env::temp_dir().join(format!("whole-check-memory-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let disk = Arc::new(Disk { dir, objects: Mutex::default(), files: AtomicU64::new(0), large: Mutex::default() });
    let store = Arc::clone(&disk) as Arc<dyn BlockingObjectStore>;
    let key = EncryptionKey::from_bytes([1; 32]);
    let open = |key: Option<EncryptionKey>| {
        let mut opts = S3VfsOptions::new("app");
        opts.encryption_key = key;
        S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap()
    };
    let rows = |db: &S3SqliteDb| -> (i64, i64) {
        db.conn().query_row("SELECT count(*), sum(length(v)) FROM t", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap()
    };

    // Five chunks of 4,096 pages, and a commit that changes all of them. Without one, `restore` has nothing to build.
    let file = disk.dir.join("seed.db");
    let seed = litebucket_vfs::rusqlite::Connection::open(&file).unwrap();
    seed.execute_batch(
        "PRAGMA page_size = 1024; PRAGMA journal_mode = OFF; CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 19000) INSERT INTO t SELECT i, randomblob(900) FROM n",
    )
    .unwrap();
    drop(seed);
    let size = std::fs::metadata(&file).unwrap().len() as usize;
    push_sqlite_file_with_store_opts(Arc::clone(&store), "app", &file, false, None).unwrap();
    let db = open(None);
    db.conn().execute("UPDATE t SET v = randomblob(900) WHERE id % 400 = 1", []).unwrap();
    let (txid, before) = (db.current_txid(), rows(&db));
    drop(db);

    let peak = |what: &str, builders: usize, run: &dyn Fn()| {
        let already = IN_USE.load(Relaxed);
        PEAK.store(already, Relaxed);
        run();
        let peak = PEAK.load(Relaxed) - already;
        // Freed memory stays with the thread that needed it. So only the threads that build chunks may need much, or it adds up when a
        // process does this again.
        let large = std::mem::take(&mut *disk.large.lock().unwrap());
        let by: HashSet<_> = large.iter().collect();
        assert!(large.len() >= 4 && by.len() <= builders, "{what}: {large:?}");
        eprintln!("{what} of {} MB: at most {} MB at once", size / MB, peak / MB);
        assert!(peak < size + 6 * MB, "{what}: {} MB at once, for a database of {} MB", peak / MB, size / MB);
    };
    peak("restore", 2, &|| drop(restore_in_place_with_store(Arc::clone(&store), "app", txid, None).unwrap()));

    // Whoever starts next downloads these pages at once.
    let manifest: serde_json::Value = serde_json::from_slice(&store.get_object("app/manifest.json").unwrap().body).unwrap();
    let hot: u64 = manifest["hot_page_ranges"].as_array().unwrap().iter().map(|range| range[1].as_u64().unwrap()).sum();
    assert!((1..=1_200).contains(&hot), "{hot} hot pages of {}", size / 1024);

    peak("rekey", 1, &|| drop(rekey_prefix_with_store(Arc::clone(&store), "app", key.clone(), None).unwrap()));
    assert_eq!(rows(&open(Some(key))), before);
}
