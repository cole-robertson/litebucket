//! `shred` of a database that still has a live branch is refused. Then it must not have changed anything:
//! the markers (`branches/*.json`) of the other branches are still needed.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{
    LogicalMergeOptions, S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_ttl, merge_branch_with_store_opts,
    shred_prefix_with_store,
};
use parking_lot::Mutex;

type Hook = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    /// Runs once, right after a marker (`branches/*.json`) was written.
    after_marker: Mutex<Option<Hook>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
    }
    fn keys(&self, prefix: &str) -> Vec<String> {
        self.objects.lock().keys().filter(|k| k.starts_with(prefix)).cloned().collect()
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let found = self.objects.lock().get(key).cloned();
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = self.put(key, body);
        if key.contains("/branches/") {
            let hook = self.after_marker.lock().take();
            if let Some(run) = hook {
                run();
            }
        }
        Ok(etag)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock();
        let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        true
    }
}

const MAIN: &str = "app/main";
const DEV: &str = "app/dev";
const PREVIEW: &str = "app/preview";

fn open(b: &Arc<Bucket>, prefix: &str) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.disk_cache_bytes = 0;
    S3SqliteDb::open_with_store(b.clone(), o).unwrap()
}

fn branch(b: &Arc<Bucket>, to: &str) {
    let r = branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, to, None, false, None, None, true, None);
    assert!(r.unwrap().virtual_branch);
}

/// 3 MB, too big to be carried inside a manifest, so that its branches need its chunks.
fn main_db() -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    let main = open(&b, MAIN);
    main.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, pad BLOB); INSERT INTO t VALUES (1, 'x', 'x', randomblob(3000000));").unwrap();
    main.compact_and_gc().unwrap();
    b
}

/// 40 commits and a compaction, which cleans up what is older than 32 commits.
fn busy_main(b: &Arc<Bucket>) {
    let main = open(b, MAIN);
    for i in 0..40 {
        main.conn().execute("UPDATE t SET a = ?1", [i]).unwrap();
    }
    main.compact_and_gc().unwrap();
}

fn row(b: &Arc<Bucket>, prefix: &str) -> String {
    let row = "SELECT a || ' ' || b || ' ' || length(pad) FROM t";
    open(b, prefix).conn().query_row(row, [], |r| r.get(0)).unwrap()
}

/// Its marker keeps what `merge` compares with, although the branch has its own data by now.
#[test]
fn a_compacted_branch_can_still_be_merged() {
    let b = main_db();
    branch(&b, DEV);
    let dev = open(&b, DEV);
    dev.conn().execute("UPDATE t SET b = 'dev'", []).unwrap();
    dev.compact_and_gc().unwrap();
    branch(&b, PREVIEW);
    shred_prefix_with_store(b.clone(), MAIN).expect_err("app/preview is alive");
    busy_main(&b);
    let r = merge_branch_with_store_opts(b.clone(), DEV, MAIN, None, None, &LogicalMergeOptions::default(), None, None);
    assert!(r.as_ref().is_ok_and(|r| r.applied), "{r:?}");
    assert_eq!(row(&b, MAIN), "39 dev 3000000");
}

#[test]
fn a_branch_that_is_just_being_created_can_be_read() {
    let b = main_db();
    branch(&b, DEV);
    let shredding = b.clone();
    *b.after_marker.lock() = Some(Box::new(move || {
        shred_prefix_with_store(shredding, MAIN).expect_err("app/dev is alive");
    }));
    branch(&b, PREVIEW);
    assert!(b.after_marker.lock().is_none());
    shred_prefix_with_store(b.clone(), DEV).unwrap();
    busy_main(&b);
    assert_eq!(row(&b, PREVIEW), "x x 3000000");
}

/// Once no branch needs the database any more, `shred` still removes it, with every marker.
#[test]
fn shred_still_works() {
    let b = main_db();
    branch(&b, DEV);
    let dev = open(&b, DEV);
    dev.conn().execute("UPDATE t SET pad = randomblob(3000000)", []).unwrap();
    dev.compact_and_gc().unwrap();
    shred_prefix_with_store(b.clone(), MAIN).unwrap();
    assert_eq!(b.keys("app/main/"), Vec::<String>::new());
    assert_eq!(row(&b, DEV), "x x 3000000");
}
