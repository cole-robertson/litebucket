//! A branch puts markers (`branches/*.json`) into the databases whose data it shares. When a compaction
//! has given it its own data, it takes them back, except the one that `merge` needs. One failed request
//! must not leave a marker for ever, or remove the one that is still needed.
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

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    /// The next read of a key with the first text in it, after this many that work, fails once.
    failing_read: Mutex<Option<(&'static str, usize)>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let mut failing = self.failing_read.lock();
        if let Some((text, after)) = failing.as_mut()
            && key.contains(*text)
        {
            if *after == 0 {
                *failing = None;
                return Err(S3Error::Status { status: 503, key: key.into(), body: String::new() });
            }
            *after -= 1;
        }
        drop(failing);
        let found = self.objects.lock().get(key).cloned();
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.put(key, body))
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

fn sql(b: &Arc<Bucket>, prefix: &str, sql: &str) -> S3SqliteDb {
    let db = open(b, prefix);
    db.conn().execute_batch(sql).unwrap();
    db
}

fn branch(b: &Arc<Bucket>, from: &str, to: &str) {
    let r = branch_sqlite_prefix_with_store_ttl(b.clone(), from, to, None, false, None, None, true, None);
    assert!(r.unwrap().virtual_branch);
}

fn keys(b: &Arc<Bucket>, prefix: &str) -> Vec<String> {
    b.objects.lock().keys().filter(|k| k.starts_with(prefix)).cloned().collect()
}

fn main_db() -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    let main = sql(&b, MAIN, "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT); INSERT INTO t VALUES (1, 'x', 'x');");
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

/// How many frames `main` keeps, and which markers, after a branch of a branch has come and gone. One
/// read that the branch's compaction makes in search of markers fails.
fn a_branch_of_a_branch(failing: Option<(&'static str, usize)>) -> (usize, Vec<String>) {
    let b = main_db();
    branch(&b, MAIN, DEV);
    branch(&b, DEV, PREVIEW);
    let preview = sql(&b, PREVIEW, "UPDATE t SET b = 'preview'");
    *b.failing_read.lock() = failing;
    preview.compact_and_gc().unwrap();
    assert!(b.failing_read.lock().is_none(), "the failure never happened");
    drop(preview);
    shred_prefix_with_store(b.clone(), PREVIEW).unwrap();
    shred_prefix_with_store(b.clone(), DEV).unwrap();
    busy_main(&b);
    (keys(&b, "app/main/ltx/").len(), keys(&b, "app/main/branches/"))
}

#[test]
fn no_marker_is_left_when_its_branch_is_gone() {
    let normal = a_branch_of_a_branch(None);
    assert_eq!(normal.1, Vec::<String>::new());
    for n in 0..4 {
        assert_eq!(a_branch_of_a_branch(Some(("branches/", n))), normal, "read {n} failed");
    }
}

#[test]
fn the_marker_that_merge_needs_stays() {
    for failing in [None, Some(("branches/", 0)), Some(("branches/", 1))] {
        let b = main_db();
        branch(&b, MAIN, DEV);
        let dev = sql(&b, DEV, "UPDATE t SET b = 'dev'");
        *b.failing_read.lock() = failing;
        dev.compact_and_gc().unwrap();
        assert!(b.failing_read.lock().is_none(), "the failure never happened");
        drop(dev);
        busy_main(&b);
        let r = merge_branch_with_store_opts(b.clone(), DEV, MAIN, None, None, &LogicalMergeOptions::default(), None, None);
        assert!(r.as_ref().is_ok_and(|r| r.applied), "{failing:?}: {r:?}");
        let row = "SELECT a || ' ' || b FROM t";
        assert_eq!(open(&b, MAIN).conn().query_row(row, [], |r| r.get::<_, String>(0)).unwrap(), "39 dev");
    }
}

/// A branch of a branch that had nothing of its own yet. Its parent has compacted since.
#[test]
fn a_branch_of_a_branch_can_be_merged_into_it() {
    for (before, after) in [(0, 5), (0, 40), (3, 5), (3, 40), (40, 40)] {
        let b = main_db();
        branch(&b, MAIN, DEV);
        let dev = open(&b, DEV);
        let change = |n: i32| (0..n).for_each(|i| assert_eq!(dev.conn().execute("UPDATE t SET a = ?1", [i]).unwrap(), 1));
        change(before);
        branch(&b, DEV, PREVIEW);
        drop(sql(&b, PREVIEW, "UPDATE t SET b = 'preview'"));
        change(after);
        dev.compact_and_gc().unwrap();
        drop(dev);
        let r = merge_branch_with_store_opts(b.clone(), PREVIEW, DEV, None, None, &LogicalMergeOptions::default(), None, None);
        assert!(r.as_ref().is_ok_and(|r| r.applied), "{before} commits before, {after} after: {r:?}");
        let row = open(&b, DEV).conn().query_row("SELECT a || ' ' || b FROM t", [], |r| r.get::<_, String>(0)).unwrap();
        assert_eq!(row, format!("{} preview", after - 1));
    }
}

/// The marker that only `merge` needs doesn't stop anybody from deleting the parent.
#[test]
fn a_branch_that_nobody_reads_from_can_be_deleted() {
    let b = main_db();
    branch(&b, MAIN, DEV);
    branch(&b, DEV, PREVIEW);
    let preview = sql(&b, PREVIEW, "UPDATE t SET b = 'preview'");
    assert_eq!(keys(&b, "app/dev/branches/").len(), 1);
    shred_prefix_with_store(b.clone(), DEV).unwrap();
    assert_eq!(keys(&b, "app/dev/"), Vec::<String>::new());
    busy_main(&b);
    assert!(shred_prefix_with_store(b.clone(), MAIN).is_err(), "the branch still reads from there");
    drop(preview);
    let row = open(&b, PREVIEW).conn().query_row("SELECT a || ' ' || b FROM t", [], |r| r.get::<_, String>(0)).unwrap();
    assert_eq!(row, "x preview");
}
