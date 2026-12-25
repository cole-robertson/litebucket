//! A clone of a branch must not take over the branch's TTL: `gc-branches` would delete it.
//!
//! All of this uses default settings.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    BranchGcReport, LogicalMergeOptions, S3SqliteDb, S3VfsOptions, SnapshotManifest,
    branch_sqlite_prefix_with_store_ttl, clone_sqlite_prefix_with_store,
    gc_expired_branches_with_store, merge_branch_with_store_opts, set_branch_ttl_with_store,
};
use parking_lot::Mutex;

struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    seq: AtomicUsize,
    scope: String,
}

impl Bucket {
    fn new() -> Arc<Self> {
        let scope = uuid::Uuid::new_v4().to_string();
        Arc::new(Self { objects: Mutex::default(), seq: AtomicUsize::new(1), scope })
    }
    fn put(&self, key: &str, body: Bytes) -> String {
        let etag = format!("\"{}\"", self.seq.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body, etag.clone()));
        etag
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        match self.objects.lock().get(key) {
            Some((body, etag)) => Ok(ObjectData { body: body.clone(), etag: etag.clone() }),
            None => Err(S3Error::NotFound(key.into())),
        }
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.put(key, body.into()))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body.into()))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body.into()))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.objects.lock();
        let hits = g.range(prefix.to_string()..).take_while(|(k, _)| k.starts_with(prefix));
        Ok(hits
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
        true
    }
    fn bucket_scope(&self) -> Option<String> {
        Some(self.scope.clone())
    }
}

const MAIN: &str = "app/main";
const BR: &str = "app/preview";
const CLONE: &str = "app/keep";
/// Long after every TTL in here.
const LATER: Option<i64> = Some(4_000_000_000_000);

fn open(b: &Arc<Bucket>, prefix: &str) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.disk_cache_bytes = 0;
    S3SqliteDb::open_with_store(b.clone(), o).unwrap()
}

fn sql(b: &Arc<Bucket>, prefix: &str, sql: &str) {
    open(b, prefix).conn().execute_batch(sql).unwrap();
}

fn rows(b: &Arc<Bucket>, prefix: &str) -> String {
    let q = "SELECT group_concat(id || '=' || v, ' ') FROM (SELECT id, v FROM t ORDER BY id)";
    open(b, prefix).conn().query_row(q, [], |r| r.get(0)).unwrap()
}

/// A compacted database, a branch of it that expires in an hour, and a clone of that branch.
fn seed() -> Arc<Bucket> {
    let b = Bucket::new();
    sql(&b, MAIN, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a'), (2, 'b');");
    open(&b, MAIN).compact_and_gc().unwrap();
    let r = branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, BR, None, false, None, None, true, Some(3_600));
    assert!(r.unwrap().virtual_branch);
    sql(&b, BR, "INSERT INTO t VALUES (3, 'branch')");
    let r = clone_sqlite_prefix_with_store(b.clone(), BR, CLONE, None, None, false, None).unwrap();
    assert!(r.zero_copy, "the slow way never copied a TTL");
    b
}

fn expires(b: &Arc<Bucket>, prefix: &str) -> bool {
    let g = b.objects.lock();
    let m: SnapshotManifest = serde_json::from_slice(&g[&format!("{prefix}/manifest.json")].0).unwrap();
    m.expires_at_ms.is_some()
}

fn gc(b: &Arc<Bucket>, dry_run: bool) -> BranchGcReport {
    gc_expired_branches_with_store(b.clone(), Some("app"), LATER, dry_run).unwrap()
}

#[test]
fn gc_does_not_delete_a_clone_of_a_branch_that_expired() {
    let b = seed();
    assert!(expires(&b, BR));
    assert_eq!(gc(&b, false).reaped_prefixes, [BR]);
    assert_eq!(rows(&b, CLONE), "1=a 2=b 3=branch");
    assert!(!expires(&b, CLONE));
}

/// A clone from before the fix still has the TTL. What the docs tell its owner to do must work.
#[test]
fn a_dry_run_shows_an_old_clone_and_clearing_its_ttl_saves_it() {
    let b = seed();
    set_branch_ttl_with_store(b.clone(), CLONE, Some(60)).unwrap();
    assert_eq!(gc(&b, true).reaped_prefixes, [CLONE, BR]);
    set_branch_ttl_with_store(b.clone(), CLONE, None).unwrap();
    assert_eq!(gc(&b, true).reaped_prefixes, [BR]);
    assert_eq!(gc(&b, false).reaped_prefixes, [BR]);
    assert_eq!(rows(&b, CLONE), "1=a 2=b 3=branch");
}

/// `merge` without `--base-txid`, from the clone into the parent of the branch it was made from.
#[test]
fn a_clone_of_a_branch_can_be_merged_into_the_branchs_parent() {
    for main_moved in [false, true] {
        let b = seed();
        sql(&b, CLONE, "INSERT INTO t VALUES (4, 'clone')");
        if main_moved {
            sql(&b, MAIN, "INSERT INTO t VALUES (9, 'main')");
        }
        let o = LogicalMergeOptions::default();
        let r = merge_branch_with_store_opts(b.clone(), CLONE, MAIN, None, None, &o, None, None);
        let r = r.unwrap_or_else(|e| panic!("main moved: {main_moved}: {e}"));
        assert!(r.applied);
        let want = if main_moved { "1=a 2=b 3=branch 4=clone 9=main" } else { "1=a 2=b 3=branch 4=clone" };
        assert_eq!(rows(&b, MAIN), want, "main moved: {main_moved}, mode {}", r.mode);
    }
}
