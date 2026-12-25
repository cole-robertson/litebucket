//! A branch with a TTL has a marker in its parent that says when it expires. `gc-branches` follows it. If
//! something else lives under the branch's name by then, that is not what expired.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{
    BranchGcReport, S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_ttl, clone_sqlite_prefix_with_store,
    gc_expired_branches_with_store, push_sqlite_file_with_store, shred_prefix_with_store,
};
use parking_lot::Mutex;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    /// So many more deletions work, then none.
    deletions: Mutex<Option<usize>>,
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
        if let Some(left) = self.deletions.lock().as_mut() {
            if *left == 0 {
                return Err(S3Error::Status { status: 403, key: key.into(), body: String::new() });
            }
            *left -= 1;
        }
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
const PREVIEW: &str = "app/preview";
const FAR: i64 = 4_000_000_000_000;

fn open(b: &Arc<Bucket>, prefix: &str) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.disk_cache_bytes = 0;
    S3SqliteDb::open_with_store(b.clone(), o).unwrap()
}

fn name(b: &Arc<Bucket>, prefix: &str) -> Result<String, String> {
    let db = open(b, prefix);
    db.conn().query_row("SELECT name FROM t", [], |r| r.get(0)).map_err(|e| e.to_string())
}

fn create(b: &Arc<Bucket>, prefix: &str, name: &str) -> S3SqliteDb {
    let db = open(b, prefix);
    db.conn().execute_batch(&format!("CREATE TABLE t (name TEXT); INSERT INTO t VALUES ('{name}');")).unwrap();
    db
}

/// `app/main`, and a branch of it that expires in an hour.
fn main_and_preview() -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    create(&b, MAIN, "main").compact_and_gc().unwrap();
    let r = branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, PREVIEW, None, false, None, None, true, Some(3_600));
    assert!(r.unwrap().virtual_branch);
    b
}

/// What `gc-branches` does once the hour is over: for the whole bucket and for the parent only.
fn gc(b: &Arc<Bucket>, parent: Option<&str>) -> BranchGcReport {
    gc_expired_branches_with_store(b.clone(), parent, Some(FAR), false).unwrap()
}

fn local_file(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("lb-gc-{}.sqlite3", uuid::Uuid::new_v4()));
    let c = rusqlite::Connection::open(&path).unwrap();
    c.execute_batch(&format!("CREATE TABLE t (name TEXT); INSERT INTO t VALUES ('{name}');")).unwrap();
    path
}

#[test]
fn a_database_pushed_over_the_branch() {
    for parent in [None, Some(MAIN)] {
        let b = main_and_preview();
        let file = local_file("pushed");
        push_sqlite_file_with_store(b.clone(), PREVIEW, &file, true).unwrap();
        std::fs::remove_file(&file).unwrap();
        assert_eq!(name(&b, PREVIEW).unwrap(), "pushed");
        let report = gc(&b, parent);
        assert_eq!(name(&b, PREVIEW), Ok("pushed".into()), "{report:?}");
        // If `gc-branches` left the marker, the parent's next cleanup removes it.
        let main = open(&b, MAIN);
        main.conn().execute("UPDATE t SET name = 'main 2'", []).unwrap();
        main.compact_and_gc().unwrap();
        assert_eq!(b.keys("app/main/branches/"), Vec::<String>::new(), "the marker stays for ever");
        assert_eq!(name(&b, PREVIEW), Ok("pushed".into()));
    }
}

#[test]
fn a_copy_of_a_small_database_put_over_the_branch() {
    let b = main_and_preview();
    create(&b, "app/other", "other");
    clone_sqlite_prefix_with_store(b.clone(), "app/other", PREVIEW, None, None, true, None).unwrap();
    assert_eq!(name(&b, PREVIEW).unwrap(), "other");
    let report = gc(&b, None);
    assert_eq!(name(&b, PREVIEW), Ok("other".into()), "{report:?}");
}

/// Somebody removed the branch with S3 tools, and later used its name again.
#[test]
fn a_new_database_after_the_branch_was_deleted_by_hand() {
    let b = main_and_preview();
    for k in b.keys("app/preview/") {
        b.delete_object(&k).unwrap();
    }
    create(&b, PREVIEW, "new");
    let report = gc(&b, None);
    assert_eq!(name(&b, PREVIEW), Ok("new".into()), "{report:?}");
}

/// `shred` removes the marker, so this was never in danger.
#[test]
fn a_new_database_after_shred() {
    let b = main_and_preview();
    shred_prefix_with_store(b.clone(), PREVIEW).unwrap();
    create(&b, PREVIEW, "new");
    assert_eq!(gc(&b, None).expired_branches, 0);
    assert_eq!(name(&b, PREVIEW), Ok("new".into()));
}

/// Wherever `shred` stops, the branch does not come back. `shred` deletes the manifest first, so gc no
/// longer finds a branch whose `shred` stopped after that: what is left costs storage until the next
/// `shred`, but it can't be opened.
#[test]
fn a_shred_that_stopped_halfway() {
    for allowed in 0.. {
        let b = main_and_preview();
        let preview = open(&b, PREVIEW);
        preview.conn().execute("UPDATE t SET name = 'preview'", []).unwrap();
        preview.compact_and_gc().unwrap();
        preview.conn().execute("UPDATE t SET name = 'preview 2'", []).unwrap();
        drop(preview);
        *b.deletions.lock() = Some(allowed);
        let stopped = shred_prefix_with_store(b.clone(), PREVIEW).is_err();
        *b.deletions.lock() = None;
        gc(&b, None);
        let mut o = S3VfsOptions::new(PREVIEW);
        o.disk_cache_bytes = 0;
        match S3SqliteDb::open_with_store(b.clone(), o) {
            Ok(db) => assert_eq!(db.current_txid(), 0, "after {allowed} deletions"),
            Err(e) => assert!(e.to_string().contains("no commits for txid"), "after {allowed} deletions: {e}"),
        }
        shred_prefix_with_store(b.clone(), PREVIEW).unwrap();
        assert_eq!(b.keys("app/preview/"), Vec::<String>::new());
        assert_eq!(b.keys("app/main/branches/"), Vec::<String>::new());
        assert_eq!(name(&b, MAIN).unwrap(), "main");
        if !stopped {
            assert!(allowed > 3);
            break;
        }
    }
}

/// The branch itself still goes, with its marker, and so does a marker whose branch is gone.
#[test]
fn what_expired_is_still_removed() {
    for by_hand in [false, true] {
        let b = main_and_preview();
        if by_hand {
            for k in b.keys("app/preview/") {
                b.delete_object(&k).unwrap();
            }
        }
        gc(&b, None);
        assert_eq!(b.keys("app/preview/"), Vec::<String>::new());
        assert_eq!(b.keys("app/main/branches/"), Vec::<String>::new());
        assert_eq!(name(&b, MAIN).unwrap(), "main");
    }
}
