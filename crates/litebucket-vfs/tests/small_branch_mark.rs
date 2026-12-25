//! A branch says in its manifest that it is one, what it was forked from, and when it expires. A small
//! database has no manifest until it is first compacted, and neither had a branch of it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    BranchGcReport, EncryptionKey, LogicalMergeOptions, S3SqliteDb, S3VfsOptions, SnapshotManifest,
    branch_sqlite_prefix_with_store_ttl, diff_prefixes_with_store_opts,
    gc_expired_branches_with_store, merge_branch_with_store_opts, promote_branch_with_store,
    set_branch_ttl_with_store, shred_prefix_with_store,
};
use parking_lot::Mutex;

struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    /// Refuses to write this key.
    refuse: Mutex<Option<String>>,
    seq: AtomicUsize,
    scope: String,
}

impl Bucket {
    fn new() -> Arc<Self> {
        let scope = uuid::Uuid::new_v4().to_string();
        Arc::new(Self { objects: Mutex::default(), refuse: Mutex::default(), seq: AtomicUsize::new(1), scope })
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
        if self.refuse.lock().as_deref() == Some(key) {
            return Err(S3Error::Status { status: 403, key: key.into(), body: String::new() });
        }
        Ok(self.put(key, body.into()))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.refuse.lock().as_deref() == Some(key) {
            return Err(S3Error::Status { status: 403, key: key.into(), body: String::new() });
        }
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body.into()))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.refuse.lock().as_deref() == Some(key) {
            return Err(S3Error::Status { status: 403, key: key.into(), body: String::new() });
        }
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
const FAR: i64 = 4_000_000_000_000;

fn try_open(b: &Arc<Bucket>, prefix: &str, key: Option<&EncryptionKey>) -> Result<S3SqliteDb, String> {
    let mut o = S3VfsOptions::new(prefix);
    o.disk_cache_bytes = 0;
    o.encryption_key = key.cloned();
    S3SqliteDb::open_with_store(b.clone(), o).map_err(|e| e.to_string())
}

fn sql(b: &Arc<Bucket>, prefix: &str, sql: &str) {
    try_open(b, prefix, None).unwrap().conn().execute_batch(sql).unwrap();
}

/// `id=v` of every row of `t`.
fn rows(b: &Arc<Bucket>, prefix: &str) -> Result<String, String> {
    let db = try_open(b, prefix, None)?;
    let q = "SELECT group_concat(id || '=' || v, ' ') FROM (SELECT id, v FROM t ORDER BY id)";
    db.conn().query_row(q, [], |r| r.get(0)).map_err(|e| e.to_string())
}

/// A database that was never compacted: a few frames, no manifest.
fn small_db(key: Option<&EncryptionKey>) -> Arc<Bucket> {
    let b = Bucket::new();
    let db = try_open(&b, MAIN, key).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a'), (2, 'b');").unwrap();
    db.conn().execute_batch("INSERT INTO t VALUES (3, 'c');").unwrap();
    drop(db);
    assert!(manifest(&b, MAIN).is_none());
    b
}

fn manifest(b: &Arc<Bucket>, prefix: &str) -> Option<SnapshotManifest> {
    let g = b.objects.lock();
    g.get(&format!("{prefix}/manifest.json")).map(|(m, _)| serde_json::from_slice(m).unwrap())
}

fn branch(b: &Arc<Bucket>, at: Option<u64>, ttl: Option<u64>) {
    branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, BR, at, false, None, None, true, ttl).unwrap();
}

fn gc(b: &Arc<Bucket>, now_ms: Option<i64>) -> BranchGcReport {
    gc_expired_branches_with_store(b.clone(), Some("app"), now_ms, false).unwrap()
}

fn keys(b: &Arc<Bucket>, prefix: &str) -> Vec<String> {
    b.objects.lock().keys().filter(|k| k.starts_with(&format!("{prefix}/"))).cloned().collect()
}

#[test]
fn a_branch_of_a_small_database_says_that_it_is_one() {
    for (at, ttl) in [(None, None), (None, Some(3_600)), (Some(2), Some(3_600))] {
        let b = small_db(None);
        let head = try_open(&b, MAIN, None).unwrap().current_txid();
        branch(&b, at, ttl);
        let m = manifest(&b, BR).expect("without a manifest nothing says that this is a branch");
        assert_eq!(m.fork_parent_prefix.as_deref(), Some(MAIN));
        assert_eq!(m.fork_txid, Some(at.unwrap_or(head)));
        assert_eq!(m.expires_at_ms.is_some(), ttl.is_some());
        assert_eq!(rows(&b, BR).unwrap(), if at.is_some() { "1=a 2=b" } else { "1=a 2=b 3=c" });
        // And it still does after commits and a compaction of its own.
        sql(&b, BR, "INSERT INTO t VALUES (9, 'mine')");
        try_open(&b, BR, None).unwrap().compact_and_gc().unwrap();
        let m = manifest(&b, BR).unwrap();
        assert_eq!((m.fork_parent_prefix.as_deref(), m.expires_at_ms.is_some()), (Some(MAIN), ttl.is_some()));
    }
}

#[test]
fn it_expires_and_nothing_else_does() {
    let b = small_db(None);
    branch(&b, None, Some(3_600));
    assert_eq!(gc(&b, None).reaped_prefixes, Vec::<String>::new());
    assert_eq!(rows(&b, BR).unwrap(), "1=a 2=b 3=c");
    assert_eq!(gc(&b, Some(FAR)).reaped_prefixes, [BR]);
    assert_eq!(keys(&b, BR), Vec::<String>::new());
    assert_eq!(rows(&b, MAIN).unwrap(), "1=a 2=b 3=c");
}

/// No `--base-txid`: the branch knows where it was forked.
#[test]
fn it_can_be_merged_promoted_and_compared() {
    let changed = || {
        let b = small_db(None);
        branch(&b, None, None);
        sql(&b, BR, "UPDATE t SET v = 'B' WHERE id = 2; INSERT INTO t VALUES (10, 'new');");
        b
    };
    let merge = |b: &Arc<Bucket>| {
        merge_branch_with_store_opts(b.clone(), BR, MAIN, None, None, &LogicalMergeOptions::default(), None, None)
            .map_err(|e| e.to_string())
    };
    let b = changed();
    assert!(merge(&b).unwrap().applied);
    assert_eq!(rows(&b, MAIN).unwrap(), "1=a 2=B 3=c 10=new");

    for compact_main in [false, true] {
        let b = changed();
        sql(&b, MAIN, "INSERT INTO t VALUES (20, 'main');");
        if compact_main {
            try_open(&b, MAIN, None).unwrap().compact_and_gc().unwrap();
        }
        assert!(merge(&b).unwrap().applied);
        assert_eq!(rows(&b, MAIN).unwrap(), "1=a 2=B 3=c 10=new 20=main");
    }

    let b = changed();
    let d = diff_prefixes_with_store_opts(b.clone(), MAIN, BR, None, None, true, true, 100).unwrap();
    assert_eq!((d.row_diffs[0].inserted, d.row_diffs[0].modified, d.row_diffs[0].deleted), (1, 1, 0));
    promote_branch_with_store(b.clone(), BR, MAIN, None, false, None, None).unwrap();
    assert_eq!(rows(&b, MAIN).unwrap(), "1=a 2=B 3=c 10=new");
}

#[test]
fn it_is_a_full_copy_and_survives_its_parent() {
    let b = small_db(None);
    branch(&b, None, None);
    shred_prefix_with_store(b.clone(), MAIN).unwrap();
    assert_eq!(keys(&b, MAIN), Vec::<String>::new());
    assert_eq!(rows(&b, BR).unwrap(), "1=a 2=b 3=c");
}

#[test]
fn an_encrypted_one_keeps_its_mark_and_its_key() {
    let key = EncryptionKey::from_bytes([7; 32]);
    let b = small_db(Some(&key));
    let k = || Some(key.clone());
    branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, BR, None, false, k(), k(), true, Some(60)).unwrap();
    assert!(manifest(&b, BR).expect("no mark").expires_at_ms.is_some());
    let db = try_open(&b, BR, Some(&key)).unwrap();
    assert_eq!(db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 3);
    assert!(rows(&b, BR).is_err(), "readable without the key");
}

/// If the mark can't be written there is no branch. It would pass for a database of its own.
#[test]
fn without_its_mark_there_is_no_branch() {
    let b = small_db(None);
    *b.refuse.lock() = Some(format!("{BR}/manifest.json"));
    branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, BR, None, false, None, None, true, Some(60))
        .expect_err("the TTL can't be stored");
    assert_eq!(keys(&b, BR), Vec::<String>::new());
    *b.refuse.lock() = None;
    branch(&b, None, Some(60));
    assert!(manifest(&b, BR).unwrap().expires_at_ms.is_some());
}

/// What an older release left behind can't be told from a database of its own, so gc leaves it alone
/// for ever. Its owner can give it a TTL: compact it once, then `ttl`.
#[test]
fn a_copy_without_a_mark_is_never_collected() {
    let b = small_db(None);
    let copy: Vec<_> = b.objects.lock().iter().map(|(k, v)| (k.replace(MAIN, "app/old-preview"), v.0.clone())).collect();
    for (k, body) in copy {
        b.put(&k, body);
    }
    assert_eq!(gc(&b, Some(FAR)).expired_branches, 0);
    assert_eq!(rows(&b, "app/old-preview").unwrap(), "1=a 2=b 3=c");
    try_open(&b, "app/old-preview", None).unwrap().compact_and_gc().unwrap();
    assert_eq!(gc(&b, Some(FAR)).expired_branches, 0);
    set_branch_ttl_with_store(b.clone(), "app/old-preview", Some(60)).unwrap();
    assert_eq!(gc(&b, Some(FAR)).reaped_prefixes, ["app/old-preview"]);
    assert_eq!(rows(&b, MAIN).unwrap(), "1=a 2=b 3=c");
}
