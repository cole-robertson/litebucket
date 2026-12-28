//! A branch says in its manifest that it is one, what it was forked from, and when it expires. A small
//! database has no manifest until it is first compacted, and neither had a branch of it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    BranchGcReport, EncryptionKey, LogicalMergeOptions, S3SqliteDb, S3VfsOptions, SnapshotManifest, VfsError,
    branch_sqlite_prefix_with_store_ttl, diff_prefixes_with_store_opts,
    gc_expired_branches_with_store, merge_branch_with_store_opts, promote_branch_with_store,
    set_branch_ttl_with_store, shred_prefix_with_databases_below, shred_prefix_with_store,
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
    // An encrypted one has an empty one from its first commit on: it says which key it has.
    assert_eq!(manifest(&b, MAIN).map(|m| m.snapshot_txid), key.map(|_| 0));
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

/// Databases below the name of the branch, one of them compacted, and a file that is none.
fn databases_below(b: &Arc<Bucket>) {
    for name in ["pr-1", "pr-2"] {
        let prefix = format!("{BR}/{name}");
        sql(b, &prefix, &format!("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, '{name}')"));
        if name == "pr-1" {
            try_open(b, &prefix, None).unwrap().compact_and_gc().unwrap();
            sql(b, &prefix, "INSERT INTO t VALUES (2, 'more')");
        }
        b.put(&format!("{prefix}/write_lock.json"), Bytes::from_static(b"somebody's lease"));
    }
    b.put(&format!("{BR}/notes.txt"), Bytes::from_static(b"no database"));
}

/// The files of the branch itself.
fn own(key: &str) -> bool {
    ["manifest.json", "write_lock.json", "lease.json", "ltx/", "snapshots/"].iter().any(|n| key.starts_with(&format!("{BR}/{n}")))
}

/// Every other file, with its content and its ETag.
fn others(b: &Arc<Bucket>) -> BTreeMap<String, (Bytes, String)> {
    b.objects.lock().clone().into_iter().filter(|(k, _)| !own(k)).collect()
}

fn assert_the_databases_below_can_be_read(b: &Arc<Bucket>, what: &str) {
    assert_eq!(rows(b, "app/preview/pr-1").as_deref(), Ok("1=pr-1 2=more"), "{what}");
    assert_eq!(rows(b, "app/preview/pr-2").as_deref(), Ok("1=pr-2"), "{what}");
}

/// What lies in `branches/` below the name: pins, which say that a branch still needs the files of the database there.
#[derive(Clone, Copy, Debug, PartialEq)]
enum InBranches {
    Nothing,
    /// The pin of a branch that is gone.
    DeadPin,
    /// The same, and by now somebody has a small database with its name.
    PinOfAnother,
    /// The pin of a branch that still reads pieces.
    Pin,
    /// A pin that nobody can read.
    UnreadablePin,
    /// Somebody has a database there. Its manifest is no pin.
    Database,
    /// A small one, without a manifest.
    SmallDatabase,
}

/// If the last step of a branch fails, its copy is cleared away, and nothing else.
#[test]
fn a_branch_that_fails_spares_the_databases_below_its_name() {
    const PIN: &str = "app/preview/branches/0123456789abcdef.json";
    use InBranches::*;
    // Copies: of a small database, and of a point in time. The last one copies nothing.
    for (compacted, at) in [(false, None), (false, Some(2)), (true, Some(2)), (true, None)] {
        for in_branches in [Nothing, DeadPin, PinOfAnother, Pin, UnreadablePin, Database, SmallDatabase] {
            let what = format!("compacted {compacted}, at {at:?}, {in_branches:?}");
            let b = small_db(None);
            if compacted {
                try_open(&b, MAIN, None).unwrap().compact_and_gc().unwrap();
            }
            databases_below(&b);
            match in_branches {
                Nothing => {}
                Database | SmallDatabase => {
                    sql(&b, "app/preview/branches/pr-3", "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
                    if in_branches == Database {
                        try_open(&b, "app/preview/branches/pr-3", None).unwrap().compact_and_gc().unwrap();
                    }
                }
                DeadPin | PinOfAnother | Pin => {
                    let piece = format!("{BR}/snapshots/c00000000-0000000000000001-0123456789ab.ltx");
                    b.put(PIN, format!(r#"{{"branch_prefix":"app/child","manifest_txid":1,"pinned_keys":["{piece}"],"created_at_ms":0}}"#).into());
                }
                UnreadablePin => {
                    b.put(PIN, Bytes::from_static(b"half a pin"));
                }
            }
            if matches!(in_branches, PinOfAnother | Pin) {
                b.put("app/child/ltx/0000000000000001.ltx", Bytes::from_static(b"a commit"));
            }
            if in_branches == Pin {
                let manifest = format!(r#"{{"snapshot_txid":1,"page_size":4096,"commit_pages":1,"updated_at_ms":0,"parent_prefixes":["{BR}"]}}"#);
                b.put("app/child/manifest.json", manifest.into());
            }
            let mut had = others(&b);
            *b.refuse.lock() = Some(format!("{BR}/manifest.json"));
            branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, BR, at, false, None, None, true, Some(60))
                .expect_err("the manifest can't be written");
            let copies = !compacted || at.is_some();
            if copies && matches!(in_branches, DeadPin | PinOfAnother) {
                had.remove(PIN);
            }
            let now = others(&b);
            assert!(now == had, "{what}: of {} other files these are left: {:?}", had.len(), now.keys());
            assert_the_databases_below_can_be_read(&b, &what);
            // A living branch may need the files, and so may a pin that nobody can read. Then nothing is deleted.
            let stays = copies && matches!(in_branches, Pin | UnreadablePin);
            let left: Vec<_> = keys(&b, BR).into_iter().filter(|k| own(k)).collect();
            assert_eq!(left.is_empty(), !stays, "{what}: {left:?}");
        }
    }
}

/// `gc-branches` deletes the one database whose time is up. A branch below its name goes too if its own time is up.
#[test]
fn an_expired_branch_spares_the_databases_below_its_name() {
    const BELOW: &str = "app/preview/pr-3";
    for compacted in [false, true] {
        for folder in [None, Some("app")] {
            let what = format!("compacted {compacted}, looks below {folder:?}");
            let b = small_db(None);
            if compacted {
                try_open(&b, MAIN, None).unwrap().compact_and_gc().unwrap();
            }
            databases_below(&b);
            let had = b.objects.lock().clone();
            for branch in [BR, BELOW] {
                let made = branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, branch, None, false, None, None, true, Some(3_600));
                assert_eq!(made.unwrap().virtual_branch, compacted, "{what}");
                sql(&b, branch, "INSERT INTO t VALUES (9, 'mine')");
                // `litebucket run` writes it. If it stayed, the next `overlay push` to this name would be refused.
                b.put(&format!("{branch}/lease.json"), Bytes::from_static(b"{}"));
            }
            let everything = b.objects.lock().clone();
            let gc = |now_ms, dry_run| gc_expired_branches_with_store(b.clone(), folder, now_ms, dry_run).unwrap();
            assert_eq!(gc(None, false).expired_branches, 0, "{what}: too early");
            assert_eq!(gc(Some(FAR), true).reaped_prefixes, [BR, BELOW], "{what}");
            assert!(*b.objects.lock() == everything, "{what}: a dry run has changed something");
            assert_eq!(gc(Some(FAR), false).reaped_prefixes, [BR, BELOW], "{what}");
            // As it was before the two branches: nothing of theirs is left, and nothing else is gone.
            let now = b.objects.lock().clone();
            assert!(now == had, "{what}: before {:?}, now {:?}", had.keys(), now.keys());
            assert_the_databases_below_can_be_read(&b, &what);
        }
    }
}

/// The command means everything below the prefix, if somebody says so.
#[test]
fn shred_deletes_the_databases_below_the_name_too() {
    let b = small_db(None);
    branch(&b, None, None);
    databases_below(&b);
    let had = b.objects.lock().clone();
    let refused = shred_prefix_with_store(b.clone(), BR).unwrap_err();
    assert!(matches!(refused, VfsError::DatabasesBelow { .. }) && *b.objects.lock() == had, "{refused}");
    let report = shred_prefix_with_databases_below(b.clone(), BR).unwrap();
    assert_eq!(keys(&b, BR), Vec::<String>::new());
    assert!(report.deleted_objects > 8 && report.remaining_objects == 0, "{report:?}");
    assert_eq!(rows(&b, MAIN).unwrap(), "1=a 2=b 3=c");
}
