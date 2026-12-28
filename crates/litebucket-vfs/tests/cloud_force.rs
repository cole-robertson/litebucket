//! `clone --force` and `branch --force` replace a database in the bucket. They say OK only for exactly what
//! the source has. When they fail, `clone` leaves the old database or the new one, never neither.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::*;
use parking_lot::Mutex;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    /// From this write or delete below `app/dev/` on, all of them fail.
    dies_at: Mutex<Option<usize>>,
    changes: Mutex<Vec<String>>,
    /// Deletes below this fail, everything else works.
    keeps: Mutex<Option<&'static str>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
    }
    fn refused(&self, op: &str, key: &str) -> Result<(), S3Error> {
        let mut changes = self.changes.lock();
        let dead = self.dies_at.lock().is_some_and(|n| changes.len() >= n);
        let kept = op == "delete" && self.keeps.lock().is_some_and(|k| key.starts_with(k));
        if key.starts_with("app/dev/") && (dead || kept) {
            return Err(S3Error::Status { status: 403, key: key.into(), body: "AccessDenied".into() });
        }
        changes.push(format!("{op} {key}"));
        Ok(())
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
        self.refused("put", key)?;
        Ok(self.put(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.refused("put", key)?;
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.refused("put", key)?;
        if self.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.refused("delete", key)?;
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

fn key(n: u8) -> Option<EncryptionKey> {
    Some(EncryptionKey::from_bytes([n; 32]))
}
fn open(b: &Arc<Bucket>, prefix: &str, key: Option<EncryptionKey>) -> Result<S3SqliteDb, VfsError> {
    let mut o = S3VfsOptions::new(prefix);
    o.disk_cache_bytes = 0;
    o.encryption_key = key;
    S3SqliteDb::open_with_store(b.clone(), o)
}
/// Either what is in the database, or why it can't be read.
fn state(b: &Arc<Bucket>, prefix: &str, key: Option<EncryptionKey>) -> String {
    let read = || -> Result<String, VfsError> {
        let db = open(b, prefix, key)?;
        let check: String = db.conn().query_row("SELECT integrity_check FROM pragma_integrity_check LIMIT 1", [], |r| r.get(0))?;
        let rows: String = db.conn().query_row("SELECT group_concat(id || a) FROM (SELECT * FROM t ORDER BY id)", [], |r| r.get(0))?;
        Ok(format!("{check} {rows}"))
    };
    read().unwrap_or_else(|e| format!("error: {e}"))
}
fn branch(b: &Arc<Bucket>, force: bool, k: Option<EncryptionKey>) -> Result<CloneReport, VfsError> {
    branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, DEV, None, force, k.clone(), k, true, None)
}
fn clone(b: &Arc<Bucket>, force: bool, k: Option<EncryptionKey>) -> Result<CloneReport, VfsError> {
    clone_sqlite_prefix_with_store_keys(b.clone(), MAIN, DEV, None, None, force, k.clone(), k, true)
}

const OLD: &str = "ok 1main,2dev,3dev,4dev,5dev";
const NEW: &str = "ok 1main2,100main2";

/// `app/dev` is a branch with four commits of its own, `app/main` has moved on.
fn bucket() -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    let main = open(&b, MAIN, None).unwrap();
    main.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, pad BLOB); INSERT INTO t VALUES (1, 'main', randomblob(3000000));").unwrap();
    main.compact_and_gc().unwrap();
    assert!(branch(&b, false, None).unwrap().virtual_branch);
    let dev = open(&b, DEV, None).unwrap();
    for i in 2..6 {
        dev.conn().execute_batch(&format!("INSERT INTO t VALUES ({i}, 'dev', randomblob(5000))")).unwrap();
    }
    main.conn().execute_batch("UPDATE t SET a = 'main2'; INSERT INTO t VALUES (100, 'main2', randomblob(9000))").unwrap();
    main.compact_and_gc().unwrap();
    drop((dev, main));
    assert_eq!((state(&b, DEV, None).as_str(), state(&b, MAIN, None).as_str()), (OLD, NEW));
    b.changes.lock().clear();
    b
}

/// Credentials that may write but not delete, for example.
#[test]
fn old_commits_that_cannot_be_deleted_are_an_error() {
    let b = bucket();
    *b.keeps.lock() = Some("app/dev/ltx/");
    let res = branch(&b, true, None);
    *b.keeps.lock() = None;
    assert!(res.is_err(), "said OK, and app/dev is now: {}", state(&b, DEV, None));
    branch(&b, true, None).unwrap();
    assert_eq!(state(&b, DEV, None), NEW);
}

/// An app still has the old database open, and goes on with its next number. That one has to be taken in the new database, or the
/// app's commit lands in there, among rows that it has never seen.
#[test]
fn an_app_with_the_old_database_open_does_no_harm_to_the_new_one() {
    let mut wrong = Vec::new();
    for (what, copy) in [("clone", clone as Copy), ("branch", branch)] {
        for commits in [3, 9, 10, 11, 25] {
            for compacted in [false, true] {
                for (sync_mode, write_lease) in [(SyncMode::Strict, false), (SyncMode::Strict, true), (SyncMode::Batched, false), (SyncMode::Batched, true)] {
                    let b = Arc::new(Bucket::default());
                    let mut o = S3VfsOptions::new(DEV);
                    (o.disk_cache_bytes, o.sync_mode, o.write_lease) = (0, sync_mode, write_lease);
                    let app = S3SqliteDb::open_with_store(b.clone(), o).unwrap();
                    let main = open(&b, MAIN, None).unwrap();
                    for (db, name, commits) in [(&app, "old", 10), (&main, "new", commits)] {
                        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT)").unwrap();
                        for _ in 1..commits {
                            db.conn().execute("INSERT INTO t (a) VALUES (?1)", [name]).unwrap();
                            db.flush().unwrap();
                        }
                    }
                    if compacted {
                        main.compact_and_gc().unwrap();
                    }
                    copy(&b, true, None).unwrap();
                    let new = state(&b, DEV, None);
                    assert_eq!(new, state(&b, MAIN, None));
                    // Most of them are refused. After that, the app may go on with the new one.
                    app.conn().busy_timeout(std::time::Duration::ZERO).unwrap();
                    for _ in 0..3 {
                        let _ = app.conn().execute("INSERT INTO t (a) VALUES ('late')", []);
                        let _ = app.flush();
                    }
                    let now = state(&b, DEV, None);
                    if !now.starts_with(&new) || now.contains("old") {
                        wrong.push(format!("{what}, {commits} commits, compacted {compacted}, {sync_mode:?}, lease {write_lease}: {now}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} of 80 are damaged:\n{}", wrong.len(), wrong.join("\n"));
}

/// The process dies, or the bucket fails, at each request that changes something.
#[test]
fn a_forced_copy_that_dies() {
    for (what, copy) in [("clone", clone as Copy), ("branch", branch)] {
        let b = bucket();
        copy(&b, true, None).unwrap();
        assert_eq!(state(&b, DEV, None), NEW);
        let changes = b.changes.lock().len();
        assert!(changes > 3, "{changes}");
        for at in 0..changes {
            let b = bucket();
            *b.dies_at.lock() = Some(at);
            let res = copy(&b, true, None);
            *b.dies_at.lock() = None;
            let now = state(&b, DEV, None);
            let ok = match res {
                Ok(_) => now == NEW,
                // `branch` has to delete the old one first. What is left must not pass for the new one.
                Err(_) => now == NEW || now == OLD || (what == "branch" && now.starts_with("error")),
            };
            assert!(ok, "{what} died at {at} of {changes}, and app/dev is now: {now}");
            copy(&b, true, None).unwrap();
            assert_eq!(state(&b, DEV, None), NEW, "{what} again after {at}");
        }
    }
}

#[test]
fn without_force_nothing_is_replaced() {
    let b = bucket();
    assert!(clone(&b, false, None).unwrap_err().to_string().contains("already exists"));
    assert!(branch(&b, false, None).unwrap_err().to_string().contains("already exists"));
    assert_eq!((state(&b, DEV, None).as_str(), b.changes.lock().len()), (OLD, 0));
}

type Copy = fn(&Arc<Bucket>, bool, Option<EncryptionKey>) -> Result<CloneReport, VfsError>;

/// After `rekey --envelope` the data key is in the manifest, wrapped for one prefix. Returns `app/main`, which
/// has been compacted since, and its copy in `app/dev`.
fn envelope_copy(copy: Copy) -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    let main = open(&b, MAIN, key(1)).unwrap();
    main.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, pad BLOB); INSERT INTO t VALUES (1, 'main', randomblob(3000000));").unwrap();
    main.compact_and_gc().unwrap();
    drop(main);
    rekey_envelope_with_store(b.clone(), MAIN, key(1).unwrap(), key(2).unwrap(), Some("k2".into())).unwrap();
    let main = open(&b, MAIN, key(2)).unwrap();
    main.conn().execute("INSERT INTO t VALUES (2, 'main', NULL)", []).unwrap();
    main.compact_and_gc().unwrap();
    assert!(copy(&b, false, key(2)).unwrap().zero_copy);
    b
}

#[test]
fn a_copy_of_an_envelope_encrypted_database_can_be_read() {
    for (what, copy) in [("clone", clone as Copy), ("branch", branch)] {
        let b = envelope_copy(copy);
        assert_eq!(state(&b, DEV, key(2)), "ok 1main,2main", "{what}");
        copy(&b, true, key(2)).unwrap();
        assert_eq!(state(&b, DEV, key(2)), "ok 1main,2main", "{what} --force");
    }
}

/// The database has a key of its own, and this isn't the one for it. The clone says so before it copies anything, so the next try with the
/// right key needs no `--force`.
#[test]
fn a_clone_with_the_wrong_key_leaves_nothing_behind() {
    let b = envelope_copy(clone);
    // It comes after the snapshot, and those are copied first.
    open(&b, MAIN, key(2)).unwrap().conn().execute("INSERT INTO t VALUES (3, 'main', NULL)", []).unwrap();
    let copy = |k| clone_sqlite_prefix_with_store_keys(b.clone(), MAIN, "app/new", None, None, false, key(k), key(k), true);
    copy(1).unwrap_err();
    let left: Vec<String> = b.objects.lock().keys().filter(|key| key.starts_with("app/new/")).cloned().collect();
    assert_eq!(left, [""; 0]);
    assert!(copy(2).unwrap().zero_copy);
    assert_eq!(state(&b, "app/new", key(2)), "ok 1main,2main,3main");
}

/// A clone over a database keeps the note of what the branch was forked from. The key stays the one of the
/// database that was there, and it starts a new life.
#[test]
fn a_clone_of_an_envelope_encrypted_branch_can_be_merged() {
    let b = envelope_copy(clone);
    let manifest = |p: &str| -> SnapshotManifest {
        serde_json::from_slice(&b.get_object(&format!("{p}/manifest.json")).unwrap().body).unwrap()
    };
    let br = "app/branch";
    branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, br, None, false, key(2), key(2), true, None).unwrap();
    open(&b, br, key(2)).unwrap().conn().execute("INSERT INTO t VALUES (3, 'branch', NULL)", []).unwrap();
    let old = manifest(DEV);
    clone_sqlite_prefix_with_store_keys(b.clone(), br, DEV, None, None, true, key(2), key(2), true).unwrap();
    let (new, from) = (manifest(DEV), manifest(br));
    assert!(old.wrapped_dek.is_some() && new.wrapped_dek == old.wrapped_dek);
    assert!(new.life.is_some() && new.life != old.life && new.life != from.life);
    assert_eq!((new.fork_parent_prefix, new.fork_txid), (Some(MAIN.to_string()), from.fork_txid));
    assert_eq!(state(&b, DEV, key(2)), "ok 1main,2main,3branch");
    let o = LogicalMergeOptions::default();
    merge_branch_with_store_opts(b.clone(), DEV, MAIN, None, None, &o, key(2), key(2)).unwrap();
    assert_eq!(state(&b, MAIN, key(2)), "ok 1main,2main,3branch");
}

#[test]
fn a_wrong_key_is_noticed_before_anything_is_deleted() {
    for (what, copy) in [("clone", clone as Copy), ("branch", branch)] {
        let b = envelope_copy(branch);
        b.changes.lock().clear();
        copy(&b, true, key(3)).expect_err("wrong key");
        let changed: Vec<String> = b.changes.lock().iter().filter(|c| c.contains(DEV)).cloned().collect();
        assert!(changed.is_empty(), "{what}: {changed:?}");
        assert_eq!(state(&b, DEV, key(2)), "ok 1main,2main", "{what}");
    }
}
