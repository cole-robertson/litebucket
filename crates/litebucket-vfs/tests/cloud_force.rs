//! `clone --force` and `branch --force` replace a database in the bucket. They say OK only for exactly what
//! the source has. When they fail, `clone` leaves the old database or the new one, never neither.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::*;
use parking_lot::Mutex;

type Hook = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    /// From this write or delete below `app/dev/` on, all of them fail.
    dies_at: Mutex<Option<usize>>,
    changes: Mutex<Vec<String>>,
    /// Deletes below this fail, everything else works.
    keeps: Mutex<Option<&'static str>>,
    /// Commits with a name that ends like this don't arrive, and the answer only comes when the time for it is up.
    hangs: Mutex<Option<&'static str>>,
    /// Commits go up over a line with 1 Mbit/s.
    slow_line: AtomicBool,
    /// For each try of a commit to `app/dev` under the write lease of the clone: how many milliseconds longer the lease lasts than the try.
    lease_left: Mutex<Vec<i64>>,
    /// Runs before this write or delete below `app/dev/`.
    before: Mutex<Option<(usize, Hook)>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
    }
    fn refused(&self, op: &str, key: &str) -> Result<(), S3Error> {
        let due = self.before.lock().take_if(|(n, _)| key.starts_with("app/dev/") && self.changes.lock().len() >= *n);
        if let Some((_, run)) = due {
            run();
        }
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
    fn put_if_none_match_with_timeout(&self, key: &str, body: Vec<u8>, timeout: Duration) -> Result<String, S3Error> {
        if key.starts_with("app/dev/ltx/")
            && let Ok(lease) = self.get_object("app/dev/write_lock.json")
        {
            let lease: serde_json::Value = serde_json::from_slice(&lease.body).unwrap();
            if lease["owner"].as_str().unwrap().starts_with("command-") {
                self.lease_left.lock().push(lease["expires_at_ms"].as_i64().unwrap() - now_ms() - timeout.as_millis() as i64);
            }
        }
        let hangs = self.hangs.lock().is_some_and(|end| key.ends_with(end));
        let takes = Duration::from_secs_f64(if self.slow_line.load(SeqCst) { body.len() as f64 / 125_000.0 } else { 0.0 });
        std::thread::sleep(if hangs { timeout } else { takes.min(timeout) });
        if hangs || takes > timeout {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "no answer in time".into() });
        }
        self.put_if_none_match(key, body)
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



fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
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
                    app.conn().busy_timeout(Duration::ZERO).unwrap();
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

/// `app/main` has a snapshot and two commits after that. There is no `app/dev`.
fn only_main(k: Option<EncryptionKey>) -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    let main = open(&b, MAIN, k.clone()).unwrap();
    main.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, pad BLOB); INSERT INTO t VALUES (1, 'main', randomblob(3000000));").unwrap();
    main.compact_and_gc().unwrap();
    main.conn().execute_batch("UPDATE t SET a = 'main2'").unwrap();
    main.conn().execute_batch("INSERT INTO t VALUES (100, 'main2', randomblob(9000))").unwrap();
    drop(main);
    assert_eq!(state(&b, MAIN, k), NEW);
    b.changes.lock().clear();
    b
}
const APP: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT); INSERT INTO t VALUES (7, 'app')";

fn files(b: &Arc<Bucket>, below: &str) -> Vec<String> {
    b.objects.lock().keys().filter(|key| key.starts_with(below)).cloned().collect()
}

/// What `app/main` had at its last snapshot. A copy begins with that, and its second commit has the rest.
const SNAPSHOT: &str = "ok 1main";

/// An app creates its own database under the new name while the copy is made. Both were told OK, and the copy replaced what the app had
/// written until then.
#[test]
fn a_clone_next_to_a_new_app() {
    for (k, force) in [(None, false), (None, true), (key(1), false), (key(1), true)] {
        next_to_a_new_app(|| only_main(k.clone()), k.clone(), force, false);
    }
    // The app gives its database a key of its own. With two keys, nobody could read it.
    next_to_a_new_app(|| only_main(key(1)), key(1), false, true);
}

/// So much has changed since the source's snapshot, more than four pieces, that the copy has everything in its first commit.
#[test]
fn a_clone_with_many_changes_next_to_a_new_app() {
    let source = || {
        let b = Arc::new(Bucket::default());
        let mut o = S3VfsOptions::new(MAIN);
        (o.disk_cache_bytes, o.snapshot_chunk_pages) = (0, 16);
        let main = S3SqliteDb::open_with_store(b.clone(), o).unwrap();
        main.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, pad BLOB); INSERT INTO t VALUES (1, 'main', randomblob(30000));").unwrap();
        main.compact_and_gc().unwrap();
        // Small ones, because a commit with more than 16 pages makes a snapshot of its own.
        for sql in ["INSERT INTO t VALUES (50, 'x', randomblob(30000))"; 9] {
            main.conn().execute_batch(sql).unwrap();
            main.conn().execute_batch("UPDATE t SET id = 50 + (SELECT max(id) FROM t) WHERE id = 50").unwrap();
        }
        main.conn().execute_batch("DELETE FROM t WHERE id > 1").unwrap();
        main.conn().execute_batch("UPDATE t SET a = 'main2'; INSERT INTO t VALUES (100, 'main2', randomblob(9000))").unwrap();
        b.changes.lock().clear();
        b
    };
    let b = source();
    // As if it were a branch: a clone of one can be merged into what the branch was made from.
    let manifest = |name: &str| serde_json::from_slice::<SnapshotManifest>(&b.get_object(name).unwrap().body).unwrap();
    let mut branch = manifest("app/main/manifest.json");
    (branch.fork_parent_prefix, branch.fork_txid) = (Some("app/origin".into()), Some(1));
    b.put("app/main/manifest.json", serde_json::to_vec(&branch).unwrap());
    assert_eq!(clone(&b, false, None).unwrap().dest_txid, 1);
    let copy = manifest("app/dev/manifest.json");
    assert_eq!((copy.fork_parent_prefix, copy.fork_txid), (branch.fork_parent_prefix, branch.fork_txid));
    next_to_a_new_app(source, None, false, false);
}

fn next_to_a_new_app(source: impl Fn() -> Arc<Bucket>, k: Option<EncryptionKey>, force: bool, envelope: bool) {
    for at in 0.. {
        let b = source();
        let mut o = S3VfsOptions::new(DEV);
        (o.disk_cache_bytes, o.encryption_key, o.envelope_encryption) = (0, k.clone(), envelope);
        let app = S3SqliteDb::open_with_store(b.clone(), o).unwrap();
        let (told, tell) = std::sync::mpsc::channel();
        let write = move || told.send(app.conn().execute_batch(APP).is_ok()).unwrap();
        *b.before.lock() = Some((at, Box::new(write)));
        let copied = clone(&b, force, k.clone()).map_err(|e| e.to_string());
        let Ok(told) = tell.try_recv() else {
            copied.unwrap();
            assert!(at > 2, "{at}");
            break;
        };
        let now = state(&b, DEV, k.clone());
        let what = format!("--force {force}, before change {at}: clone {copied:?}, the app was told OK: {told}, and there is now: {now}");
        assert_eq!(now, if told { "ok 7app" } else { NEW }, "{what}");
        assert_eq!(copied.is_ok(), !told, "{what}");
        if let Err(e) = copied {
            assert!(e.contains("somebody has created a database at 'app/dev'"), "{e}");
            assert_eq!(files(&b, "app/dev/snapshots/"), [""; 0], "{what}");
        }
    }
}

/// The app finds the first commit of the copy and writes before the second one is there. Then its rows stay, and the clone says what is
/// missing, without advice that would delete them. In batched mode, the app would say OK before it has uploaded anything. For that it needs
/// the write lease, and waits until the copy is complete.
#[test]
fn an_app_writes_between_the_two_commits() {
    for batched in [false, true] {
        let (mut between, mut waited) = (0, 0);
        for at in 0.. {
            let b = only_main(None);
            let mut o = S3VfsOptions::new(DEV);
            o.disk_cache_bytes = 0;
            if batched {
                (o.sync_mode, o.write_lease, o.flush_interval_ms) = (SyncMode::Batched, true, 3_600_000);
            }
            let (store, (told, tell)) = (b.clone(), std::sync::mpsc::channel());
            let done = Arc::new(AtomicU64::new(0));
            let app_done = done.clone();
            let write = move || {
                std::thread::spawn(move || {
                    let app = S3SqliteDb::open_with_store(store, o).unwrap();
                    // Nothing uploads by itself, as if the bucket were slow.
                    app.set_simulated_sigstop(batched);
                    let ok = app.conn().execute_batch("PRAGMA busy_timeout = 20000; INSERT INTO t VALUES (7, 'app', NULL)").is_ok();
                    app_done.store(1, SeqCst);
                    told.send((app, ok)).unwrap();
                });
                for _ in 0..30 {
                    if done.load(SeqCst) == 0 {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
            };
            *b.before.lock() = Some((at, Box::new(write)));
            let copied = clone(&b, false, None).map_err(|e| e.to_string());
            if b.before.lock().is_some() {
                break;
            }
            let (app, ok) = tell.recv().unwrap();
            app.set_simulated_sigstop(false);
            let _ = app.flush();
            drop(app);
            let now = state(&b, DEV, None);
            let what = format!("batched {batched}, before change {at}: clone {copied:?}, the app was told OK: {ok}, and there is now: {now}");
            assert_eq!(now.contains("7app"), ok, "{what}");
            match copied {
                Ok(_) => {
                    waited += u64::from(ok);
                    assert_eq!(now.replace(",7app", ""), NEW, "{what}");
                }
                Err(e) => {
                    between += 1;
                    assert!(e.contains("Nothing was lost. Clone to another name") && !e.contains("--force"), "{e}");
                    assert_eq!(now, format!("{SNAPSHOT},7app"), "{what}");
                }
            }
        }
        assert_eq!((between, waited > 0), if batched { (0, true) } else { (1, waited > 0) }, "batched {batched}");
    }
}

/// An app has the name open with the write lease before its copy is there, and keeps the lease for as long as it runs: it waits for its
/// tables, or has just begun a transaction. The clone can't have the lease then, and doesn't ask for it. So it makes one commit of
/// everything, which doesn't need it. An app that is about to create its database is told that somebody was faster.
#[test]
fn a_clone_next_to_an_app_that_has_the_lease() {
    for (begins, force) in [("BEGIN IMMEDIATE; UPDATE t SET a = 'job'", false), ("BEGIN IMMEDIATE; UPDATE t SET a = 'job'", true), ("BEGIN IMMEDIATE", false)] {
        let b = only_main(None);
        let mut o = S3VfsOptions::new(DEV);
        (o.disk_cache_bytes, o.sync_mode, o.write_lease) = (0, SyncMode::Batched, true);
        (o.auto_refresh_on_lock, o.refresh_interval_ms) = (true, 50);
        let app = S3SqliteDb::open_with_store(b.clone(), o).unwrap();
        let waits = app.conn().execute_batch(begins).is_err();
        if waits {
            app.conn().execute_batch("ROLLBACK").unwrap();
        }
        let lease = || serde_json::from_slice::<serde_json::Value>(&b.get_object("app/dev/write_lock.json").unwrap().body).unwrap();
        let owner = lease()["owner"].clone();
        assert_eq!(clone(&b, force, None).unwrap().dest_txid, 1, "{begins}");
        assert_eq!((state(&b, DEV, None), &lease()["owner"], &lease()["yield_to"]), (NEW.into(), &owner, &serde_json::Value::Null), "{begins}");
        if !waits {
            app.conn().execute_batch(&format!("{APP}; COMMIT")).unwrap_err();
            let _ = app.conn().execute_batch("ROLLBACK");
        }
        // It looks now and then, and finds the copy.
        let writes = || app.conn().execute_batch("INSERT INTO t VALUES (7, 'app', NULL)").is_ok();
        let started = Instant::now();
        while !writes() {
            assert!(started.elapsed().as_secs() < 20, "{begins}: {:?}", last_vfs_error());
            std::thread::sleep(Duration::from_millis(50));
        }
        app.flush().unwrap();
        assert_eq!(state(&b, DEV, None), "ok 1main2,7app,100main2", "{begins}");
        let manifest: SnapshotManifest = serde_json::from_slice(&b.get_object("app/dev/manifest.json").unwrap().body).unwrap();
        let used: Vec<_> = manifest.chunks.into_iter().map(|c| c.key).collect();
        assert_eq!(files(&b, "app/dev/snapshots/c"), used, "{begins}: pieces of the first try are still there");
    }
}

/// A small `app/main` with a snapshot, and a commit since then that brings `bytes`.
fn small_main(bytes: usize) -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    let main = open(&b, MAIN, None).unwrap();
    main.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, pad BLOB); INSERT INTO t VALUES (1, 'main', randomblob(30000))").unwrap();
    main.compact_and_gc().unwrap();
    main.conn().execute_batch(&format!("INSERT INTO t VALUES (100, 'main2', randomblob({bytes}))")).unwrap();
    b
}

/// Over a slow line, the second commit needs longer than an app's `COMMIT` may take, and longer than an ordinary lease lasts. Meanwhile, an
/// app waits for its tables, and writes as soon as it can.
#[test]
fn a_clone_over_a_slow_line_next_to_an_app_that_waits() {
    let b = small_main(1_000_000);
    b.slow_line.store(true, SeqCst);
    let (stop, store) = (Arc::new(AtomicBool::new(false)), b.clone());
    let stopped = stop.clone();
    let app = std::thread::spawn(move || {
        let mut o = S3VfsOptions::new(DEV);
        (o.disk_cache_bytes, o.sync_mode, o.write_lease, o.auto_refresh_on_lock, o.refresh_interval_ms) = (0, SyncMode::Batched, true, true, 50);
        let app = S3SqliteDb::open_with_store(store, o).unwrap();
        let mut said_ok = Vec::new();
        for n in 0.. {
            let last = stopped.load(SeqCst);
            if app.conn().execute(&format!("INSERT INTO t (a) VALUES ('app{n}')"), []).is_ok() {
                said_ok.push(n);
            }
            if last && said_ok.len() > 3 {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        app.flush().unwrap();
        said_ok
    });
    let copied = clone(&b, false, None).map(|r| r.dest_txid).map_err(|e| e.to_string());
    stop.store(true, SeqCst);
    let said_ok = app.join().unwrap();
    let db = open(&b, DEV, None).unwrap();
    let count = |a: &str| db.conn().query_row("SELECT count(*) FROM t WHERE a = ?1", [a], |r| r.get::<_, i64>(0)).unwrap();
    let wrong: Vec<_> = said_ok.iter().filter(|n| count(&format!("app{n}")) != 1).collect();
    assert_eq!(wrong, [&0; 0], "these said OK and aren't there exactly once. The clone: {copied:?}");
    assert_eq!((copied, count("main"), count("main2")), (Ok(2), 1, 1));
}

/// No upload of the clone may still be on its way when its lease ends, also if they get no answer and are tried again. And one without an
/// answer can arrive even later. So the lease isn't given back as usual: whoever takes it over only says OK once its commit is uploaded.
#[test]
fn the_uploads_of_a_clone_end_before_its_lease() {
    let b = small_main(100);
    *b.hangs.lock() = Some("ltx/0000000000000002.ltx");
    let began = Instant::now();
    let error = clone(&b, false, None).unwrap_err().to_string();
    assert!(error.contains("may only have the state of 'app/main'"), "{error}");
    let (tries, took) = (b.lease_left.lock().clone(), began.elapsed().as_secs());
    // One for the first commit, and three for the second: the last one gets what is left.
    assert!(tries.len() == 4 && tries.iter().all(|left| *left > 0) && (25..=35).contains(&took), "{tries:?}, {took} s");
    *b.hangs.lock() = None;

    let mut o = S3VfsOptions::new(DEV);
    (o.disk_cache_bytes, o.sync_mode, o.write_lease) = (0, SyncMode::Batched, true);
    let app = S3SqliteDb::open_with_store(b.clone(), o).unwrap();
    app.set_simulated_sigstop(true); // nothing uploads by itself
    app.conn().execute_batch("INSERT INTO t VALUES (7, 'app', NULL)").unwrap();
    assert_eq!(state(&b, DEV, None), format!("{SNAPSHOT},7app"), "it said OK and hadn't uploaded it");
}

/// A `push`, a `clone --redact` or an app's first commit died right after its empty `manifest.json`. That says that the main key counts
/// there. A source with a key of its own can't be copied inside the bucket then.
#[test]
fn a_clone_of_an_envelope_onto_a_name_that_has_the_main_key() {
    for force in [false, true] {
        let b = Arc::new(Bucket::default());
        let mut o = S3VfsOptions::new(MAIN);
        (o.disk_cache_bytes, o.encryption_key, o.envelope_encryption) = (0, key(1), true);
        let main = S3SqliteDb::open_with_store(b.clone(), o).unwrap();
        main.conn().execute_batch(APP).unwrap();
        main.compact_and_gc().unwrap();
        main.conn().execute_batch("INSERT INTO t VALUES (8, 'later')").unwrap();
        b.changes.lock().clear();
        *b.dies_at.lock() = Some(1);
        open(&b, DEV, key(1)).unwrap().conn().execute_batch(APP).unwrap_err();
        *b.dies_at.lock() = None;
        assert_eq!(files(&b, "app/dev/"), ["app/dev/manifest.json"]);
        clone(&b, force, key(1)).unwrap();
        assert_eq!(state(&b, DEV, key(1)), "ok 7app,8later", "--force {force}");
    }
}

/// With `--redact`, the original must not be there at any moment, nor stay if the clone dies.
#[test]
fn a_redacted_clone_never_uploads_the_original() {
    let secret = |b: &Bucket| b.objects.lock().iter().any(|(k, (body, _))| k.starts_with("app/dev/") && body.windows(9).any(|w| w == b"SECRET-IN"));
    let source = || {
        let b = Arc::new(Bucket::default());
        let main = open(&b, MAIN, None).unwrap();
        let sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, pad BLOB); INSERT INTO t VALUES (1, 'SECRET-IN-THE-SNAPSHOT', randomblob(3000000));";
        main.conn().execute_batch(sql).unwrap();
        main.compact_and_gc().unwrap();
        main.conn().execute_batch("INSERT INTO t VALUES (2, 'SECRET-IN-A-COMMIT', randomblob(9000))").unwrap();
        drop(main);
        b.changes.lock().clear();
        b
    };
    let redact = Some("UPDATE t SET a = 'x'");
    let clone = |b: &Arc<Bucket>| clone_sqlite_prefix_with_store_keys(b.clone(), MAIN, DEV, None, redact, false, None, None, true);
    for at in 0.. {
        let b = source();
        *b.dies_at.lock() = Some(at);
        let done = clone(&b).is_ok();
        assert!(!secret(&b), "after {at} changes");
        if done {
            assert_eq!(state(&b, DEV, None), "ok 1x,2x");
            break;
        }
    }
    // The check itself: without --redact, it is there.
    let b = source();
    clone_sqlite_prefix_with_store_keys(b.clone(), MAIN, DEV, None, None, false, None, None, true).unwrap();
    assert!(secret(&b));
}

/// Until its first commit, a copy counts for nobody: the next one works without `--force`, and so does an app that creates its own database.
/// The cleanup of whatever is there then takes the pieces away. If it dies after that, there is a sound older state, and the next one says so.
#[test]
fn a_clone_that_dies() {
    let b = only_main(None);
    clone(&b, false, None).unwrap();
    let changes = b.changes.lock().clone();
    let first = changes.iter().position(|c| c.ends_with("/ltx/0000000000000001.ltx")).unwrap();
    assert!(changes[first + 1].ends_with("/ltx/0000000000000002.ltx"), "{changes:?}");
    let lease: serde_json::Value = serde_json::from_slice(&b.get_object("app/dev/write_lock.json").unwrap().body).unwrap();
    assert_eq!((&lease["owner"], &lease["expires_at_ms"]), (&"".into(), &0.into()), "an app would have to wait for it");
    for at in 0..changes.len() {
        let dead = || {
            let b = only_main(None);
            *b.dies_at.lock() = Some(at);
            let copied = clone(&b, false, None).map_err(|e| e.to_string());
            *b.dies_at.lock() = None;
            (b, copied)
        };
        let (b, copied) = dead();
        if at > first {
            assert_eq!(copied.is_ok(), at > first + 1, "change {at}: {copied:?}");
            assert_eq!(state(&b, DEV, None), if copied.is_ok() { NEW } else { SNAPSHOT }, "change {at}");
            let again = clone(&b, false, None).unwrap_err().to_string();
            assert!(again.contains("it can be older than its source"), "{again}");
            clone(&b, true, None).unwrap();
            assert_eq!(state(&b, DEV, None), NEW, "change {at}");
            continue;
        }
        // If it died with the write lease, that hasn't run out yet. The next one doesn't wait for it.
        clone(&b, false, None).unwrap();
        assert_eq!(state(&b, DEV, None), NEW, "change {at}");
        let (b, _) = dead();
        let left = files(&b, "app/dev/snapshots/");
        let mut o = S3VfsOptions::new(DEV);
        (o.disk_cache_bytes, o.retain_txids, o.retain_duration_secs) = (0, 1, 0);
        let app = S3SqliteDb::open_with_store(b.clone(), o).unwrap();
        app.conn().execute_batch(APP).unwrap();
        for a in ["one", "two", "three", "app"] {
            app.conn().execute_batch(&format!("UPDATE t SET a = '{a}'")).unwrap();
            app.compact_and_gc().unwrap();
        }
        assert_eq!(state(&b, DEV, None), "ok 7app", "change {at}");
        let still = files(&b, "app/dev/");
        assert!(!left.iter().any(|key| still.contains(key)), "change {at}: {left:?} {still:?}");
    }
}

/// Both wrote the same files, and both said OK.
#[test]
fn two_clones_to_the_same_name() {
    for at in 0..4 {
        let b = only_main(None);
        open(&b, "app/other", None).unwrap().conn().execute_batch(APP).unwrap();
        open(&b, "app/other", None).unwrap().compact_and_gc().unwrap();
        b.changes.lock().clear();
        let (other, (told, tell)) = (b.clone(), std::sync::mpsc::channel());
        let run = move || told.send(clone_sqlite_prefix_with_store(other, "app/other", DEV, None, None, false, None).is_ok()).unwrap();
        *b.before.lock() = Some((at, Box::new(run)));
        let first = clone(&b, false, None).is_ok();
        let second = tell.try_recv().unwrap_or(false);
        assert!(first != second, "before change {at}: {first} {second}");
        assert_eq!(state(&b, DEV, None), if first { NEW } else { "ok 7app" });
    }
}

/// The source has shrunk since its snapshot, and grown again.
#[test]
fn a_clone_of_a_database_that_has_shrunk() {
    for grows in [false, true] {
        let b = only_main(None);
        let main = open(&b, MAIN, None).unwrap();
        main.conn().execute_batch("UPDATE t SET pad = NULL; VACUUM").unwrap();
        if grows {
            main.conn().execute_batch("INSERT INTO t VALUES (200, 'main2', randomblob(2000000))").unwrap();
        }
        let size = |db: &S3SqliteDb| db.conn().query_row("SELECT page_count, freelist_count FROM pragma_page_count, pragma_freelist_count", [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))).unwrap();
        clone(&b, false, None).unwrap();
        assert_eq!(state(&b, DEV, None), state(&b, MAIN, None));
        assert_eq!(size(&open(&b, DEV, None).unwrap()), size(&main));
    }
}
