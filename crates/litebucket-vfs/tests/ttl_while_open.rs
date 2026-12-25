//! `litebucket ttl`, `rekey` and others change the manifest of a database while an app has it open. The app
//! remembers the old one. Its next compaction must not write that back: with a TTL that was cleared,
//! `gc-branches` would delete the live database.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::*;

type Then = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicUsize,
    /// What somebody else does right after the next commit of the branch has landed.
    after_commit: Mutex<Option<Then>>,
    /// The same right before the next new manifest of the branch: it gets a 412.
    before_manifest: Mutex<Option<Then>>,
    /// Nobody can read the manifest of the branch: this HTTP status.
    unreadable: Mutex<Option<u16>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        if key == MANIFEST {
            let then = self.before_manifest.lock().unwrap().take();
            then.into_iter().for_each(|then| then());
        }
        let mut objects = self.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        drop(objects);
        if key.starts_with("app/preview/ltx/") {
            let then = self.after_commit.lock().unwrap().take();
            then.into_iter().for_each(|then| then());
        }
        Ok(etag)
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        if let Some(status) = self.unreadable.lock().unwrap().filter(|_| key == MANIFEST) {
            return Err(S3Error::Status { status, key: key.into(), body: String::new() });
        }
        let objects = self.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock().unwrap();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found
            .map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

const MAIN: &str = "app/main";
const BR: &str = "app/preview";
const MANIFEST: &str = "app/preview/manifest.json";
const HOUR: Option<u64> = Some(3_600);
const WEEK: Option<u64> = Some(7 * 24 * 3_600);

/// The app, always with the write lease, and how its compactions come about.
#[derive(Clone, Copy, Debug)]
enum App {
    /// Batched, every 16 commits, in the background.
    LikeRails,
    /// Every 16 commits, by the commit itself.
    Strict,
    /// A commit of more than one chunk is a snapshot itself.
    BigCommits,
}
use App::*;

fn key(n: u8) -> Option<EncryptionKey> {
    Some(EncryptionKey::from_bytes([n; 32]))
}

fn open(b: &Arc<Bucket>, prefix: &str, key: Option<EncryptionKey>) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.encryption_key = key;
    S3SqliteDb::open_with_store(b.clone(), o).unwrap()
}

/// Opens the branch and commits something.
fn start(b: &Arc<Bucket>, app: App, key: Option<EncryptionKey>) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(BR);
    o.encryption_key = key;
    o.write_lease = true;
    o.write_lease_ttl_ms = 1_000;
    match app {
        BigCommits => o.snapshot_chunk_pages = 16,
        Strict => o.compact_every_txids = 16,
        LikeRails => {
            o.compact_every_txids = 16;
            o.async_compact = true;
            o.sync_mode = SyncMode::Batched;
            o.refresh_interval_ms = 500;
        }
    }
    let db = S3SqliteDb::open_with_store(b.clone(), o).unwrap();
    // Another one may still have the lease.
    let start = Instant::now();
    while let Err(e) = db.conn().execute_batch("INSERT INTO t (v) VALUES ('app')") {
        assert!(start.elapsed() < Duration::from_secs(30), "{app:?}: {e}");
        std::thread::sleep(Duration::from_millis(20));
    }
    db.flush().unwrap();
    db
}

fn sql(b: &Arc<Bucket>, prefix: &str, key: Option<EncryptionKey>, sql: &str) {
    open(b, prefix, key).conn().execute_batch(sql).unwrap();
}

fn count(db: &S3SqliteDb) -> i64 {
    db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
}

fn branch(b: &Arc<Bucket>, from: &str, to: &str, key: Option<EncryptionKey>, ttl: Option<u64>) {
    let r = branch_sqlite_prefix_with_store_ttl(b.clone(), from, to, None, false, key.clone(), key, true, ttl);
    assert!(r.unwrap().virtual_branch);
}

/// A compacted database and a branch of it.
fn seed(key: Option<EncryptionKey>, ttl: Option<u64>) -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    sql(&b, MAIN, key.clone(), "CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES (1, 'main')");
    open(&b, MAIN, key.clone()).compact_and_gc().unwrap();
    branch(&b, MAIN, BR, key, ttl);
    b
}

/// 0 without a manifest.
fn snapshot(b: &Bucket) -> u64 {
    b.get_object(MANIFEST).map_or(0, |_| manifest(b).snapshot_txid)
}

fn manifest(b: &Bucket) -> SnapshotManifest {
    serde_json::from_slice(&b.get_object(MANIFEST).unwrap().body).unwrap()
}

/// The TTL in the marker that the parent has for the branch. `gc-branches` reads both.
fn marker(b: &Bucket) -> Option<i64> {
    let markers = b.list_prefix("app/main/branches/").unwrap();
    assert_eq!(markers.len(), 1);
    let m: serde_json::Value = serde_json::from_slice(&b.get_object(&markers[0].key).unwrap().body).unwrap();
    m.get("expires_at_ms").and_then(|t| t.as_i64())
}

/// Reads and commits until there is a new snapshot, and tries again when it is refused. When the time is up it
/// says why it can't write.
fn goes_on(b: &Bucket, app: App, db: &S3SqliteDb, seconds: u64) -> Result<(), String> {
    let before = snapshot(b);
    let (start, mut last) = (Instant::now(), "no compaction".to_string());
    while snapshot(b) <= before {
        if start.elapsed() > Duration::from_secs(seconds) {
            return Err(last);
        }
        let _ = db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0));
        let v = if matches!(app, BigCommits) { "randomblob(400000)" } else { "'app'" };
        if let Err(e) = db.conn().execute_batch(&format!("INSERT INTO t (v) VALUES ({v})")) {
            last = e.to_string();
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

fn gc(b: &Arc<Bucket>, after: Option<u64>) -> Vec<String> {
    let at = manifest(b).updated_at_ms + after.unwrap() as i64 * 1_000;
    gc_expired_branches_with_store(b.clone(), Some("app"), Some(at), false).unwrap().reaped_prefixes
}

#[test]
fn a_ttl_that_is_changed_while_an_app_is_running_stays() {
    std::thread::scope(|s| {
        for app in [LikeRails, Strict, BigCommits] {
            for (was, now) in [(HOUR, None), (None, WEEK), (HOUR, WEEK), (WEEK, HOUR)] {
                s.spawn(move || ttl_while_running(app, was, now));
            }
        }
    });
}

fn ttl_while_running(app: App, was: Option<u64>, now: Option<u64>) {
    let case = format!("{app:?}, TTL {was:?} to {now:?}");
    let b = seed(None, was);
    let db = start(&b, app, None);
    let ttl = set_branch_ttl_with_store(b.clone(), BR, now).unwrap().expires_at_ms;
    for round in 1..=2 {
        goes_on(&b, app, &db, 30).unwrap_or_else(|e| panic!("{case}: {e}"));
        assert_eq!((manifest(&b).expires_at_ms, marker(&b)), (ttl, ttl), "{case}, compaction {round}");
    }
    // By now it shares nothing with its parent any more.
    for next in [WEEK, now] {
        let ttl = set_branch_ttl_with_store(b.clone(), BR, next).unwrap().expires_at_ms;
        assert_eq!((manifest(&b).expires_at_ms, marker(&b)), (ttl, ttl), "{case}, compacted, then {next:?}");
    }
    db.flush().unwrap();
    let rows = count(&db);
    drop(db);
    // A day later.
    let gone: &[&str] = if now == HOUR { &[BR] } else { &[] };
    assert_eq!(gc(&b, Some(24 * 3_600)), gone, "{case}");
    if gone.is_empty() {
        assert_eq!(count(&open(&b, BR, None)), rows, "{case}");
    }
}

/// Everything in the manifest that belongs to the database and not to one snapshot of it.
fn kept(m: &SnapshotManifest) -> String {
    let dek = m.wrapped_dek.as_ref().map(|k| &k.ciphertext_b64);
    let (parent, txid) = (&m.fork_parent_prefix, m.fork_txid);
    format!("ttl {:?}, forked from {parent:?} at {txid:?}, key {dek:?}, life {:?}", m.expires_at_ms, m.life)
}

type Change = fn(&Arc<Bucket>);

fn child(b: &Arc<Bucket>, key: Option<EncryptionKey>) {
    branch(b, BR, "app/child", key.clone(), HOUR);
    sql(b, "app/child", key, "INSERT INTO t (v) VALUES ('child')");
}

/// Whatever somebody changes while an app has the database open, the app doesn't undo it.
#[test]
fn what_is_changed_from_outside_never_comes_back() {
    let clear: Change = |b| drop(set_branch_ttl_with_store(b.clone(), BR, None).unwrap());
    // 0: not encrypted. 1: with key 1. 2: with an envelope, whose master key is key 2.
    let changes: [(&str, u8, Change); 9] = [
        ("ttl --clear", 0, clear),
        ("ttl 7d", 0, |b| drop(set_branch_ttl_with_store(b.clone(), BR, WEEK).unwrap())),
        ("rekey --envelope, another master key", 2, |b| {
            drop(rekey_envelope_with_store(b.clone(), BR, key(2).unwrap(), key(3).unwrap(), Some("new".into())).unwrap())
        }),
        ("rekey --envelope, the first time", 1, |b| {
            drop(rekey_envelope_with_store(b.clone(), BR, key(1).unwrap(), key(3).unwrap(), None).unwrap())
        }),
        ("rekey, away from an envelope", 2, |b| drop(rekey_prefix_with_store(b.clone(), BR, key(3).unwrap(), key(2)).unwrap())),
        ("promote", 0, |b| {
            child(b, None);
            promote_branch_with_store(b.clone(), "app/child", BR, None, true, None, None).unwrap();
            set_branch_ttl_with_store(b.clone(), BR, None).unwrap();
        }),
        ("restore", 0, |b| {
            let txid = manifest(b).snapshot_txid;
            restore_in_place_with_store(b.clone(), BR, txid, None).unwrap();
            set_branch_ttl_with_store(b.clone(), BR, None).unwrap();
        }),
        ("push --force", 0, |b| {
            let file = std::env::temp_dir().join(format!("lb-ttl-{}.sqlite3", uuid::Uuid::new_v4()));
            pull_sqlite_file_with_store(b.clone(), MAIN, &file, None).unwrap();
            push_sqlite_file_with_store(b.clone(), BR, &file, true).unwrap();
            std::fs::remove_file(&file).unwrap();
        }),
        ("clone --force", 0, |b| drop(clone_sqlite_prefix_with_store(b.clone(), MAIN, BR, None, None, true, None).unwrap())),
    ];
    let wrong = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for app in [LikeRails, Strict, BigCommits] {
            for (what, encryption, change) in changes {
                let wrong = &wrong;
                s.spawn(move || {
                    let b = seed(key(1).filter(|_| encryption > 0), HOUR);
                    if encryption == 2 {
                        rekey_envelope_with_store(b.clone(), BR, key(1).unwrap(), key(2).unwrap(), None).unwrap();
                    }
                    let db = start(&b, app, key(encryption).filter(|_| encryption > 0));
                    change(&b);
                    let want = kept(&manifest(&b));
                    // Then it doesn't have the key of the data any more.
                    let locked_out = what.starts_with("rekey") && !what.ends_with("another master key");
                    let said = goes_on(&b, app, &db, if locked_out { 3 } else { 30 });
                    if said.is_err() != locked_out {
                        wrong.lock().unwrap().push(format!("{app:?}, {what}: the app then {said:?}"));
                    }
                    let _ = db.compact_and_gc();
                    drop(db);
                    let now = kept(&manifest(&b));
                    if now != want {
                        wrong.lock().unwrap().push(format!("{app:?}, {what}:\n  was {want}\n  now {now}"));
                    }
                    let new = open(&b, BR, key(3).filter(|_| encryption > 0));
                    let check: String = new.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
                    assert_eq!(check, "ok", "{app:?}, {what}");
                });
            }
        }
    });
    let wrong = wrong.into_inner().unwrap();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An ordinary compaction keeps both: the first one, the first one after a restart, and one that has to try
/// again because somebody else has just changed the manifest.
#[test]
fn a_compaction_keeps_the_ttl_and_the_fork_note() {
    std::thread::scope(|s| {
        for app in [LikeRails, Strict, BigCommits] {
            s.spawn(move || {
                let b = seed(None, WEEK);
                let want = kept(&manifest(&b));
                assert!(want.contains("ttl Some") && want.contains("app/main") && marker(&b).is_some(), "{want}");
                for round in ["first", "after a restart"] {
                    let db = start(&b, app, None);
                    goes_on(&b, app, &db, 30).unwrap_or_else(|e| panic!("{app:?}, {round}: {e}"));
                    let _ = db.flush();
                    drop(db);
                    std::thread::sleep(Duration::from_millis(200));
                    assert_eq!(kept(&manifest(&b)), want, "{app:?}, {round}");
                }
                let db = start(&b, app, None);
                let changed = Arc::new(Mutex::new(None));
                let (bucket, set) = (b.clone(), changed.clone());
                *b.before_manifest.lock().unwrap() = Some(Box::new(move || {
                    set_branch_ttl_with_store(bucket.clone(), BR, HOUR).unwrap();
                    *set.lock().unwrap() = Some((kept(&manifest(&bucket)), snapshot(&bucket)));
                }));
                goes_on(&b, app, &db, 30).unwrap_or_else(|e| panic!("{app:?}, changed meanwhile: {e}"));
                let (want, before) = changed.lock().unwrap().clone().expect("nobody changed it");
                let start = Instant::now();
                while snapshot(&b) <= before && start.elapsed() < Duration::from_secs(30) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert_eq!((snapshot(&b) > before, kept(&manifest(&b))), (true, want), "{app:?}, changed meanwhile");
            });
        }
    });
}

/// A compaction that can't read the old manifest doesn't know the TTL. Then it must not write a new one.
#[test]
fn a_compaction_that_cannot_read_the_manifest_fails() {
    std::thread::scope(|s| {
        for app in [LikeRails, Strict, BigCommits] {
            for status in [Some(403), Some(503), None] {
                s.spawn(move || {
                    let case = format!("{app:?}, {}", status.map_or("not JSON".into(), |s| format!("HTTP {s}")));
                    let b = seed(None, WEEK);
                    let db = start(&b, app, None);
                    let good = b.objects.lock().unwrap()[MANIFEST].0.clone();
                    let want = kept(&manifest(&b));
                    *b.unreadable.lock().unwrap() = status;
                    if status.is_none() {
                        b.put_object(MANIFEST, b"{".to_vec()).unwrap();
                    }
                    let there = b.objects.lock().unwrap()[MANIFEST].clone();
                    for _ in 0..20 {
                        let v = if matches!(app, BigCommits) { "randomblob(100000)" } else { "'app'" };
                        if db.conn().execute_batch(&format!("INSERT INTO t (v) VALUES ({v})")).is_err() {
                            break; // Every refused commit takes five seconds.
                        }
                    }
                    let _ = db.flush();
                    assert!(db.compact_and_gc().is_err(), "{case}: the compaction said OK");
                    std::thread::sleep(Duration::from_millis(300));
                    assert_eq!(b.objects.lock().unwrap()[MANIFEST], there, "{case}: there is a new manifest");
                    *b.unreadable.lock().unwrap() = None;
                    if status.is_none() {
                        b.put_object(MANIFEST, good.to_vec()).unwrap();
                    }
                    goes_on(&b, app, &db, 30).unwrap_or_else(|e| panic!("{case}, then readable: {e}"));
                    assert_eq!(kept(&manifest(&b)), want, "{case}, then readable");
                });
            }
        }
    });
}

/// The branch is deleted, and a small database gets its name. It has no manifest before its first compaction, so
/// there is nothing that says it has no TTL.
#[test]
fn a_new_database_without_a_manifest_gets_nothing_of_the_old_one() {
    std::thread::scope(|s| {
        for app in [LikeRails, Strict, BigCommits] {
            for gone_by in ["shred", "gc-branches"] {
                for (before, others) in [(1, 0), (1, 1), (1, 5), (12, 5), (12, 14)] {
                    s.spawn(move || new_database_under_an_old_name(app, gone_by, before, others));
                }
            }
        }
    });
}

fn new_database_under_an_old_name(app: App, gone_by: &str, before: i64, others: i64) {
    let case = format!("{app:?}, {gone_by}, {before} commits before, {others} of another process");
    let b = seed(None, HOUR);
    let db = start(&b, app, None);
    for _ in 1..before {
        db.conn().execute_batch("INSERT INTO t (v) VALUES ('app')").unwrap();
        db.flush().unwrap();
    }
    if gone_by == "shred" {
        shred_prefix_with_store(b.clone(), BR).unwrap();
    } else {
        assert_eq!(gc(&b, Some(2 * 3_600)), [BR], "{case}");
    }
    let file = std::env::temp_dir().join(format!("lb-ttl-{}.sqlite3", uuid::Uuid::new_v4()));
    let new = "CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t (v) VALUES ('new'), ('new'), ('new')";
    rusqlite::Connection::open(&file).unwrap().execute_batch(new).unwrap();
    push_sqlite_file_with_store(b.clone(), BR, &file, false).unwrap();
    std::fs::remove_file(&file).unwrap();
    for _ in 0..others {
        sql(&b, BR, None, "INSERT INTO t (v) VALUES ('other')");
    }
    assert_eq!(snapshot(&b), 0, "{case}: there is a manifest");
    goes_on(&b, app, &db, 30).unwrap_or_else(|e| panic!("{case}: {e}"));
    // It says so if the first commit after the change was refused.
    let _ = db.flush();
    drop(db);
    let m = manifest(&b);
    assert_eq!((m.expires_at_ms, m.fork_parent_prefix, m.fork_txid), (None, None, None), "{case}");
    assert!(gc(&b, Some(24 * 3_600)).is_empty(), "{case}");
    // If the new database has no more commits than its own, the app doesn't notice and puts the old one back.
    if others > before {
        let q = "SELECT count(*) FROM t WHERE v IN ('new', 'other')";
        let found: i64 = open(&b, BR, None).conn().query_row(q, [], |r| r.get(0)).unwrap();
        assert_eq!(found, 3 + others, "{case}");
    }
}

/// The same for commands that take a while: the TTL changes after they have read the manifest and before
/// they write the new one.
#[test]
fn a_ttl_that_is_changed_during_a_command_stays() {
    let commands: [(&str, Change); 6] = [
        ("restore", |b| {
            let txid = manifest(b).snapshot_txid;
            restore_in_place_with_store(b.clone(), BR, txid, key(1)).unwrap();
        }),
        ("rekey", |b| drop(rekey_prefix_with_store(b.clone(), BR, key(3).unwrap(), key(1)).unwrap())),
        ("rekey --envelope", |b| {
            drop(rekey_envelope_with_store(b.clone(), BR, key(1).unwrap(), key(3).unwrap(), None).unwrap())
        }),
        ("promote", |b| drop(promote_branch_with_store(b.clone(), "app/child", BR, None, true, key(1), key(1)).unwrap())),
        ("merge", |b| {
            let o = LogicalMergeOptions::default();
            merge_branch_with_store_opts(b.clone(), "app/child", BR, None, None, &o, key(1), key(1)).unwrap();
        }),
        ("compaction", |b| {
            let mut o = S3VfsOptions::new(BR);
            o.encryption_key = key(1);
            o.snapshot_chunk_pages = 16;
            let db = S3SqliteDb::open_with_store(b.clone(), o).unwrap();
            goes_on(b, BigCommits, &db, 30).unwrap();
        }),
    ];
    let wrong = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for (what, command) in commands {
            for (was, now) in [(HOUR, None), (None, WEEK), (HOUR, WEEK)] {
                let wrong = &wrong;
                s.spawn(move || {
                    let b = seed(key(1), was);
                    if what == "restore" {
                        // Up to 16 MB it writes no manifest.
                        sql(&b, BR, key(1), "INSERT INTO t (v) VALUES (zeroblob(17000000))");
                    }
                    open(&b, BR, key(1)).compact_and_gc().unwrap();
                    child(&b, key(1));
                    let ttl = Arc::new(Mutex::new(None));
                    let (bucket, set) = (b.clone(), ttl.clone());
                    *b.after_commit.lock().unwrap() = Some(Box::new(move || {
                        *set.lock().unwrap() = Some(set_branch_ttl_with_store(bucket, BR, now).unwrap().expires_at_ms);
                    }));
                    let before = manifest(&b).snapshot_txid;
                    command(&b);
                    let want = ttl.lock().unwrap().expect("the TTL was not changed");
                    let m = manifest(&b);
                    assert!(m.snapshot_txid > before, "{what} wrote no manifest");
                    if m.expires_at_ms != want {
                        let is = m.expires_at_ms;
                        wrong.lock().unwrap().push(format!("{what}, TTL {was:?} to {now:?}: {want:?} is now {is:?}"));
                    }
                });
            }
        }
    });
    let wrong = wrong.into_inner().unwrap();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
