//! `promote`, `merge` and `rekey` check a version and then publish it. Another process can commit in
//! between. What gets published must be the version that was checked, and with `merge` the one that was
//! planned and approved, or nothing.
//!
//! The other process strikes before every single request the command makes, one run for each.
//!
//! If the other one writes on for long enough, a cleanup frees the txid that the command wants to commit. S3 takes
//! its commit there, and nobody ever reads it. A command that says OK has to have taken effect.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    EncryptionKey, LogicalMergeOptions, S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_ttl,
    merge_branch_with_store_opts, promote_branch_with_store, rekey_prefix_with_store, restore_in_place_with_store,
    shred_prefix_with_store,
};
use parking_lot::{Mutex, RwLock};

type Rival = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Bucket {
    objects: RwLock<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicU64,
    requests: AtomicU64,
    rival: Mutex<Option<(u64, Rival)>>,
    /// The next commit file lands, and its answer gets lost.
    lose_answer: AtomicBool,
    /// And nothing gets an answer from then on.
    down_after_it: AtomicBool,
    down: AtomicBool,
    /// Right before this object is written.
    before_put: Mutex<Option<(String, Rival)>>,
}

impl Bucket {
    /// Counts a request, and lets the rival go first when its turn has come.
    fn request(&self, key: &str) -> Result<(), S3Error> {
        if self.down.load(SeqCst) {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "no answer".into() });
        }
        let n = self.requests.fetch_add(1, SeqCst);
        let due = self.rival.lock().take_if(|(at, _)| *at == n);
        if let Some((_, strike)) = due {
            strike();
        }
        Ok(())
    }
    /// Whether the answer to this commit file gets lost.
    fn loses_answer(&self, key: &str) -> bool {
        let lost = key.contains("/ltx/") && self.lose_answer.swap(false, SeqCst);
        if lost && self.down_after_it.load(SeqCst) {
            self.down.store(true, SeqCst);
        }
        lost
    }
    fn insert(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        self.objects.write().insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
    fn find(&self, key: &str) -> Result<(Bytes, String), S3Error> {
        self.objects.read().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.request(key)?;
        let (body, etag) = self.find(key)?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.request(key)?;
        let body = self.find(key)?.0;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.request(key)?;
        self.insert(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.request(key)?;
        let due = self.before_put.lock().take_if(|(at, _)| at == key);
        if let Some((_, strike)) = due {
            strike();
        }
        match self.find(key) {
            Ok(_) => Err(S3Error::PreconditionFailed(key.into())),
            // The real client asks again by itself, and finds its own file there.
            Err(_) if self.loses_answer(key) => {
                self.insert(key, body)?;
                Err(S3Error::PreconditionFailed(key.into()))
            }
            Err(_) => self.insert(key, body),
        }
    }
    fn put_if_none_match_with_timeout(&self, key: &str, body: Vec<u8>, _: Duration) -> Result<String, S3Error> {
        self.request(key)?;
        if self.find(key).is_err() && self.loses_answer(key) {
            self.insert(key, body)?;
            return Err(S3Error::Status { status: 503, key: key.into(), body: "no answer".into() });
        }
        self.put_if_none_match(key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.request(key)?;
        match self.find(key) {
            Ok((_, current)) if current == etag => self.insert(key, body),
            _ => Err(S3Error::PreconditionFailed(key.into())),
        }
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.request(key)?;
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.request(prefix)?;
        let g = self.objects.read();
        let listed = g.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(listed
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
        false // one request after the other, so that every run counts them the same way
    }
}

const KEY: [u8; 32] = [7; 32];

fn dy(b: &Arc<Bucket>) -> Arc<dyn BlockingObjectStore> {
    Arc::clone(b) as _
}

fn try_open(b: &Arc<Bucket>, prefix: &str, retain_txids: u64) -> Option<S3SqliteDb> {
    let mut o = S3VfsOptions::new(prefix);
    o.snapshot_chunk_pages = 8;
    o.retain_txids = retain_txids;
    o.cache_pages = 16;
    S3SqliteDb::open_with_store(dy(b), o).ok()
}

fn open(b: &Arc<Bucket>, prefix: &str) -> S3SqliteDb {
    try_open(b, prefix, 32).unwrap()
}

/// `main` with a compacted snapshot, and `br` one commit ahead of it, compacted or not.
fn world(compact_branch: bool) -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    let db = open(&b, "main");
    db.conn()
        .execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, pad TEXT);
             CREATE INDEX t_a ON t(a);
             CREATE INDEX t_b ON t(b);
             WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<1500)
                 INSERT INTO t SELECT n, n*7%1500, n*11%1500, hex(randomblob(40)) FROM i;",
        )
        .unwrap();
    db.compact_and_gc().unwrap();
    drop(db);
    branch_sqlite_prefix_with_store_ttl(dy(&b), "main", "br", None, false, None, None, true, None).unwrap();
    let db = open(&b, "br");
    db.conn().execute("UPDATE t SET pad='approved' WHERE id=1", []).unwrap();
    if compact_branch {
        db.compact_and_gc().unwrap();
    }
    b
}

/// Swaps the roots of two indexes, which `integrity_check` notices.
const DAMAGE: &str = "PRAGMA writable_schema=ON;
    UPDATE sqlite_schema SET rootpage = (SELECT sum(rootpage) FROM sqlite_schema WHERE name IN ('t_a','t_b')) - rootpage
        WHERE name IN ('t_a','t_b');";
const EXTRA_ROW: &str = "INSERT INTO t VALUES (9999, 0, 0, 'not approved')";

#[derive(Clone, Copy, Debug)]
enum Then {
    Nothing,
    Compact,
    /// Also cleans up everything the version before is made of.
    CompactAndForget,
}

/// Commits `sql` to `prefix` before request number `at`. Whether that worked does not matter.
fn strike(b: &Arc<Bucket>, prefix: &'static str, sql: &'static str, then: Then, at: u64) {
    let weak = Arc::downgrade(b);
    let rival = move || {
        let Some(b) = weak.upgrade() else { return };
        let retain = if matches!(then, Then::CompactAndForget) { 1 } else { 32 };
        let Some(db) = try_open(&b, prefix, retain) else { return };
        if db.conn().execute_batch(sql).is_ok() && !matches!(then, Then::Nothing) {
            let _ = db.compact_and_gc();
        }
    };
    b.requests.store(0, SeqCst);
    *b.rival.lock() = Some((at, Box::new(rival)));
}

fn integrity(db: &S3SqliteDb) -> String {
    db.conn()
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap_or_else(|e| e.to_string())
}

fn has_extra_row(db: &S3SqliteDb) -> bool {
    db.conn().query_row("SELECT count(*) FROM t WHERE id=9999", [], |r| r.get::<_, i64>(0)).unwrap() == 1
}

/// Runs `case` with the rival before request 0, 1, 2, ... until the command ends before its turn.
/// `case` returns what went wrong, if anything, and leaves the rival in place when it never struck.
fn before_every_request(what: &str, case: impl Fn(u64) -> (Arc<Bucket>, Option<String>)) {
    let mut wrong = Vec::new();
    let mut at = 0;
    loop {
        let (bucket, problem) = case(at);
        let struck = bucket.rival.lock().take().is_none();
        wrong.extend(problem.map(|p| format!("before request {at}: {p}")));
        if !struck {
            break;
        }
        at += 1;
    }
    assert!(at > 10, "{what}: only {at} requests, the rival can't have got in between");
    assert!(wrong.is_empty(), "{what}: {} of {at} runs went wrong: {wrong:#?}", wrong.len());
}

#[test]
fn promote_never_publishes_a_version_it_did_not_check() {
    for compacted in [true, false] {
        for then in [Then::Nothing, Then::Compact, Then::CompactAndForget] {
            before_every_request(&format!("promote, compacted: {compacted}, then {then:?}"), |at| {
                let b = world(compacted);
                strike(&b, "br", DAMAGE, then, at);
                let res = promote_branch_with_store(dy(&b), "br", "main", None, false, None, None);
                let verdict = integrity(&open(&b, "main"));
                let problem = (verdict != "ok").then(|| format!("{:?}, main is now: {verdict}", res.is_ok()));
                (b, problem)
            });
        }
    }
}

#[test]
fn a_fast_forward_merge_never_publishes_a_commit_that_was_not_in_the_plan() {
    for compacted in [true, false] {
        for then in [Then::Nothing, Then::Compact] {
            before_every_request(&format!("merge, compacted: {compacted}, then {then:?}"), |at| {
                let b = world(compacted);
                let approved = open(&b, "br").current_txid();
                strike(&b, "br", EXTRA_ROW, then, at);
                let opts = LogicalMergeOptions::default();
                let res = merge_branch_with_store_opts(
                    dy(&b), "br", "main", None, Some(approved), &opts, None, None,
                );
                let main = open(&b, "main");
                let problem = has_extra_row(&main)
                    .then(|| format!("{:?}, main has the row nobody approved", res.map(|r| r.mode)));
                drop(main);
                (b, problem)
            });
        }
    }
}

#[test]
fn rekey_never_publishes_a_version_it_did_not_check() {
    for then in [Then::Nothing, Then::Compact, Then::CompactAndForget] {
        before_every_request(&format!("rekey, then {then:?}"), |at| {
            let b = world(true);
            strike(&b, "main", DAMAGE, then, at);
            let res = rekey_prefix_with_store(dy(&b), "main", EncryptionKey::from_bytes(KEY), None);
            let problem = res.ok().and_then(|_| {
                let mut o = S3VfsOptions::new("main");
                o.encryption_key = Some(EncryptionKey::from_bytes(KEY));
                let verdict = match S3SqliteDb::open_with_store(dy(&b), o) {
                    Ok(db) => integrity(&db),
                    Err(e) => e.to_string(),
                };
                (verdict != "ok").then(|| format!("rekey said OK, the database is now: {verdict}"))
            });
            (b, problem)
        });
    }
}

/// Without a rival, all three still work.
#[test]
fn undisturbed_they_publish() {
    for compacted in [true, false] {
        let b = world(compacted);
        promote_branch_with_store(dy(&b), "br", "main", None, false, None, None).unwrap();
        let pad: String =
            open(&b, "main").conn().query_row("SELECT pad FROM t WHERE id=1", [], |r| r.get(0)).unwrap();
        assert_eq!(pad, "approved");

        let b = world(compacted);
        let approved = open(&b, "br").current_txid();
        let opts = LogicalMergeOptions::default();
        let r = merge_branch_with_store_opts(dy(&b), "br", "main", None, Some(approved), &opts, None, None);
        assert_eq!(r.unwrap().mode, "fast_forward");
        rekey_prefix_with_store(dy(&b), "main", EncryptionKey::from_bytes(KEY), None).unwrap();
    }
}

const OLD_KEY: [u8; 32] = [9; 32];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Command {
    Encrypt,
    NewKey,
    Promote,
    Restore,
    /// Over 16 MB, a restore goes up in chunks.
    LargeRestore,
}

impl Command {
    /// The key before it.
    fn key(self) -> Option<EncryptionKey> {
        (self == Command::NewKey).then(|| EncryptionKey::from_bytes(OLD_KEY))
    }
    /// The database before it, and the txid that `restore` goes back to.
    fn world(self) -> (Arc<Bucket>, u64) {
        let b = world(true);
        if self != Command::Promote {
            shred_prefix_with_store(dy(&b), "br").unwrap(); // a branch keeps the old commits of its parent
        }
        if self == Command::NewKey {
            rekey_prefix_with_store(dy(&b), "main", EncryptionKey::from_bytes(OLD_KEY), None).unwrap();
        }
        let db = open_with(&b, self.key()).unwrap();
        if self == Command::LargeRestore {
            let blobs = "CREATE TABLE big (v BLOB); WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<4200)
                 INSERT INTO big SELECT zeroblob(3900) FROM i;";
            db.conn().execute_batch(blobs).unwrap();
        }
        db.conn().execute("UPDATE t SET pad='old' WHERE id=1", []).unwrap();
        let old = db.current_txid();
        db.conn().execute("UPDATE t SET pad='new' WHERE id=1", []).unwrap();
        (b, old)
    }
    fn run(self, b: &Arc<Bucket>, old: u64) -> Result<(), String> {
        match self {
            Command::Encrypt | Command::NewKey => {
                rekey_prefix_with_store(dy(b), "main", EncryptionKey::from_bytes(KEY), self.key()).map(drop)
            }
            Command::Promote => promote_branch_with_store(dy(b), "br", "main", None, false, None, None).map(drop),
            Command::Restore | Command::LargeRestore => restore_in_place_with_store(dy(b), "main", old, None).map(drop),
        }
        .map_err(|e| e.to_string())
    }
    /// What a new process has to find after it, with nothing but the new key.
    fn in_effect(self, b: &Arc<Bucket>) -> Result<(), String> {
        let key = matches!(self, Command::Encrypt | Command::NewKey).then(|| EncryptionKey::from_bytes(KEY));
        let db = open_with(b, key).map_err(|e| e.to_string())?;
        let pad = db.conn().query_row("SELECT pad FROM t WHERE id=1", [], |r| r.get::<_, String>(0));
        let want = match self {
            Command::Encrypt | Command::NewKey => "new",
            Command::Promote => "approved",
            Command::Restore | Command::LargeRestore => "old",
        };
        let found = (integrity(&db), pad.map_err(|e| e.to_string())?);
        if found != ("ok".into(), want.into()) {
            return Err(format!("{found:?} instead of {want}"));
        }
        let rekeyed = matches!(self, Command::Encrypt | Command::NewKey);
        if rekeyed && open_with(b, self.key()).is_ok_and(|db| integrity(&db) == "ok") {
            return Err("it still opens as before".into());
        }
        Ok(())
    }
    /// After an error that says so, everything has to be as before, with the key from before.
    fn untouched(self, b: &Arc<Bucket>) -> Result<(), String> {
        let db = open_with(b, self.key()).map_err(|e| e.to_string())?;
        let pad = db.conn().query_row("SELECT pad FROM t WHERE id=1", [], |r| r.get::<_, String>(0));
        let found = (integrity(&db), pad.map_err(|e| e.to_string())?);
        if found == ("ok".into(), "new".into()) { Ok(()) } else { Err(format!("{found:?}")) }
    }
}

fn open_with(b: &Arc<Bucket>, key: Option<EncryptionKey>) -> Result<S3SqliteDb, litebucket_vfs::VfsError> {
    let mut o = S3VfsOptions::new("main");
    o.snapshot_chunk_pages = 8;
    o.retain_txids = 1;
    o.cache_pages = 16;
    o.encryption_key = key;
    S3SqliteDb::open_with_store(dy(b), o)
}

/// Deletes the branch and writes on, until the first txid that it used is free again. Whether that worked does not
/// matter.
fn write_on(b: &Arc<Bucket>, key: Option<EncryptionKey>) {
    let _ = shred_prefix_with_store(dy(b), "br");
    let Ok(db) = open_with(b, key) else { return };
    for _ in 0..4 {
        let _ = db.conn().execute("UPDATE t SET a = a + 1 WHERE id = 2", []);
    }
    let _ = db.compact_and_gc();
}

fn has_taken_effect(command: Command) {
    before_every_request(&format!("{command:?}"), |at| {
        let (b, old) = command.world();
        let next = format!("{:016x}", open_with(&b, command.key()).unwrap().current_txid() + 1);
        let weak = Arc::downgrade(&b);
        b.requests.store(0, SeqCst);
        *b.rival.lock() = Some((at, Box::new(move || weak.upgrade().iter().for_each(|b| write_on(b, command.key())))));
        let said = command.run(&b, old);
        let too_late = b.rival.lock().take();
        let problem = match said {
            Ok(()) => command.in_effect(&b).err().map(|e| format!("it said OK, and has no effect: {e}")),
            Err(e) => {
                let left = b.objects.read().keys().any(|k| k.starts_with("main/snapshots/") && k.contains(&next));
                let still = command.untouched(&b);
                let landed = e.contains("not clear whether") && command.in_effect(&b).is_ok();
                let again = command.run(&b, old).and_then(|()| command.in_effect(&b));
                match again {
                    _ if still.is_err() && !landed => Some(format!("it said {e}, but {still:?}")),
                    _ if e.contains("nothing was changed") && left => Some(format!("it left its chunks behind: {e}")),
                    // The branch is gone, or what the point in time was made of.
                    Err(again) if command != Command::Promote && !again.contains("can't be restored") => Some(format!("{e}, and again: {again}")),
                    _ => None,
                }
            }
        };
        *b.rival.lock() = too_late;
        (b, problem)
    });
}

#[test]
fn a_rekey_that_says_ok_has_taken_effect() {
    has_taken_effect(Command::Encrypt);
    has_taken_effect(Command::NewKey);
}

#[test]
fn a_promote_that_says_ok_has_taken_effect() {
    has_taken_effect(Command::Promote);
}

#[test]
fn a_restore_that_says_ok_has_taken_effect() {
    has_taken_effect(Command::Restore);
}

/// The commit file has landed, and its answer gets lost. With `then_down` S3 stays away until the command has ended.
fn with_a_lost_answer(command: Command, then_down: bool) -> (Arc<Bucket>, u64, Result<(), String>) {
    let (b, old) = command.world();
    b.lose_answer.store(true, SeqCst);
    b.down_after_it.store(then_down, SeqCst);
    let said = command.run(&b, old);
    b.down_after_it.store(false, SeqCst);
    b.down.store(false, SeqCst);
    assert!(!b.lose_answer.load(SeqCst), "{command:?} has no commit file");
    (b, old, said)
}

#[test]
fn a_lost_answer_breaks_nothing() {
    let mut wrong = Vec::new();
    for command in [Command::Encrypt, Command::NewKey, Command::Promote, Command::Restore, Command::LargeRestore] {
        let (b, _, said) = with_a_lost_answer(command, false);
        let now = command.in_effect(&b);
        if said.is_err() || now.is_err() {
            wrong.push(format!("{command:?} said {said:?}, and the database is now: {now:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The answer is lost for good. The command says that it doesn't know, and the same command once more makes it right.
fn can_run_again(command: Command) {
    let (b, old, said) = with_a_lost_answer(command, true);
    let e = said.expect_err("nobody can know");
    assert!(e.contains("not clear whether") && e.contains("run it again."), "{command:?} said {e}");
    let rekeys = matches!(command, Command::Encrypt | Command::NewKey);
    assert_eq!(e.contains("Keep the old key until it has said OK."), rekeys, "{command:?} said {e}");
    command.run(&b, old).unwrap_or_else(|again| panic!("{command:?} said {e}, and again: {again}"));
    command.in_effect(&b).unwrap_or_else(|now| panic!("{command:?} said OK the second time, and now: {now}"));
}

#[test]
fn a_rekey_with_a_lost_answer_can_run_again_with_both_keys() {
    can_run_again(Command::NewKey);
}

#[test]
fn a_first_rekey_with_a_lost_answer_can_run_again() {
    can_run_again(Command::Encrypt);
}

#[test]
fn a_promote_with_a_lost_answer_can_run_again_while_the_branch_is_there() {
    can_run_again(Command::Promote);
}

#[test]
fn a_restore_with_a_lost_answer_can_run_again_to_the_same_txid() {
    can_run_again(Command::Restore);
    can_run_again(Command::LargeRestore);
}

/// Too slow for every single request: only right before its commit file, where it matters.
#[test]
fn a_large_restore_that_says_ok_has_taken_effect() {
    let (b, old) = Command::LargeRestore.world();
    let key = format!("main/ltx/{:016x}.ltx", open(&b, "main").current_txid() + 1);
    let weak = Arc::downgrade(&b);
    *b.before_put.lock() = Some((key, Box::new(move || weak.upgrade().iter().for_each(|b| write_on(b, None)))));
    match Command::LargeRestore.run(&b, old) {
        Ok(()) => Command::LargeRestore.in_effect(&b).expect("it said OK"),
        Err(e) => {
            assert!(e.contains("not clear whether"), "{e}");
            Command::LargeRestore.untouched(&b).unwrap();
        }
    }
    assert!(b.before_put.lock().is_none(), "nobody has struck");
}
