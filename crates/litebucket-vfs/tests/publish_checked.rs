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
    EncryptionKey, LogicalMergeOptions, S3SqliteDb, S3VfsOptions, SyncMode, branch_sqlite_prefix_with_store_ttl,
    merge_branch_with_store_opts, promote_branch_with_store, push_sqlite_file_with_store, rekey_prefix_with_store,
    restore_in_place_with_store,
    shred_prefix_with_store, verify_prefix_streaming_with_store,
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
    /// Right after it.
    after_put: Mutex<Option<(String, Rival)>>,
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
            Err(_) => {
                let etag = self.insert(key, body);
                let due = self.after_put.lock().take_if(|(at, _)| at == key);
                if let Some((_, strike)) = due {
                    strike();
                }
                etag
            }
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
    for i in 0..4 {
        let _ = db.conn().execute("UPDATE t SET a = a + 1 WHERE id = 2", []);
        if i == 1 {
            let _ = db.compact(); // a cleanup keeps every commit that comes after the oldest snapshot
        }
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
    litebucket_vfs::wait_longer_for_leases(); // as the program does
    let (b, old, said) = with_a_lost_answer(command, true);
    let e = said.expect_err("nobody can know");
    assert!(e.contains("not clear whether") && e.contains("before you run it again"), "{command:?} said {e}");
    let rekeys = matches!(command, Command::Encrypt | Command::NewKey);
    assert_eq!(e.contains("only the new version has"), !rekeys, "{command:?} said {e}");
    assert_eq!(e.contains("fine with only the new key"), rekeys, "{command:?} said {e}");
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

/// What goes up in pieces, with an app next to it that has both keys during a `rekey`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Big {
    Rekey,
    Promote,
    /// All its pieces are there already, because the branch has not changed.
    PromoteUnchanged,
    Restore,
    /// All its pieces are there already, because the old version was compacted.
    RestoreCompacted,
    /// So large that it goes to disk first.
    Commit,
    /// Every second row of a large table.
    CommitScattered,
    /// 20 MB into a small database: two pieces. The next `INSERT` writes both again, the first page and the last one.
    CommitInTwoPieces,
}
use Big::*;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Others {
    Compact,
    /// One more commit first, so the snapshot is past ours.
    CommitAndCompact,
}

/// The default, 16 MB.
const PIECE: u32 = 4096;
/// 35 MB.
const MUCH: &str = "INSERT INTO big WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<9000) SELECT zeroblob(3900) FROM i";

/// An app with `piece` pages in a piece, which keeps `retain` commits. 0 is `--retain-hours 0`.
fn app(b: &Arc<Bucket>, prefix: &str, piece: u32, retain: u64, key: Option<EncryptionKey>) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.snapshot_chunk_pages = piece;
    o.retain_txids = retain;
    o.encryption_key = key;
    o.auto_refresh_on_lock = true; // the default everywhere but in Rust
    S3SqliteDb::open_with_store(dy(b), o).unwrap()
}

fn small_commit(db: &S3SqliteDb) {
    db.conn().execute("UPDATE t SET a = a + 1 WHERE id = 2", []).unwrap();
}

fn commit_of_others(big: Big, db: &S3SqliteDb) {
    small_commit(db);
    if big == CommitInTwoPieces {
        db.conn().execute("INSERT INTO big VALUES (zeroblob(3900))", []).unwrap();
    }
}

/// Versions up to v0.8.0 don't say which commit a snapshot ends with.
fn as_v080_writes_it(b: &Arc<Bucket>) {
    let (body, _) = b.find("main/manifest.json").unwrap();
    let mut manifest: serde_json::Value = serde_json::from_slice(&body).unwrap();
    manifest.as_object_mut().unwrap().remove("last_ltx");
    b.insert("main/manifest.json", serde_json::to_vec(&manifest).unwrap()).unwrap();
}

impl Big {
    fn old_key(self) -> Option<EncryptionKey> {
        (self == Rekey).then(|| EncryptionKey::from_bytes(OLD_KEY))
    }
    fn key(self) -> Option<EncryptionKey> {
        self.old_key().map(|old| EncryptionKey::from_bytes(KEY).with_previous(old))
    }
    /// The database before it, the txid that `restore` goes back to, and the file that it will commit.
    fn world(self, piece: u32) -> (Arc<Bucket>, u64, String) {
        let b = Arc::new(Bucket::default());
        let db = app(&b, "main", piece, 32, self.old_key());
        let run = |sql: &str| db.conn().execute_batch(sql).unwrap();
        run("CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, pad TEXT);
             INSERT INTO t WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<1500) SELECT n, 0, hex(randomblob(40)) FROM i;
             CREATE TABLE big (v BLOB);");
        if matches!(self, Restore | RestoreCompacted | CommitScattered) {
            run(MUCH); // `restore` only makes pieces from 16 MB on
        }
        db.compact_and_gc().unwrap();
        // Changes its first piece and its last one. The next commit always changes the first.
        let change = "UPDATE t SET pad='changed' WHERE id IN (1, 1500); INSERT INTO big VALUES (zeroblob(3900));";
        if self == Restore {
            run(&format!("BEGIN; {change} COMMIT"));
        }
        let old = db.current_txid();
        if matches!(self, Promote | PromoteUnchanged) {
            branch_sqlite_prefix_with_store_ttl(dy(&b), "main", "br", None, false, None, None, true, None).unwrap();
        }
        if self == Promote {
            let br = app(&b, "br", piece, 32, None);
            br.conn().execute_batch(change).unwrap();
            br.compact_and_gc().unwrap();
        }
        run("UPDATE t SET pad='new' WHERE id=1");
        (b, old, format!("main/ltx/{:016x}.ltx", db.current_txid() + 1))
    }
    fn run(self, b: &Arc<Bucket>, piece: u32, old: u64) -> Result<(), String> {
        let said = match self {
            Rekey => rekey_prefix_with_store(dy(b), "main", EncryptionKey::from_bytes(KEY), self.old_key()).map(drop),
            Promote | PromoteUnchanged => promote_branch_with_store(dy(b), "br", "main", None, true, None, None).map(drop),
            Restore | RestoreCompacted => restore_in_place_with_store(dy(b), "main", old, None).map(drop),
            Commit | CommitScattered | CommitInTwoPieces => {
                let db = app(b, "main", piece, 32, None);
                let sql = match self {
                    CommitScattered => "UPDATE big SET v = v || 'x' WHERE rowid % 2 = 0",
                    CommitInTwoPieces => &MUCH.replace("9000", "5000"),
                    _ => MUCH,
                };
                let sql = format!("BEGIN IMMEDIATE; UPDATE t SET a = a + 1; {sql}; COMMIT");
                // As apps do when the database is locked.
                let mut tries = (0..5).map(|_| {
                    db.conn().execute_batch(&sql).inspect_err(|_| drop(db.conn().execute_batch("ROLLBACK")))
                });
                return tries.find(Result::is_ok).map(drop).ok_or("locked".into());
            }
        };
        said.map_err(|e| e.to_string())
    }
}

type Rows = Vec<(i64, i64, String)>;

fn rows(db: &S3SqliteDb) -> Rows {
    let sql = "SELECT id, a, pad FROM t UNION ALL SELECT -1, count(*), CAST(total(length(v)) AS TEXT) FROM big ORDER BY id";
    let mut q = db.conn().prepare(sql).unwrap();
    q.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// What a new process finds, if `verify --deep` has nothing against it.
fn verified(b: &Arc<Bucket>, key: Option<EncryptionKey>) -> Result<Rows, String> {
    let report = verify_prefix_streaming_with_store(dy(b), "main", None, key.clone()).map_err(|e| e.to_string())?;
    if !report.ok {
        return Err(format!("{report:?}"));
    }
    Ok(rows(&app(b, "main", PIECE, 32, key)))
}

fn same(now: &Result<Rows, String>, want: &Rows) -> Result<(), String> {
    match now {
        Err(e) => Err(e.clone()),
        Ok(now) if now != want => {
            let wrong = now.iter().zip(want).find(|(now, want)| now != want);
            Err(format!("{} rows instead of {}, first: {wrong:?}", now.len(), want.len()))
        }
        Ok(_) => Ok(()),
    }
}

/// A real cleanup right after the commit file has landed, before its writer has looked at the manifest. The rows
/// afterwards are the same as without it.
fn cleaned_up_right_after(big: Big, piece: u32, others: Others, v080: bool, retain: u64) -> (Result<(), String>, Result<(), String>) {
    let (b, old, file) = big.world(piece);
    let undisturbed = Arc::new(Bucket::default());
    *undisturbed.objects.write() = b.objects.read().clone();
    big.run(&undisturbed, piece, old).unwrap();

    let weak = Arc::downgrade(&b);
    let strike = move || {
        let Some(b) = weak.upgrade() else { return };
        let db = app(&b, "main", piece, retain, big.key());
        if others == Others::CommitAndCompact {
            commit_of_others(big, &db);
        }
        db.compact_and_gc().unwrap();
        if v080 {
            as_v080_writes_it(&b);
        }
    };
    *b.after_put.lock() = Some((file.clone(), Box::new(strike)));
    let said = big.run(&b, piece, old);
    assert!(b.after_put.lock().is_none(), "{big:?}: nobody has struck");

    if others == Others::CommitAndCompact {
        commit_of_others(big, &app(&undisturbed, "main", piece, 32, big.key()));
    }
    let mut found = same(&verified(&b, big.key()), &verified(&undisturbed, big.key()).unwrap());
    let cleaned = others == Others::CommitAndCompact && retain == 0;
    if said.is_ok() && !cleaned && !b.objects.read().contains_key(&file) {
        found = found.and(Err("its commit file is gone".into()));
    }
    // It has to stay that way.
    for b in [&b, &undisturbed] {
        let db = app(b, "main", piece, retain, big.key());
        (0..3).for_each(|_| small_commit(&db));
        db.compact_and_gc().unwrap();
    }
    let later = same(&verified(&b, big.key()), &verified(&undisturbed, big.key()).unwrap());
    (said, found.and(later.map_err(|e| format!("later: {e}"))))
}

/// All at once, each with its own bucket. Says every case that failed, not only the first.
fn all_cases(cases: &[(Big, u32)], check: impl Fn(Big, u32) -> Vec<String> + Sync) {
    let check = &check;
    let wrong: Vec<String> = std::thread::scope(|s| {
        let running: Vec<_> = cases.iter().map(|&(big, piece)| (big, s.spawn(move || check(big, piece)))).collect();
        let done = running.into_iter().flat_map(|(big, t)| t.join().unwrap_or_else(|_| vec![format!("{big:?} panicked")]));
        done.collect()
    });
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
}

const EVERY: [(Big, u32); 10] = [
    (Rekey, 8), (Rekey, PIECE), (Promote, 8), (Promote, PIECE), (PromoteUnchanged, 8), (PromoteUnchanged, PIECE),
    (Restore, PIECE), (RestoreCompacted, PIECE), (Commit, PIECE), (CommitScattered, PIECE),
];

#[test]
fn a_cleanup_right_after_it_takes_nothing_away() {
    all_cases(&EVERY, |big, piece| {
        let mut wrong = Vec::new();
        for (v080, retain) in [(false, 32), (true, 32), (false, 0), (true, 0)] {
            let (said, found) = cleaned_up_right_after(big, piece, Others::Compact, v080, retain);
            if said.is_err() || found.is_err() {
                wrong.push(format!("{big:?}, {piece} pages, v0.8.0: {v080}, keeps {retain}: said {said:?}, {found:?}"));
            }
        }
        wrong
    });
}

/// The snapshot is past our commit, and still has one of its pieces.
#[test]
fn one_more_commit_before_that_cleanup_takes_nothing_away_either() {
    all_cases(&[(Rekey, 8), (Promote, 8), (Restore, PIECE), (Commit, PIECE), (CommitScattered, PIECE)], |big, piece| {
        let mut wrong = Vec::new();
        for (v080, retain) in [(false, 32), (true, 32), (false, 0), (true, 0)] {
            let (said, found) = cleaned_up_right_after(big, piece, Others::CommitAndCompact, v080, retain);
            if said.is_err() || found.is_err() {
                wrong.push(format!("{big:?}, {piece} pages, v0.8.0: {v080}, keeps {retain}: said {said:?}, {found:?}"));
            }
        }
        wrong
    });
}

/// Of a small database, that commit has written the only piece again. Then the command can't know whether it is in there,
/// and says so. The database is right either way.
#[test]
fn without_a_piece_left_it_says_that_it_does_not_know() {
    all_cases(&[(Rekey, PIECE), (Promote, PIECE), (PromoteUnchanged, PIECE), (RestoreCompacted, PIECE)], |big, piece| {
        let (said, found) = cleaned_up_right_after(big, piece, Others::CommitAndCompact, false, 32);
        let honest = said.as_ref().is_err_and(|e| e.contains("not clear whether"));
        if honest && found.is_ok() { vec![] } else { vec![format!("{big:?}: said {said:?}, {found:?}")] }
    });
}

/// The same for a `COMMIT`. It says "database is locked" although it is saved, so the app makes it again.
#[test]
#[ignore = "known and still open: nothing in the manifest tells"]
fn without_a_piece_left_a_large_commit_is_not_made_twice() {
    all_cases(&[(CommitInTwoPieces, PIECE)], |big, piece| {
        let (_, found) = cleaned_up_right_after(big, piece, Others::CommitAndCompact, false, 32);
        found.err().map(|e| format!("{big:?}: {e}")).into_iter().collect()
    });
}

/// Others are one commit further when a large one hears that it is saved. In batched mode, the next small one would say
/// OK on what the process still has, and get lost.
#[test]
fn after_a_large_commit_the_next_one_builds_on_what_others_have_written() {
    let (b, _, file) = Commit.world(PIECE);
    let mut o = S3VfsOptions::new("main");
    (o.sync_mode, o.write_lease, o.flush_interval_ms) = (SyncMode::Batched, true, 0);
    let db = S3SqliteDb::open_with_store(dy(&b), o).unwrap();
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    let weak = Arc::downgrade(&b);
    let strike = move || {
        let Some(b) = weak.upgrade() else { return };
        let other = app(&b, "main", PIECE, 32, None); // without the lease, like the commands
        small_commit(&other);
        other.compact_and_gc().unwrap();
    };
    *b.after_put.lock() = Some((file, Box::new(strike)));
    db.conn().execute_batch(&format!("BEGIN; {MUCH}; COMMIT")).unwrap();
    assert!(b.after_put.lock().is_none(), "nobody has struck");
    db.conn().execute("UPDATE t SET pad = 'next' WHERE id = 5", []).unwrap();
    db.flush().unwrap();
    let now = verified(&b, None).unwrap();
    let row = |id: i64| now.iter().find(|row| row.0 == id).unwrap();
    assert_eq!((row(2).1, row(5).2.as_str(), row(-1).1), (1, "next", 9000));
}

/// v0.8.0 takes its own commit for a stray one if somebody compacts right after it, and deletes the file. The snapshot
/// ends with that commit, and ours fits into its place. It must be refused, and must not stay there: whoever is at
/// the version before would take it for the real one, with the next commits on top.
#[test]
fn a_commit_in_the_place_of_one_that_v080_deleted_is_refused_and_removed() {
    all_cases(&EVERY, |big, piece| {
        let (b, old, file) = big.world(piece);
        let mut follower = app(&b, "main", piece, 32, big.old_key());
        let before = rows(&follower);
        let (weak, deleted) = (Arc::downgrade(&b), file.clone());
        let strike = move || {
            let Some(b) = weak.upgrade() else { return };
            let db = app(&b, "main", piece, 32, big.old_key());
            db.conn().execute("UPDATE t SET pad='theirs' WHERE id=3", []).unwrap();
            db.compact_and_gc().unwrap();
            as_v080_writes_it(&b);
            b.objects.write().remove(&deleted).unwrap();
            small_commit(&db);
        };
        *b.before_put.lock() = Some((file.clone(), Box::new(strike)));
        // Not again: a `COMMIT` that is refused may be made again.
        let said = match big {
            Commit | CommitScattered | CommitInTwoPieces => follower.conn().execute_batch(&format!("BEGIN; {MUCH}; COMMIT")).map_err(|e| e.to_string()),
            _ => big.run(&b, piece, old),
        };
        assert!(b.before_put.lock().is_none(), "{big:?}: nobody has struck");
        let _ = follower.conn().execute_batch("ROLLBACK");
        let mut want = before;
        for (id, a, pad) in &mut want {
            (*a, *pad) = (*a + i64::from(*id == 2), if *id == 3 { "theirs".into() } else { std::mem::take(pad) });
        }
        let _ = follower.catch_up();
        let seen = same(&Ok(rows(&follower)), &want);
        let there = b.objects.read().contains_key(&file);
        if said.is_err() && !there && seen.is_ok() { vec![] } else {
            vec![format!("{big:?}, {piece} pages: said {said:?}, its file is there: {there}, a follower finds: {seen:?}")]
        }
    });
}

/// Only one of them can have the txid. The other one says OK only if the database is what it wanted.
#[test]
fn two_restores_to_the_same_version_at_the_same_time() {
    all_cases(&[(Restore, PIECE), (RestoreCompacted, PIECE)], |big, piece| {
        let mut wrong = Vec::new();
        // With `gap`, v0.8.0 has deleted the file of the first one, so the second one lands too.
        for (compacts, gap) in [(false, false), (true, false), (true, true)] {
            let (b, old, file) = big.world(piece);
            let undisturbed = Arc::new(Bucket::default());
            *undisturbed.objects.write() = b.objects.read().clone();
            big.run(&undisturbed, piece, old).unwrap();
            let (weak, deleted) = (Arc::downgrade(&b), file.clone());
            let strike = move || {
                let Some(b) = weak.upgrade() else { return };
                // Up to v0.8.3, a command doesn't ask for the write lease.
                b.objects.write().remove("main/write_lock.json").expect("the first one has it");
                big.run(&b, piece, old).unwrap();
                if compacts {
                    app(&b, "main", piece, 32, None).compact_and_gc().unwrap();
                }
                if gap {
                    as_v080_writes_it(&b);
                    b.objects.write().remove(&deleted).unwrap();
                }
            };
            *b.before_put.lock() = Some((file.clone(), Box::new(strike)));
            let said = big.run(&b, piece, old);
            assert!(b.before_put.lock().is_none(), "nobody has struck");
            let now = Ok(rows(&app(&b, "main", piece, 32, None)));
            let found = same(&now, &verified(&undisturbed, None).unwrap());
            if found.is_err() || said.is_ok() != (gap && big == RestoreCompacted) {
                wrong.push(format!("{big:?}, compacts {compacts}, gap {gap}: said {said:?}, {found:?}"));
            }
        }
        wrong
    });
}

/// `main` was promoted from a branch that was four commits further. The pieces that came from there keep the txid of the
/// branch, and `main` gets there with its next commit. Such a piece is in every manifest from now on.
fn promoted_world(big: Big, piece: u32) -> (Arc<Bucket>, u64, String) {
    let (b, _, _) = big.world(piece);
    let main = app(&b, "main", piece, 32, big.old_key());
    main.compact_and_gc().unwrap();
    let head = main.current_txid();
    drop(main);
    let key = big.old_key();
    branch_sqlite_prefix_with_store_ttl(dy(&b), "main", "from", None, false, key.clone(), key.clone(), true, None).unwrap();
    {
        let from = app(&b, "from", piece, 32, key.clone());
        for _ in 0..4 {
            from.conn().execute_batch("INSERT INTO big VALUES (zeroblob(3900))").unwrap();
        }
    }
    promote_branch_with_store(dy(&b), "from", "main", None, true, key.clone(), key.clone()).unwrap();
    shred_prefix_with_store(dy(&b), "from").unwrap();
    let main = app(&b, "main", piece, 32, key.clone());
    small_commit(&main);
    let old = main.current_txid();
    small_commit(&main);
    if matches!(big, Promote | PromoteUnchanged) {
        shred_prefix_with_store(dy(&b), "br").unwrap();
        branch_sqlite_prefix_with_store_ttl(dy(&b), "main", "br", None, false, None, None, true, None).unwrap();
    }
    assert_eq!(main.current_txid() + 1, head + 4);
    let live: serde_json::Value = serde_json::from_slice(&b.find("main/manifest.json").unwrap().0).unwrap();
    let from_there = live["chunks"].as_array().unwrap().iter().filter(|c| c["txid"] == head + 4).count();
    assert!(from_there > 0, "no piece with the txid of the next commit");
    (b, old, format!("main/ltx/{:016x}.ltx", head + 4))
}

/// Others use the txid, write on and clean up. An old piece with the same number must not pass for one of ours, and
/// refusing ours must not delete it.
#[test]
fn a_piece_that_was_promoted_long_ago_proves_nothing_and_stays() {
    all_cases(&EVERY, |big, piece| {
        let mut wrong = Vec::new();
        for (commits, cleans_up) in [(1, false), (3, true)] {
            let (b, old, file) = promoted_world(big, piece);
            let weak = Arc::downgrade(&b);
            let strike = move || {
                let Some(b) = weak.upgrade() else { return };
                let db = app(&b, "main", piece, 0, big.old_key());
                for i in 0..commits {
                    small_commit(&db);
                    if i == 1 {
                        db.compact().unwrap(); // a cleanup keeps every commit that comes after the oldest snapshot
                    }
                }
                if cleans_up {
                    db.compact_and_gc().unwrap();
                }
            };
            let undisturbed = Arc::new(Bucket::default());
            *undisturbed.objects.write() = b.objects.read().clone();
            let theirs = app(&undisturbed, "main", piece, 32, big.old_key());
            (0..commits).for_each(|_| small_commit(&theirs));
            *b.before_put.lock() = Some((file, Box::new(strike)));
            let said = match big {
                Commit | CommitScattered => {
                    let db = app(&b, "main", piece, 32, None);
                    db.conn().execute_batch(&format!("BEGIN IMMEDIATE; {MUCH}; COMMIT")).map_err(|e| e.to_string())
                }
                _ => big.run(&b, piece, old),
            };
            assert!(b.before_put.lock().is_none(), "{big:?}: nobody has struck");
            let found = same(&verified(&b, big.old_key()), &rows(&theirs));
            if said.is_ok() || found.is_err() {
                wrong.push(format!("{big:?}, {piece} pages, {commits} commits of others: said {said:?}, {found:?}"));
            }
        }
        wrong
    });
}

/// The branch still needs pieces that `promote` had put into the database that is replaced.
#[test]
fn a_forced_push_over_a_promoted_database_leaves_its_branch_alone() {
    let dir = std::env::temp_dir().join(format!("litebucket-forced-push-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let new = dir.join("new.sqlite3");
    let _ = std::fs::remove_file(&new);
    litebucket_vfs::rusqlite::Connection::open(&new).unwrap().execute_batch("CREATE TABLE other (id)").unwrap();
    for branch in [true, false] {
        let (b, _, _) = promoted_world(Commit, 8);
        let promoted = |b: &Arc<Bucket>| b.objects.read().keys().filter(|k| k.starts_with("main/snapshots/chunk-")).count();
        assert!(promoted(&b) > 0);
        app(&b, "main", 8, 32, None).compact_and_gc().unwrap();
        if branch {
            branch_sqlite_prefix_with_store_ttl(dy(&b), "main", "live", None, false, None, None, true, None).unwrap();
        }
        let before = branch.then(|| rows(&app(&b, "live", 8, 32, None)));
        push_sqlite_file_with_store(dy(&b), "main", &new, true).unwrap();
        match before {
            Some(before) => assert!(rows(&app(&b, "live", 8, 32, None)) == before, "the branch has other rows"),
            // Nobody needs it: whoever replaces a database may count on its content being gone.
            None => assert_eq!(promoted(&b), 0, "pieces of the old database are left"),
        }
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
