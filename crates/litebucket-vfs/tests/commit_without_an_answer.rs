//! In batched mode, some commits upload themselves before they say OK. The answer to that upload can get lost. `COMMIT`
//! has to find out what became of it: an error for a commit that is saved makes the app write it twice.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, set_draining};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicU64,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
}

/// What others do in their turn. They hear the key of the upload and what is in it.
type Turn = Box<dyn FnOnce(&str, &[u8]) + Send>;

/// What happens to the next upload of a commit. All but the first get the answer 503.
enum Next {
    Lands,
    Vanishes,
    /// It lands right before the process sends it again.
    LandsLate,
    /// Others get a turn before the answer.
    Others { lands: bool, run: Turn },
}

/// One process's way to the bucket.
#[derive(Default)]
struct Node {
    bucket: Arc<Bucket>,
    next: Mutex<Vec<Next>>,
    late: Mutex<Option<(String, Vec<u8>)>>,
    /// Nothing gets an answer after the next upload.
    then_down: AtomicBool,
    down: AtomicBool,
    /// So many reads of a commit fail.
    unread: AtomicU64,
    /// How long an upload takes, and how many there were.
    slow_ms: AtomicU64,
    uploads: AtomicU64,
    /// The longest that a second upload may take.
    limit_ms: AtomicU64,
    /// Uploads say that they are there, and wait.
    held: Mutex<Option<(Sender<()>, Receiver<()>)>>,
}

fn no_answer(key: &str) -> S3Error {
    S3Error::Status { status: 503, key: key.into(), body: "no answer".into() }
}

impl Node {
    fn ask(&self, key: &str) -> Result<(), S3Error> {
        if self.down.load(SeqCst) { Err(no_answer(key)) } else { Ok(()) }
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.ask(key)?;
        if key.contains("/ltx/") && self.unread.load(SeqCst) > 0 {
            self.unread.fetch_sub(1, SeqCst);
            return Err(no_answer(key));
        }
        let objects = self.bucket.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.ask(key)?;
        self.bucket.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.ask(key)?;
        let free = |there: Option<&str>| there.is_none();
        if !key.contains("/ltx/") {
            return self.bucket.put(key, body, free);
        }
        self.uploads.fetch_add(1, SeqCst);
        std::thread::sleep(Duration::from_millis(self.slow_ms.load(SeqCst)));
        if let Some((there, go_on)) = self.held.lock().unwrap().take() {
            let _ = there.send(());
            let _ = go_on.recv();
        }
        if let Some((key, body)) = self.late.lock().unwrap().take() {
            let _ = self.bucket.put(&key, body, free);
        }
        let next = { self.next.lock().unwrap().pop() };
        let down = next.is_some() && self.then_down.load(SeqCst);
        match next {
            None => return self.bucket.put(key, body, free),
            Some(Next::Lands) => drop(self.bucket.put(key, body, free)?),
            Some(Next::Vanishes) => {}
            Some(Next::LandsLate) => *self.late.lock().unwrap() = Some((key.into(), body)),
            Some(Next::Others { lands, run }) => {
                if lands {
                    self.bucket.put(key, body.clone(), free)?;
                }
                run(key, &body);
            }
        }
        self.down.store(down, SeqCst);
        Err(no_answer(key))
    }
    fn put_if_none_match_with_timeout(&self, key: &str, body: Vec<u8>, limit: Duration) -> Result<String, S3Error> {
        self.limit_ms.fetch_max(limit.as_millis() as u64, SeqCst);
        self.put_if_none_match(key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.ask(key)?;
        self.bucket.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.ask(key)?;
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.ask(prefix)?;
        let objects = self.bucket.objects.lock().unwrap();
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

const TTL_MS: i64 = 1_000;

fn open(bucket: &Arc<Bucket>, prefix: &str, sync_mode: SyncMode, set: impl FnOnce(&mut S3VfsOptions)) -> (Arc<Node>, S3SqliteDb) {
    let node = Arc::new(Node { bucket: Arc::clone(bucket), ..Default::default() });
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = sync_mode;
    opts.write_lease = sync_mode == SyncMode::Batched;
    opts.write_lease_ttl_ms = TTL_MS;
    opts.flush_interval_ms = 0;
    opts.auto_refresh_on_lock = true;
    set(&mut opts);
    let db = S3SqliteDb::open_with_store(Arc::clone(&node) as _, opts).unwrap();
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    (node, db)
}

/// Why a commit uploads itself.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Why {
    /// The process before had the write lease and died.
    Takeover,
    NewTable,
    /// The database gets shorter.
    Shorter,
    ManyPages,
    Shutdown,
    /// Four threads upload for all databases of a process, and five others have work for them.
    ManyDatabases,
    /// The upload of the commit before it failed, and can still land.
    AfterAFailedOne,
}
use Why::*;
const EVERY: [Why; 7] = [Takeover, NewTable, Shorter, ManyPages, Shutdown, ManyDatabases, AfterAFailedOne];

/// `set_draining` and the upload threads are for the whole process.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

struct Case {
    bucket: Arc<Bucket>,
    node: Arc<Node>,
    db: S3SqliteDb,
    sql: String,
    /// The five other databases, and before each what holds its upload back: that has to go first.
    others: Vec<(Sender<()>, S3SqliteDb)>,
}

impl Case {
    fn new(why: Why) -> Self {
        Self::with(why, true)
    }

    fn with(why: Why, write_lease: bool) -> Self {
        let bucket = Arc::new(Bucket::default());
        let (first_node, first) = open(&bucket, "app", SyncMode::Batched, |o| o.write_lease = write_lease);
        first.conn().execute_batch("PRAGMA auto_vacuum = FULL; CREATE TABLE t (v TEXT, pad BLOB); CREATE TABLE old (pad BLOB)").unwrap();
        first.conn().execute_batch("INSERT INTO old SELECT zeroblob(40000)").unwrap();
        first.flush().unwrap();
        if why == Takeover {
            first_node.down.store(true, SeqCst);
            first.set_simulated_sigstop(true);
            std::mem::forget(first);
            std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 200));
        } else {
            drop(first);
        }
        let mut others = Vec::new();
        if why == ManyDatabases {
            for i in 0..5 {
                let (node, db) = open(&bucket, &format!("other{i}"), SyncMode::Batched, |o| o.flush_interval_ms = 1);
                db.conn().execute_batch("CREATE TABLE t (v TEXT)").unwrap();
                let ((there, is_there), (go_on, may_go_on)) = (channel(), channel());
                *node.held.lock().unwrap() = Some((there, may_go_on));
                db.conn().execute_batch("INSERT INTO t VALUES ('theirs')").unwrap();
                if i < 4 {
                    is_there.recv_timeout(Duration::from_secs(10)).expect("a thread uploads it");
                }
                others.push((go_on, db));
            }
        }
        let (node, db) = open(&bucket, "app", SyncMode::Batched, |o| {
            o.flush_interval_ms = u64::from(why == ManyDatabases);
            o.write_lease = write_lease;
        });
        db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
        if why == AfterAFailedOne {
            *node.next.lock().unwrap() = (0..4).map(|_| Next::Vanishes).collect();
            db.conn().execute_batch("INSERT INTO t VALUES ('failed', zeroblob(400000))").unwrap_err();
            node.next.lock().unwrap().clear();
            node.uploads.store(0, SeqCst);
        }
        let sql = match why {
            NewTable => "BEGIN IMMEDIATE; INSERT INTO t (v) VALUES ('mine'); CREATE TABLE new (v); COMMIT",
            Shorter => "BEGIN IMMEDIATE; INSERT INTO t (v) VALUES ('mine'); DELETE FROM old; COMMIT",
            ManyPages => "INSERT INTO t VALUES ('mine', zeroblob(400000))",
            _ => "INSERT INTO t (v) VALUES ('mine')",
        };
        Self { bucket, node, db, sql: sql.into(), others }
    }

    /// What `COMMIT` says, and how long it takes.
    fn commit(&self, why: Why) -> (Result<(), String>, Duration) {
        set_draining(why == Shutdown);
        let started = Instant::now();
        let said = self.db.conn().execute_batch(&self.sql).map_err(|e| e.to_string());
        let took = started.elapsed();
        if said.is_err() {
            let _ = self.db.conn().execute_batch("ROLLBACK");
        }
        set_draining(false);
        (said, took)
    }

    /// Everything after it still works. How often the row is there, as a new process sees it.
    fn saved(&self) -> Result<i64, String> {
        for (go_on, _) in &self.others {
            let _ = go_on.send(());
        }
        let next = || self.db.conn().execute_batch("INSERT INTO t (v) VALUES ('next'); PRAGMA litebucket_flush");
        if !(0..5).any(|_| next().is_ok()) {
            return Err("it can't go on".into());
        }
        let (_, db) = open(&self.bucket, "app", SyncMode::Strict, |_| ());
        let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).map_err(|e| e.to_string())?;
        let count = |v: &str| db.conn().query_row("SELECT count(*) FROM t WHERE v = ?1", [v], |r| r.get::<_, i64>(0)).unwrap();
        if ok != "ok" || count("next") != 1 {
            return Err(format!("integrity {ok}, 'next' is there {} times", count("next")));
        }
        Ok(count("mine"))
    }
}

fn every_reason(check: impl Fn(Why) -> Result<(), String>) {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let wrong: Vec<String> = EVERY.into_iter().filter_map(|why| check(why).err().map(|e| format!("{why:?}: {e}"))).collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// `COMMIT` says OK, and the row is there once.
fn it_is_saved_after(next: impl Fn() -> Vec<Next>) {
    every_reason(|why| {
        let case = Case::new(why);
        *case.node.next.lock().unwrap() = next();
        let (said, _) = case.commit(why);
        if said.is_ok() && !case.node.next.lock().unwrap().is_empty() {
            return Err("it has not uploaded itself".into());
        }
        match (said, case.saved()) {
            (Ok(()), Ok(1)) => Ok(()),
            (said, saved) => Err(format!("it said {said:?}, saved: {saved:?}")),
        }
    });
}

#[test]
fn it_has_landed_and_the_answer_gets_lost() {
    it_is_saved_after(|| vec![Next::Lands]);
}

#[test]
fn it_has_not_landed() {
    it_is_saved_after(|| vec![Next::Vanishes]);
}

#[test]
fn it_lands_late() {
    it_is_saved_after(|| vec![Next::LandsLate]);
}

#[test]
fn it_vanishes_twice_and_then_the_answer_gets_lost() {
    it_is_saved_after(|| vec![Next::Lands, Next::Vanishes, Next::Vanishes]);
}

/// Nobody can know. That stays an error, and soon. Later, the process goes on from what is there.
#[test]
fn without_any_answer_it_stays_an_error() {
    every_reason(|why| {
        for lands in [true, false] {
            let case = Case::new(why);
            case.node.then_down.store(true, SeqCst);
            *case.node.next.lock().unwrap() = vec![if lands { Next::Lands } else { Next::Vanishes }];
            let (said, took) = case.commit(why);
            case.node.down.store(false, SeqCst);
            let saved = case.saved();
            if said.is_ok() || saved != Ok(i64::from(lands)) || took > Duration::from_secs(4) {
                return Err(format!("lands: {lands}, it said {said:?} after {took:?}, saved: {saved:?}"));
            }
        }
        Ok(())
    });
}

/// Something is there, and it can't see what. That is no OK.
#[test]
fn it_cannot_read_what_is_there() {
    every_reason(|why| {
        for (unread, ok) in [(1, true), (1_000, false)] {
            let case = Case::new(why);
            case.node.unread.store(unread, SeqCst);
            *case.node.next.lock().unwrap() = vec![Next::Lands];
            let (said, _) = case.commit(why);
            case.node.unread.store(0, SeqCst);
            let saved = case.saved();
            if said.is_ok() != ok || saved != Ok(1) {
                return Err(format!("{unread} reads fail: it said {said:?}, saved: {saved:?}"));
            }
        }
        Ok(())
    });
}

/// `COMMIT` holds up the app, and a shutdown with it. So nothing is sent again after a second, and no try may take longer
/// than five, however large the commit is.
#[test]
fn it_does_not_try_for_long() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    for (takes_ms, uploads) in [(1_100, 1), (600, 2)] {
        let mut case = Case::new(ManyPages);
        case.sql = "INSERT INTO t VALUES ('mine', zeroblob(3000000))".into();
        case.node.slow_ms.store(takes_ms, SeqCst);
        *case.node.next.lock().unwrap() = (0..4).map(|_| Next::Vanishes).collect();
        let (said, took) = case.commit(ManyPages);
        assert!(said.is_err() && took < Duration::from_secs(3), "it said {said:?} after {took:?}");
        assert_eq!(case.node.uploads.load(SeqCst), uploads, "uploads that take {takes_ms} ms");
        assert_eq!(case.node.limit_ms.load(SeqCst), if uploads > 1 { 5_000 } else { 0 });
    }
}

/// Without the write lease, others can write the very same in the same millisecond. Its bytes don't tell whose it is then:
/// `COMMIT` would say OK to both, and one change is gone. So there it stays an error. (Without it, only these reasons lead to an upload in `COMMIT`.)
#[test]
fn without_the_write_lease_it_does_not_try_again() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    for why in [Shorter, ManyPages, Shutdown] {
        for by_others in [true, false] {
            let case = Case::with(why, false);
            let bucket = Arc::clone(&case.bucket);
            let run = move |key: &str, body: &[u8]| {
                bucket.put(key, body.to_vec(), |there| there.is_none()).unwrap();
            };
            *case.node.next.lock().unwrap() =
                vec![if by_others { Next::Others { lands: false, run: Box::new(run) } } else { Next::Lands }];
            let (said, _) = case.commit(why);
            let uploads = case.node.uploads.load(SeqCst);
            let saved = case.saved();
            assert!(
                said == Err("disk I/O error".into()) && uploads == 1 && saved == Ok(1),
                "{why:?}, by others: {by_others}: it said {said:?} after {uploads} uploads, saved: {saved:?}"
            );
        }
    }
}

/// The connection that commits still reads. Nobody may wait for that query: it can't go on before the `COMMIT` returns.
#[test]
fn with_an_open_query_on_the_same_connection() {
    every_reason(|why| {
        for lands in [true, false] {
            let case = Case::new(why);
            case.node.then_down.store(!lands, SeqCst);
            *case.node.next.lock().unwrap() = vec![if lands { Next::Lands } else { Next::Vanishes }];
            if case.sql.starts_with("BEGIN") {
                case.db.conn().execute_batch(case.sql.rsplit_once("COMMIT").unwrap().0).unwrap();
            }
            let mut open = case.db.conn().prepare("SELECT name FROM sqlite_schema").unwrap();
            let mut rows = open.query([]).unwrap();
            rows.next().unwrap().unwrap();
            set_draining(why == Shutdown);
            let started = Instant::now();
            let said = case.db.conn().execute_batch(if case.sql.starts_with("BEGIN") { "COMMIT" } else { &case.sql });
            let took = started.elapsed();
            set_draining(false);
            drop(rows);
            drop(open);
            if said.is_err() && !case.db.conn().is_autocommit() {
                let _ = case.db.conn().execute_batch("ROLLBACK");
            }
            case.node.down.store(false, SeqCst);
            let saved = case.saved();
            if said.is_ok() != lands || saved != Ok(i64::from(lands)) || took > Duration::from_secs(4) {
                return Err(format!("lands: {lands}: it said {said:?} after {took:?}, saved: {saved:?}"));
            }
        }
        Ok(())
    });
}

/// While it tries again, others take its txid. Then it must not say OK, not even if they write the very same.
#[test]
fn others_have_taken_its_txid() {
    every_reason(|why| {
        for (theirs, commits, cleans_up) in [("theirs", 1, false), ("theirs", 3, true), ("mine", 1, false)] {
            let case = Case::new(why);
            let (bucket, sql) = (Arc::clone(&case.bucket), case.sql.replace("mine", theirs));
            let run = move |_: &str, _: &[u8]| {
                std::thread::sleep(Duration::from_millis(2)); // a commit has the time in it, in milliseconds
                let (_, db) = open(&bucket, "app", SyncMode::Strict, |o| o.retain_txids = 1);
                db.conn().execute_batch(&sql).unwrap();
                for _ in 1..commits {
                    db.conn().execute_batch("INSERT INTO t (v) VALUES ('more')").unwrap();
                }
                if cleans_up {
                    db.compact_and_gc().unwrap();
                }
            };
            *case.node.next.lock().unwrap() = vec![Next::Others { lands: false, run: Box::new(run) }];
            let (said, _) = case.commit(why);
            let saved = case.saved();
            if said != Err("disk I/O error".into()) || saved != Ok(i64::from(theirs == "mine")) {
                return Err(format!("{commits} commits with '{theirs}', cleaned up: {cleans_up}: it said {said:?}, saved: {saved:?}"));
            }
        }
        Ok(())
    });
}

/// It has landed. Before the second try, others put it into the snapshot. A cleanup can take its file away: then the second
/// lands too. `COMMIT` may not say "database is locked": that is a clear no, and the app would write the row again.
#[test]
fn it_is_in_the_snapshot_already() {
    every_reason(|why| {
        // Without `last_ltx`, or one commit further, it can't tell its own upload from a stray one.
        for (cleaned_up, says_which, further, ok, stays) in [
            (false, true, false, true, true),
            (true, true, false, true, true),
            (false, false, false, false, false),
            (true, false, false, false, false),
            (false, true, true, false, true),
            (true, true, true, false, false),
        ] {
            let case = Case::new(why);
            let bucket = Arc::clone(&case.bucket);
            let (tell, key) = channel();
            let run = move |key: &str, _: &[u8]| {
                let (_, db) = open(&bucket, "app", SyncMode::Strict, |o| o.retain_txids = if cleaned_up { 1 } else { 32 });
                if further {
                    db.conn().execute_batch("INSERT INTO t (v) VALUES ('more')").unwrap();
                }
                db.compact_and_gc().unwrap();
                let mut objects = bucket.objects.lock().unwrap();
                // A cleanup keeps the last commit. Once that is somebody else's, it deletes this one.
                assert_eq!(objects.contains_key(key), !(cleaned_up && further));
                if cleaned_up {
                    objects.remove(key);
                }
                let (manifest, etag) = objects.get_mut("app/manifest.json").unwrap();
                let mut m: serde_json::Value = serde_json::from_slice(manifest).unwrap();
                assert!(m["last_ltx"].is_u64());
                if !says_which {
                    m.as_object_mut().unwrap().remove("last_ltx"); // v0.8.0 doesn't write it
                    (*manifest, *etag) = (m.to_string().into(), "\"v0.8.0\"".into());
                }
                tell.send(key.to_string()).unwrap();
            };
            *case.node.next.lock().unwrap() = vec![Next::Others { lands: true, run: Box::new(run) }];
            let (said, _) = case.commit(why);
            let key = key.try_recv().map_err(|_| "it has not uploaded itself")?;
            let there = case.bucket.objects.lock().unwrap().contains_key(&key);
            let saved = case.saved();
            let right = if ok { Ok(()) } else { Err("disk I/O error".into()) };
            if said != right || there != stays || saved != Ok(1) {
                return Err(format!("cleaned up: {cleaned_up}, says which: {says_which}, further: {further}: it said {said:?}, the file is there: {there}, saved: {saved:?}"));
            }
        }
        Ok(())
    });
}

/// While it tries again, its write lease runs out, and another server takes it and commits.
#[test]
fn its_lease_runs_out() {
    every_reason(|why| {
        for writes in [true, false] {
            let case = Case::new(why);
            let bucket = Arc::clone(&case.bucket);
            let kept = Arc::new(Mutex::new(None));
            let keep = Arc::clone(&kept);
            let run = move |_: &str, _: &[u8]| {
                std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 200));
                set_draining(false); // the other one isn't
                let (_, db) = open(&bucket, "app", SyncMode::Batched, |_| ());
                db.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
                if writes {
                    db.conn().execute_batch("INSERT INTO t (v) VALUES ('theirs')").unwrap();
                }
                db.conn().execute_batch("COMMIT").unwrap();
                *keep.lock().unwrap() = Some(db);
            };
            *case.node.next.lock().unwrap() = vec![Next::Others { lands: false, run: Box::new(run) }];
            let (said, _) = case.commit(why);
            // The other one had said OK, or says it now.
            let other = kept.lock().unwrap().take().unwrap();
            let theirs = other.flush().is_ok() && other.conn().execute_batch("INSERT INTO t (v) VALUES ('later')").is_ok() && other.flush().is_ok();
            drop(other);
            let saved = case.saved();
            let (_, now) = open(&case.bucket, "app", SyncMode::Strict, |_| ());
            let count = |v: &str| now.conn().query_row("SELECT count(*) FROM t WHERE v = ?1", [v], |r| r.get::<_, i64>(0)).unwrap();
            if saved != Ok(i64::from(said.is_ok())) || count("theirs") != i64::from(writes) || theirs != (count("later") == 1) {
                return Err(format!("the other one writes: {writes}: it said {said:?}, saved: {saved:?}, theirs {}, later {theirs} {}", count("theirs"), count("later")));
            }
        }
        Ok(())
    });
}
