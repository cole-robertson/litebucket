//! In batched mode, some commits upload themselves before they say OK, and in strict mode all do. The answer to that upload can get
//! lost. `COMMIT` has to look what became of it: an error for a commit that is saved makes the app write it twice.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot, patience};
use litebucket_vfs::ltx::{decode_ltx_pages_with_key, encode_ltx};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, begin_shutdown_drain, flush_all_open_dbs, flush_prefix, set_draining};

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

/// What happens to the next upload of a commit. All but the first two get the answer 503.
enum Next {
    Works,
    Lands,
    Vanishes,
    /// It lands while the process looks for it: that many looks find nothing.
    LandsLate(u64),
    /// Others get a turn before the answer.
    Others { lands: bool, run: Turn },
}

/// One process's way to the bucket.
#[derive(Default)]
struct Node {
    bucket: Arc<Bucket>,
    next: Mutex<Vec<Next>>,
    late: Mutex<Option<(String, Vec<u8>, u64)>>,
    /// Nothing gets an answer after the next upload.
    then_down: AtomicBool,
    down: AtomicBool,
    /// So many reads of a commit fail.
    unread: AtomicU64,
    /// From the next upload on, reads of a commit take as long as they may, and get no answer.
    then_silent: AtomicBool,
    silent: AtomicBool,
    /// Everything that was sent as a commit.
    sent: Mutex<Vec<(String, Vec<u8>)>>,
    /// Every request: who asked, for what, and how long the answer may take.
    asked: Mutex<Vec<(ThreadId, String, Option<Duration>)>>,
    /// Uploads say that they are there, and wait.
    held: Mutex<Option<(Sender<()>, Receiver<()>)>>,
}

fn no_answer(key: &str) -> S3Error {
    S3Error::Status { status: 503, key: key.into(), body: "no answer".into() }
}

impl Node {
    fn ask(&self, key: &str) -> Result<(), S3Error> {
        self.asked.lock().unwrap().push((std::thread::current().id(), key.into(), patience()));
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
        let found = self.bucket.objects.lock().unwrap().get(key).cloned();
        let mut late = self.late.lock().unwrap();
        if let Some((_, _, looks)) = late.as_mut().filter(|(there, ..)| there == key) {
            *looks -= 1;
            if *looks == 0 {
                let (key, body, _) = late.take().unwrap();
                let _ = self.bucket.put(&key, body, |there| there.is_none());
            }
        }
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn get_range_once(&self, key: &str, start: u64, end: u64, limit: Duration) -> Result<(Bytes, Option<String>), S3Error> {
        if self.silent.load(SeqCst) {
            std::thread::sleep(limit);
            return Err(no_answer(key));
        }
        Ok((self.get_range(key, start, end)?, None))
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
        self.sent.lock().unwrap().push((key.into(), body.clone()));
        if let Some((there, go_on)) = self.held.lock().unwrap().take() {
            let _ = there.send(());
            let _ = go_on.recv();
        }
        let next = { self.next.lock().unwrap().pop() };
        let down = next.is_some() && self.then_down.load(SeqCst);
        match next {
            None | Some(Next::Works) => return self.bucket.put(key, body, free),
            Some(Next::Lands) => drop(self.bucket.put(key, body, free)?),
            Some(Next::Vanishes) => {}
            Some(Next::LandsLate(looks)) => *self.late.lock().unwrap() = Some((key.into(), body, looks)),
            Some(Next::Others { lands, run }) => {
                if lands {
                    self.bucket.put(key, body.clone(), free)?;
                }
                run(key, &body);
            }
        }
        self.down.store(down, SeqCst);
        self.silent.store(self.then_silent.load(SeqCst), SeqCst);
        Err(no_answer(key))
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
    /// It isn't batched.
    Strict,
}
use Why::*;
const EVERY: [Why; 8] = [Takeover, NewTable, Shorter, ManyPages, Shutdown, ManyDatabases, AfterAFailedOne, Strict];

/// `set_draining` and the upload threads are for the whole process, so nothing else runs beside the two reasons that need them.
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
        let (node, db) = open(&bucket, "app", if why == Strict { SyncMode::Strict } else { SyncMode::Batched }, |o| {
            o.flush_interval_ms = u64::from(why == ManyDatabases);
            o.write_lease = write_lease;
        });
        db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
        if why == AfterAFailedOne {
            *node.next.lock().unwrap() = vec![Next::Vanishes];
            db.conn().execute_batch("INSERT INTO t VALUES ('failed', zeroblob(400000))").unwrap_err();
            db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").unwrap(); // once it has looked what became of it
        }
        let sql = match why {
            NewTable => "BEGIN IMMEDIATE; INSERT INTO t (v) VALUES ('mine'); CREATE TABLE new (v); COMMIT",
            Shorter => "BEGIN IMMEDIATE; INSERT INTO t (v) VALUES ('mine'); DELETE FROM old; COMMIT",
            ManyPages => "INSERT INTO t VALUES ('mine', zeroblob(400000))",
            _ => "INSERT INTO t (v) VALUES ('mine')",
        };
        node.sent.lock().unwrap().clear();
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

fn every_reason(check: impl Fn(Why) -> Result<(), String> + Sync) {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let check = &check;
    let one = |why: Why| check(why).err().map(|e| format!("{why:?}: {e}"));
    let for_all = |why: &Why| matches!(why, Shutdown | ManyDatabases);
    let mut wrong: Vec<String> = std::thread::scope(|s| {
        let others = EVERY.into_iter().filter(|why| !for_all(why)).map(|why| s.spawn(move || one(why))).collect::<Vec<_>>();
        others.into_iter().filter_map(|other| other.join().unwrap()).collect()
    });
    wrong.extend(EVERY.into_iter().filter(for_all).filter_map(one));
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// `COMMIT` says OK, and the row is there once.
fn it_is_saved_after(next: impl Fn() -> Vec<Next> + Sync) {
    every_reason(|why| {
        let case = Case::new(why);
        *case.node.next.lock().unwrap() = next();
        let (said, _) = case.commit(why);
        if said.is_ok() && !case.node.next.lock().unwrap().is_empty() {
            return Err("it has not uploaded itself".into());
        }
        let sent = case.node.sent.lock().unwrap().len();
        match (said, case.saved(), sent) {
            (Ok(()), Ok(1), 1) => Ok(()),
            (said, saved, sent) => Err(format!("it said {said:?} after {sent} uploads, saved: {saved:?}")),
        }
    });
}

#[test]
fn it_has_landed_and_the_answer_gets_lost() {
    it_is_saved_after(|| vec![Next::Lands]);
}

#[test]
fn it_lands_while_the_process_looks_for_it() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    // Strict mode doesn't wait: it sends it again after the first look.
    for why in EVERY.into_iter().filter(|&why| why != Strict) {
        for looks in [1, 3] {
            let case = Case::new(why);
            *case.node.next.lock().unwrap() = vec![Next::LandsLate(looks)];
            let (said, _) = case.commit(why);
            let saved = case.saved();
            assert!(said.is_ok() && saved == Ok(1), "{why:?}, after {looks} looks: it said {said:?}, saved: {saved:?}");
        }
    }
}

/// Nobody can know. That stays an error, and soon. Later, the process goes on from what is there.
#[test]
fn without_any_answer_it_stays_an_error() {
    every_reason(|why| {
        for (lands, silent) in [(true, false), (false, false), (true, true), (false, true)] {
            let case = Case::new(why);
            let node = &case.node;
            if silent { &node.then_silent } else { &node.then_down }.store(true, SeqCst);
            *node.next.lock().unwrap() = vec![if lands { Next::Lands } else { Next::Vanishes }];
            let (said, took) = case.commit(why);
            for off in [&node.then_silent, &node.silent, &node.then_down, &node.down] {
                off.store(false, SeqCst);
            }
            let saved = case.saved();
            // Strict mode sends it again, and hears that it is there, or that it has worked.
            let ok = silent && why == Strict;
            if said.is_ok() != ok || saved != Ok(i64::from(lands || ok)) || took > Duration::from_secs(4) {
                return Err(format!("lands: {lands}, silent: {silent}: it said {said:?} after {took:?}, saved: {saved:?}"));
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

/// The same change of another server, made on the same version in the same millisecond.
fn twin(ltx: &[u8]) -> Vec<u8> {
    let (hdr, pages) = decode_ltx_pages_with_key(ltx, None).unwrap();
    let pages = pages.into_iter().collect();
    encode_ltx(hdr.flags, hdr.page_size, hdr.commit_pages, hdr.min_txid, hdr.max_txid, hdr.timestamp_ms, &pages).unwrap()
}

/// If `COMMIT` took it for its own, both servers would hear OK, and one change would be gone.
#[test]
fn another_server_makes_the_same_change_in_the_same_millisecond() {
    every_reason(|why| {
        for write_lease in [true, false] {
            if !write_lease && !matches!(why, Shorter | ManyPages | Shutdown | Strict) {
                continue; // then it doesn't upload itself
            }
            let case = Case::with(why, write_lease);
            let bucket = Arc::clone(&case.bucket);
            let run = move |key: &str, body: &[u8]| {
                bucket.put(key, twin(body), |there| there.is_none()).unwrap();
            };
            *case.node.next.lock().unwrap() = vec![Next::Others { lands: false, run: Box::new(run) }];
            let (said, _) = case.commit(why);
            let saved = case.saved();
            if said.is_ok() || saved != Ok(1) {
                return Err(format!("write lease: {write_lease}: it said {said:?}, saved: {saved:?}"));
            }
        }
        Ok(())
    });
}

/// Said OK, and no answer to its upload. A later look only recognises it if whatever was sent again is the very same.
#[test]
fn what_is_sent_again_is_the_same_file() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    for mode in [SyncMode::Batched, SyncMode::Strict] {
        let bucket = Arc::new(Bucket::default());
        let (node, db) = open(&bucket, "app", mode, |_| ());
        db.conn().execute_batch("CREATE TABLE t (v)").unwrap();
        db.flush().unwrap();
        node.sent.lock().unwrap().clear();
        *node.next.lock().unwrap() = vec![Next::Vanishes, Next::Vanishes];
        db.conn().execute_batch("INSERT INTO t VALUES ('mine')").unwrap();
        assert!((0..5).any(|_| db.flush().is_ok()), "{mode:?}");
        let sent = node.sent.lock().unwrap();
        assert_eq!(sent.len(), 3, "{mode:?}");
        assert!(sent.iter().all(|upload| *upload == sent[0]), "{mode:?}");
        assert!(twin(&sent[0].1) != sent[0].1, "{mode:?}: nobody can tell whose it is");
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
            // Strict mode sends it again and is refused.
            let no = if why == Strict { "database is locked" } else { "disk I/O error" };
            if said != Err(no.into()) || saved != Ok(i64::from(theirs == "mine")) {
                return Err(format!("{commits} commits with '{theirs}', cleaned up: {cleans_up}: it said {said:?}, saved: {saved:?}"));
            }
        }
        Ok(())
    });
}

/// It has landed, and others put it into the snapshot before we look. A cleanup can take its file away. `COMMIT` may not say "database
/// is locked" then: that is a clear no, and the app would write the row again. Nor may it take the file away: it belongs to the history.
#[test]
fn it_is_in_the_snapshot_already() {
    every_reason(|why| {
        if why == Strict {
            return Ok(()); // it sends it again, which `compacted_right_after` is about
        }
        // Without `last_ltx`, or one commit further, it can't tell its own upload from a stray one.
        for (cleaned_up, says_which, further) in
            [(false, true, false), (true, true, false), (false, false, false), (true, false, false), (false, true, true), (true, true, true)]
        {
            let (ok, stays) = (!cleaned_up && says_which && !further, !cleaned_up);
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

/// Before the answer fails to come, its write lease runs out, and another server takes it and commits.
#[test]
fn its_lease_runs_out() {
    every_reason(|why| {
        for (lands, writes) in [(false, true), (false, false), (true, true), (true, false)] {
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
            *case.node.next.lock().unwrap() = vec![Next::Others { lands, run: Box::new(run) }];
            let (said, _) = case.commit(why);
            // The other one had said OK, or says it now.
            let other = kept.lock().unwrap().take().unwrap();
            let theirs = other.flush().is_ok() && other.conn().execute_batch("INSERT INTO t (v) VALUES ('later')").is_ok() && other.flush().is_ok();
            drop(other);
            let saved = case.saved();
            let (_, now) = open(&case.bucket, "app", SyncMode::Strict, |_| ());
            let count = |v: &str| now.conn().query_row("SELECT count(*) FROM t WHERE v = ?1", [v], |r| r.get::<_, i64>(0)).unwrap();
            if saved != Ok(i64::from(said.is_ok())) || lands && said.is_err() || count("theirs") != i64::from(writes) || theirs != (count("later") == 1) {
                return Err(format!("lands: {lands}, the other one writes: {writes}: it said {said:?}, saved: {saved:?}, theirs {}, later {theirs} {}", count("theirs"), count("later")));
            }
        }
        Ok(())
    });
}

/// Its upload gets a 503, and it has to wait until a query has ended before it can take its pages back. Meanwhile, somebody else uploads what waits
/// here. It says no in a moment, so nobody may upload this one. The commit before it has said OK, and has changed the same row.
#[test]
fn nobody_uploads_a_commit_that_is_about_to_say_no() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let wrong: Vec<_> = ["a flush", "a flush of all", "the drain", "the background", "whoever reads"].into_iter().filter_map(|how| says_no_beside(how).err()).collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

fn says_no_beside(how: &str) -> Result<(), String> {
    let (bucket, in_background) = (Arc::new(Bucket::default()), how == "the background");
    let (node, db) = open(&bucket, "app", SyncMode::Batched, |o| (o.write_lease_ttl_ms, o.flush_interval_ms) = (60_000, u64::from(in_background)));
    db.conn().execute_batch("CREATE TABLE t (v); INSERT INTO t VALUES ('first')").unwrap();
    db.flush().unwrap();
    db.conn().execute_batch("UPDATE t SET v = 'said OK'").unwrap();
    if in_background {
        db.flush().unwrap();
    }
    node.sent.lock().unwrap().clear();
    let [commits, reads] = [(); 2].map(|()| db.open_pooled_conn().unwrap());
    let ((uploads, has_sent), (go_on, may_go_on)) = (channel(), channel::<()>());
    let run: Turn = Box::new(move |_, _| {
        uploads.send(()).unwrap();
        may_go_on.recv().unwrap();
    });
    *node.next.lock().unwrap() = if in_background { vec![Next::Others { lands: false, run }] } else { vec![Next::Others { lands: false, run }, Next::Works] };
    let commit = std::thread::spawn(move || {
        let said = commits.execute_batch("BEGIN IMMEDIATE; UPDATE t SET v = 'said no'; CREATE TABLE new (v); COMMIT").map_err(|e| e.to_string());
        let _ = commits.execute_batch("ROLLBACK");
        (said, commits)
    });
    has_sent.recv_timeout(Duration::from_secs(20)).expect("COMMIT uploads itself");
    // All that is left if the process dies.
    let there = || {
        let (_, db) = open(&bucket, "app", SyncMode::Strict, |_| ());
        db.conn().query_row("SELECT v, (SELECT count(*) FROM sqlite_schema WHERE name = 'new') FROM t", [], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))).unwrap()
    };
    assert_eq!(there(), ("said OK".into(), 0), "{how}: the one before it has to be saved first");
    reads.execute_batch("BEGIN; SELECT * FROM t").unwrap();
    let before = node.sent.lock().unwrap().len();
    go_on.send(()).unwrap();
    // Each of these waits for its turn, and that comes after the 503.
    match how {
        "a flush" => drop(flush_prefix("app").unwrap()),
        "a flush of all" => drop(flush_all_open_dbs()),
        "the drain" => drop(begin_shutdown_drain()),
        "whoever reads" => reads.execute_batch("PRAGMA litebucket_flush").unwrap(),
        // It looks for work every 35 ms, and the `COMMIT` first looks for its upload for half a second.
        _ => drop((0..150).take_while(|_| node.sent.lock().unwrap().len() == before).map(|_| std::thread::sleep(Duration::from_millis(10))).count()),
    }
    let sent = node.sent.lock().unwrap().len();
    assert!(!commit.is_finished(), "{how}: it didn't wait for the query, so this tests nothing");
    reads.execute_batch("COMMIT").unwrap();
    let (said, commits) = commit.join().unwrap();
    set_draining(false);
    assert!(said.is_err(), "{how}: {said:?}");
    if (there(), sent - before) != (("said OK".into(), 0), 0) {
        return Err(format!("{how}: it said {said:?}, and this is saved: {:?}, after {} more uploads", there(), sent - before));
    }
    // The next one works, on top of the one that said OK.
    assert!((0..5).any(|_| commits.execute_batch("UPDATE t SET v = v || ', and more'").is_ok()), "{how}");
    db.flush().unwrap();
    assert_eq!(there(), ("said OK, and more".into(), 0), "{how}");
    Ok(())
}

/// The one before it can't be uploaded. Then this `COMMIT` says no without an upload of its own, and the other one doesn't wait for it: it goes up
/// with whoever comes next, also while somebody reads.
#[test]
fn an_earlier_commit_does_not_wait_for_a_refused_one() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let bucket = Arc::new(Bucket::default());
    let (node, db) = open(&bucket, "app", SyncMode::Batched, |o| (o.write_lease_ttl_ms, o.flush_interval_ms) = (60_000, 0));
    db.conn().execute_batch("CREATE TABLE t (v); INSERT INTO t VALUES ('first')").unwrap();
    db.flush().unwrap();
    let [commits, reads] = [(); 2].map(|()| db.open_pooled_conn().unwrap());
    db.conn().execute_batch("UPDATE t SET v = 'said OK'").unwrap();
    node.sent.lock().unwrap().clear();
    *node.next.lock().unwrap() = vec![Next::Vanishes];
    let said = commits.execute_batch("BEGIN IMMEDIATE; UPDATE t SET v = 'said no'; CREATE TABLE new (v); COMMIT").unwrap_err().to_string();
    let _ = commits.execute_batch("ROLLBACK");
    assert_eq!((said.as_str(), node.sent.lock().unwrap().len()), ("disk I/O error", 1), "it has to fail because of the one before it");
    reads.execute_batch("BEGIN; SELECT * FROM t").unwrap();
    assert!(flush_prefix("app").unwrap(), "nothing was uploaded");
    let (_, new) = open(&bucket, "app", SyncMode::Strict, |_| ());
    let there: (String, i64) = new.conn().query_row("SELECT v, (SELECT count(*) FROM sqlite_schema WHERE name = 'new') FROM t", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    assert_eq!(there, ("said OK".into(), 0));
}

/// It uploads itself, and the one before it takes longer than the lease lasts. So it asks who has the lease, and whether they have written. The bucket can
/// fall silent before any of these answers, and so far, nothing of it has been sent. So none of them may take minutes. Only its upload has all the time.
#[test]
fn whatever_a_commit_asks_before_its_upload_has_a_limit() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let bucket = Arc::new(Bucket::default());
    let (node, db) = open(&bucket, "app", SyncMode::Batched, |_| ());
    db.conn().execute_batch("CREATE TABLE t (v)").unwrap();
    db.flush().unwrap();
    db.conn().execute_batch("INSERT INTO t VALUES ('waits')").unwrap();
    let ((there, is_there), (go_on, may_go_on)) = (channel(), channel());
    *node.held.lock().unwrap() = Some((there, may_go_on));
    node.asked.lock().unwrap().clear();
    let lease = Arc::clone(&bucket);
    let somebody_else = std::thread::spawn(move || {
        is_there.recv().unwrap();
        let (body, _) = lease.objects.lock().unwrap().get("app/write_lock.json").cloned().unwrap();
        let mut record: serde_json::Value = serde_json::from_slice(&body).unwrap();
        record["owner"] = "somebody else".into();
        lease.put("app/write_lock.json", serde_json::to_vec(&record).unwrap(), |_| true).unwrap();
        std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 200)); // until our renewal has seen it
        go_on.send(()).unwrap();
    });
    db.conn().execute_batch("CREATE TABLE more (v)").unwrap();
    somebody_else.join().unwrap();
    let (me, asked) = (std::thread::current().id(), node.asked.lock().unwrap());
    let ours: Vec<_> = asked.iter().filter(|(who, ..)| *who == me).map(|(_, key, limit)| (key.as_str(), *limit)).collect();
    let uploads: Vec<_> = node.sent.lock().unwrap().iter().rev().take(2).map(|(key, _)| key.clone()).collect();
    let [own, before] = [0, 1].map(|i| ours.iter().position(|(key, limit)| *key == uploads[i] && limit.is_none()).expect("an upload has a limit"));
    let between = &ours[before + 1..own];
    let asks_for = |name: &str| between.iter().rposition(|(key, _)| key.ends_with(name)).unwrap_or_else(|| panic!("nobody asks for {name}: {ours:?}"));
    assert!(asks_for("write_lock.json") < asks_for("manifest.json"), "{ours:?}");
    let without: Vec<_> = between.iter().filter(|(_, limit)| limit.is_none_or(|limit| limit > Duration::from_secs(10))).collect();
    assert!(without.is_empty(), "these can take minutes: {without:?}");
}
