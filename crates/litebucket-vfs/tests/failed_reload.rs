//! A node that fell behind another node's compaction has to reload its index. Whatever request of that
//! reload fails, the app must see the last good version, the new one or an error: never an empty or a
//! shorter database, and no write on top of one.
use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, catch_up_to_txid, last_vfs_error};
use parking_lot::Mutex;
use rusqlite::Connection;

type Objects = BTreeMap<String, (Bytes, String)>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<Objects>,
    etags: AtomicU64,
}
impl Bucket {
    fn put(&self, k: &str, b: Vec<u8>) -> String {
        let e = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        self.objects.lock().insert(k.into(), (b.into(), e.clone()));
        e
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Http503,
    Timeout,
    Dropped,
    Garbage,
}

struct Plan {
    thread: ThreadId,
    seen: usize,
    fail: Vec<usize>,
    from: Option<usize>,
    kind: Kind,
    hits: Vec<String>,
}

/// One node's view of the bucket. Fails chosen requests of one thread.
struct Node {
    bucket: Arc<Bucket>,
    plan: Mutex<Option<Plan>>,
    /// Background threads of this node can't reach the bucket. The app's thread can.
    cut_off: AtomicBool,
    app: ThreadId,
}
impl Node {
    fn new(bucket: &Arc<Bucket>) -> Arc<Self> {
        Arc::new(Self { bucket: bucket.clone(), plan: Mutex::new(None), cut_off: AtomicBool::new(false), app: std::thread::current().id() })
    }
    fn arm(&self, kind: Kind, fail: Vec<usize>, from: Option<usize>) {
        *self.plan.lock() = Some(Plan { thread: std::thread::current().id(), seen: 0, fail, from, kind, hits: vec![] });
    }
    fn disarm(&self) -> (usize, Vec<String>) {
        self.plan.lock().take().map_or((0, vec![]), |p| (p.seen, p.hits))
    }
    /// `Ok(true)`: answer with garbage.
    fn before(&self, what: &str, key: &str) -> Result<bool, S3Error> {
        let mut g = self.plan.lock();
        let me = std::thread::current().id();
        let Some(p) = g.as_mut().filter(|p| p.thread == me) else {
            return if me != self.app && self.cut_off.load(SeqCst) { Err(e503(key)) } else { Ok(false) };
        };
        let i = p.seen;
        p.seen += 1;
        if !(p.fail.contains(&i) || p.from.is_some_and(|f| i >= f)) {
            return Ok(false);
        }
        let kind = p.kind;
        if kind == Kind::Garbage && !what.starts_with("GET") {
            return Ok(false);
        }
        p.hits.push(format!("{what} {key}"));
        drop(g);
        match kind {
            Kind::Http503 => Err(e503(key)),
            Kind::Timeout => Err(http_error(true)),
            Kind::Dropped => Err(http_error(false)),
            Kind::Garbage => Ok(true),
        }
    }
}
fn e503(key: &str) -> S3Error {
    S3Error::Status { status: 503, key: key.into(), body: "SlowDown".into() }
}
/// A real transport error out of the real client.
fn http_error(timeout: bool) -> S3Error {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut c = S3Config::local_dev();
    c.endpoint = format!("http://{}", l.local_addr().unwrap());
    c.request_timeout_ms = 60;
    c.max_retries = 0;
    let t = std::thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        let _ = s.read(&mut [0u8; 512]);
        if timeout {
            std::thread::sleep(Duration::from_millis(120));
        }
    });
    let e = BlockingS3Client::new(c).unwrap().get_object("x").unwrap_err();
    let _ = t.join();
    assert!(matches!(e, S3Error::Http(_)), "{e}");
    e
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, k: &str) -> Result<ObjectData, S3Error> {
        let bad = self.before("GET", k)?;
        let (body, etag) = self.bucket.objects.lock().get(k).cloned().ok_or_else(|| S3Error::NotFound(k.into()))?;
        Ok(ObjectData { body: if bad { Bytes::from(vec![b'{'; body.len().min(200)]) } else { body }, etag })
    }
    fn get_range(&self, k: &str, s: u64, e: u64) -> Result<Bytes, S3Error> {
        let bad = self.before("GET range", k)?;
        let (b, _) = self.bucket.objects.lock().get(k).cloned().ok_or_else(|| S3Error::NotFound(k.into()))?;
        let r = b.slice((s as usize).min(b.len())..(e as usize + 1).min(b.len()));
        Ok(if bad { Bytes::from(vec![0xAB; r.len()]) } else { r })
    }
    fn put_object(&self, k: &str, b: Vec<u8>) -> Result<String, S3Error> {
        self.before("PUT", k)?;
        Ok(self.bucket.put(k, b))
    }
    fn put_if_none_match(&self, k: &str, b: Vec<u8>) -> Result<String, S3Error> {
        self.before("PUT", k)?;
        if self.bucket.objects.lock().contains_key(k) {
            return Err(S3Error::PreconditionFailed(k.into()));
        }
        Ok(self.bucket.put(k, b))
    }
    fn put_if_match(&self, k: &str, b: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.before("PUT", k)?;
        if self.bucket.objects.lock().get(k).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(k.into()));
        }
        Ok(self.bucket.put(k, b))
    }
    fn delete_object(&self, k: &str) -> Result<(), S3Error> {
        self.before("DELETE", k)?;
        self.bucket.objects.lock().remove(k);
        Ok(())
    }
    fn list_prefix(&self, p: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.before("LIST", p)?;
        let g = self.bucket.objects.lock();
        Ok(g.iter()
            .filter(|(k, _)| k.starts_with(p))
            .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        false
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    /// Python, Node: a bare `?vfs=litebucket` URI.
    PythonNode,
    /// Strict with a write lease and a refresh on every lock.
    StrictLease,
    /// Strict with a background refresh.
    Strict500,
    /// Ruby, Laravel: batched, write lease, refresh every 500 ms.
    RubyLaravel,
    /// RubyLaravel with less RAM than the table needs.
    NoRam,
}
const MODES: [Mode; 4] = [Mode::PythonNode, Mode::StrictLease, Mode::Strict500, Mode::RubyLaravel];

fn open(node: &Arc<Node>, prefix: &str, mode: Mode) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.auto_refresh_on_lock = true;
    o.refresh_interval_ms = if matches!(mode, Mode::PythonNode | Mode::StrictLease) { 0 } else { 500 };
    o.write_lease = matches!(mode, Mode::StrictLease | Mode::RubyLaravel | Mode::NoRam);
    if mode == Mode::NoRam {
        o.cache_pages = 1;
    }
    if matches!(mode, Mode::RubyLaravel | Mode::NoRam) {
        o.sync_mode = SyncMode::Batched;
        o.async_compact = true;
    }
    let db = S3SqliteDb::open_with_store(node.clone(), o).unwrap();
    db.conn().busy_timeout(Duration::from_millis(300)).unwrap();
    db
}

const T: &str = "CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v TEXT)";

/// A replica that has seen 20 rows, and a bucket that went on: 39 rows compacted, 3 more after that,
/// the commits in between cleaned up. `first`: the very first commit is still there, as after a rollup.
struct Scene {
    prefix: String,
    bucket: Arc<Bucket>,
    node: Arc<Node>,
    db: S3SqliteDb,
}
fn rows(c: &Connection) -> rusqlite::Result<(i64, i64)> {
    c.query_row("SELECT count(*), coalesce(max(id), 0) FROM t", [], |r| Ok((r.get(0)?, r.get(1)?)))
}
/// `leader`: this node wrote last and still holds a fresh write lease. The others don't use leases.
fn scene(mode: Mode, first: bool, leader: bool) -> Scene {
    // Its own prefix: `catch_up_to_txid` finds open databases by it.
    static N: AtomicUsize = AtomicUsize::new(0);
    let prefix = format!("db{}", N.fetch_add(1, SeqCst));
    let bucket = Arc::new(Bucket::default());
    let w = {
        let mut o = S3VfsOptions::new(&*prefix);
        o.retain_txids = 1;
        S3SqliteDb::open_with_store(Node::new(&bucket), o).unwrap()
    };
    // NoRam: one row per page, because the cache never holds fewer than 16 pages.
    let blob = if mode == Mode::NoRam { 1700 } else { 300 };
    let insert = |n: i64| {
        for _ in 0..n {
            w.conn().execute("INSERT INTO t (v) VALUES (hex(randomblob(?1)))", [blob]).unwrap();
        }
    };
    w.conn().execute_batch(T).unwrap();
    insert(20);
    let node = Node::new(&bucket);
    let db = open(&node, &prefix, mode);
    assert_eq!(rows(db.conn()).unwrap(), (20, 20));
    if leader {
        db.conn().execute("INSERT INTO t (v) VALUES ('leader')", []).unwrap();
        db.flush().unwrap();
        w.conn().execute_batch("PRAGMA litebucket_catch_up").unwrap();
    }
    node.cut_off.store(true, SeqCst);
    let frame1 = bucket.objects.lock().iter().find(|(k, _)| k.ends_with("0001.ltx")).map(|(k, v)| (k.clone(), v.0.to_vec())).unwrap();
    insert(if leader { 17 } else { 18 });
    w.compact().unwrap(); // Cleanup deletes up to an older snapshot.
    insert(1);
    w.compact_and_gc().unwrap();
    insert(3);
    if first {
        bucket.put(&frame1.0, frame1.1);
    }
    Scene { prefix, bucket, node, db }
}

const HEAD: u64 = 43;

#[derive(Debug, PartialEq)]
enum View {
    Old,
    New,
    NewAndMine,
    /// An error that says it couldn't read, or to try again.
    Error,
    Wrong(String),
}
use View::*;

fn look(c: &Connection) -> View {
    match rows(c) {
        Ok((20, 20) | (21, 21)) => Old,
        Ok((42, 42)) => New,
        Ok((43, 1000)) => NewAndMine,
        Ok(x) => Wrong(format!("{x:?}")),
        Err(e) if e.to_string().contains("disk I/O error") || e.to_string().contains("locked") => Error,
        Err(e) => Wrong(e.to_string()),
    }
}

const KINDS: [Kind; 4] = [Kind::Http503, Kind::Timeout, Kind::Dropped, Kind::Garbage];

impl Scene {
    fn version(&self) -> (u64, u32) {
        let s = self.db.stats();
        (s.current_txid, s.commit_pages)
    }
}

/// The ways an app sets off a reload in the foreground.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Trigger {
    Query,
    Pragma,
    /// What the read-your-writes middleware of every language calls.
    ToTxid,
}

/// Fail each request of the reload in turn, once.
#[test]
fn a_failed_reload_keeps_the_last_good_version() {
    let failed: usize = std::thread::scope(|threads| {
        let mut runs = vec![];
        for mode in MODES {
            for trigger in [Trigger::Query, Trigger::Pragma, Trigger::ToTxid] {
                if trigger == Trigger::Query && matches!(mode, Mode::Strict500 | Mode::RubyLaravel) {
                    continue; // these refresh in the background
                }
                for kind in KINDS {
                    runs.push(threads.spawn(move || fail_each_request(mode, trigger, kind)));
                }
            }
        }
        runs.into_iter().map(|r| r.join().unwrap()).sum()
    });
    assert!(failed > 100, "only {failed} reloads failed");
}

fn fail_each_request(mode: Mode, trigger: Trigger, kind: Kind) -> usize {
    let mut reloads = 0;
    for n in 0.. {
        let s = scene(mode, n % 2 == 0, false);
        let c = s.db.conn();
        let before = s.version();
        s.node.arm(kind, vec![n], None);
        let failed = match trigger {
            Trigger::Query => {
                let view = look(c);
                assert!(matches!(view, Old | New | Error), "{mode:?} {kind:?} #{n}: {view:?}");
                view != New
            }
            Trigger::Pragma => c.execute_batch("PRAGMA litebucket_catch_up").is_err(),
            Trigger::ToTxid => catch_up_to_txid(Some(&s.prefix), HEAD, 0).is_err(),
        };
        let (seen, hits) = s.node.disarm();
        if n >= seen {
            break;
        }
        let case = format!("{mode:?} {trigger:?} {kind:?} #{n} {hits:?}");
        if failed && !hits.is_empty() {
            reloads += 1;
            assert_eq!(s.version(), before, "{case}");
        }
        // The bucket answers again.
        let next = look(c);
        assert!(matches!(next, Old | New), "{case}: {next:?}");
        if matches!(mode, Mode::PythonNode | Mode::StrictLease) {
            assert_eq!(next, New, "{case}");
        }
        s.node.cut_off.store(false, SeqCst);
        let t = Instant::now();
        while look(c) != New {
            assert!(t.elapsed() < Duration::from_secs(20), "{case}: never recovered");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    reloads
}

/// Everything from the n-th request on fails. With `refresh_ms > 0` what is in RAM keeps answering.
/// Reads that must be fresh are told to try again, and why.
#[test]
fn an_outage_in_the_middle_of_a_reload_never_shows_an_empty_database() {
    for mode in MODES {
        for n in 0.. {
            let s = scene(mode, true, false);
            let c = s.db.conn();
            let before = s.version();
            s.node.arm(Kind::Http503, vec![], Some(n));
            let caught_up = catch_up_to_txid(Some(&s.prefix), HEAD, 0).is_ok();
            if !caught_up {
                let fresh = matches!(mode, Mode::PythonNode | Mode::StrictLease);
                for _ in 0..2 {
                    let view = look(c);
                    // #0 is the listing: the node doesn't know yet that it is behind.
                    assert!(view == if fresh { Error } else { Old } || (n == 0 && view == Old), "{mode:?} from #{n}: {view:?}");
                }
                assert!(!fresh || n == 0 || last_vfs_error().unwrap().contains("503"), "{:?}", last_vfs_error());
                assert_eq!(s.version(), before, "{mode:?} from #{n}");
            }
            s.node.disarm();
            s.node.cut_off.store(false, SeqCst);
            if caught_up {
                assert!(n > 2);
                break;
            }
            catch_up_to_txid(Some(&s.prefix), HEAD, 0).unwrap();
            assert_eq!(look(c), New, "{mode:?} from #{n}");
        }
    }
}

/// A commit the app was told about is in the bucket, on top of everything else.
#[test]
fn a_write_after_a_failed_reload_is_never_lost() {
    let statements = [
        format!("BEGIN IMMEDIATE; {T}; INSERT INTO t VALUES (1000, 'mine'); COMMIT"),
        format!("{T}; INSERT INTO t VALUES (1000, 'mine')"),
        "INSERT INTO t VALUES (1000, 'mine')".to_string(),
    ];
    let mut committed = 0;
    for mode in MODES {
        // `leader`: a fresh write lease, while the others write without one.
        for leader in [false, true] {
            if leader && !matches!(mode, Mode::StrictLease | Mode::RubyLaravel) {
                continue;
            }
            for first in [true, false] {
                for sql in &statements {
                    // Up to two failing requests: in the reload, and on the way of the commit.
                    for n in 0..6 {
                        for m in [None, Some(n + 1), Some(n + 3)] {
                            let s = scene(mode, first, leader);
                            let c = s.db.conn();
                            s.node.arm(Kind::Http503, std::iter::once(n).chain(m).collect(), None);
                            let _ = catch_up_to_txid(Some(&s.prefix), HEAD, 0);
                            let res = c.execute_batch(sql);
                            if !c.is_autocommit() {
                                let _ = c.execute_batch("ROLLBACK");
                            }
                            let (_, hits) = s.node.disarm();
                            // Batched: a commit is safe once a flush says so.
                            let durable = res.is_ok() && s.db.flush().is_ok();
                            committed += usize::from(durable);
                            let case = format!("{mode:?} leader={leader} first={first} {hits:?} {sql}: {res:?}");
                            if let Err(e) = &res {
                                assert!(!e.to_string().contains("no such table"), "{case}");
                            }
                            let others = S3SqliteDb::open_with_store(Node::new(&s.bucket), S3VfsOptions::new(&*s.prefix)).unwrap();
                            let view = look(others.conn());
                            assert!(view == NewAndMine || (view == New && !durable), "{case}: {view:?}");
                        }
                    }
                }
            }
        }
    }
    assert!(committed > 100, "only {committed} commits");
}

/// A page is gone because of a compaction: the query fails, and the next one reloads first.
#[test]
fn a_failed_reload_after_a_missing_page_keeps_the_last_good_version() {
    for n in 0.. {
        let s = scene(Mode::NoRam, true, true);
        let c = s.db.conn();
        let before = s.version();
        c.execute_batch("PRAGMA shrink_memory").unwrap(); // empties SQLite's own cache
        assert_eq!(look(c), Error);
        s.node.arm(Kind::Http503, vec![], Some(n));
        let view = look(c);
        let (_, hits) = s.node.disarm();
        if hits.is_empty() {
            assert_eq!(view, New, "#{n}");
            assert!(n > 2, "only {n} requests");
            break;
        }
        assert_eq!(view, Error, "from #{n} {hits:?}");
        // The reload fails, or it is complete and a page read after it fails.
        let version = s.version();
        assert!(version == before || version.0 == HEAD, "from #{n} {hits:?}: {version:?}");
        // The bucket answers again.
        c.execute_batch("INSERT INTO t VALUES (1000, 'mine')").unwrap();
        s.db.flush().unwrap();
        let others = S3SqliteDb::open_with_store(Node::new(&s.bucket), S3VfsOptions::new(&*s.prefix)).unwrap();
        assert_eq!((look(c), look(others.conn())), (NewAndMine, NewAndMine), "from #{n} {hits:?}");
    }
}

/// Only the snapshot is left and nothing in `ltx/`, as after a restore. The failed reload has seen
/// the new manifest but not loaded it, so "not modified" must not pass for "nothing new".
#[test]
fn a_snapshot_that_failed_to_load_is_still_new_the_next_time() {
    for mode in [Mode::StrictLease, Mode::RubyLaravel] {
        let mut failed = 0;
        for n in 0..12 {
            let s = scene(mode, false, false);
            S3SqliteDb::open_with_store(Node::new(&s.bucket), S3VfsOptions::new(&*s.prefix)).unwrap().compact_and_gc().unwrap();
            s.bucket.objects.lock().retain(|k, _| !k.contains("/ltx/"));
            let c = s.db.conn();
            s.node.arm(Kind::Http503, vec![n], None);
            let mut tries = 0;
            while let Err(e) = c.execute_batch(&format!("BEGIN IMMEDIATE; {T}; INSERT INTO t VALUES (1000, 'mine'); COMMIT")) {
                if !c.is_autocommit() {
                    let _ = c.execute_batch("ROLLBACK");
                }
                if e.to_string().contains("UNIQUE constraint failed") {
                    break; // the upload before went well, and the look at the manifest after it failed
                }
                tries += 1;
                assert!(tries < 10 && !e.to_string().contains("no such table"), "{mode:?} #{n}: {e}");
            }
            let (_, hits) = s.node.disarm();
            failed += usize::from(!hits.is_empty());
            s.db.flush().unwrap();
            let others = S3SqliteDb::open_with_store(Node::new(&s.bucket), S3VfsOptions::new(&*s.prefix)).unwrap();
            assert_eq!(look(others.conn()), NewAndMine, "{mode:?} #{n} {hits:?}");
        }
        assert!(failed > 3, "{mode:?}: only {failed} failed");
    }
}
