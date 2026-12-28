//! A commit that is refused can leave its upload in the bucket, on a number that a cleanup had freed. A background
//! refresh of the same process may have fetched that number before, when it was somebody else's commit. Every step
//! is forced, nothing here depends on speed.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError};
use rusqlite::Connection;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicUsize,
}

/// The request, a way to say that it is there, and one to let it go on.
type Hold = (String, Sender<()>, Receiver<()>);

/// One process's way to the bucket.
#[derive(Default)]
struct Node {
    bucket: Arc<Bucket>,
    /// "manifest": reading it fails. "delete": deleting fails.
    fails: Mutex<&'static str>,
    asked: Mutex<Vec<String>>,
    /// The next request that is this one tells the test and waits for it.
    hold: Mutex<Option<Hold>>,
    /// "late": an upload gets no answer, and lands when the test says so. The lease can't be renewed.
    late: Mutex<Option<(String, Bytes)>>,
}

impl Node {
    fn new(bucket: &Arc<Bucket>) -> Arc<Self> {
        Arc::new(Self { bucket: Arc::clone(bucket), ..Default::default() })
    }
    /// Holds the next request that is `what`. The first one says that it is there, the second lets it go on.
    fn hold(&self, what: String) -> (Receiver<()>, Sender<()>) {
        let ((there, is_there), (go_on, may_go_on)) = (channel(), channel());
        *self.hold.lock().unwrap() = Some((what, there, may_go_on));
        (is_there, go_on)
    }
    fn ask(&self, what: &str, key: &str) -> Result<(), S3Error> {
        let asked = format!("{what} {key}");
        self.asked.lock().unwrap().push(asked.clone());
        let held = self.hold.lock().unwrap().take_if(|(which, ..)| *which == asked);
        if let Some((_, there, go_on)) = held {
            there.send(()).unwrap();
            go_on.recv().unwrap();
        }
        let fails = *self.fails.lock().unwrap();
        let a_commit = key.contains("/ltx/");
        let failed = match fails {
            "everything" => true,
            "answers" => what == "get" && a_commit,
            "late" => (what == "put" && a_commit) || key.ends_with("write_lock.json"),
            "manifest" => what == "get" && key.ends_with("manifest.json"),
            _ => what == fails && a_commit,
        };
        if failed {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "slow down".into() });
        }
        Ok(())
    }
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        if *self.fails.lock().unwrap() == "late" && key.contains("/ltx/") {
            *self.late.lock().unwrap() = Some((key.into(), body.clone().into()));
        }
        self.ask("put", key)?;
        let mut objects = self.bucket.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, e)| e.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.bucket.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        if *self.fails.lock().unwrap() == "answers" {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "no answer".into() });
        }
        Ok(etag)
    }
    fn did(&self, what: &str) -> bool {
        self.asked.lock().unwrap().iter().any(|a| a == what)
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.ask("get", key)?;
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
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.ask("delete", key)?;
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.ask("list", prefix)?;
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

fn open(node: &Arc<Node>, set: impl FnOnce(&mut S3VfsOptions)) -> S3SqliteDb {
    let mut o = S3VfsOptions::new("app");
    o.disk_cache_bytes = 0;
    set(&mut o);
    let db = S3SqliteDb::open_with_store(node.clone(), o).unwrap();
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    db
}

/// Rows as they are for this connection, the readable part of them, and whether the database is sound.
fn view(c: &Connection) -> String {
    let one = |q: &str| c.query_row(q, [], |r| r.get::<_, Option<String>>(0)).map(|v| v.unwrap_or_default()).unwrap_or_else(|e| format!("<{e}>"));
    let check = one("SELECT integrity_check FROM pragma_integrity_check LIMIT 1").replace('\n', " ");
    let t = one("SELECT group_concat(id || '=' || trim(v), ',') FROM (SELECT id, v FROM t ORDER BY id LIMIT 3)");
    let counts = one("SELECT (SELECT count(*) FROM t) || ' t, ' || (SELECT count(*) FROM u) || ' u, ' || (SELECT count(*) FROM w) || ' w'");
    format!("[{check:.60}] {t} | {counts}")
}

/// What the lost commit and the others' first commit after it do.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Work {
    /// Both change the same row: the two uploads have the same pages in the same places.
    SamePages,
    /// The lost one is bigger: other pages are at the same places.
    OtherPages,
    /// The lost one is so big that it goes up in chunks. That starts above 16 MB, here at 64 pages.
    InChunks,
}

struct Scene {
    bucket: Arc<Bucket>,
    behind: S3SqliteDb,
}

const SETUP: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); CREATE TABLE u (v TEXT); CREATE TABLE w (v TEXT); CREATE TABLE z (v BLOB);
    BEGIN; WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 10) INSERT INTO t SELECT i, printf('%-200s', 'start') FROM s;
    COMMIT;";
const FILL: &str = "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 400) INSERT INTO z SELECT randomblob(3500) FROM s;";

fn bucket_with_two(set: impl Fn(&mut S3VfsOptions)) -> (Arc<Bucket>, Arc<Node>, S3SqliteDb, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let node = Node::new(&bucket);
    let behind = open(&node, set);
    behind.conn().execute_batch(SETUP).unwrap();
    behind.conn().execute_batch(FILL).unwrap();
    behind.flush().unwrap();
    let other = open(&Node::new(&bucket), |_| ());
    (bucket, node, behind, other)
}

fn lose(c: &Connection, work: Work) {
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    match work {
        Work::SamePages => c.execute("UPDATE t SET v = printf('%-200s', 'LOST') WHERE id = 1", []).unwrap(),
        // Every page is new. If one is missing, it has to be read first, and the cleanup has deleted it.
        Work::InChunks => {
            c.execute_batch(&format!("UPDATE t SET v = printf('%-200s', 'LOST'); INSERT INTO u VALUES ('LOST'); INSERT INTO w VALUES ('LOST'); DELETE FROM z; {FILL}")).unwrap();
            0
        }
        Work::OtherPages => c.execute("UPDATE t SET v = printf('%-200s', 'LOST')", []).unwrap() + c.execute("INSERT INTO w SELECT randomblob(900) FROM z", []).unwrap(),
    };
}

/// Cleanup deletes up to an old snapshot that was kept. This makes one of now, and nobody notices.
fn keep_a_snapshot(bucket: &Bucket, db: &S3SqliteDb) {
    let live = "app/manifest.json";
    let before = bucket.objects.lock().unwrap().get(live).cloned();
    let txid = db.compact().unwrap().snapshot_txid;
    let mut objects = bucket.objects.lock().unwrap();
    let kept = match before {
        Some(before) => objects.insert(live.into(), before),
        None => objects.remove(live),
    };
    objects.insert(format!("app/snapshots/base-{txid:016x}.manifest"), kept.unwrap());
}

fn theirs(db: &S3SqliteDb, i: usize) {
    match i {
        0 => db.conn().execute("UPDATE t SET v = printf('%-200s', 'theirs') WHERE id = 1", []).unwrap(),
        _ => db.conn().execute("INSERT INTO u VALUES (?1)", [format!("row {i}")]).unwrap(),
    };
}

/// Where the background refresh is that has fetched the first commits of the others.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Refresh {
    /// It ended while our transaction was open, so what it fetched was put aside.
    PutAside,
    /// It ends after our commit has failed.
    OnItsWay,
    /// The same, but it started after the cleanup, so it loads everything.
    LoadsAllOnItsWay,
}

fn without_the_lease(o: &mut S3VfsOptions, batched: bool) {
    o.auto_refresh_on_lock = true;
    o.refresh_interval_ms = 1;
    if batched {
        o.sync_mode = SyncMode::Batched;
        o.flush_interval_ms = 0; // the test says when
    }
}

/// `fails`: why the upload of the lost commit stays in the bucket.
fn scene(batched: bool, work: Work, refresh: Refresh, fails: &'static str) -> Scene {
    let (bucket, behind_node, behind, other) = bucket_with_two(|o| {
        without_the_lease(o, batched);
        if work == Work::InChunks {
            o.snapshot_chunk_pages = 64;
        }
    });
    let txid = behind.current_txid();
    let freed = format!("app/ltx/{:016x}.ltx", txid + 1);
    lose(behind.conn(), work);
    let before = if refresh == Refresh::LoadsAllOnItsWay { 35 } else { 3 };
    for i in 0..before {
        if i == 33 {
            other.compact_and_gc().unwrap();
        }
        theirs(&other, i);
        if i == 0 {
            keep_a_snapshot(&bucket, &other);
        }
    }
    let last = format!("get app/ltx/{:016x}.ltx", txid + before as u64);
    let held = (refresh != Refresh::PutAside).then(|| behind_node.hold(last.clone()));
    let pooled = behind.open_pooled_conn().unwrap();
    let start = Instant::now();
    while !behind_node.did(&last) {
        assert!(start.elapsed() < Duration::from_secs(20), "no refresh");
        let _ = pooled.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get::<_, i64>(0));
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(pooled);
    match &held {
        None => std::thread::sleep(Duration::from_millis(100)), // it has everything
        Some((is_there, _)) => is_there.recv_timeout(Duration::from_secs(20)).unwrap(),
    }
    if refresh != Refresh::LoadsAllOnItsWay {
        for i in before..35 {
            if i == 33 {
                other.compact_and_gc().unwrap();
            }
            theirs(&other, i);
        }
    }
    assert!(!bucket.objects.lock().unwrap().contains_key(&freed), "the number is not free");
    *behind_node.fails.lock().unwrap() = fails;
    // A big batched commit is uploaded at once.
    if batched && behind.conn().execute_batch("COMMIT").is_ok() {
        behind.flush().expect_err("the number is in the past");
        *behind_node.fails.lock().unwrap() = if fails == "manifest" { "delete" } else { fails };
        let _ = behind.flush(); // after a 503 it is settled only now
    } else {
        if !batched {
            behind.conn().execute_batch("COMMIT").expect_err("the number is in the past");
        }
        let _ = behind.conn().execute_batch("ROLLBACK");
    }
    *behind_node.fails.lock().unwrap() = "";
    assert!(bucket.objects.lock().unwrap().contains_key(&freed), "nothing was left: {batched} {work:?} {refresh:?} {fails}");
    if let Some((_, go_on)) = held {
        go_on.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(100));
    }
    Scene { bucket, behind }
}

fn cold(bucket: &Arc<Bucket>) -> String {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| view(open(&Node::new(bucket), |_| ()).conn()))) {
        Ok(v) => v,
        Err(_) => "<can't be opened>".into(),
    }
}

#[test]
fn a_refused_commit_is_never_read_as_real() {
    let mut wrong = Vec::new();
    let mut n = 0;
    let works = [Work::SamePages, Work::OtherPages, Work::InChunks];
    for (batched, work) in works.map(|w| (false, w)).into_iter().chain(works.map(|w| (true, w))) {
        for refresh in [Refresh::PutAside, Refresh::OnItsWay, Refresh::LoadsAllOnItsWay] {
            for fails in ["manifest", "delete"] {
                for (table, sql) in [
                    ("nothing", ""),
                    ("the same page", "UPDATE t SET v = printf('%-200s', 'mine') WHERE id = 2"),
                    ("another table", "INSERT INTO w VALUES ('mine')"),
                ] {
                    n += 1;
                    let case = format!("batched {batched}, {work:?}, {refresh:?}, {fails} fails, then writes to {table}");
                    let s = scene(batched, work, refresh, fails);
                    let row = || s.behind.conn().query_row("SELECT trim(v) FROM t WHERE id = 1", [], |r| r.get::<_, String>(0));
                    // Its last good version, the newest one, or a reason to try again.
                    match row() {
                        Ok(v) if v == "start" || v == "theirs" => {}
                        Err(e) if e.to_string().contains("locked") || e.to_string().contains("disk I/O error") => {}
                        other => wrong.push(format!("{case}: reads {other:?}")),
                    }
                    let start = Instant::now();
                    while row() != Ok("theirs".into()) && start.elapsed() < Duration::from_secs(3) {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    if row() != Ok("theirs".into()) {
                        wrong.push(format!("{case}: after three seconds it reads {:?}", row()));
                    }
                    let mut want = "[ok] 1=theirs,2=start,3=start | 10 t, 34 u, 0 w".to_string();
                    if !sql.is_empty() {
                        let done = (0..20).map(|_| s.behind.conn().execute(sql, [])).find(|r| r.as_ref().is_ok_and(|n| *n == 1));
                        if batched {
                            let _ = s.behind.flush(); // tells of the lost commit, if nobody has asked yet
                            let _ = s.behind.flush();
                        }
                        if done.is_none() {
                            wrong.push(format!("{case}: can't write"));
                        } else if table == "the same page" {
                            want = want.replace("2=start", "2=mine");
                        } else {
                            want = want.replace("0 w", "1 w");
                        }
                    }
                    let found = cold(&s.bucket);
                    if found != want {
                        wrong.push(format!("{case}: the bucket has {found}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} things wrong in {n} cases:\n{}", wrong.len(), wrong.join("\n"));
}

/// Puts the first commits of the others aside in `db`, which has a transaction open.
fn put_aside(db: &S3SqliteDb, node: &Node, other: &S3SqliteDb) {
    for i in 0..3 {
        theirs(other, i);
    }
    let last = format!("get app/ltx/{:016x}.ltx", db.current_txid() + 3);
    let pooled = db.open_pooled_conn().unwrap();
    let start = Instant::now();
    while !node.did(&last) {
        assert!(start.elapsed() < Duration::from_secs(20), "no refresh");
        let _ = pooled.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get::<_, i64>(0));
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(pooled);
    std::thread::sleep(Duration::from_millis(100));
}

/// With the lease, as Rails and Laravel have it. An upload is on its way for so long that the lease runs out, and
/// lands when others have used its number and cleaned it up. A refresh from before the commit ends after that.
#[test]
fn an_upload_that_outlives_the_lease() {
    outlives_the_lease(|_| "list app/ltx/".into());
}

/// Mostly, whoever has the lease only asks for the next commit. By the time it hears the answer, somebody else has made that one.
#[test]
fn an_upload_that_outlives_the_lease_and_a_question_for_the_next_commit() {
    outlives_the_lease(|next| format!("get {next}"));
}

/// `first`: the request with which the refresh begins, by the key of the next commit.
fn outlives_the_lease(first: impl Fn(&str) -> String) {
    let lease = |o: &mut S3VfsOptions| {
        o.write_lease = true;
        o.write_lease_ttl_ms = 1_000;
    };
    let (bucket, node, behind, _) = bucket_with_two(|o| {
        without_the_lease(o, true);
        lease(o);
    });
    let txid = behind.current_txid();
    let freed = format!("app/ltx/{:016x}.ltx", txid + 1);
    let (is_there, start) = node.hold(first(&freed));
    let asked = Instant::now();
    while is_there.try_recv().is_err() {
        assert!(asked.elapsed() < Duration::from_secs(20), "no refresh"); // there is a LIST every five seconds
        view(behind.conn());
        std::thread::sleep(Duration::from_millis(5));
    }
    behind.conn().execute("UPDATE t SET v = printf('%-200s', 'LOST') WHERE id = 1", []).unwrap();
    *node.fails.lock().unwrap() = "late";
    behind.flush().expect_err("no answer");
    std::thread::sleep(Duration::from_millis(1_200));

    let other = open(&Node::new(&bucket), lease);
    for i in 0..3 {
        theirs(&other, i);
        if i == 0 {
            keep_a_snapshot(&bucket, &other);
        }
    }
    let (is_there, finish) = node.hold(format!("get app/ltx/{:016x}.ltx", txid + 3));
    start.send(()).unwrap();
    is_there.recv_timeout(Duration::from_secs(20)).unwrap();
    for i in 3..33 {
        theirs(&other, i);
    }
    other.compact_and_gc().unwrap();
    let (key, body) = node.late.lock().unwrap().take().unwrap();
    assert_eq!(key, freed);
    let there = bucket.objects.lock().unwrap().insert(key, (body, "\"late\"".into()));
    assert!(there.is_none(), "the number is not free");
    *node.fails.lock().unwrap() = "";
    assert!(matches!(behind.flush(), Err(VfsError::Fenced)));
    finish.send(()).unwrap();
    std::thread::sleep(Duration::from_millis(100));

    let start = Instant::now();
    while view(behind.conn()) != cold(&bucket) {
        assert!(start.elapsed() < Duration::from_secs(3), "{} but the bucket has {}", view(behind.conn()), cold(&bucket));
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(cold(&bucket), "[ok] 1=theirs,2=start,3=start | 10 t, 32 u, 0 w");
}

/// A failed commit makes the process load everything again. This reload is still on its way when the next commit
/// fails too, and it has read that number when it was somebody else's.
#[test]
fn a_reload_that_ends_after_the_next_failed_commit() {
    for (work, fails) in [(Work::SamePages, "manifest"), (Work::SamePages, "delete"), (Work::OtherPages, "manifest"), (Work::OtherPages, "delete")] {
        let (bucket, node, behind, other) = bucket_with_two(|o| without_the_lease(o, false));
        lose(behind.conn(), work);
        put_aside(&behind, &node, &other);
        behind.conn().execute_batch("COMMIT").expect_err("others were first");
        let (is_there, start) = node.hold("list app/ltx/".into());
        behind.conn().execute_batch("ROLLBACK").unwrap();
        is_there.recv_timeout(Duration::from_secs(20)).unwrap();

        lose(behind.conn(), work); // loads everything itself
        let txid = behind.current_txid();
        let freed = format!("app/ltx/{:016x}.ltx", txid + 1);
        // So big that a reload doesn't fetch the pages with it.
        other.conn().execute_batch(&format!("BEGIN; UPDATE t SET v = printf('%-200s', 'theirs again') WHERE id = 1; DELETE FROM z; {FILL} COMMIT")).unwrap();
        keep_a_snapshot(&bucket, &other);
        theirs(&other, 100);
        theirs(&other, 101);
        let (is_there, finish) = node.hold(format!("get app/ltx/{:016x}.ltx", txid + 3));
        start.send(()).unwrap();
        is_there.recv_timeout(Duration::from_secs(20)).unwrap();
        for i in 102..132 {
            theirs(&other, i);
        }
        other.compact_and_gc().unwrap();
        assert!(!bucket.objects.lock().unwrap().contains_key(&freed), "the number is not free");
        *node.fails.lock().unwrap() = fails;
        behind.conn().execute_batch("COMMIT").expect_err("the number is in the past");
        let _ = behind.conn().execute_batch("ROLLBACK");
        *node.fails.lock().unwrap() = "";
        assert!(bucket.objects.lock().unwrap().contains_key(&freed), "nothing was left");
        finish.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(100));

        let start = Instant::now();
        while view(behind.conn()) != cold(&bucket) {
            assert!(start.elapsed() < Duration::from_secs(3), "{work:?}, {fails} fails: {} but the bucket has {}", view(behind.conn()), cold(&bucket));
            std::thread::sleep(Duration::from_millis(5));
        }
        behind.conn().execute("UPDATE t SET v = printf('%-200s', 'mine') WHERE id = 2", []).unwrap();
        assert_eq!(cold(&bucket), "[ok] 1=theirs again,2=mine,3=start | 10 t, 34 u, 0 w");
    }
}

/// The bucket is down when the commit fails. Nothing is written before the newest version is loaded, and what
/// could be read before can still be read. Afterwards it is enough to read.
#[test]
fn an_outage_when_the_commit_fails() {
    for (others_wrote, then_writes) in [(true, true), (true, false), (false, true), (false, false)] {
        let (bucket, node, behind, other) = bucket_with_two(|o| without_the_lease(o, false));
        lose(behind.conn(), Work::SamePages);
        if others_wrote {
            put_aside(&behind, &node, &other);
        }
        *node.fails.lock().unwrap() = "everything";
        behind.conn().execute_batch("COMMIT").unwrap_err();
        let _ = behind.conn().execute_batch("ROLLBACK");
        behind.conn().busy_timeout(Duration::ZERO).unwrap();
        let row = || behind.conn().query_row("SELECT trim(v) FROM t WHERE id = 1", [], |r| r.get::<_, String>(0));
        let write = || behind.conn().execute("UPDATE t SET v = printf('%-200s', 'mine') WHERE id = 2", []);
        for _ in 0..20 {
            match row() {
                Ok(v) => assert_eq!(v, "start", "others wrote {others_wrote}"),
                // Without this fix, it couldn't read either: a page of the new version was missing.
                Err(e) => assert!(others_wrote && e.to_string().contains("locked"), "others wrote {others_wrote}: {e}"),
            }
            write().expect_err("the bucket is down");
        }
        *node.fails.lock().unwrap() = "";
        let first = if others_wrote { "theirs" } else { "start" };
        let start = Instant::now();
        loop {
            let tried = if then_writes { write().map(|_| first.into()) } else { row() };
            match tried {
                Ok(v) if v == first => break,
                Ok(v) => assert_eq!(v, "start"),
                Err(e) => assert!(start.elapsed() < Duration::from_secs(10), "others wrote {others_wrote}: {e}"),
            }
            assert!(start.elapsed() < Duration::from_secs(10), "still the old version");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(row().unwrap(), first);
        let (second, u) = (if then_writes { "mine" } else { "start" }, if others_wrote { 2 } else { 0 });
        assert_eq!(cold(&bucket), format!("[ok] 1={first},2={second},3=start | 10 t, {u} u, 0 w"));
    }
}

/// The upload has landed and the answer is lost. Nobody else has written, so the commit counts after all.
#[test]
fn a_commit_that_failed_and_counts_after_all() {
    let (bucket, node, behind, _other) = bucket_with_two(|o| without_the_lease(o, false));
    lose(behind.conn(), Work::SamePages);
    *node.fails.lock().unwrap() = "answers";
    behind.conn().execute_batch("COMMIT").unwrap_err();
    let _ = behind.conn().execute_batch("ROLLBACK");
    *node.fails.lock().unwrap() = "";
    let start = Instant::now();
    while view(behind.conn()) != cold(&bucket) {
        assert!(start.elapsed() < Duration::from_secs(10), "{} but the bucket has {}", view(behind.conn()), cold(&bucket));
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(cold(&bucket).starts_with("[ok] 1=LOST,2=start"), "{}", cold(&bucket));
}

/// An upload that fails takes no commit with it that can still be uploaded. If others were first, all of
/// them are lost, and the flush says so.
#[test]
fn commits_that_wait_behind_a_failed_upload() {
    for others_wrote in [false, true] {
        let (bucket, node, behind, other) = bucket_with_two(|o| {
            without_the_lease(o, true);
            o.refresh_interval_ms = 60_000;
        });
        behind.conn().execute("INSERT INTO w VALUES ('first')", []).unwrap();
        *node.fails.lock().unwrap() = "everything";
        behind.flush().unwrap_err();
        for v in ["second", "third"] {
            behind.conn().execute("INSERT INTO w VALUES (?1)", [v]).unwrap();
        }
        behind.flush().unwrap_err();
        for i in 0..if others_wrote { 3 } else { 0 } {
            theirs(&other, i);
        }
        *node.fails.lock().unwrap() = "";
        let flushed = behind.flush();
        assert_eq!(matches!(flushed, Err(VfsError::Fenced)), others_wrote, "{flushed:?}");
        let want = if others_wrote { "1=theirs,2=start,3=start | 10 t, 2 u, 0 w" } else { "1=start,2=start,3=start | 10 t, 0 u, 3 w" };
        assert_eq!(cold(&bucket), format!("[ok] {want}"));
        if !others_wrote {
            behind.conn().execute("INSERT INTO w VALUES ('next')", []).unwrap();
            behind.flush().unwrap();
        } else {
            // It shows its old version and writes nothing until the next refresh, with this fix and without it.
            behind.conn().execute_batch("PRAGMA litebucket_catch_up").unwrap();
        }
        assert_eq!(view(behind.conn()), cold(&bucket));
    }
}
