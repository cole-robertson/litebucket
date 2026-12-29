//! An upload of A has landed, but A got no answer. Then A's write lease runs out, and B may write on. When A has the
//! lease back, it finds its upload. That says nothing about what B wrote after it.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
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

/// One process's way to the bucket.
#[derive(Default)]
struct Node {
    bucket: Arc<Bucket>,
    /// The next upload of a commit lands, but its answer gets lost.
    lose_answer: AtomicBool,
    /// The next request for this object fails.
    fail: Mutex<Option<String>>,
    lists: AtomicUsize,
    /// Happens right after the next list of the commits.
    after_list: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Happens after the next upload of a commit. Then its answer gets lost.
    meanwhile: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

fn down(key: &str) -> S3Error {
    S3Error::Status { status: 503, key: key.into(), body: "down".into() }
}

impl Node {
    fn new(bucket: &Arc<Bucket>) -> Arc<Self> {
        Arc::new(Self { bucket: Arc::clone(bucket), ..Default::default() })
    }
    fn ask(&self, key: &str) -> Result<(), S3Error> {
        match self.fail.lock().unwrap().take_if(|failing| failing == key) {
            Some(_) => Err(down(key)),
            None => Ok(()),
        }
    }
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.bucket.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, e)| e.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.bucket.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        drop(objects);
        if key.contains("/ltx/")
            && let Some(meanwhile) = self.meanwhile.lock().unwrap().take()
        {
            meanwhile();
            return Err(down(key));
        }
        if key.contains("/ltx/") && self.lose_answer.swap(false, SeqCst) { Err(down(key)) } else { Ok(etag) }
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.ask(key)?;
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
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.lists.fetch_add(1, SeqCst);
        self.ask(prefix)?;
        let found = {
            let objects = self.bucket.objects.lock().unwrap();
            let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
            found.map(|(k, (body, etag))| ListedObject { key: k.clone(), size: body.len() as u64, etag: etag.clone() }).collect()
        };
        if let Some(then) = self.after_list.lock().unwrap().take() {
            then();
        }
        Ok(found)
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
    S3SqliteDb::open_with_store(node.clone(), o).unwrap()
}

const READ: &str = "BEGIN; SELECT count(*) FROM t";

/// `reader` reads all the time, except while this commits: SQLite waits for readers there.
fn insert(conn: &Connection, reader: Option<&Connection>, v: &str) -> rusqlite::Result<()> {
    let written = conn.execute_batch("BEGIN IMMEDIATE").and_then(|()| {
        conn.execute("INSERT INTO t (v) VALUES (?1)", [v])?;
        reader.map_or(Ok(()), |r| r.execute_batch("COMMIT"))?;
        let committed = conn.execute_batch("COMMIT");
        reader.map_or(Ok(()), |r| r.execute_batch(READ))?;
        committed
    });
    if !conn.is_autocommit() {
        conn.execute_batch("ROLLBACK")?;
    }
    written
}

/// How many times it takes. `None`: not within two seconds.
fn tries(conn: &Connection, reader: Option<&Connection>, v: &str) -> Option<usize> {
    let start = Instant::now();
    (1..).take_while(|_| start.elapsed() < Duration::from_secs(2)).find(|_| {
        insert(conn, reader, v).inspect_err(|_| std::thread::sleep(Duration::from_millis(5))).is_ok()
    })
}

/// Everything that a new process reads.
fn durable(bucket: &Arc<Bucket>) -> Vec<String> {
    let db = open(&Node::new(bucket), |_| ());
    assert_eq!(db.conn().query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");
    let mut rows = db.conn().prepare("SELECT v FROM t ORDER BY id").unwrap();
    rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

#[derive(Clone, Copy, Debug)]
struct Case {
    lease: bool,
    /// Looks for others' commits at the start of every transaction.
    refresh: bool,
    /// Another connection of A reads all the time.
    reader: bool,
    /// A second commit of A waits behind the upload without an answer.
    waiting: bool,
}

fn cases(lease: impl IntoIterator<Item = bool>) -> Vec<Case> {
    let both = [false, true];
    let rest = both.into_iter().flat_map(|refresh| both.map(|reader| (refresh, reader)));
    let rest: Vec<_> = rest.flat_map(|(refresh, reader)| both.map(|waiting| (refresh, reader, waiting))).collect();
    lease
        .into_iter()
        .flat_map(|lease| rest.clone().into_iter().map(move |(refresh, reader, waiting)| Case { lease, refresh, reader, waiting }))
        .collect()
}

/// The same where B writes. Then "a2" is refused, and that waits for open queries to end: this one never would.
fn cases_with_b(lease: bool) -> impl Iterator<Item = Case> {
    cases([lease]).into_iter().filter(|case| !(case.reader && case.waiting))
}

/// Each of them waits for a lease to run out, so all at once.
fn at_once<T: Send>(all: impl IntoIterator<Item = T>, run: impl Fn(T) + Sync) {
    let run = &run;
    std::thread::scope(|s| all.into_iter().for_each(|one| drop(s.spawn(move || run(one)))));
}

/// How long a lease of A lasts. A may write with it for three seconds. With less, a full machine takes longer for the next
/// steps of a test, and then A does something else, rightly: it has to ask for the lease again, or a `COMMIT` uploads itself.
const LEASE_MS: u64 = 4_000;

/// A, whose upload of "a1" has landed without an answer, and whose lease has run out.
fn after_the_outage(case: Case) -> (Arc<Bucket>, Arc<Node>, S3SqliteDb, Option<Connection>) {
    let bucket = Arc::new(Bucket::default());
    let node = Node::new(&bucket);
    let a = open(&node, |o| {
        o.sync_mode = SyncMode::Batched;
        o.flush_interval_ms = 0; // the test uploads itself
        o.write_lease = case.lease;
        o.write_lease_ttl_ms = LEASE_MS as i64;
        o.auto_refresh_on_lock = case.refresh;
    });
    a.set_simulated_sigstop(true); // nothing renews the lease
    a.conn().busy_timeout(Duration::ZERO).unwrap();
    a.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); CREATE TABLE u (n INT)").unwrap();
    assert!(tries(a.conn(), None, "a0").is_some());
    a.flush().unwrap();
    assert!(tries(a.conn(), None, "a1").is_some());
    node.lose_answer.store(true, SeqCst);
    a.flush().expect_err("no answer");
    if case.waiting {
        insert(a.conn(), None, "a2").unwrap();
    }
    let reader = case.reader.then(|| {
        let reader = a.open_pooled_conn().unwrap();
        reader.execute_batch(READ).unwrap();
        reader
    });
    std::thread::sleep(Duration::from_millis(LEASE_MS + 100));
    (bucket, node, a, reader)
}

fn b_writes(bucket: &Arc<Bucket>, lease: bool) -> String {
    let b = open(&Node::new(bucket), |o| o.write_lease = lease);
    assert!(tries(b.conn(), None, "b1").is_some());
    let newest = bucket.objects.lock().unwrap().keys().rfind(|key| key.contains("/ltx/")).unwrap().clone();
    b.release_write_lease();
    newest
}

/// A has the lease back and finds "a1", after B has written "b1". `then` is what goes wrong next.
fn after_b_wrote(refresh: bool, then: impl Fn(&Node, String) + Sync) {
    at_once(cases_with_b(true).filter(|case| case.refresh == refresh), |case| {
        let (bucket, node, a, reader) = after_the_outage(case);
        let from_b = b_writes(&bucket, true);
        insert(a.conn(), reader.as_ref(), "x").expect_err("A takes the lease back, and sees that somebody has written");
        then(&node, from_b);
        let mut found = a.flush();
        if matches!(found, Err(VfsError::S3(_))) {
            found = a.flush(); // it could not look, so it still waits
        }
        assert_eq!(found.is_err(), case.waiting, "a1 is found, and a2 is too late: {found:?}");

        let ok = insert(a.conn(), reader.as_ref(), "a3").is_ok();
        drop(reader);
        let told = a.flush().is_err();
        assert!(!ok || durable(&bucket).contains(&"a3".into()), "{case:?}: OK, but gone. The next flush says so: {told}");

        assert!(tries(a.conn(), None, "a4").is_some(), "{case:?}: A never gets out");
        a.flush().unwrap();
        let expected = ["a0", "a1", "b1", "a3", "a4"].into_iter().filter(|v| *v != "a3" || ok);
        assert_eq!(durable(&bucket), expected.collect::<Vec<_>>(), "{case:?}");
    });
}

#[test]
fn a_that_never_refreshes_sees_b_before_its_next_commit() {
    after_b_wrote(false, |_, _| ());
}

#[test]
fn a_does_not_commit_if_it_cannot_catch_up_with_b() {
    after_b_wrote(true, |node, from_b| *node.fail.lock().unwrap() = Some(from_b));
}

/// The next look for others gets no answer. That doesn't mean that there are none.
#[test]
fn a_look_that_fails_finds_out_nothing() {
    for refresh in [false, true] {
        after_b_wrote(refresh, |node, _| *node.fail.lock().unwrap() = Some("app/ltx/".into()));
    }
}

/// A holds the lease again, so only a process without it can still write now.
#[test]
fn a_loss_right_after_the_look_is_reported() {
    let case = Case { lease: true, refresh: false, reader: false, waiting: false };
    let (bucket, node, a, _) = after_the_outage(case);
    insert(a.conn(), None, "x").expect_err("A takes the lease back, and takes its own upload for somebody else's");
    a.flush().unwrap();
    let there = Arc::clone(&bucket);
    *node.after_list.lock().unwrap() = Some(Box::new(move || drop(b_writes(&there, false))));
    let ok = insert(a.conn(), None, "a3").is_ok();
    assert!(node.after_list.lock().unwrap().is_none(), "there was a look");
    let told = matches!(a.flush(), Err(VfsError::Fenced));
    assert!(ok && told, "ok {ok}, told {told}");
    assert!(tries(a.conn(), None, "a4").is_some(), "A never gets out");
    a.flush().unwrap();
    assert_eq!(durable(&bucket), ["a0", "a1", "b1", "a4"]);
}

#[test]
fn an_outage_alone_locks_nobody_out() {
    at_once(cases([true, false]), |case| {
        let (bucket, _node, a, reader) = after_the_outage(case);
        let first = insert(a.conn(), reader.as_ref(), "x").is_ok();
        a.flush().unwrap();
        assert_eq!(tries(a.conn(), reader.as_ref(), "a3"), Some(1), "{case:?}");
        a.flush().unwrap();
        let mut expected = vec!["a0", "a1", "a2", "x", "a3"];
        expected.retain(|v| (*v != "a2" || case.waiting) && (*v != "x" || first));
        assert_eq!(durable(&bucket), expected, "{case:?}");
    });
}

#[test]
fn without_the_lease_a_is_not_locked_for_longer_than_before() {
    at_once(cases_with_b(false), |case| {
        let (bucket, _node, a, reader) = after_the_outage(case);
        b_writes(&bucket, false);
        let found = a.flush();
        let ok = insert(a.conn(), reader.as_ref(), "a3").is_ok();
        drop(reader);
        let told = matches!(a.flush(), Err(VfsError::Fenced));
        let again = tries(a.conn(), None, "a4");
        println!("no lease, B wrote, {case:?}: found {}, a3 ok {ok}, told {told}, a4 after {again:?}", found.is_ok());
        assert!(!ok || told || durable(&bucket).contains(&"a3".into()), "{case:?}: gone, and nobody says so");
        drop(a);
        let reopened = open(&Node::new(&bucket), |o| o.sync_mode = SyncMode::Batched);
        assert_eq!(tries(reopened.conn(), None, "a5"), Some(1), "{case:?}");
    });
}

/// A flush never looks for others. The first write after the outage does, because it takes the lease back.
#[test]
fn a_that_is_alone_looks_for_others_once_after_an_outage_and_never_otherwise() {
    at_once([(true, true), (true, false), (false, true)], |(lease, claims)| {
        let case = Case { lease, refresh: false, reader: false, waiting: false };
        let (_bucket, node, a, _) = after_the_outage(case);
        if claims {
            let _ = insert(a.conn(), None, "x");
        }
        let looks = |what: &str, expected, run: &dyn Fn()| {
            node.lists.store(0, SeqCst);
            run();
            assert_eq!(node.lists.load(SeqCst), expected, "lease {lease}, claims {claims}: {what}");
        };
        let flush = || {
            let _ = a.flush().unwrap();
        };
        let write = || assert_eq!(tries(a.conn(), None, "a3"), Some(1));
        looks("finding the upload", 0, &flush);
        looks("the next write", usize::from(lease), &write);
        looks("its flush", 0, &flush);
        looks("the write after that", 0, &write);
    });
}

/// B commits, and with `cleanup`, it goes on until its first commit is deleted: the one that A needs next. Only that one
/// changes `u`, so A has an old page of it if nobody notices.
fn b_commits(bucket: &Arc<Bucket>, lease: bool, cleanup: bool) -> usize {
    let newest = || bucket.objects.lock().unwrap().keys().rfind(|key| key.contains("/ltx/")).unwrap().clone();
    let b = open(&Node::new(bucket), |o| {
        o.write_lease = lease;
        o.retain_txids = 0;
    });
    let from_a = newest();
    let start = Instant::now();
    while let Err(e) = b.conn().execute("INSERT INTO u VALUES (1)", []) {
        assert!(start.elapsed() < Duration::from_secs(5), "{e}");
    }
    let first = newest();
    assert!(first > from_a);
    let mut commits = 0;
    while cleanup && bucket.objects.lock().unwrap().contains_key(&first) {
        assert!(commits < 50, "no cleanup deletes {first}");
        b.compact_and_gc().unwrap();
        assert!(tries(b.conn(), None, "b").is_some());
        commits += 1;
    }
    b.release_write_lease();
    commits
}

/// The answer to A's upload is late, and B has committed after it. If A catches up now, it has all of that, or it says
/// that it hasn't. A second time it has it for certain, and what it writes then stays.
fn catch_up_after_a_late_answer(how: &str, lease: bool, refresh: bool, cleanup: bool) {
    let case = format!("{how}, lease {lease}, refresh {refresh}, cleanup {cleanup}");
    let count = |db: &S3SqliteDb, v: &str| {
        db.conn().query_row("SELECT count(*) FROM t WHERE v = ?1", [v], |r| r.get::<_, i64>(0)).unwrap()
    };
    let (bucket, mut a, theirs) = if how == "strict" {
        let bucket = Arc::new(Bucket::default());
        let node = Node::new(&bucket);
        let a = open(&node, |o| {
            o.write_lease = lease;
            o.auto_refresh_on_lock = refresh;
        });
        a.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); CREATE TABLE u (n INT)").unwrap();
        let theirs = Arc::new(AtomicUsize::new(0));
        let (there, n) = (Arc::clone(&bucket), Arc::clone(&theirs));
        // B has no lease: A still holds it.
        *node.meanwhile.lock().unwrap() = Some(Box::new(move || n.store(b_commits(&there, false, cleanup), SeqCst)));
        let _ = insert(a.conn(), None, "a1");
        assert!(node.meanwhile.lock().unwrap().is_none(), "{case}: B has written");
        let theirs = theirs.load(SeqCst);
        (bucket, a, theirs)
    } else {
        let (bucket, _, a, _) = after_the_outage(Case { lease, refresh, reader: false, waiting: false });
        let theirs = b_commits(&bucket, lease, cleanup);
        if how.contains("claimed") {
            let _ = insert(a.conn(), None, "x");
        }
        if how.contains("found") {
            let _ = a.flush();
        }
        (bucket, a, theirs)
    };
    let theirs = theirs as i64;
    let u = |db: &S3SqliteDb| db.conn().query_row("SELECT count(*) FROM u", [], |r| r.get::<_, i64>(0)).unwrap();
    let x = i64::from(durable(&bucket).contains(&"x".into()));

    let first = a.catch_up();
    if first.is_ok() {
        assert_eq!((count(&a, "a1"), u(&a), count(&a, "b")), (1, 1, theirs), "{case}: it says that it has caught up");
    }
    a.catch_up().unwrap_or_else(|e| panic!("{case}: never catches up: {first:?}, then {e}"));
    assert_eq!((count(&a, "a1"), u(&a), count(&a, "b"), count(&a, "x")), (1, 1, theirs, x), "{case}: {first:?}");

    assert!(tries(a.conn(), None, "a3").is_some(), "{case}: A never gets out");
    let told = a.flush(); // may still be what B's commits have cost
    assert!(tries(a.conn(), None, "a4").is_some(), "{case}: A never gets out");
    a.flush().unwrap_or_else(|e| panic!("{case}: {told:?}, then {e}"));
    let there = durable(&bucket);
    assert_eq!(there[there.len() - 2..], ["a3", "a4"], "{case}");
    assert_eq!(there.iter().filter(|v| *v == "b").count() as i64, theirs, "{case}");
    assert_eq!(u(&open(&Node::new(&bucket), |_| ())), 1, "{case}");
}

#[test]
fn catching_up_after_a_late_answer() {
    let both = [false, true];
    std::thread::scope(|s| {
        for how in ["strict", "late", "claimed", "found", "claimed and found"] {
            for (lease, refresh) in both.into_iter().flat_map(|lease| both.map(|refresh| (lease, refresh))) {
                for cleanup in both {
                    s.spawn(move || catch_up_after_a_late_answer(how, lease, refresh, cleanup));
                }
            }
        }
    });
}
