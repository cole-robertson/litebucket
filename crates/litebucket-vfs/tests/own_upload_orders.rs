//! Orders of events around an upload that has landed without A knowing it: B takes over, A claims the lease again, hands
//! it over, or finds its upload. After that, a COMMIT of A may only say OK if nobody has written after A's state. And A
//! must be able to write again soon, also while queries overlap.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

/// The default of the product.
const TTL_MS: i64 = 4_000;

#[derive(Default)]
struct Bucket {
    /// Body, etag, and which process has written it.
    objects: Mutex<BTreeMap<String, (Bytes, String, &'static str)>>,
    etags: AtomicUsize,
    /// Uploads that are still on their way.
    late: Mutex<Vec<(String, Vec<u8>, &'static str)>>,
}

impl Bucket {
    fn put(&self, who: &'static str, key: &str, body: Vec<u8>, ok: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|(_, e, _)| e.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone(), who));
        Ok(etag)
    }
    /// The oldest upload under way arrives. Whether the bucket took it.
    fn arrive(&self) -> bool {
        let (key, body, who) = self.late.lock().unwrap().remove(0);
        self.put(who, &key, body, |there| there.is_none()).is_ok()
    }
    fn has_commit(&self, txid: u64) -> bool {
        self.objects.lock().unwrap().contains_key(&ltx(txid))
    }
    /// Files of other processes after `txid`.
    fn others_after(&self, me: &str, txid: u64) -> Vec<String> {
        let after = ltx(txid);
        let objects = self.objects.lock().unwrap();
        let newer = objects.iter().filter(|(k, (_, _, who))| k.contains("/ltx/") && **k > after && *who != me);
        newer.map(|(k, (_, _, who))| format!("{who}:{}", &k[k.len() - 6..k.len() - 4])).collect()
    }
}

enum Act {
    /// 503, and nothing has happened.
    Refuse,
    /// It has happened, but the answer is lost.
    LoseAnswer,
    /// An upload that gets no answer and is still on its way.
    Late,
    Pass,
    HoldBefore(Sender<()>, Receiver<()>),
    HoldAfter(Sender<()>, Receiver<()>),
}

struct Rule {
    op: &'static str,
    key: String,
    times: usize,
    act: Act,
}

struct Node {
    bucket: Arc<Bucket>,
    name: &'static str,
    rules: Mutex<Vec<Rule>>,
    /// How many requests go through before one is refused.
    until_refusal: Mutex<Option<usize>>,
}

fn no_answer(what: &str) -> S3Error {
    S3Error::Status { status: 503, key: what.into(), body: "no answer".into() }
}

impl Node {
    fn new(bucket: &Arc<Bucket>, name: &'static str) -> Arc<Self> {
        Arc::new(Self { bucket: Arc::clone(bucket), name, rules: Mutex::default(), until_refusal: Mutex::default() })
    }
    fn rule(&self, op: &'static str, key: impl Into<String>, times: usize, act: Act) {
        self.rules.lock().unwrap().push(Rule { op, key: key.into(), times, act });
    }
    fn hold(&self, op: &'static str, key: impl Into<String>, after: bool) -> (Receiver<()>, Sender<()>) {
        let ((there, is_there), (go_on, may_go_on)) = (channel(), channel());
        let act = if after { Act::HoldAfter(there, may_go_on) } else { Act::HoldBefore(there, may_go_on) };
        self.rule(op, key, 1, act);
        (is_there, go_on)
    }
    fn heal(&self) {
        self.rules.lock().unwrap().clear();
    }
    fn perform<T>(&self, op: &'static str, key: &str, body: Option<&[u8]>, act: impl FnOnce() -> Result<T, S3Error>) -> Result<T, S3Error> {
        if let Some(left) = self.until_refusal.lock().unwrap().as_mut() {
            if *left == 0 {
                *left = usize::MAX;
                return Err(no_answer(key));
            }
            *left -= 1;
        }
        let mut held = None;
        {
            let mut rules = self.rules.lock().unwrap();
            if let Some(at) = rules.iter().position(|r| r.op == op && key.contains(&r.key)) {
                rules[at].times -= 1;
                let gone = rules[at].times == 0;
                match &rules[at].act {
                    Act::Refuse => {
                        if gone { rules.remove(at); }
                        return Err(no_answer(key));
                    }
                    Act::LoseAnswer => {
                        if gone { rules.remove(at); }
                        drop(rules);
                        let _ = act();
                        return Err(no_answer(key));
                    }
                    Act::Pass => {
                        if gone { rules.remove(at); }
                    }
                    Act::Late => {
                        if gone { rules.remove(at); }
                        self.bucket.late.lock().unwrap().push((key.into(), body.unwrap().to_vec(), self.name));
                        return Err(no_answer(key));
                    }
                    _ => held = Some(rules.remove(at).act),
                }
            }
        }
        match held {
            Some(Act::HoldBefore(there, go_on)) => {
                there.send(()).unwrap();
                go_on.recv_timeout(Duration::from_secs(60)).unwrap();
                act()
            }
            Some(Act::HoldAfter(there, go_on)) => {
                let res = act();
                there.send(()).unwrap();
                go_on.recv_timeout(Duration::from_secs(60)).unwrap();
                res
            }
            _ => act(),
        }
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.perform("get", key, None, || {
            let objects = self.bucket.objects.lock().unwrap();
            let (body, etag, _) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            Ok(ObjectData { body: body.clone(), etag: etag.clone() })
        })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.perform("range", key, None, || {
            let objects = self.bucket.objects.lock().unwrap();
            let (body, ..) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            let end = (end_inclusive as usize + 1).min(body.len());
            Ok(body.slice((start as usize).min(end)..end))
        })
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let b = body.clone();
        self.perform("put", key, Some(&b), || self.bucket.put(self.name, key, body, |_| true))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let b = body.clone();
        self.perform("put", key, Some(&b), || self.bucket.put(self.name, key, body, |there| there.is_none()))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let b = body.clone();
        self.perform("put", key, Some(&b), || self.bucket.put(self.name, key, body, |there| there == Some(etag)))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.perform("delete", key, None, || {
            self.bucket.objects.lock().unwrap().remove(key);
            Ok(())
        })
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None)
    }
    /// A rule for a list matches the key that the listing starts after.
    fn list_prefix_after(&self, prefix: &str, after: Option<&str>) -> Result<Vec<ListedObject>, S3Error> {
        self.perform("list", after.unwrap_or(prefix), None, || {
            let objects = self.bucket.objects.lock().unwrap();
            let found = objects.iter().filter(|(k, _)| k.starts_with(prefix) && after.is_none_or(|a| k.as_str() > a));
            Ok(found
                .map(|(k, (body, etag, _))| ListedObject { key: k.clone(), size: body.len() as u64, etag: etag.clone() })
                .collect())
        })
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        false
    }
}

fn ltx(txid: u64) -> String {
    format!("app/ltx/{txid:016x}.ltx")
}

/// Batched, with the write lease. Uploads and lease renewals happen only when the test says so.
fn open(node: &Arc<Node>, refresh: Option<u64>) -> S3SqliteDb {
    let mut o = S3VfsOptions::new("app");
    o.sync_mode = SyncMode::Batched;
    o.write_lease = true;
    o.write_lease_ttl_ms = TTL_MS;
    o.flush_interval_ms = 0;
    o.auto_refresh_on_lock = refresh.is_some();
    o.refresh_interval_ms = refresh.unwrap_or(0);
    let db = S3SqliteDb::open_with_store(node.clone(), o).unwrap();
    db.set_simulated_sigstop(true);
    db.conn().busy_timeout(Duration::ZERO).unwrap();
    db
}

fn insert(conn: &rusqlite::Connection, v: &str) -> Result<(), String> {
    conn.execute("INSERT INTO t (v) VALUES (?1)", [v]).map(|_| ()).map_err(|e| e.to_string())
}

fn durable(bucket: &Arc<Bucket>) -> Vec<String> {
    let mut o = S3VfsOptions::new("app");
    o.sync_mode = SyncMode::Strict;
    let db = S3SqliteDb::open_with_store(Node::new(bucket, "reader"), o).unwrap();
    assert_eq!(db.conn().query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");
    let mut rows = db.conn().prepare("SELECT v FROM t ORDER BY id").unwrap();
    rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

fn lease_runs_out() {
    std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 100));
}

/// Whoever has just claimed the lease keeps it for a quarter of a second, although somebody waits.
fn its_turn_is_over() {
    std::thread::sleep(Duration::from_millis(260));
}

/// A has a table, and everything is uploaded.
fn first(refresh: Option<u64>) -> (Arc<Bucket>, Arc<Node>, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let node = Node::new(&bucket, "a");
    let a = open(&node, refresh);
    a.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    a.flush().unwrap();
    (bucket, node, a)
}

/// B takes over, writes, uploads, and gives the lease back.
fn b_writes(bucket: &Arc<Bucket>, n: usize, compact: bool) -> Vec<String> {
    let b = open(&Node::new(bucket, "b"), None);
    let rows: Vec<_> = (0..n).map(|i| format!("b{i}")).collect();
    let next = b.current_txid() + 1;
    for (i, v) in rows.iter().enumerate() {
        if i == 1 && compact {
            b.compact_and_gc().unwrap(); // a cleanup keeps the commits since the snapshot before
        }
        let t = Instant::now();
        while let Err(e) = insert(b.conn(), v) {
            assert!(t.elapsed() < Duration::from_secs(20), "b can't write: {e}");
            std::thread::sleep(Duration::from_millis(5));
        }
        b.flush().unwrap();
    }
    if compact {
        b.compact_and_gc().unwrap();
        // The last 32 stay in any case. With more, the number that A would use next is free again.
        assert_eq!(bucket.has_commit(next), n <= 32, "{n} commits, cleaned up");
    }
    rows
}

/// A writes `v`: how often it had to try, and whether COMMIT said OK although others had already written on.
fn write_on(bucket: &Bucket, a: &S3SqliteDb, v: &str) -> (usize, Vec<String>) {
    let t = Instant::now();
    let mut tries = 1;
    while let Err(e) = insert(a.conn(), v) {
        assert!(t.elapsed() < Duration::from_secs(20), "STUCK: {v} is refused for 20 s: {e}");
        std::thread::sleep(Duration::from_millis(5));
        let _ = a.flush();
        tries += 1;
    }
    (tries, bucket.others_after("a", a.current_txid()))
}

/// Prints the result, and returns what is wrong.
fn judge(what: &str, bucket: &Arc<Bucket>, a: &S3SqliteDb, last: &str, wrote: (usize, Vec<String>), early: String) -> Option<String> {
    let flushed = a.flush().map_err(|e| e.to_string());
    let rows = durable(bucket);
    let kept = rows.iter().any(|r| r == last);
    let mut wrong = Vec::new();
    if !wrote.1.is_empty() {
        wrong.push(format!("COMMIT SAID OK ON AN OLD STATE, the bucket already had {:?}", wrote.1));
    }
    if !kept {
        wrong.push(if flushed.is_err() { "confirmed commit lost, reported" } else { "CONFIRMED COMMIT LOST WITHOUT A REPORT" }.into());
    }
    let verdict = if wrong.is_empty() { "ok".to_string() } else { wrong.join("; ") };
    println!("\nRESULT {what}: {verdict} | tries={} first flush={early} last flush={flushed:?} rows={rows:?}", wrote.0);
    (!wrong.is_empty()).then(|| format!("{what}: {verdict}"))
}

fn check(wrong: Vec<Option<String>>) {
    let n = wrong.len();
    let wrong: Vec<_> = wrong.into_iter().flatten().collect();
    assert!(wrong.is_empty(), "{} of {n} wrong:\n{}", wrong.len(), wrong.join("\n"));
}

fn at_once(jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>>) {
    let threads: Vec<_> = jobs.into_iter().map(std::thread::spawn).collect();
    check(threads.into_iter().map(|t| t.join().unwrap_or_else(|e| {
        let why = e.downcast_ref::<String>().cloned().unwrap_or_else(|| "panic".into());
        println!("\nRESULT panic: {why}");
        Some(why)
    })).collect());
}

const REFRESH: [Option<u64>; 3] = [None, Some(0), Some(60_000)];

/// The order that the change is about. `on_top`: a second commit already waits on top of the one in doubt.
#[test]
fn others_wrote_after_the_own_upload() {
    let mut jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>> = Vec::new();
    for refresh in REFRESH {
        for others in [0, 1, 3] {
            for on_top in [false, true] {
                jobs.push(Box::new(move || {
                    let (bucket, node, a) = first(refresh);
                    let n = a.current_txid();
                    insert(a.conn(), "a").unwrap();
                    node.rule("put", ltx(n + 1), 1, Act::LoseAnswer);
                    a.flush().unwrap_err();
                    if on_top {
                        insert(a.conn(), "top").unwrap();
                    }
                    lease_runs_out();
                    if others > 0 {
                        b_writes(&bucket, others, false);
                    }
                    insert(a.conn(), "x").unwrap_err();
                    let early = format!("{:?}", a.flush().map_err(|e| e.to_string()));
                    let wrote = write_on(&bucket, &a, "c");
                    judge(&format!("s0 refresh={refresh:?} others={others} on_top={on_top}"), &bucket, &a, "c", wrote, early)
                }));
            }
        }
    }
    at_once(jobs);
}

/// Nothing is in doubt: the upload of A works. But its answer, or the look at the manifest after it, takes longer
/// than the lease. B takes over and writes, another connection of A claims the lease again, and then the answer comes.
#[test]
fn an_answer_that_comes_after_the_lease_was_claimed_again() {
    let mut jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>> = Vec::new();
    for refresh in REFRESH {
        for hold_manifest in [false, true] {
            for others in [0, 1] {
                jobs.push(Box::new(move || {
                    let (bucket, node, a) = first(refresh);
                    let n = a.current_txid();
                    let w = a.open_pooled_conn().unwrap();
                    w.busy_timeout(Duration::ZERO).unwrap();
                    insert(a.conn(), "a").unwrap();
                    let (is_there, go_on) = if hold_manifest {
                        node.hold("get", "manifest.json", true)
                    } else {
                        node.hold("put", ltx(n + 1), true)
                    };
                    let shared = Arc::clone(&bucket);
                    let other = std::thread::spawn(move || {
                        is_there.recv_timeout(Duration::from_secs(20)).unwrap();
                        lease_runs_out();
                        if others > 0 {
                            b_writes(&shared, others, false);
                        }
                        insert(&w, "x").unwrap_err();
                        go_on.send(()).unwrap();
                    });
                    let early = format!("{:?}", a.flush().map_err(|e| e.to_string()));
                    other.join().unwrap();
                    let wrote = write_on(&bucket, &a, "c");
                    judge(&format!("s1 refresh={refresh:?} hold={} others={others}", if hold_manifest { "manifest" } else { "answer" }), &bucket, &a, "c", wrote, early)
                }));
            }
        }
    }
    at_once(jobs);
}

/// As 0 with a commit on top. Before A's next flush, a third process asks for the lease. A finds its upload, and the
/// next one gets a 503. So A keeps the lease. Control: without the 503.
#[test]
fn a_handover_that_stops_halfway() {
    let mut jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>> = Vec::new();
    for refresh in REFRESH {
        for (others, refused) in [(1, true), (1, false), (0, true)] {
            jobs.push(Box::new(move || {
                let (bucket, node, a) = first(refresh);
                let n = a.current_txid();
                insert(a.conn(), "a").unwrap();
                node.rule("put", ltx(n + 1), 1, Act::LoseAnswer);
                a.flush().unwrap_err();
                insert(a.conn(), "top").unwrap();
                lease_runs_out();
                if others > 0 {
                    b_writes(&bucket, others, false);
                }
                insert(a.conn(), "x").unwrap_err();
                let c = open(&Node::new(&bucket, "c"), None);
                insert(c.conn(), "from c").unwrap_err();
                if refused {
                    node.rule("put", ltx(n + 2), 1, Act::Refuse);
                }
                its_turn_is_over();
                let handed_over = a.poll_write_lease_once();
                let early = format!("handed over: {handed_over}, holds lease: {}, fenced: {}", a.holds_write_lease(), a.was_fenced());
                assert_eq!((handed_over, a.holds_write_lease()), (false, refused), "the handover never got as far as the upload");
                if !refused {
                    println!("\nRESULT s2 control refresh={refresh:?}: {early}");
                    return None;
                }
                // Whether the first COMMIT after it says OK. Without a flush in between.
                let first_try = insert(a.conn(), "c");
                let old = if first_try.is_ok() { bucket.others_after("a", a.current_txid()) } else { Vec::new() };
                let wrote = if first_try.is_ok() { (1, old) } else { write_on(&bucket, &a, "c") };
                judge(&format!("s2 refresh={refresh:?} others={others}"), &bucket, &a, "c", wrote, early)
            }));
        }
    }
    at_once(jobs);
}

/// A hands the lease over while it has an upload in doubt and a commit on top, and B has written. One request after the
/// other fails. However far it got: the next COMMIT may not say OK on the old state.
#[test]
fn a_handover_that_breaks_off_at_any_request() {
    let mut jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>> = Vec::new();
    for others in [0, 1] {
        for on_top in [false, true] {
            for nth in 0..14 {
                jobs.push(Box::new(move || {
                    let (bucket, node, a) = first(None);
                    let n = a.current_txid();
                    insert(a.conn(), "a").unwrap();
                    node.rule("put", ltx(n + 1), 1, Act::LoseAnswer);
                    a.flush().unwrap_err();
                    if on_top {
                        insert(a.conn(), "top").unwrap();
                    }
                    lease_runs_out();
                    if others > 0 {
                        b_writes(&bucket, others, false);
                    }
                    insert(a.conn(), "x").unwrap_err();
                    let c = open(&Node::new(&bucket, "c"), None);
                    insert(c.conn(), "from c").unwrap_err();
                    *node.until_refusal.lock().unwrap() = Some(nth);
                    its_turn_is_over();
                    let handed_over = a.poll_write_lease_once();
                    let refused = node.until_refusal.lock().unwrap().take() > Some(usize::MAX / 2);
                    let what = format!("handover others={others} on_top={on_top} request {nth} refused: {refused}, handed over: {handed_over}");
                    // It begins, and without a refusal it gets through. Except for a commit on top of a state that B has written on: that one is lost.
                    match nth {
                        0 => assert!(refused && !handed_over, "{what}"),
                        13 => assert_eq!((refused, handed_over), (false, others == 0 || !on_top), "{what}"),
                        _ => {}
                    }
                    let first_try = insert(a.conn(), "c");
                    let old = if first_try.is_ok() { bucket.others_after("a", a.current_txid()) } else { vec![] };
                    let wrote = if first_try.is_ok() { (1, old) } else { write_on(&bucket, &a, "c") };
                    judge(&what, &bucket, &a, "c", wrote, String::new())
                }));
            }
        }
    }
    at_once(jobs);
}

/// The owner before A was killed while its last upload was on its way. A claims the lease and has to upload its next
/// commit before it says OK, until one of its own has the number. Does an old upload that A finds count as that one?
/// `doubt`: whether A has an upload in doubt. Without it, this is what `takeover.rs` tests.
#[test]
fn the_last_upload_of_a_killed_owner_is_still_on_its_way() {
    let mut jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>> = Vec::new();
    for refresh in REFRESH {
        for doubt in [false, true] {
            for landed in [0, 1] {
                jobs.push(Box::new(move || {
                    let (bucket, node, a) = first(refresh);
                    let n = a.current_txid();
                    insert(a.conn(), "a").unwrap();
                    if doubt {
                        node.rule("put", ltx(n + 1), 1, Act::LoseAnswer);
                        a.flush().unwrap_err();
                    } else {
                        a.flush().unwrap();
                    }
                    lease_runs_out();
                    let to_b = Node::new(&bucket, "b");
                    let b = open(&to_b, None);
                    to_b.rule("put", ltx(n + 2 + landed), 1, Act::Late);
                    // The first try only loads. Then each commit uploads itself, because A was there just now, until one gets no answer.
                    for _ in 0..5 {
                        if bucket.late.lock().unwrap().is_empty() {
                            let _ = insert(b.conn(), "b");
                        }
                    }
                    assert_eq!(bucket.late.lock().unwrap().len(), 1, "B has one upload on its way");
                    std::mem::forget(b); // killed
                    lease_runs_out();

                    let _ = insert(a.conn(), "x");
                    let early = format!("{:?}", a.flush().map_err(|e| e.to_string()));
                    let wrote = write_on(&bucket, &a, "c");
                    let took_it = bucket.arrive();
                    judge(&format!("s3 refresh={refresh:?} doubt={doubt} b_landed={landed} late one taken={took_it}"), &bucket, &a, "c", wrote, early)
                }));
            }
        }
    }
    at_once(jobs);
}

/// Another process was there just now, so each commit uploads itself. The upload of `b0` gets no answer: the app hears an error, and it can
/// still land. `b1` gets the same number and says OK. So it has to be in the bucket by then, and the late one is refused.
#[test]
fn a_late_upload_is_refused_once_the_next_commit_has_said_ok() {
    for refresh in REFRESH {
        let what = format!("refresh={refresh:?}");
        let (bucket, _, a) = first(None);
        insert(a.conn(), "a").unwrap();
        a.flush().unwrap();
        lease_runs_out();
        let to_b = Node::new(&bucket, "b");
        let b = open(&to_b, refresh);
        let write = |v: &str| (0..20).any(|_| insert(b.conn(), v).is_ok());
        assert!(write("b"), "{what}: B takes over");
        let n = b.current_txid() + 1;
        to_b.rule("put", ltx(n), 1, Act::Late);
        insert(b.conn(), "b0").unwrap_err();
        assert!(bucket.late.lock().unwrap().len() == 1 && !bucket.has_commit(n), "{what}: b0 is on its way");
        assert!(write("b1"), "{what}: B can go on");
        // A fresh process, before the late one lands and after that.
        assert_eq!(durable(&bucket), ["a", "b", "b1"], "{what}: b1 has said OK");
        assert_eq!(b.current_txid(), n, "{what}: b1 has the number of b0");
        assert!(!bucket.arrive(), "{what}: the late upload has got the number");
        assert!(write("b2"), "{what}");
        assert_eq!(durable(&bucket), ["a", "b", "b1", "b2"], "{what}: the late one has landed");
    }
}

/// A finds its upload, and its next write looks for others. B takes over at every moment around that, writes, and maybe
/// compacts and cleans up. `again`: another connection of A tries to write in that moment, too.
#[test]
fn others_write_right_before_or_after_the_look() {
    let mut jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>> = Vec::new();
    for refresh in [None, Some(60_000)] {
        for moment in ["own upload found", "before the look", "after the look", "before the manifest", "after the manifest"] {
            for (others, compact) in [(1, false), (2, true), (40, true)] {
                for again in [false, true] {
                    jobs.push(Box::new(move || {
                        let (bucket, node, a) = first(refresh);
                        let n = a.current_txid();
                        let w = a.open_pooled_conn().unwrap();
                        w.busy_timeout(Duration::ZERO).unwrap();
                        insert(a.conn(), "a").unwrap();
                        node.rule("put", ltx(n + 1), 1, Act::LoseAnswer);
                        a.flush().unwrap_err();
                        lease_runs_out(); // nobody else writes
                        insert(a.conn(), "x").unwrap_err(); // A claims it again, and finds its own upload

                        // The flush that finds the upload asks for the manifest twice. Let those pass.
                        let (is_there, go_on) = match moment {
                            "own upload found" => node.hold("range", ltx(n + 1), true),
                            "before the look" => node.hold("list", ltx(n + 1), false),
                            "after the look" => node.hold("list", ltx(n + 1), true),
                            at => {
                                let (there, is_there) = channel();
                                let (go_on, may_go_on) = channel();
                                node.rule("get", "manifest.json", 2, Act::Pass);
                                let act = if at == "before the manifest" { Act::HoldBefore(there, may_go_on) } else { Act::HoldAfter(there, may_go_on) };
                                node.rule("get", "manifest.json", 1, act);
                                (is_there, go_on)
                            }
                        };
                        let shared = Arc::clone(&bucket);
                        let to_a = Arc::clone(&node);
                        let reached = Arc::new(AtomicBool::new(false));
                        let seen = Arc::clone(&reached);
                        let other = std::thread::spawn(move || {
                            if is_there.recv_timeout(Duration::from_secs(3)).is_err() {
                                to_a.rules.lock().unwrap().clear();
                                return; // not on this version
                            }
                            seen.store(true, SeqCst);
                            lease_runs_out();
                            b_writes(&shared, others, compact);
                            if again {
                                let _ = insert(&w, "y");
                            }
                            go_on.send(()).unwrap();
                        });
                        let early = format!("{:?}", a.flush().map_err(|e| e.to_string()));
                        if moment == "own upload found" {
                            while !other.is_finished() {
                                std::thread::sleep(Duration::from_millis(5));
                            }
                        }
                        let wrote = write_on(&bucket, &a, "c");
                        other.join().unwrap();
                        let what = format!("s5 refresh={refresh:?} moment={moment:?} others={others} compact={compact} again={again}");
                        if !reached.load(SeqCst) {
                            return Some(format!("{what}: NEVER REACHED"));
                        }
                        let wrong = judge(&what, &bucket, &a, "c", wrote, early);
                        let rows = durable(&bucket);
                        let b_rows = rows.iter().filter(|r| r.starts_with('b')).count();
                        if b_rows != others {
                            println!("\nRESULT {what}: B LOST ROWS");
                            return Some(format!("{what}: B lost rows, {b_rows} of {others}"));
                        }
                        wrong
                    }));
                }
            }
        }
    }
    at_once(jobs);
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Why {
    /// Its own upload is found, and nobody else has written.
    OwnUpload,
    /// The same, and the next look for others gets one 503.
    OwnUploadAndLookFails,
    /// Nothing in doubt, and nobody else has written. The look gets one 503.
    OnlyLookFails,
    /// Its own upload is found, and B has written on top.
    OwnUploadAndOthers,
    /// Nothing in doubt: B was faster, and the upload gets a 412.
    OrdinaryFence,
}

fn case(why: Why, readers: u64, pause_ms: u64) -> Option<String> {
    let bucket = Arc::new(Bucket::default());
    let node = Node::new(&bucket, "a");
    let mut o = S3VfsOptions::new("app");
    o.sync_mode = SyncMode::Batched;
    o.write_lease = true;
    o.write_lease_ttl_ms = TTL_MS;
    o.flush_interval_ms = 50;
    let a = S3SqliteDb::open_with_store(node.clone(), o).unwrap();
    a.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    a.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    a.flush().unwrap();
    let n = a.current_txid();
    // One upload without an answer, and then the process stands still.
    a.set_simulated_sigstop(true);
    insert(a.conn(), "a").unwrap();
    if why == Why::OnlyLookFails {
        a.flush().unwrap();
    } else if why != Why::OrdinaryFence {
        node.rule("put", ltx(n + 1), 1, Act::LoseAnswer);
        a.flush().unwrap_err();
    }
    lease_runs_out();
    if matches!(why, Why::OwnUploadAndOthers | Why::OrdinaryFence) {
        b_writes(&bucket, 1, false);
    }
    if matches!(why, Why::OwnUploadAndLookFails | Why::OnlyLookFails) {
        node.rule("list", ltx(n + 1), 1, Act::Refuse);
    }
    let stop = Arc::new(AtomicBool::new(false));
    let threads: Vec<_> = (0..readers)
        .map(|i| {
            let r = a.open_pooled_conn().unwrap();
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(7 * i));
                while !stop.load(SeqCst) {
                    if r.execute_batch("BEGIN; SELECT count(*) FROM t;").is_ok() {
                        std::thread::sleep(Duration::from_millis(30));
                    }
                    let _ = r.execute_batch("COMMIT");
                    std::thread::sleep(Duration::from_millis(pause_ms));
                }
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(60));
    a.set_simulated_sigstop(false);
    // B has written: then A has to wait until no query is open, as after any takeover.
    let waits = why == Why::OwnUploadAndOthers && readers > 0;
    a.conn().busy_timeout(Duration::from_secs(if waits { 2 } else { 15 })).unwrap();
    let t = Instant::now();
    let res = insert(a.conn(), "c");
    let took = t.elapsed().as_millis();
    let old = if res.is_ok() { bucket.others_after("a", a.current_txid()) } else { vec![] };
    stop.store(true, SeqCst);
    for t in threads {
        t.join().unwrap();
    }
    let after = insert(a.conn(), "d");
    let _ = a.flush();
    let rows = durable(&bucket);
    println!("\nRESULT s4r {why:?} readers={readers} pause_ms={pause_ms}: {res:?} after {took} ms, old state {old:?}, without queries {after:?}, rows {rows:?}");
    ((!waits && (res.is_err() || took > 1_000)) || after.is_err() || !old.is_empty()).then(|| format!("{why:?} readers={readers} pause_ms={pause_ms}: {res:?} after {took} ms, old state {old:?}, without queries {after:?}"))
}

/// As in an app, with the uploader and the lease renewals running. Every write has to come through within a second,
/// unless others have written.
/// At most four databases may wait for the uploader at once.
#[test]
fn writes_go_on_while_queries_overlap() {
    let mut cases = Vec::new();
    for why in [Why::OwnUpload, Why::OwnUploadAndLookFails, Why::OnlyLookFails, Why::OwnUploadAndOthers, Why::OrdinaryFence] {
        for (readers, pause_ms) in [(0, 0), (4, 0), (4, 15)] {
            cases.push((why, readers, pause_ms));
        }
    }
    let cases = Arc::new(Mutex::new(cases));
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let cases = Arc::clone(&cases);
            std::thread::spawn(move || {
                let mut wrong = Vec::new();
                loop {
                    let next = cases.lock().unwrap().pop();
                    let Some((why, readers, pause_ms)) = next else { return wrong };
                    wrong.extend(case(why, readers, pause_ms));
                }
            })
        })
        .collect();
    let wrong: Vec<String> = threads.into_iter().flat_map(|t| t.join().unwrap()).collect();
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong.join("\n"));
}

/// X began before A knew of B, and commits after A has found its upload. That the next write looks again doesn't stop X:
/// it has the write lock already, or has read the old state.
#[test]
fn a_transaction_from_before_does_not_commit_on_the_old_state() {
    let mut jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>> = Vec::new();
    for others in [0, 1, 3] {
        for x_does in ["has the write lock and claims the lease", "has the write lock and claims it too late", "has only read"] {
            jobs.push(Box::new(move || {
                let (bucket, node, a) = first(None);
                let n = a.current_txid();
                insert(a.conn(), "a").unwrap();
                node.rule("put", ltx(n + 1), 1, Act::LoseAnswer);
                a.flush().unwrap_err();
                let x = a.open_pooled_conn().unwrap();
                x.busy_timeout(Duration::ZERO).unwrap();
                let reads = x_does == "has only read";
                x.execute_batch(if reads { "BEGIN; SELECT count(*) FROM t" } else { "BEGIN IMMEDIATE; INSERT INTO t (v) VALUES ('x')" }).unwrap();
                lease_runs_out();
                b_writes(&bucket, others, false);
                if reads {
                    insert(a.conn(), "y").unwrap_err();
                } else if x_does == "has the write lock and claims the lease" {
                    x.execute_batch("COMMIT").unwrap_err();
                }
                let early = format!("{:?}", a.flush().map_err(|e| e.to_string()));
                let what = format!("x {x_does}, others={others}");
                for _ in 0..5 {
                    let wrote = !reads || x.execute_batch("INSERT INTO t (v) VALUES ('x')").is_ok();
                    let old = bucket.others_after("a", a.current_txid());
                    if wrote && x.execute_batch("COMMIT").is_ok() {
                        return judge(&what, &bucket, &a, "x", (1, old), early);
                    }
                }
                x.execute_batch("ROLLBACK").unwrap();
                let wrote = write_on(&bucket, &a, "c");
                let wrong = judge(&what, &bucket, &a, "c", wrote, early);
                if durable(&bucket).contains(&"x".to_string()) { Some(format!("{what}: refused, and it is there")) } else { wrong }
            }));
        }
    }
    at_once(jobs);
}

/// Nobody else has written. A write claims the lease and looks for others while A's uploads land. What it sees is only
/// A's own, so it must not lock A out, however long a query stays open. `queued`: another commit waits behind the first.
#[test]
fn a_look_that_sees_only_our_own_uploads_locks_nobody_out() {
    let mut jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>> = Vec::new();
    for queued in [false, true] {
        for upload in ["found", "ordinary"] {
            jobs.push(Box::new(move || {
                let (bucket, node, a) = first(None);
                let n = a.current_txid();
                insert(a.conn(), "a").unwrap();
                if upload == "found" {
                    node.rule("put", ltx(n + 1), 1, Act::LoseAnswer);
                    a.flush().unwrap_err();
                }
                if queued {
                    insert(a.conn(), "b").unwrap();
                }
                lease_runs_out();
                let conn = || {
                    let c = a.open_pooled_conn().unwrap();
                    c.busy_timeout(Duration::ZERO).unwrap();
                    c
                };
                let (query, x, flusher) = (conn(), conn(), conn());
                query.execute_batch("BEGIN; SELECT count(*) FROM t").unwrap();
                // The upload lands, and its answer waits. Then the look, whose answer waits too. The upload is done first.
                let (landed, answer) = node.hold(if upload == "found" { "range" } else { "put" }, ltx(n + 1), true);
                let flush = std::thread::spawn(move || flusher.execute_batch("PRAGMA litebucket_flush"));
                landed.recv_timeout(Duration::from_secs(10)).expect("the upload");
                let (looked, seen) = node.hold("list", ltx(n), true);
                let write = std::thread::spawn(move || (x.execute_batch("BEGIN IMMEDIATE").is_ok(), x));
                looked.recv_timeout(Duration::from_secs(10)).expect("the look");
                answer.send(()).unwrap();
                flush.join().unwrap().unwrap();
                seen.send(()).unwrap();
                let (first_try, x) = write.join().unwrap();
                let tries = (1..=20).find(|_| {
                    std::thread::sleep(Duration::from_millis(5));
                    first_try || x.execute_batch("BEGIN IMMEDIATE").is_ok()
                });
                let what = format!("{upload}, queued={queued}");
                println!("\nRESULT only our own, {what}: first try {first_try}, then try {tries:?}, fenced {}", a.was_fenced());
                if tries.is_none() {
                    return Some(format!("{what}: locked while a query is open, and nobody else has written"));
                }
                x.execute_batch("INSERT INTO t (v) VALUES ('x')").unwrap();
                query.execute_batch("COMMIT").unwrap();
                x.execute_batch("COMMIT").unwrap();
                a.flush().unwrap();
                let expected = 2 + usize::from(queued);
                (durable(&bucket).len() != expected).then(|| format!("{what}: rows are missing"))
            }));
        }
    }
    at_once(jobs);
}

/// A has the lease back, but has to look for others again: its look has met A's own upload, or got no answer.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Look {
    OwnUpload,
    /// To the list of commits.
    NoList,
    /// To the manifest.
    NoManifest,
}

/// Brings A there. `waits`: a commit has said OK, and can't be uploaded until `node.heal()`.
fn has_to_look_again(look: Look, waits: bool, others: usize) -> (Arc<Bucket>, Arc<Node>, S3SqliteDb) {
    let (bucket, node, a) = first(None);
    let n = a.current_txid();
    insert(a.conn(), "a").unwrap();
    if look == Look::OwnUpload {
        node.rule("put", ltx(n + 1), 1, Act::LoseAnswer);
        a.flush().unwrap_err();
    } else {
        a.flush().unwrap();
    }
    if waits {
        insert(a.conn(), "waits").unwrap();
        node.rule("put", "app/ltx/", usize::MAX, Act::Refuse);
    }
    lease_runs_out();
    b_writes(&bucket, others, false);
    match look {
        Look::OwnUpload => {}
        Look::NoList => node.rule("list", "app/ltx/", usize::MAX, Act::Refuse),
        Look::NoManifest => node.rule("get", "manifest.json", usize::MAX, Act::Refuse),
    }
    insert(a.conn(), "x").unwrap_err();
    if look == Look::OwnUpload {
        assert!(a.was_fenced(), "the look has not met the upload");
        assert_eq!(a.flush().is_err(), waits);
    }
    assert!(!a.was_fenced());
    (bucket, node, a)
}

/// A still has the lease, so it has to give it to C when C asks. In time, not only when it runs out. `a_writes`: A tries
/// all the time, but while it gets no answer, it must not ask for the lease again.
#[test]
fn others_get_the_lease_from_a_process_that_has_to_look_again() {
    let mut jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>> = Vec::new();
    for (look, others) in [(Look::OwnUpload, 0), (Look::OwnUpload, 1), (Look::NoList, 0), (Look::NoManifest, 0)] {
        for a_writes in [false, look != Look::OwnUpload] {
            jobs.push(Box::new(move || {
                let (bucket, node, a) = has_to_look_again(look, false, others);
                let c = open(&Node::new(&bucket, "c"), None);
                a.set_simulated_sigstop(false);
                let t = Instant::now();
                let (mut a_done, mut c_done) = (!a_writes, None);
                while c_done.is_none() || !a_done {
                    assert!(t.elapsed() < Duration::from_secs(20), "stuck: a {a_done}, c {c_done:?}");
                    if !a_done && insert(a.conn(), "a2").is_ok() {
                        a.flush().unwrap();
                        a_done = true;
                    }
                    if c_done.is_none() && insert(c.conn(), "c").is_ok() {
                        c.flush().unwrap();
                        c_done = Some(t.elapsed());
                        c.set_simulated_sigstop(false);
                        node.heal();
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                let what = format!("{look:?}, others={others}, a_writes={a_writes}");
                println!("\nRESULT look again, {what}: C writes after {c_done:?}");
                assert_eq!(durable(&bucket).len(), 2 + others + usize::from(a_writes));
                (c_done.unwrap() > Duration::from_millis(TTL_MS as u64 / 2)).then(|| format!("{what}: C waited {c_done:?}"))
            }));
        }
    }
    at_once(jobs);
}

/// A commit has said OK, and its upload fails for longer than the lease lasts. A keeps the lease for it, so C can't take
/// its place.
#[test]
fn a_commit_that_waits_keeps_the_lease_of_a_process_that_has_to_look_again() {
    let mut jobs: Vec<Box<dyn FnOnce() -> Option<String> + Send>> = Vec::new();
    for look in [Look::OwnUpload, Look::NoList, Look::NoManifest] {
        jobs.push(Box::new(move || {
            let (bucket, node, a) = has_to_look_again(look, true, 0);
            a.set_simulated_sigstop(false);
            std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 500));
            let c = open(&Node::new(&bucket, "c"), None);
            let t = Instant::now();
            while insert(c.conn(), "c").is_err() {
                assert!(t.elapsed() < Duration::from_secs(20), "stuck");
                if t.elapsed() > Duration::from_millis(1_000) {
                    node.heal();
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            let waited = t.elapsed();
            c.flush().unwrap();
            let (flushed, rows) = (a.flush().map_err(|e| e.to_string()), durable(&bucket));
            println!("\nRESULT a commit waits, {look:?}: C writes after {waited:?}, A's flush {flushed:?}, rows {rows:?}");
            (flushed.is_err() || rows != ["a", "waits", "c"]).then(|| format!("{look:?}: C wrote after {waited:?}, A's flush {flushed:?}, rows {rows:?}"))
        }));
    }
    at_once(jobs);
}

/// For the random orders, which wait for it often.
const SHORT_TTL_MS: i64 = 1_500;

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }
}

struct Proc {
    name: &'static str,
    node: Arc<Node>,
    db: S3SqliteDb,
    /// Said OK, and no flush has said anything about them yet: the row, and the number of pauses so far.
    open: Vec<(String, u32)>,
    saved: Vec<String>,
    lost_without_pause: Vec<String>,
}

fn start(bucket: &Arc<Bucket>, name: &'static str, refresh: Option<u64>) -> Proc {
    let node = Node::new(bucket, name);
    let mut o = S3VfsOptions::new("app");
    o.sync_mode = SyncMode::Batched;
    o.write_lease = true;
    o.write_lease_ttl_ms = SHORT_TTL_MS;
    o.flush_interval_ms = 0;
    o.retain_txids = 2;
    o.auto_refresh_on_lock = refresh.is_some();
    o.refresh_interval_ms = refresh.unwrap_or(0);
    let db = S3SqliteDb::open_with_store(node.clone(), o).unwrap();
    db.set_simulated_sigstop(true);
    db.conn().busy_timeout(Duration::ZERO).unwrap();
    Proc { name, node, db, open: vec![], saved: vec![], lost_without_pause: vec![] }
}

impl Proc {
    fn insert(&mut self, v: &str) -> bool {
        self.db.conn().execute("INSERT INTO t (v) VALUES (?1)", [v]).is_ok()
    }
    /// Whether everything is uploaded.
    fn flush(&mut self, pauses: u32) -> bool {
        match self.db.flush() {
            Ok(_) => {
                self.saved.extend(self.open.drain(..).map(|(v, _)| v));
                true
            }
            Err(litebucket_vfs::VfsError::Fenced) => {
                let now = self.open.drain(..).filter(|(_, at)| *at == pauses).map(|(v, _)| v);
                self.lost_without_pause.extend(now);
                false
            }
            Err(_) => false,
        }
    }
}

#[derive(Default)]
struct Tally {
    said_ok: usize,
    /// How many commits a cleanup has deleted.
    deleted: u64,
    found: Vec<String>,
}

fn run(seed: u64) -> Tally {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let refresh = [None, Some(0), Some(60_000)][(seed % 3) as usize];
    let bucket = Arc::new(Bucket::default());
    let first = start(&bucket, "a", refresh);
    first.db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    first.db.flush().unwrap();
    first.db.release_write_lease();
    let mut procs = vec![first, start(&bucket, "b", refresh)];
    let (mut pauses, mut tally, mut trace) = (0, Tally::default(), Vec::<String>::new());
    // Three processes, and A starts with an upload in doubt and without its lease.
    {
        procs.push(start(&bucket, "c", refresh));
        let p = &mut procs[0];
        assert!(p.insert("a-first"));
        p.open.push(("a-first".into(), 0));
        p.node.rule("put", ltx(p.db.current_txid() + 1), 1, Act::LoseAnswer);
        assert!(!p.flush(0));
        if rng.below(2) == 0 && p.insert("a-top") {
            p.open.push(("a-top".into(), 0));
        }
        std::thread::sleep(Duration::from_millis(SHORT_TTL_MS as u64 + 50));
        pauses += 1;
        trace.push("A IN DOUBT".into());
    }
    for step in 0..30 {
        let at = rng.below(procs.len() as u64) as usize;
        let p = &mut procs[at];
        match rng.below(100) {
            0..=39 => {
                let v = format!("{}{step}", p.name);
                if p.insert(&v) {
                    tally.said_ok += 1;
                    let old = bucket.others_after(p.name, p.db.current_txid());
                    trace.push(format!("{v} ok"));
                    if !old.is_empty() {
                        tally.found.push(format!("seed {seed} OK ON AN OLD STATE: {v} at {} with {old:?}: {}", p.db.current_txid(), trace.join(", ")));
                    }
                    p.open.push((v, pauses));
                } else {
                    trace.push(format!("{v} busy"));
                }
            }
            40..=59 => {
                let ok = p.flush(pauses);
                trace.push(format!("{} flush {ok}", p.name));
            }
            60..=74 => {
                let key = ltx(p.db.current_txid() + 1 + rng.below(4) / 3);
                let (act, what) = match rng.below(3) {
                    0 => (Act::LoseAnswer, "answer lost"),
                    1 => (Act::Late, "late"),
                    _ => (Act::Refuse, "refused"),
                };
                trace.push(format!("{} upload {} {what}", p.name, &key[key.len() - 6..key.len() - 4]));
                p.node.rule("put", key, 1, act);
            }
            75..=79 => {
                let op = ["get", "list", "range"][rng.below(3) as usize];
                trace.push(format!("{} next {op} 503", p.name));
                p.node.rule(op, "", 1, Act::Refuse);
            }
            80..=83 => {
                if !bucket.late.lock().unwrap().is_empty() {
                    trace.push(format!("late one lands: {}", bucket.arrive()));
                }
            }
            84..=91 => {
                std::thread::sleep(Duration::from_millis(25)); // while it goes on writing, it keeps the lease
                let handed = p.db.poll_write_lease_once();
                trace.push(format!("{} poll, handed over: {handed}", p.name));
            }
            92..=94 => {
                // A cleanup keeps the commits since the snapshot before. So it takes two, with a commit in between.
                for v in [None, Some(format!("{}{step}", p.name))] {
                    if let Some(v) = v {
                        if !p.insert(&v) {
                            break;
                        }
                        p.open.push((v, pauses));
                    }
                    if p.flush(pauses) {
                        let deleted = p.db.compact_and_gc().map(|r| r.deleted_ltx_files);
                        trace.push(format!("{} compact {deleted:?}", p.name));
                        tally.deleted += deleted.unwrap_or_default();
                    }
                }
            }
            _ => {
                std::thread::sleep(Duration::from_millis(SHORT_TTL_MS as u64 + 50));
                pauses += 1;
                trace.push("PAUSE".into());
            }
        }
    }
    // Everything works again. What is on its way lands, and everybody can write.
    for p in &procs {
        p.node.rules.lock().unwrap().clear();
    }
    while !bucket.late.lock().unwrap().is_empty() {
        bucket.arrive();
    }
    std::thread::sleep(Duration::from_millis(SHORT_TTL_MS as u64 + 50));
    pauses += 1;
    for at in 0..procs.len() {
        let t = Instant::now();
        let v = format!("{}-last", procs[at].name);
        loop {
            if procs[at].insert(&v) {
                let old = bucket.others_after(procs[at].name, procs[at].db.current_txid());
                if !old.is_empty() {
                    tally.found.push(format!("seed {seed} OK ON AN OLD STATE: {v} at the end with {old:?}: {}", trace.join(", ")));
                }
                procs[at].open.push((v.clone(), pauses));
                if procs[at].flush(pauses) {
                    break;
                }
            }
            procs[at].flush(pauses);
            for other in (0..procs.len()).filter(|other| *other != at) {
                procs[other].db.poll_write_lease_once();
            }
            if t.elapsed() > Duration::from_secs(8) {
                tally.found.push(format!("seed {seed} STUCK: {} can't write any more: {}", procs[at].name, trace.join(", ")));
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    let mut o = S3VfsOptions::new("app");
    o.sync_mode = SyncMode::Strict;
    let db = S3SqliteDb::open_with_store(Node::new(&bucket, "reader"), o).unwrap();
    let whole = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0));
    if whole.as_deref() != Ok("ok") {
        tally.found.push(format!("seed {seed} DAMAGED: {whole:?}: {}", trace.join(", ")));
    }
    let mut rows = db.conn().prepare("SELECT v FROM t").unwrap();
    let rows: Vec<String> = rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    for p in &procs {
        let missing: Vec<_> = p.saved.iter().filter(|v| !rows.contains(v)).collect();
        if !missing.is_empty() {
            tally.found.push(format!("seed {seed} LOST WITHOUT A REPORT: {missing:?}: {}", trace.join(", ")));
        }
        // The flush may have spoken of an older commit.
        let gone: Vec<_> = p.lost_without_pause.iter().filter(|v| !rows.contains(v)).collect();
        if !gone.is_empty() {
            tally.found.push(format!("seed {seed} LOST ALTHOUGH IT NEVER PAUSED: {gone:?}: {}", trace.join(", ")));
        }
    }
    tally
}

/// 1,721 orders. They sleep most of the time, so many run at once.
#[test]
fn random_orders() {
    let next = AtomicUsize::new(100_000);
    let found = Mutex::new((0, Vec::<String>::new(), 0));
    std::thread::scope(|s| {
        for _ in 0..200 {
            s.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, SeqCst) as u64;
                    if seed > 101_720 {
                        return;
                    }
                    let t = std::panic::catch_unwind(|| run(seed))
                        .unwrap_or_else(|e| Tally { found: vec![format!("seed {seed} PANIC: {:?}", e.downcast_ref::<String>())], ..Default::default() });
                    let mut all = found.lock().unwrap();
                    all.0 += t.said_ok;
                    all.2 += (t.deleted > 0) as usize;
                    all.1.extend(t.found);
                }
            });
        }
    });
    let (said_ok, found, cleaned_up) = found.into_inner().unwrap();
    println!("RESULT random orders: {said_ok} commits said OK, {} wrong, a cleanup deleted commits in {cleaned_up}", found.len());
    assert!(cleaned_up > 100, "a cleanup deleted commits in only {cleaned_up} orders");
    assert!(said_ok > 4_000 && found.is_empty(), "{said_ok} commits, {} wrong:\n{}", found.len(), found.join("\n"));
}
