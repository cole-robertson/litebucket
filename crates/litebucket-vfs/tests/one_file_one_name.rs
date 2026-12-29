//! A cleanup deletes commits, and merging does too. Their numbers are free then. A slow process may have begun its own upload
//! for one of them long before. It is a commit that others have overtaken, so it is refused, but the bucket takes the file.
//! Until somebody deletes it, it must never be taken for the old one.
//!
//! In every test: S's upload for N hangs. W confirms its own N, goes on, and N is cleaned up. S's upload lands under the free
//! name. Then R does something. It must see every confirmed row, never S's, and what it writes must not lose any.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::disk_cache::DiskPageCache;
use litebucket_vfs::ltx::LtxHeader;
use litebucket_vfs::{
    OverlayOptions, OverlaySession, S3SqliteDb, S3VfsOptions, SyncMode, VfsError, WarmupMode, branch_sqlite_prefix_with_store_ttl,
    clone_sqlite_prefix_with_store, pull_sqlite_file_with_store,
};

/// What servers and proxies do with ETags. A healthy app must work with each of them, and none may bring S's page back.
#[derive(Clone, Copy, Debug, PartialEq)]
enum ETags {
    /// As S3 and R2: the same one in every answer and in the listing.
    Normal,
    /// MinIO and SeaweedFS: the listing spells them `&#34;…&#34;`.
    ListedDifferently,
    Missing,
    /// Another one in every answer.
    Changing,
    /// A proxy adds something to them, but not in a listing, which it doesn't understand.
    Rewritten,
}
use ETags::*;
const ALL: [ETags; 5] = [Normal, ListedDifferently, Missing, Changing, Rewritten];

struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    count: AtomicUsize,
    etags: ETags,
    /// An overlay wants to know which bucket it's from.
    name: String,
}

impl Bucket {
    fn new(etags: ETags) -> Arc<Self> {
        Arc::new(Bucket { objects: Mutex::default(), count: AtomicUsize::new(1), etags, name: uuid::Uuid::new_v4().to_string() })
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"e{}\"", self.count.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
    /// Only for commits: a manifest and the lease need theirs for `If-Match`.
    fn shown(&self, key: &str, etag: &str, listing: bool) -> String {
        match self.etags {
            _ if !key.contains("/ltx/") => etag.into(),
            Missing => String::new(),
            Changing => format!("\"c{}\"", self.count.fetch_add(1, SeqCst)),
            Rewritten if !listing => format!("W/{}-gzip\"", etag.trim_end_matches('"')),
            ListedDifferently if listing => etag.replace('"', "&#34;"),
            _ => etag.into(),
        }
    }
    fn has(&self, txid: u64) -> bool {
        self.objects.lock().unwrap().contains_key(&commit(txid))
    }
    /// v0.8.0 didn't write it down.
    fn forget_the_last_commit(&self) {
        let mut objects = self.objects.lock().unwrap();
        let (body, _) = objects.get_mut("app/manifest.json").unwrap();
        let mut manifest: serde_json::Value = serde_json::from_slice(body).unwrap();
        assert!(manifest.as_object_mut().unwrap().remove("last_ltx").is_some());
        *body = serde_json::to_vec(&manifest).unwrap().into();
    }
    /// The bucket is copied to another provider while the apps have it open.
    fn moves(&self) {
        for (_, etag) in self.objects.lock().unwrap().values_mut() {
            *etag = format!("\"moved{}\"", self.count.fetch_add(1, SeqCst));
        }
    }
}

fn commit(txid: u64) -> String {
    format!("app/ltx/{txid:016x}.ltx")
}

struct Hold {
    op: &'static str,
    key: String,
    /// The request has been served, and only its answer waits.
    served: bool,
    there: Sender<()>,
    go_on: Receiver<()>,
}

struct Gate {
    is_there: Receiver<()>,
    open: Sender<()>,
}

impl Gate {
    fn arrived(&self) {
        self.is_there.recv_timeout(LONG).expect("that request never came");
    }
    fn open(&self) {
        let _ = self.open.send(());
    }
}

const LONG: Duration = Duration::from_secs(60);

/// One process's connection to the bucket.
struct Node {
    bucket: Arc<Bucket>,
    holds: Mutex<Vec<Hold>>,
    asked: Mutex<Vec<String>>,
    /// The next upload with this name arrives, but not its answer.
    no_answer: Mutex<Option<String>>,
    /// The bucket can't delete a file with this in its name. In a request for several, the others go all the same.
    stays: Mutex<Option<String>>,
    /// It asks for several things at the same time, as a real client does.
    side_by_side: AtomicBool,
    /// Its request with this number waits, whatever it is.
    step: Mutex<Option<(usize, Hold)>>,
}

impl Node {
    fn new(bucket: &Arc<Bucket>) -> Arc<Self> {
        Arc::new(Node { bucket: Arc::clone(bucket), holds: Mutex::default(), asked: Mutex::default(), no_answer: Mutex::default(), stays: Mutex::default(), side_by_side: AtomicBool::new(false), step: Mutex::default() })
    }
    fn hold(&self, op: &'static str, key: impl Into<String>, served: bool) -> Gate {
        let ((there, is_there), (open, go_on)) = (channel(), channel());
        self.holds.lock().unwrap().push(Hold { op, key: key.into(), served, there, go_on });
        Gate { is_there, open }
    }
    /// Its request number `step` waits until the gate is open.
    fn hold_step(&self, step: usize) -> Gate {
        let ((there, is_there), (open, go_on)) = (channel(), channel());
        *self.step.lock().unwrap() = Some((step, Hold { op: "", key: String::new(), served: false, there, go_on }));
        Gate { is_there, open }
    }
    fn perform<T>(&self, op: &str, key: &str, act: impl FnOnce() -> Result<T, S3Error>) -> Result<T, S3Error> {
        let number = {
            let mut asked = self.asked.lock().unwrap();
            asked.push(format!("{op} {key}"));
            asked.len() - 1
        };
        if let Some((_, hold)) = self.step.lock().unwrap().take_if(|(step, _)| *step == number) {
            let _ = hold.there.send(());
            let _ = hold.go_on.recv_timeout(LONG);
        }
        let held = {
            let mut holds = self.holds.lock().unwrap();
            holds.iter().position(|h| h.op == op && key.contains(&h.key)).map(|at| holds.remove(at))
        };
        let Some(held) = held else { return act() };
        if held.served {
            let res = act();
            let _ = held.there.send(());
            let _ = held.go_on.recv_timeout(LONG);
            return res;
        }
        let _ = held.there.send(());
        let _ = held.go_on.recv_timeout(LONG);
        act()
    }
    fn asked(&self, what: &str) -> usize {
        self.asked.lock().unwrap().iter().filter(|r| r.contains(what)).count()
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.perform("get", key, || {
            let objects = self.bucket.objects.lock().unwrap();
            let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            Ok(ObjectData { body: body.clone(), etag: self.bucket.shown(key, etag, false) })
        })
    }
    fn get_object_if_none_match(&self, key: &str, etag: &str) -> Result<Option<ObjectData>, S3Error> {
        let found = self.perform("look", key, || {
            let objects = self.bucket.objects.lock().unwrap();
            let (body, now) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            Ok((now != etag).then(|| ObjectData { body: body.clone(), etag: now.clone() }))
        })?;
        if found.is_some() {
            self.asked.lock().unwrap().push(format!("news {key}"));
        }
        Ok(found)
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.get_range_with_etag(key, start, end_inclusive).map(|(bytes, _)| bytes)
    }
    fn get_range_with_etag(&self, key: &str, start: u64, end_inclusive: u64) -> Result<(Bytes, Option<String>), S3Error> {
        let op = if (start, end_inclusive) == (0, 63) { "header" } else { "range" };
        self.perform(op, key, || {
            let objects = self.bucket.objects.lock().unwrap();
            let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            let end = (end_inclusive as usize + 1).min(body.len());
            Ok((body.slice((start as usize).min(end)..end), Some(self.bucket.shown(key, etag, false))))
        })
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.perform("put", key, || self.bucket.put(key, body, |_| true))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = self.perform("put", key, || self.bucket.put(key, body, |there| there.is_none()))?;
        if self.no_answer.lock().unwrap().take_if(|lost| lost == key).is_some() {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "no answer".into() });
        }
        Ok(self.bucket.shown(key, &etag, false))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.perform("put", key, || self.bucket.put(key, body, |there| there == Some(etag)))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.perform("delete", key, || {
            if self.stays.lock().unwrap().as_deref().is_some_and(|stays| key.contains(stays)) {
                return Err(S3Error::Status { status: 503, key: key.into(), body: "InternalError".into() });
            }
            self.bucket.objects.lock().unwrap().remove(key);
            Ok(())
        })
    }
    fn delete_objects(&self, keys: &[String]) -> Result<(), S3Error> {
        let mut all = Ok(());
        for key in keys {
            all = all.and(self.delete_object(key));
        }
        all
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None)
    }
    fn list_prefix_after(&self, prefix: &str, after: Option<&str>) -> Result<Vec<ListedObject>, S3Error> {
        self.perform("list", prefix, || {
            let objects = self.bucket.objects.lock().unwrap();
            let found = objects.iter().filter(|(k, _)| k.starts_with(prefix) && after.is_none_or(|a| k.as_str() > a));
            Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: self.bucket.shown(k, e, true) }).collect())
        })
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn bucket_scope(&self) -> Option<String> {
        Some(self.bucket.name.clone())
    }
    fn supports_parallel_io(&self) -> bool {
        self.side_by_side.load(SeqCst)
    }
}

fn options() -> S3VfsOptions {
    let mut o = S3VfsOptions::new("app");
    o.sync_mode = SyncMode::Strict;
    o.retain_txids = 32;
    o.compact_every_txids = 0;
    o.auto_refresh_on_lock = true;
    o.refresh_interval_ms = 0;
    // Two pages per piece of a snapshot: 1 and `t`, `o` and `p`, `s` and the first one of `big`. So whoever needs the page of
    // `t` from N needs nothing else that is gone. With larger pieces it would, and that error would hide this fault.
    o.snapshot_chunk_pages = 2;
    o
}

/// With the usual size of the pieces, so that a commit of a few pages is one file.
fn ordinary() -> S3VfsOptions {
    let mut o = options();
    o.snapshot_chunk_pages = S3VfsOptions::new("app").snapshot_chunk_pages;
    o
}

fn open(node: &Arc<Node>, o: S3VfsOptions) -> S3SqliteDb {
    let db = S3SqliteDb::open_with_store(Arc::clone(node) as Arc<dyn BlockingObjectStore>, o).unwrap();
    db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
    db
}

/// It hardly keeps any page, as if the database were much larger than its cache.
fn no_cache(mut o: S3VfsOptions) -> S3VfsOptions {
    o.cache_pages = 4;
    o.warmup_mode = WarmupMode::Off;
    o.hotlist = false;
    o
}

fn insert(db: &S3SqliteDb, table: &str, row: &str) {
    let started = Instant::now();
    loop {
        match db.conn().execute(&format!("INSERT INTO {table} VALUES(NULL, ?1)"), [row]) {
            Ok(_) => return,
            Err(e) if e.to_string().contains("locked") && started.elapsed() < LONG => std::thread::sleep(Duration::from_millis(5)),
            Err(e) => panic!("{row}: {e}"),
        }
    }
}

/// `t` has its last change in N. W's later ones are in `o` and `p`, and S's in `s`: four pages.
fn rows(db: &S3SqliteDb, table: &str) -> Result<Vec<String>, String> {
    let mut stmt = db.conn().prepare(&format!("SELECT v FROM {table}")).map_err(|e| e.to_string())?;
    let rows = stmt.query_map([], |r| r.get(0)).map_err(|e| e.to_string())?;
    rows.collect::<Result<_, _>>().map_err(|e| e.to_string())
}

fn later(db: &S3SqliteDb) -> usize {
    rows(db, "o").unwrap().len() + rows(db, "p").unwrap().len()
}

struct Scene {
    bucket: Arc<Bucket>,
    w: S3SqliteDb,
    n: u64,
    commits: usize,
    upload: Gate,
    delete: Gate,
    s: Option<std::thread::JoinHandle<S3SqliteDb>>,
}

/// S has begun its upload for N. After `before_n`, W confirms its own N.
fn scene<T>(etags: ETags, days: u64, before_n: impl FnOnce(&Arc<Bucket>) -> T) -> (Scene, T) {
    let (scene, (), before) = long_scene(etags, days, |_, _| (), before_n);
    (scene, before)
}

/// `at_first`: before S comes.
fn long_scene<A, T>(
    etags: ETags,
    days: u64,
    at_first: impl FnOnce(&Arc<Bucket>, &S3SqliteDb) -> A,
    before_n: impl FnOnce(&Arc<Bucket>) -> T,
) -> (Scene, A, T) {
    let bucket = Bucket::new(etags);
    let mut o = options();
    o.retain_duration_secs = days * 86_400;
    let w = open(&Node::new(&bucket), o);
    let tables = ["t", "o", "p", "s", "big"].map(|name| format!("CREATE TABLE {name}(id INTEGER PRIMARY KEY, v);")).concat();
    w.conn().execute_batch(&format!("BEGIN; {tables}
        WITH i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 100) INSERT INTO big SELECT n, randomblob(3500) FROM i; COMMIT")).unwrap();
    insert(&w, "t", "one");
    let first = at_first(&bucket, &w);
    w.compact_and_gc().unwrap();
    let commits = later(&w);
    let node = Node::new(&bucket);
    let s = open(&node, options());
    assert_eq!(rows(&s, "t").unwrap(), ["one"]);
    let n = s.current_txid() + 1;
    let (upload, delete) = (node.hold("put", commit(n), false), node.hold("delete", commit(n), false));
    let s = std::thread::spawn(move || {
        s.conn().busy_timeout(Duration::ZERO).unwrap();
        s.conn().execute("INSERT INTO s VALUES(NULL, 'S')", []).expect_err("S's commit was overtaken");
        s
    });
    upload.arrived();
    let before = before_n(&bucket);
    insert(&w, "t", "N");
    assert_eq!(w.current_txid(), n);
    (Scene { bucket, w, n, commits, upload, delete, s: Some(s) }, first, before)
}

impl Scene {
    fn commits(&mut self, count: usize) {
        for _ in 0..count {
            self.commits += 1;
            insert(&self.w, if self.commits.is_multiple_of(2) { "o" } else { "p" }, "later");
        }
    }
    /// N is cleaned up, and S's upload lands there. S is about to delete it.
    fn lands(&self) {
        assert!(!self.bucket.has(self.n), "N is still there");
        self.upload.open();
        self.delete.arrived();
        assert!(self.bucket.has(self.n));
    }
    /// Whatever R has done: every confirmed row is in the bucket, and S's isn't.
    fn verdict(mut self, name: &str, r: &S3SqliteDb, written: &[&str]) {
        let seen = rows(r, "t");
        self.delete.open();
        drop(self.s.take().unwrap().join().unwrap());
        let end = open(&Node::new(&self.bucket), options());
        let whole: String = end.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        let there = (rows(&end, "t").unwrap(), later(&end), rows(&end, "s").unwrap());
        let t: Vec<_> = ["one", "N"].iter().chain(written).map(|s| s.to_string()).collect();
        println!("{name}: R sees {seen:?}, the bucket has {there:?}");
        assert_eq!(whole, "ok", "{name}");
        assert_eq!(seen.unwrap(), t, "{name}: R");
        assert_eq!(there, (t, self.commits, vec![]), "{name}: the bucket");
    }
}

/// R fetches the manifest, and all of it happens before R gets the listing, or one of the commits in it.
#[test]
fn an_open_whose_manifest_is_the_oldest_answer() {
    for etags in ALL {
        for (late, side_by_side) in [("the listing", false), ("the listing", true), ("a commit", false), ("a commit", true)] {
            let (mut scene, ()) = scene(etags, 0, |_| ());
            let node = Node::new(&scene.bucket);
            node.side_by_side.store(side_by_side, SeqCst);
            let held = if late == "a commit" { node.hold("range", commit(scene.n), false) } else { node.hold("list", "app/ltx/", false) };
            let node_asked = Arc::clone(&node);
            // No refresh when it reads: that would repair what the open has loaded.
            let r = std::thread::spawn(move || open(&node, S3VfsOptions { auto_refresh_on_lock: false, ..options() }));
            held.arrived();
            if side_by_side {
                while node_asked.asked("app/manifest.json") < if late == "a commit" { 2 } else { 1 } {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            // Two cleanups one commit apart. The second one deletes up to the first one's snapshot, and that is N.
            scene.w.compact_and_gc().unwrap();
            scene.commits(32);
            scene.w.compact_and_gc().unwrap();
            scene.lands();
            held.open();
            let r = r.join().unwrap();
            let loaded = r.stats().current_txid;
            assert_eq!(loaded, scene.w.current_txid(), "{etags:?}, {late} came late: R has loaded an old state, or the commit that was refused");
            assert_eq!(rows(&r, "s").unwrap(), [""; 0], "{etags:?}: R sees the commit that was refused");
            insert(&r, "t", "R");
            scene.verdict(&format!("an open, {late} came late, {etags:?}"), &r, &["R"]);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Then {
    Reads,
    Writes,
    /// Its own compaction, as a process with `compact_every` makes it in the background.
    Compacts,
    /// It only looks, and its compaction comes later, from what it has kept.
    ReadsAndCompacts,
}

/// R runs all the time and is up to date. Its index says that the page of `t` is in N, and it no longer has it in its cache.
fn a_page_from_a_name_that_was_used_again(etags: ETags, days: u64, then: Then) {
    let (mut scene, ()) = scene(etags, days, |_| ());
    let node = Node::new(&scene.bucket);
    let r = open(&node, no_cache(options()));
    r.conn().execute_batch("PRAGMA cache_size = 1").unwrap();
    for chunk in 0..3 {
        for _ in 0..40 {
            scene.commits(1);
            later(&r);
        }
        if chunk == 0 {
            r.conn().query_row("SELECT sum(length(v)) FROM big", [], |r| r.get::<_, i64>(0)).unwrap();
        }
        scene.w.compact_and_gc().unwrap();
        later(&r);
    }
    scene.lands();
    // So that R's snapshot is a newer one than W's.
    scene.commits(1);
    later(&r);
    node.asked.lock().unwrap().clear();
    let name = format!("R {then:?}, {days} days, {etags:?}");
    let asks_for_n = |node: &Node| node.asked(&format!("range {}", commit(scene.n)));
    match then {
        Then::Reads | Then::ReadsAndCompacts => drop(rows(&r, "t").unwrap()),
        Then::Writes => insert(&r, "t", "R"),
        Then::Compacts => {}
    }
    if matches!(then, Then::Compacts | Then::ReadsAndCompacts) {
        // A new snapshot, or none.
        println!("{name}: {:?}", r.compact().map(drop).map_err(|e| e.to_string()));
    }
    assert!(asks_for_n(&node) > 0, "{name}: R never read from N's file");
    scene.verdict(&name, &r, if then == Then::Writes { &["R"] } else { &[] });
}

#[test]
fn a_page_is_read_from_a_name_that_was_used_again() {
    for etags in ALL {
        for days in [0, 7] {
            a_page_from_a_name_that_was_used_again(etags, days, Then::Reads);
            a_page_from_a_name_that_was_used_again(etags, days, Then::Writes);
        }
    }
}

/// The worst place: what a compaction reads is in the next snapshot, for everybody. The wrong file is the only old one that
/// it needs here.
#[test]
fn a_compaction_reads_from_a_name_that_was_used_again() {
    for etags in ALL {
        for days in [0, 7] {
            a_page_from_a_name_that_was_used_again(etags, days, Then::Compacts);
            a_page_from_a_name_that_was_used_again(etags, days, Then::ReadsAndCompacts);
        }
    }
}

/// R is at N - 1. It lists N, and that is W's. By the time it fetches it, it is S's.
#[test]
fn a_refresh_that_fetches_a_commit_late() {
    for etags in ALL {
        for background in [false, true] {
            let (mut scene, (node, r, fetch)) = scene(etags, 0, |bucket| {
                let mut o = options();
                o.refresh_interval_ms = if background { 20 } else { 0 };
                let node = Node::new(bucket);
                let r = open(&node, o);
                // It has every page in its cache, so it asks for nothing that is gone.
                for table in ["t", "o", "p", "s"] {
                    rows(&r, table).unwrap();
                }
                // Before the commit is there: a refresh in the background that these queries have begun can start late, and would fetch it unseen.
                let fetch = node.hold("range", commit(r.current_txid() + 1), false);
                (node, r, fetch)
            });
            // In the background, it only begins once enough time has passed. The query that waited for it must be right, too: the next one
            // sees the newer snapshot.
            let looks = std::thread::spawn({
                let node = Arc::clone(&node);
                move || {
                    loop {
                        let seen = rows(&r, "s");
                        if !node.holds.lock().unwrap().iter().any(|h| h.op == "range") {
                            return (r, seen);
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
            });
            fetch.arrived();
            scene.w.compact_and_gc().unwrap();
            scene.commits(32);
            scene.w.compact_and_gc().unwrap();
            scene.lands();
            fetch.open();
            let (r, seen) = looks.join().unwrap();
            assert_eq!(seen.unwrap_or_default(), [""; 0], "{etags:?}, background {background}: one query sees the commit that was refused");
            let caught_up = Instant::now();
            while later(&r) < scene.commits {
                assert!(caught_up.elapsed() < LONG, "it never catches up");
                std::thread::sleep(Duration::from_millis(10));
            }
            assert_eq!(rows(&r, "s").unwrap(), [""; 0], "{etags:?}: R sees the commit that was refused");
            insert(&r, "t", "R");
            scene.verdict(&format!("a refresh, background {background}, {etags:?}"), &r, &["R"]);
        }
    }
}

/// R is so far behind that its own last commit has been cleaned up. So it loads all of it anew, in the background. Two cleanups come while it
/// waits for the listing, or for one of the commits in it.
#[test]
fn a_reload_in_the_background_takes_a_while() {
    for etags in ALL {
        for late in ["the listing", "a commit"] {
            let far_behind = |bucket: &Arc<Bucket>, w: &S3SqliteDb| {
                let node = Node::new(bucket);
                let r = open(&node, S3VfsOptions { refresh_interval_ms: 20, ..options() });
                for table in ["t", "o", "p", "s"] {
                    rows(&r, table).unwrap();
                }
                for _ in 0..2 {
                    (0..40).for_each(|_| insert(w, "o", "before"));
                    w.compact_and_gc().unwrap();
                }
                assert!(!bucket.has(r.current_txid()), "its own commit is still there");
                (node, r)
            };
            let (mut scene, (node, r), ()) = long_scene(etags, 0, far_behind, |_| ());
            let first = node.hold("list", "app/ltx/", false);
            let looks = std::thread::spawn({
                let all = scene.commits + 32;
                move || {
                    let (started, mut seen) = (Instant::now(), Vec::new());
                    while later(&r) < all {
                        // Also in between: the reload after this one sees the newer snapshot.
                        seen.extend(rows(&r, "s").unwrap_or_default());
                        assert!(started.elapsed() < LONG, "it never catches up");
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    (r, seen)
                }
            });
            // The listing that shows it that it's too far behind. The next one is the reload's.
            first.arrived();
            let held = if late == "a commit" { node.hold("range", commit(scene.n), false) } else { node.hold("list", "app/ltx/", false) };
            first.open();
            held.arrived();
            scene.w.compact_and_gc().unwrap();
            scene.commits(32);
            scene.w.compact_and_gc().unwrap();
            scene.lands();
            held.open();
            let (r, seen) = looks.join().unwrap();
            let name = format!("a reload in the background, {late} came late, {etags:?}");
            assert_eq!(seen, [""; 0], "{name}: R sees the commit that was refused");
            assert_eq!(rows(&r, "s").unwrap(), [""; 0], "{name}: R sees the commit that was refused");
            insert(&r, "t", "R");
            scene.verdict(&name, &r, &["R"]);
        }
    }
}

/// R is at N, and N is still there when it lists the next ones. But that is S's: W's has been cleaned up, and N + 1 with it.
/// Another slow process has uploaded its own N + 1 since. If R took that for real, it would write on it, too.
#[test]
fn a_refresh_whose_own_commit_was_cleaned_up() {
    for etags in ALL {
        for background in [false, true] {
            let (mut scene, ()) = scene(etags, 0, |_| ());
            let mut o = options();
            o.refresh_interval_ms = if background { 20 } else { 0 };
            let nodes = [Node::new(&scene.bucket), Node::new(&scene.bucket)];
            let (r, second) = (open(&nodes[0], o), open(&nodes[1], options()));
            for db in [&r, &second] {
                // They have every page in their caches, so they ask for nothing that is gone.
                for table in ["t", "o", "p", "s"] {
                    rows(db, table).unwrap();
                }
                assert_eq!(db.current_txid(), scene.n);
            }
            let next = commit(scene.n + 1);
            let (upload, delete) = (nodes[1].hold("put", &next, false), nodes[1].hold("delete", &next, false));
            let second = std::thread::spawn(move || {
                second.conn().busy_timeout(Duration::ZERO).unwrap();
                second.conn().execute("INSERT INTO s VALUES(NULL, 'S2')", []).expect_err("it was overtaken, too");
            });
            upload.arrived();
            // The second cleanup deletes up to the first one's snapshot, and that is N + 1.
            scene.commits(1);
            scene.w.compact_and_gc().unwrap();
            scene.commits(32);
            scene.w.compact_and_gc().unwrap();
            scene.lands();
            assert!(!scene.bucket.has(scene.n + 1), "N + 1 is still there");
            upload.open();
            delete.arrived();
            let started = Instant::now();
            while later(&r) < scene.commits {
                assert!(started.elapsed() < LONG, "{etags:?}: it never catches up");
                std::thread::sleep(Duration::from_millis(10));
            }
            let name = format!("its own commit was cleaned up, background {background}, {etags:?}");
            assert_eq!(rows(&r, "s").unwrap(), [""; 0], "{name}: R sees the commit that was refused");
            insert(&r, "t", "R");
            delete.open();
            second.join().unwrap();
            scene.verdict(&name, &r, &["R"]);
        }
    }
}

/// N is free, and N - 1 is still there: either the bucket couldn't delete that one, or W is a version up to v0.8.1, and has deleted N itself
/// because others were faster with a snapshot. S's upload lands on N. R is at N - 1, so N comes right after its own commit.
#[test]
fn a_refresh_beside_a_commit_that_is_still_there() {
    for etags in ALL {
        for (background, old_version) in [(false, false), (true, false), (false, true), (true, true)] {
            let (mut scene, r) = scene(etags, 0, |bucket| {
                let mut o = options();
                o.refresh_interval_ms = if background { 20 } else { 0 };
                let r = open(&Node::new(bucket), o);
                for table in ["t", "o", "p", "s"] {
                    rows(&r, table).unwrap();
                }
                r
            });
            if old_version {
                scene.commits(1);
                scene.w.compact().unwrap();
                scene.bucket.objects.lock().unwrap().remove(&commit(scene.n)).unwrap();
            } else {
                // The second cleanup deletes up to the first one's snapshot, and that is N.
                scene.w.compact_and_gc().unwrap();
                scene.commits(33);
                let node = Node::new(&scene.bucket);
                *node.stays.lock().unwrap() = Some(commit(scene.n - 1));
                let cleanup = open(&node, options()).compact_and_gc().unwrap();
                assert!(cleanup.cannot_delete.is_some(), "it could delete all of them");
            }
            scene.lands();
            assert!(scene.bucket.has(scene.n - 1));
            let started = Instant::now();
            while later(&r) < scene.commits {
                assert!(started.elapsed() < LONG, "{etags:?}: it never catches up");
                std::thread::sleep(Duration::from_millis(10));
            }
            let name = format!("N - 1 is still there, an old version {old_version}, background {background}, {etags:?}");
            assert_eq!(rows(&r, "s").unwrap(), [""; 0], "{name}: R sees the commit that was refused");
            insert(&r, "t", "R");
            scene.verdict(&name, &r, &["R"]);
        }
    }
}

/// A snapshot only knows its own last commit by its tag, and one of v0.8.0 not even that. Whoever has to take more than that one from below
/// the snapshot loads all of it anew. In each case, R sees every row.
#[test]
fn whoever_is_behind_a_snapshot_loads_it_anew() {
    for (behind, version, anew) in [(1, "now", false), (2, "now", true), (100, "now", true), (1, "v0.8.0", true)] {
        let bucket = Bucket::new(Normal);
        let w = open(&Node::new(&bucket), ordinary());
        w.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v)").unwrap();
        for _ in 0..5 {
            insert(&w, "t", "before");
        }
        let node = Node::new(&bucket);
        let mut r = open(&node, S3VfsOptions { auto_refresh_on_lock: false, ..ordinary() });
        for _ in 0..behind {
            insert(&w, "t", "after");
        }
        w.compact().unwrap();
        // One that isn't in the snapshot. It counts, whatever the snapshot says.
        insert(&w, "t", "beyond");
        if version == "v0.8.0" {
            bucket.forget_the_last_commit();
        }
        node.asked.lock().unwrap().clear();
        r.catch_up().unwrap();
        let what = format!("{behind} behind a snapshot, {version}: {:?}", node.asked.lock().unwrap());
        assert_eq!(rows(&r, "t").unwrap().len(), 6 + behind, "{what}");
        assert_eq!(node.asked("list app/ltx/"), if anew { 2 } else { 1 }, "{what}");
        // It goes on from there as usual.
        insert(&w, "t", "later");
        node.asked.lock().unwrap().clear();
        r.catch_up().unwrap();
        assert_eq!(rows(&r, "t").unwrap().len(), 7 + behind, "{what}");
        assert_eq!(node.asked("list app/ltx/"), 1, "{what}: again");
    }
}

/// A's upload for N is in the bucket, and its answer is late. W writes N + 1 on it and compacts meanwhile. So A can't tell
/// whether its own N still counts. If it deleted it, S's upload would land there, right after A's own N - 1.
#[test]
fn an_own_upload_that_counts_makes_no_room_for_another_one() {
    for etags in ALL {
        let bucket = Bucket::new(etags);
        let w = open(&Node::new(&bucket), options());
        let tables = ["t", "o", "p", "s"].map(|name| format!("CREATE TABLE {name}(id INTEGER PRIMARY KEY, v);")).concat();
        w.conn().execute_batch(&format!("BEGIN; {tables} COMMIT")).unwrap();
        insert(&w, "t", "one");
        let nodes = [Node::new(&bucket), Node::new(&bucket)];
        let (a, s) = (open(&nodes[0], options()), open(&nodes[1], options()));
        for db in [&a, &s] {
            for table in ["t", "o", "p", "s"] {
                rows(db, table).unwrap();
            }
        }
        // A knows the file of its own last commit.
        insert(&a, "t", "two");
        assert_eq!(rows(&s, "t").unwrap(), ["one", "two"]);
        let n = a.current_txid() + 1;
        let (answer, upload, delete) =
            (nodes[0].hold("put", commit(n), true), nodes[1].hold("put", commit(n), false), nodes[1].hold("delete", commit(n), false));
        let write = |db: S3SqliteDb, sql: &'static str| {
            std::thread::spawn(move || {
                db.conn().busy_timeout(Duration::ZERO).unwrap();
                let said = db.conn().execute(sql, []).map_err(|e| e.to_string());
                (db, said)
            })
        };
        let s = write(s, "INSERT INTO s VALUES(NULL, 'S')");
        upload.arrived();
        let a = write(a, "INSERT INTO t VALUES(NULL, 'A')");
        answer.arrived();
        insert(&w, "o", "later");
        assert_eq!(w.current_txid(), n + 1);
        w.compact().unwrap();
        answer.open();
        let (a, said) = a.join().unwrap();
        upload.open();
        let started = Instant::now();
        while !s.is_finished() && delete.is_there.try_recv().is_err() && started.elapsed() < LONG {
            std::thread::sleep(Duration::from_millis(5));
        }
        let name = format!("its own upload counts, {etags:?}, COMMIT said {said:?}");
        a.conn().busy_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(rows(&a, "s").unwrap(), [""; 0], "{name}: A sees the commit that was refused");
        assert_eq!(rows(&a, "t").unwrap(), ["one", "two", "A"], "{name}");
        insert(&a, "t", "R");
        delete.open();
        s.join().unwrap().1.expect_err("S was overtaken");
        let end = open(&Node::new(&bucket), options());
        let there = (rows(&end, "t").unwrap(), later(&end), rows(&end, "s").unwrap());
        println!("{name}: the bucket has {there:?}");
        assert_eq!(there, (["one", "two", "A", "R"].map(String::from).to_vec(), 1, vec![]), "{name}: the bucket");
    }
}

/// The answer to an upload is lost, so its ETag comes from the read that confirms it. That's no other file, and nothing has to be
/// asked twice later on.
#[test]
fn an_own_upload_without_an_answer_is_no_other_file() {
    for etags in ALL {
        let bucket = Bucket::new(etags);
        let node = Node::new(&bucket);
        let a = open(&node, no_cache(ordinary()));
        a.conn().execute_batch("PRAGMA cache_size = 1; CREATE TABLE t(id INTEGER PRIMARY KEY, v)").unwrap();
        for i in 0..40 {
            *node.no_answer.lock().unwrap() = Some(commit(a.current_txid() + 1));
            a.conn().execute("INSERT INTO t VALUES(NULL, zeroblob(3500))", []).unwrap();
            assert!(node.no_answer.lock().unwrap().is_none(), "{etags:?}: that upload got its answer");
            assert_eq!(rows_of_t(&a), i + 1, "{etags:?}");
        }
        let (parts, headers) = (node.asked("range app/ltx/"), node.asked("header app/ltx/"));
        for _ in 0..5 {
            assert_eq!(rows_of_t(&a), 40, "{etags:?}");
        }
        assert!(node.asked("range app/ltx/") > parts + 100, "{etags:?}: hardly anything was read from the commits' files");
        if matches!(etags, Normal | ListedDifferently | Rewritten) {
            assert_eq!(node.asked("header app/ltx/"), headers, "{etags:?}");
        }
        assert_eq!(rows_of_t(&open(&Node::new(&bucket), ordinary())), 40, "{etags:?}");
    }
}

/// Nothing goes wrong here. Whatever the ETags are like, the app works, and with normal ones it costs nothing.
#[test]
fn a_healthy_app_never_stops_because_of_an_etag() {
    for etags in ALL {
        let bucket = Bucket::new(etags);
        let mut o = options();
        o.compact_every_txids = 16;
        let w = open(&Node::new(&bucket), o.clone());
        w.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v)").unwrap();
        let node = Node::new(&bucket);
        let r = open(&node, no_cache(o));
        r.conn().execute_batch("PRAGMA cache_size = 1").unwrap();
        for i in 0..200 {
            w.conn().execute("INSERT INTO t VALUES(NULL, zeroblob(900))", []).unwrap();
            if i == 100 {
                bucket.moves();
            }
            assert_eq!(rows_of_t(&r), i + 1, "{etags:?}");
        }
        for i in 0..20 {
            insert(&r, "t", "R");
            assert_eq!(rows_of_t(&w), 201 + i, "{etags:?}");
        }
        let fresh = open(&Node::new(&bucket), options());
        assert_eq!(rows_of_t(&fresh), 220, "{etags:?}");
        println!("{etags:?}: {} parts read, {} headers to be sure", node.asked("range "), node.asked("header "));
    }
}

fn rows_of_t(db: &S3SqliteDb) -> i64 {
    db.conn().query_row("SELECT count(*) + 0 * sum(length(v)) FROM t", [], |r| r.get(0)).unwrap()
}

/// With a proxy that rewrites them, only what is compared with a listing does.
#[test]
fn with_normal_etags_no_read_costs_a_second_request() {
    for etags in [Normal, ListedDifferently, Rewritten] {
        let bucket = Bucket::new(etags);
        let w = open(&Node::new(&bucket), ordinary());
        w.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v)").unwrap();
        for _ in 0..30 {
            w.conn().execute("INSERT INTO t VALUES(NULL, zeroblob(3500))", []).unwrap();
        }
        let node = Node::new(&bucket);
        let r = open(&node, no_cache(ordinary()));
        r.conn().execute_batch("PRAGMA cache_size = 1").unwrap();
        let (before, commits) = (node.asked("header "), node.asked("range app/ltx/"));
        for _ in 0..5 {
            assert_eq!(rows_of_t(&r), 30);
        }
        assert!(node.asked("range app/ltx/") > commits + 100, "{etags:?}: hardly anything was read from the commits' files");
        assert_eq!(node.asked("header "), before, "{etags:?}");
        // A refresh asks once whether the snapshot is still the same.
        w.compact().unwrap();
        w.conn().execute("INSERT INTO t VALUES(NULL, zeroblob(3500))", []).unwrap();
        assert_eq!(rows_of_t(&r), 31);
        node.asked.lock().unwrap().clear();
        for i in 0..20 {
            w.conn().execute("INSERT INTO t VALUES(NULL, zeroblob(3500))", []).unwrap();
            assert_eq!(rows_of_t(&r), 32 + i);
        }
        let asked = ["look app/manifest.json", "news app/manifest.json", "get app/manifest.json"].map(|what| node.asked(what));
        assert_eq!(asked, if etags == Rewritten { [40, 0, 0] } else { [20, 0, 0] }, "{etags:?}");
    }
}

/// Nor when a process reads back what it has written itself: the answer to its upload has the ETag.
#[test]
fn reading_an_own_commit_costs_no_second_request() {
    for etags in [Normal, ListedDifferently] {
        for sync_mode in [SyncMode::Strict, SyncMode::Batched] {
            let node = Node::new(&Bucket::new(etags));
            let mut o = no_cache(ordinary());
            o.sync_mode = sync_mode;
            let w = open(&node, o);
            w.conn().execute_batch("PRAGMA cache_size = 1; CREATE TABLE t(id INTEGER PRIMARY KEY, v)").unwrap();
            for _ in 0..30 {
                w.conn().execute("INSERT INTO t VALUES(NULL, zeroblob(3500))", []).unwrap();
                w.flush().unwrap();
            }
            let (headers, commits) = (node.asked("header "), node.asked("range app/ltx/"));
            for _ in 0..5 {
                assert_eq!(rows_of_t(&w), 30);
            }
            let read = node.asked("range app/ltx/") - commits;
            println!("{etags:?}, {sync_mode:?}: {read} parts of its own commits read, {} headers to be sure", node.asked("header ") - headers);
            assert!(read > 100, "{etags:?}, {sync_mode:?}: hardly anything was read from the commits' files");
            assert_eq!(node.asked("header "), headers, "{etags:?}, {sync_mode:?}");
        }
    }
}

/// Y merges 64 commits into one file, and N is one of them. It has listed them, and is about to fetch N, when X's cleanup
/// deletes everything up to N. What Y fetches then is S's. The merged file is what a restore uses, for good.
#[test]
fn a_merge_fetches_a_commit_late() {
    for etags in ALL {
        let (mut scene, ()) = scene(etags, 7, |_| ());
        scene.w.compact_and_gc().unwrap(); // a snapshot at N
        // 64 are merged into one, and the last 32 stay as they are. Y has exactly 64, from txid 2 on. X has one less, because it
        // deletes N and the one before. If it merged some itself, Y would not find those, and give up for that reason.
        scene.commits(1 + 64 + 32 - scene.n as usize);
        let node = Node::new(&scene.bucket);
        let mut o = options();
        o.retain_duration_secs = 7 * 86_400;
        let y = open(&node, o);
        let fetch = node.hold("get", commit(scene.n), false);
        let merge = std::thread::spawn(move || {
            let _ = y.compact_and_gc();
        });
        fetch.arrived();
        scene.commits(1);
        // Without the 7 days. It deletes up to the last snapshot that is older than its 32 commits.
        open(&Node::new(&scene.bucket), options()).compact_and_gc().unwrap();
        scene.lands();
        fetch.open();
        merge.join().unwrap();
        let head = scene.w.current_txid();
        let mut points = 0;
        for txid in scene.n..=head {
            let mut o = options();
            o.pin_txid = Some(txid);
            let Ok(db) = S3SqliteDb::open_with_store(Node::new(&scene.bucket), o) else { continue };
            points += 1;
            assert_eq!(rows(&db, "s").unwrap(), [""; 0], "{etags:?}: at txid {txid}, the restored database has the commit that was refused");
            assert_eq!(rows(&db, "t").unwrap(), ["one", "N"], "{etags:?}: at txid {txid}");
        }
        assert!(points > 30, "only {points} points can be restored");
        let r = open(&Node::new(&scene.bucket), options());
        scene.verdict(&format!("a merge, {etags:?}, {points} points"), &r, &[]);
    }
}

/// Up to v0.8.1, R kept what it had read, so S's page is in its disk cache under the right name. That survives an update.
#[test]
fn an_old_disk_cache_brings_no_wrong_page() {
    let bucket = Bucket::new(Normal);
    let w = open(&Node::new(&bucket), ordinary());
    w.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v)").unwrap();
    // More than what an open brings along, so its pages are only read when somebody needs them.
    w.conn().execute_batch("WITH i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 100) INSERT INTO t SELECT n, zeroblob(3500) FROM i").unwrap();
    let dir = std::env::temp_dir().join(format!("litebucket-old-cache-{}", std::process::id()));
    {
        let cache = DiskPageCache::open_shared(&dir, 4096, 16 << 20, true, false).unwrap();
        let mut cache = cache.lock();
        for (key, (body, _)) in bucket.objects.lock().unwrap().iter().filter(|(key, _)| key.contains("/ltx/")) {
            let header = LtxHeader::decode(body).unwrap();
            for page in 0..header.page_count {
                let start = 64 + 4 * u64::from(header.page_count) + 4096 * u64::from(page);
                cache.insert_with_key(&format!("{key}#{:016x}", header.tag()), start, &[0x55; 4096], None);
            }
        }
        cache.persist_index();
    }
    let mut o = no_cache(ordinary());
    o.disk_cache_dir = Some(dir.clone());
    o.disk_cache_bytes = 16 << 20;
    o.disk_cache_persistent = true;
    let r = open(&Node::new(&bucket), o);
    r.conn().execute_batch("PRAGMA cache_size = 1").unwrap();
    let seen = r.conn().query_row("SELECT count(*), sum(length(v)) FROM t", [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)));
    drop(r);
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(seen.unwrap(), (100, 350_000));
}

type Copy = (&'static str, fn(Arc<Node>, u64, &std::path::Path) -> Result<(), VfsError>);

/// Everything that makes a copy. `pull` writes it to the file, and the others to the database `copy`.
const COPIES: [Copy; 8] = [
    ("pull", |node, _, file| pull_sqlite_file_with_store(node, "app", file, None).map(drop)),
    ("pull --txid", |node, n, file| pull_sqlite_file_with_store(node, "app", file, Some(n)).map(drop)),
    ("clone", |node, _, _| clone_sqlite_prefix_with_store(node, "app", "copy", None, None, false, None).map(drop)),
    ("clone --at", |node, n, _| clone_sqlite_prefix_with_store(node, "app", "copy", Some(n), None, false, None).map(drop)),
    ("clone --redact", |node, _, _| clone_sqlite_prefix_with_store(node, "app", "copy", None, Some("DELETE FROM big"), false, None).map(drop)),
    ("branch", |node, _, _| branch_sqlite_prefix_with_store_ttl(node, "app", "copy", None, false, None, None, true, None).map(drop)),
    ("branch --at", |node, n, _| branch_sqlite_prefix_with_store_ttl(node, "app", "copy", Some(n), false, None, None, true, None).map(drop)),
    ("push of an overlay", |node, _, file| {
        let source = OverlayOptions { source: "litebucket://app".into(), ..Default::default() };
        let overlay = OverlaySession::create_with_store(file.with_extension("lbo"), source, node.clone(), None)?;
        overlay.push_with_store(node, "copy", 3_600)
    }),
];

/// S's upload lands right before the first request of such a command, or before the second one, and so on until it needs no more. The copy
/// has one version of the database, or there is none. Nothing would show afterwards that it has the commit that was refused. If the bucket
/// can't delete the pieces of the old snapshot, a copy can still be made from them.
#[test]
fn no_copy_has_the_commit_that_was_refused() {
    let one = |name: &str, copy: fn(Arc<Node>, u64, &std::path::Path) -> Result<(), VfsError>, step: usize, (side_by_side, pieces_stay): (bool, bool)| {
        let (mut scene, ()) = scene(Normal, 0, |_| ());
        let node = Node::new(&scene.bucket);
        node.side_by_side.store(side_by_side, SeqCst);
        let gate = node.hold_step(step);
        let file = std::env::temp_dir().join(format!("litebucket-copy-{}", uuid::Uuid::new_v4()));
        let (n, to) = (scene.n, file.clone());
        let copies = std::thread::spawn(move || copy(node, n, &to));
        let waits = loop {
            if gate.is_there.recv_timeout(Duration::from_millis(1)).is_ok() {
                break true;
            } else if copies.is_finished() {
                break false;
            }
        };
        if waits {
            scene.w.compact_and_gc().unwrap();
            scene.commits(32);
            let cleans = Node::new(&scene.bucket);
            *cleans.stays.lock().unwrap() = pieces_stay.then(|| "app/snapshots/c".into());
            open(&cleans, options()).compact_and_gc().unwrap();
            if !scene.bucket.has(n) {
                scene.lands(); // a branch or an overlay's push has held the cleanup back otherwise
            }
            gate.open();
        }
        let what = format!("{name}, step {step}, side by side {side_by_side}, old pieces can't be deleted {pieces_stay}");
        let made = copies.join().unwrap();
        // It has copied the newest commits and starts over. What it had copied must not be in its own way.
        assert!(!matches!(made, Err(VfsError::Fenced)), "{what}: its own files stop it");
        if made.is_ok() {
            let look = |conn: &rusqlite::Connection| -> (Vec<String>, i64, i64, String) {
                let t = conn.prepare("SELECT v FROM t").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
                let number = |sql: &str| conn.query_row(sql, [], |r| r.get(0)).unwrap();
                let later = number("SELECT (SELECT count(*) FROM o) + (SELECT count(*) FROM p)");
                (t, later, number("SELECT count(*) FROM s"), conn.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap())
            };
            let (t, later, refused, whole) = if name.starts_with("pull") {
                look(&rusqlite::Connection::open(&file).unwrap())
            } else {
                let mut o = options();
                o.prefix = "copy".into();
                look(open(&Node::new(&scene.bucket), o).conn())
            };
            assert_eq!((t, refused, whole.as_str()), (vec!["one".to_string(), "N".into()], 0, "ok"), "{what}");
            assert!(later <= 32, "{what}: {later}");
        }
        scene.upload.open();
        scene.delete.open();
        drop(scene.s.take().unwrap().join().unwrap());
        for name in [file.clone(), file.with_extension("lbo")] {
            let _ = std::fs::remove_file(name);
        }
        waits
    };
    std::thread::scope(|scope| {
        for (name, copy) in COPIES {
            scope.spawn(move || {
                for how in [(false, false), (true, false), (false, true)] {
                    let steps = (0..).take_while(|step| one(name, copy, *step, how)).count();
                    assert!(steps > 5, "{name}: only {steps} steps");
                    println!("{name}, {how:?}: {steps} steps");
                }
            });
        }
    });
}
