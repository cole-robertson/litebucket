//! Reading a cloud branch while `shred` or `gc-branches` deletes it.
//!
//! Whatever the timing, an operation either works on the whole branch or fails. It must never take
//! a half-deleted branch for a branch whose rows were deleted.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    LogicalMergeOptions, S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_ttl,
    clone_sqlite_prefix_with_store, diff_prefixes_with_store_opts, gc_expired_branches_with_store,
    merge_branch_with_store_opts, promote_branch_with_store, pull_sqlite_file_with_store,
    shred_prefix_with_store,
};
use parking_lot::{Condvar, Mutex};
use rusqlite::{Connection, types::ValueRef};

const MAIN: &str = "app/main";
const BR: &str = "app/br";
/// Outside `app/`, where the test runs gc: a clone keeps the TTL of its source.
const COPY: &str = "elsewhere/copy";

type Objects = BTreeMap<String, (Bytes, String)>;
type Hook = Box<dyn Fn(usize, bool) + Send + Sync>;

struct Bucket {
    objects: Mutex<Objects>,
    seq: AtomicUsize,
    scope: String,
}

impl Bucket {
    fn new(objects: Objects) -> Arc<Self> {
        let scope = uuid::Uuid::new_v4().to_string();
        Arc::new(Self { objects: Mutex::new(objects), seq: AtomicUsize::new(1 << 30), scope })
    }
    fn put(&self, key: &str, body: Bytes) -> String {
        let etag = format!("\"{}\"", self.seq.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body, etag.clone()));
        etag
    }
    fn store(self: &Arc<Self>) -> Arc<View> {
        self.view(true, None)
    }
    fn view(self: &Arc<Self>, parallel: bool, hook: Option<Hook>) -> Arc<View> {
        Arc::new(View {
            bucket: Arc::clone(self),
            requests: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
            parallel,
            hook,
        })
    }
}

/// One client. `hook(n, false)` runs before its request `n`, `hook(n, true)` before its write `n`.
struct View {
    bucket: Arc<Bucket>,
    requests: AtomicUsize,
    writes: AtomicUsize,
    parallel: bool,
    hook: Option<Hook>,
}

impl View {
    fn step(&self, write: bool) {
        if let Some(hook) = &self.hook {
            hook(self.requests.fetch_add(1, SeqCst), false);
            if write {
                hook(self.writes.fetch_add(1, SeqCst), true);
            }
        }
    }
}

impl BlockingObjectStore for View {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.step(false);
        match self.bucket.objects.lock().get(key) {
            Some((body, etag)) => Ok(ObjectData { body: body.clone(), etag: etag.clone() }),
            None => Err(S3Error::NotFound(key.into())),
        }
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.step(true);
        Ok(self.bucket.put(key, body.into()))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.step(true);
        if self.bucket.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.bucket.put(key, body.into()))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.step(true);
        if self.bucket.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.bucket.put(key, body.into()))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.step(true);
        self.bucket.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.step(false);
        let g = self.bucket.objects.lock();
        let hits = g.range(prefix.to_string()..).take_while(|(k, _)| k.starts_with(prefix));
        Ok(hits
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
        self.parallel
    }
    fn bucket_scope(&self) -> Option<String> {
        Some(self.bucket.scope.clone())
    }
}

/// Every row of every table.
fn rows(c: &Connection) -> Result<String, String> {
    let e = |e: rusqlite::Error| e.to_string();
    let mut out = String::new();
    let mut names = c.prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY 1").map_err(e)?;
    let names: Vec<String> =
        names.query_map([], |r| r.get(0)).map_err(e)?.collect::<Result<_, _>>().map_err(e)?;
    for name in names {
        writeln!(out, "{name}").unwrap();
        let mut q = c.prepare(&format!("SELECT * FROM {name} ORDER BY 1")).map_err(e)?;
        let n = q.column_count();
        let mut rs = q.query([]).map_err(e)?;
        while let Some(r) = rs.next().map_err(e)? {
            write!(out, "{name}:").unwrap();
            for i in 0..n {
                match r.get_ref(i).map_err(e)? {
                    ValueRef::Text(t) => write!(out, " '{}'", String::from_utf8_lossy(t)).unwrap(),
                    ValueRef::Blob(b) => write!(out, " blob({})", b.len()).unwrap(),
                    v => write!(out, " {v:?}").unwrap(),
                }
            }
            out.push('\n');
        }
    }
    Ok(out)
}

fn open(b: &Arc<Bucket>, prefix: &str) -> Result<S3SqliteDb, String> {
    let mut o = S3VfsOptions::new(prefix);
    o.snapshot_chunk_pages = 4;
    o.disk_cache_bytes = 0;
    S3SqliteDb::open_with_store(b.store(), o).map_err(|e| e.to_string())
}

fn read(b: &Arc<Bucket>, prefix: &str) -> Result<String, String> {
    rows(open(b, prefix)?.conn())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Shape {
    /// Forked while main had frames after its snapshot. The branch has only added frames.
    Tail,
    /// The same, compacted halfway through its own commits.
    CompactedThenTail,
    /// The same, compacted after its last commit.
    Compacted,
    /// A small database without any snapshot, so the branch is a full copy: frames only.
    NoManifest,
}
const SHAPES: [Shape; 4] = [Shape::Tail, Shape::CompactedThenTail, Shape::Compacted, Shape::NoManifest];

/// Without `NoManifest` for merges: a merge of a full copy leaves changes out even when nobody
/// deletes anything. That is another bug, so there is no right answer to compare with.
fn shapes(op: Op) -> &'static [Shape] {
    if matches!(op, Op::Merge | Op::MergeFastForward) { &SHAPES[..3] } else { &SHAPES }
}

/// A bucket with main and a branch, and main's txid at the fork.
fn seed(shape: Shape, main_moved: bool) -> (Objects, u64) {
    let b = Bucket::new(Objects::new());
    let main = open(&b, MAIN).unwrap();
    let sql = |db: &S3SqliteDb, s: &str| db.conn().execute_batch(s).unwrap();
    sql(&main, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a'), (2, 'b');");
    if shape != Shape::NoManifest {
        sql(&main, "CREATE TABLE pad (id INTEGER PRIMARY KEY, b BLOB); INSERT INTO pad VALUES (1, zeroblob(30000));");
        sql(&main, "UPDATE t SET v = 'A' WHERE id = 1;");
        main.compact_and_gc().unwrap();
    }
    // After the snapshot and before the fork.
    sql(&main, "INSERT INTO t VALUES (3, 'c');");
    sql(&main, "CREATE TABLE late (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO late VALUES (1, 'x'), (2, 'y');");
    let fork = main.current_txid();
    branch_sqlite_prefix_with_store_ttl(b.store(), MAIN, BR, None, false, None, None, true, Some(60)).unwrap();
    let br = open(&b, BR).unwrap();
    sql(&br, "INSERT INTO t VALUES (10, 'branch 1');");
    if shape == Shape::CompactedThenTail {
        br.compact_and_gc().unwrap();
    }
    sql(&br, "INSERT INTO t VALUES (11, 'branch 2');");
    sql(&br, "UPDATE late SET v = 'branch 3' WHERE id = 2;");
    if shape == Shape::Compacted {
        br.compact_and_gc().unwrap();
    }
    drop(br);
    if main_moved {
        sql(&main, "INSERT INTO t VALUES (20, 'main later');");
    }
    drop(main);
    let objects = b.objects.lock().clone();
    (objects, fork)
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Merge,
    MergeFastForward,
    Promote,
    Diff,
    Pull,
    Branch,
    Clone,
}
const OPS: [Op; 7] = [Op::Merge, Op::MergeFastForward, Op::Promote, Op::Diff, Op::Pull, Op::Branch, Op::Clone];

/// Run `op` on the branch and return everything it produced.
fn run(op: Op, b: &Arc<Bucket>, via: Arc<View>, fork: u64) -> Result<String, String> {
    let e = |e: litebucket_vfs::VfsError| e.to_string();
    match op {
        Op::Merge | Op::MergeFastForward => {
            let o = LogicalMergeOptions::default();
            let r = merge_branch_with_store_opts(via, BR, MAIN, Some(fork), None, &o, None, None).map_err(e)?;
            assert!(r.applied, "{r:?}");
            read(b, MAIN)
        }
        Op::Promote => {
            promote_branch_with_store(via, BR, MAIN, None, false, None, None).map_err(e)?;
            read(b, MAIN)
        }
        Op::Diff => {
            let r = diff_prefixes_with_store_opts(via, MAIN, BR, None, None, true, true, 100).map_err(e)?;
            Ok(serde_json::to_string(&(r.changed_tables, r.row_diffs)).unwrap())
        }
        Op::Pull => {
            let path = std::env::temp_dir().join(format!("shred-race-{}", uuid::Uuid::new_v4()));
            let r = pull_sqlite_file_with_store(via, BR, &path, None).map_err(e);
            // It says so when there is no database at all.
            let r = r.and_then(|r| if r.txid == 0 { Err("empty".into()) } else { Ok(r) });
            let r = r.and_then(|_| rows(&Connection::open(&path).map_err(|e| e.to_string())?));
            let _ = std::fs::remove_file(&path);
            r
        }
        Op::Branch => {
            branch_sqlite_prefix_with_store_ttl(via, BR, COPY, None, false, None, None, true, None).map_err(e)?;
            read(b, COPY).map_err(|e| format!("LATER {e}"))
        }
        Op::Clone => {
            clone_sqlite_prefix_with_store(via, BR, COPY, None, None, false, None).map_err(e)?;
            read(b, COPY).map_err(|e| format!("LATER {e}"))
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Killer {
    Shred,
    Gc,
    /// What `shred` did up to 0.8.0: no marker, frames before the manifest, oldest first.
    OldShred,
}

fn kill(killer: Killer, store: Arc<View>) {
    match killer {
        Killer::Shred => drop(shred_prefix_with_store(store, BR)),
        Killer::OldShred => {
            for prefix in ["app/main/branches/", "app/br/"] {
                for o in store.list_prefix(prefix).unwrap() {
                    store.delete_object(&o.key).unwrap();
                }
            }
        }
        Killer::Gc => drop(gc_expired_branches_with_store(store, Some("app"), Some(4_000_000_000_000), false)),
    }
}

/// Holds a killer before each of its writes until it is let go.
#[derive(Default)]
struct Gate {
    /// (writes allowed, writes that the killer has reached, finished)
    state: Mutex<(usize, usize, bool)>,
    changed: Condvar,
}

impl Gate {
    fn before_write(&self, n: usize) {
        let mut g = self.state.lock();
        g.1 = n;
        self.changed.notify_all();
        while g.0 <= n {
            self.changed.wait(&mut g);
        }
    }
    fn finished(&self) {
        self.state.lock().2 = true;
        self.changed.notify_all();
    }
    /// Let `n` writes through and wait until they are done.
    fn let_through(&self, n: usize) {
        let mut g = self.state.lock();
        g.0 = n;
        self.changed.notify_all();
        while !(g.2 || g.1 >= n) {
            self.changed.wait(&mut g);
        }
    }
}

#[derive(Default, Clone)]
struct Tally {
    whole: usize,
    refused: usize,
    /// It succeeded, but what it wrote can't be read afterwards.
    broken_later: usize,
    wrong: Vec<String>,
    /// How many of those lost tables or rows of the target that the branch had not touched.
    lost: usize,
}

/// Stop the killer after its first `n` writes, at request `at` of the operation. Returns `None`
/// when the operation has fewer requests than that.
#[allow(clippy::too_many_arguments)]
fn place(op: Op, shape: Shape, base: &(Objects, u64), want: &str, before: &str, killer: Killer, n: usize, at: usize, t: &mut Tally) -> Option<()> {
    let b = Bucket::new(base.0.clone());
    let gate = Arc::new(Gate::default());
    let reached = std::thread::scope(|s| {
        let (g1, g2) = (Arc::clone(&gate), Arc::clone(&gate));
        let victim = b.view(false, Some(Box::new(move |i, write| if write { g1.before_write(i) })));
        s.spawn(move || {
            kill(killer, victim);
            g2.finished();
        });
        gate.let_through(0);
        let g3 = Arc::clone(&gate);
        let via = b.view(false, Some(Box::new(move |i, write| if !write && i == at { g3.let_through(n) })));
        let got = run(op, &b, Arc::clone(&via), base.1);
        judge(op, &b, got, want, before, &format!("{op:?} {shape:?} {killer:?}: {n} writes before request {at}"), t);
        let reached = via.requests.load(SeqCst) > at;
        gate.let_through(usize::MAX);
        reached
    });
    reached.then_some(())
}

fn judge(op: Op, b: &Arc<Bucket>, got: Result<String, String>, want: &str, before: &str, what: &str, t: &mut Tally) {
    let main = read(b, MAIN).unwrap_or_else(|e| format!("main is unreadable: {e}"));
    let writes_main = matches!(op, Op::Merge | Op::MergeFastForward | Op::Promote);
    let kept = |line: &&str| before.lines().any(|b| b == *line);
    if writes_main && want.lines().filter(kept).any(|line| !main.lines().any(|m| m == line)) {
        t.lost += 1;
    }
    match got {
        Ok(got) if got == want => t.whole += 1,
        Ok(got) => t.wrong.push(format!("{what}: reported success with\n{got}")),
        Err(e) if e.starts_with("LATER") => t.broken_later += 1,
        Err(_) if main == before => t.refused += 1,
        // The operation was done, and then something else failed.
        Err(_) if main == want => t.whole += 1,
        Err(e) => t.wrong.push(format!("{what}: failed ({e}) and left main with\n{main}")),
    }
    if !writes_main && main != before {
        t.wrong.push(format!("{what}: changed main"));
    }
}

fn setup(op: Op, shape: Shape) -> ((Objects, u64), String, String) {
    let base = seed(shape, !matches!(op, Op::MergeFastForward | Op::Promote));
    let b = Bucket::new(base.0.clone());
    let before = read(&b, MAIN).unwrap();
    let want = run(op, &b, b.view(false, None), base.1).unwrap();
    assert!(want.contains("branch 1") && want.contains("branch 2"), "{want}");
    (base, want, before)
}

fn report(tallies: &[(String, Tally)]) {
    let mut wrong = 0;
    for (name, t) in tallies {
        println!(
            "{name:<44} whole {:>5}  refused {:>5}  broken later {:>4}  WRONG {:>5}, of which lost target rows {:>5}",
            t.whole, t.refused, t.broken_later, t.wrong.len(), t.lost
        );
        if let Some(w) = t.wrong.first() {
            println!("    {}", w.replace('\n', "\n    "));
        }
        wrong += t.wrong.len() + t.broken_later + t.lost;
    }
    assert_eq!(wrong, 0, "half-deleted branches were taken for whole ones");
}

/// `RACE_FULL=1` places the operation before every request, otherwise before every fourth.
fn sweep(ops: &[Op], killer: Killer) {
    report(&placements(ops, killer));
}

fn placements(ops: &[Op], killer: Killer) -> Vec<(String, Tally)> {
    let stride = if std::env::var("RACE_FULL").is_ok() { 1 } else { 4 };
    let mut out = Vec::new();
    for &op in ops {
        for &shape in shapes(op) {
            let (base, want, before) = setup(op, shape);
            let writes = {
                let v = Bucket::new(base.0.clone()).view(false, Some(Box::new(|_, _| {})));
                kill(killer, v.clone());
                v.writes.load(SeqCst)
            };
            let mut t = Tally::default();
            for n in 1..=writes {
                let mut at = n % stride;
                while place(op, shape, &base, &want, &before, killer, n, at, &mut t).is_some() {
                    at += stride;
                }
            }
            out.push((format!("{op:?} {shape:?} {killer:?} ({writes} writes)"), t));
        }
    }
    out
}

#[test]
fn merge_in_every_gap_of_a_shred() {
    sweep(&[Op::Merge], Killer::Shred);
}
#[test]
fn fast_forward_merge_in_every_gap_of_a_shred() {
    sweep(&[Op::MergeFastForward], Killer::Shred);
}
#[test]
fn promote_in_every_gap_of_a_shred() {
    sweep(&[Op::Promote], Killer::Shred);
}
#[test]
fn diff_and_pull_in_every_gap_of_a_shred() {
    sweep(&[Op::Diff, Op::Pull], Killer::Shred);
}
#[test]
fn branch_and_clone_in_every_gap_of_a_shred() {
    sweep(&[Op::Branch, Op::Clone], Killer::Shred);
}
#[test]
fn merge_in_every_gap_of_a_gc() {
    sweep(&[Op::Merge, Op::Promote], Killer::Gc);
}

/// A process that still runs 0.8.0 deletes without a marker. One state can't be told from a healthy
/// branch: all frames after the branch's own snapshot are gone and the manifest is still there.
#[test]
fn a_shred_by_an_old_release_hides_at_most_the_frames_after_a_snapshot() {
    let mut all = Vec::new();
    for (name, mut t) in placements(&OPS, Killer::OldShred) {
        let hidden = |w: &String| name.contains("CompactedThenTail") && w.contains("branch 1") && !w.contains("branch 3");
        let known = t.wrong.iter().filter(|w| hidden(w)).count();
        t.wrong.retain(|w| !hidden(w));
        all.push((format!("{name}, {known} known"), t));
    }
    report(&all);
}

/// A bucket whose `shred` of the branch was killed after `n` requests, and whether it was over.
fn killed_shred(shape: Shape, n: usize) -> (Arc<Bucket>, u64, bool) {
    let (objects, fork) = seed(shape, true);
    let b = Bucket::new(objects);
    let dead = Arc::new(Dead { store: b.store(), left: AtomicUsize::new(n) });
    let _ = shred_prefix_with_store(dead, BR);
    let over = !b.objects.lock().keys().any(|k| k.starts_with("app/br/"));
    (b, fork, over)
}

/// Refuses every request after the first few, like a process that is gone.
struct Dead {
    store: Arc<View>,
    left: AtomicUsize,
}
impl Dead {
    fn alive(&self) -> Result<&View, S3Error> {
        if self.left.load(SeqCst) == 0 {
            return Err(S3Error::Config("killed".into()));
        }
        self.left.fetch_sub(1, SeqCst);
        Ok(&self.store)
    }
}
impl BlockingObjectStore for Dead {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.alive()?.get_object(key)
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        self.alive()?.get_range(key, start, end)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.alive()?.put_object(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.alive()?.put_if_none_match(key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.alive()?.put_if_match(key, body, etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.alive()?.delete_object(key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.alive()?.list_prefix(prefix)
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.store.metrics_snapshot()
    }
    fn reset_metrics(&self) {}
}

/// Kill `shred` after any number of requests. The branch is then whole or refused, never something in
/// between. The next `shred` and the next gc both finish the job, and the name can be used again.
#[test]
fn a_killed_shred_is_finished_by_the_next_run() {
    for shape in SHAPES {
        for n in 0.. {
            let (b, fork, over) = killed_shred(shape, n);
            let marked = b.objects.lock().get("app/br/manifest.json").is_some_and(|(m, _)| m.starts_with(b"{\"deleting\""));
            let whole = read(&Bucket::new(seed(shape, true).0), BR).unwrap();
            for op in OPS.into_iter().filter(|&op| shapes(op).contains(&shape)) {
                let copy = Bucket::new(b.objects.lock().clone());
                let before = read(&copy, MAIN).unwrap();
                let got = run(op, &copy, copy.store(), fork);
                if marked || over {
                    got.expect_err("a branch that is being deleted");
                    assert_eq!(read(&copy, MAIN).unwrap(), before);
                } else {
                    got.unwrap_or_else(|e| panic!("{shape:?} {n} {op:?}: {e}"));
                }
            }
            if !marked && !over {
                // Nothing had been touched.
                assert_eq!(read(&b, BR).unwrap(), whole);
            }
            for finish in [Killer::Shred, Killer::Gc] {
                let b = Bucket::new(b.objects.lock().clone());
                kill(finish, b.store());
                let left: Vec<String> = b.objects.lock().keys().filter(|k| k.starts_with("app/br") || k.contains("/branches/")).cloned().collect();
                // A full copy without a manifest has no TTL, so gc has no reason to touch it.
                if matches!(finish, Killer::Gc) && shape == Shape::NoManifest && !marked {
                    continue;
                }
                assert_eq!(left, Vec::<String>::new(), "{shape:?} killed after {n}, then {finish:?}");
                branch_sqlite_prefix_with_store_ttl(b.store(), MAIN, BR, None, false, None, None, true, None).unwrap();
                assert_eq!(read(&b, BR).unwrap(), read(&b, MAIN).unwrap());
                shred_prefix_with_store(b.store(), BR).unwrap();
            }
            if over {
                break;
            }
        }
    }
}

/// A process that still has the branch open, and commits and compacts, must not bring it back.
#[test]
fn a_live_writer_does_not_revive_a_branch_that_is_being_deleted() {
    for shape in SHAPES {
        let b = Bucket::new(seed(shape, true).0);
        let db = open(&b, BR).unwrap();
        // Killed right after its marker is in place.
        let v = b.store();
        let marker = (1..40)
            .find_map(|n| {
                let copy = Bucket::new(b.objects.lock().clone());
                let _ = shred_prefix_with_store(Arc::new(Dead { store: copy.store(), left: AtomicUsize::new(n) }), BR);
                let m = copy.objects.lock().get("app/br/manifest.json").cloned();
                m.filter(|(m, _)| m.starts_with(b"{\"deleting\""))
            })
            .unwrap();
        v.put_object("app/br/manifest.json", marker.0.to_vec()).unwrap();
        let _ = db.conn().execute("INSERT INTO t VALUES (99, 'too late')", []);
        assert!(db.compact_and_gc().is_err(), "{shape:?}");
        drop(db);
        assert!(b.objects.lock()["app/br/manifest.json"].0.starts_with(b"{\"deleting\""), "{shape:?}");
        assert!(open(&b, BR).is_err());
        shred_prefix_with_store(b.store(), BR).unwrap();
        assert!(!b.objects.lock().keys().any(|k| k.starts_with("app/br/")));
    }
}

/// No pauses: both simply run, with requests that take a random few microseconds.
#[test]
fn every_operation_racing_a_shred_and_a_gc() {
    let rounds: usize = std::env::var("RACE_ROUNDS").map_or(60, |n| n.parse().unwrap());
    let mut out = Vec::new();
    for op in OPS {
        for killer in [Killer::Shred, Killer::Gc] {
            let mut t = Tally::default();
            let shapes = shapes(op);
            let bases: Vec<_> = shapes.iter().map(|&shape| setup(op, shape)).collect();
            for round in 0..rounds {
                let (base, want, before) = &bases[round % bases.len()];
                let b = Bucket::new(base.0.clone());
                let slow = |salt: usize| -> Option<Hook> {
                    Some(Box::new(move |i, write| {
                        let r = (i + 1).wrapping_mul(0x9E37_79B9).wrapping_add((round + salt).wrapping_mul(0x85EB_CA6B));
                        if !write {
                            std::thread::sleep(Duration::from_micros((r >> 7) as u64 % 120));
                        }
                    }))
                };
                let got = std::thread::scope(|s| {
                    let victim = b.view(true, slow(1));
                    s.spawn(move || {
                        std::thread::sleep(Duration::from_micros((round * 1373 % 24_000) as u64));
                        kill(killer, victim)
                    });
                    run(op, &b, b.view(true, slow(2)), base.1)
                });
                judge(op, &b, got, want, before, &format!("round {round} {op:?} {:?} {killer:?}", shapes[round % bases.len()]), &mut t);
            }
            out.push((format!("race {op:?} {killer:?}"), t));
        }
    }
    report(&out);
}

/// A release that doesn't know the marker still has the branch open, compacts, and puts a manifest
/// and a chunk back at any point of the `shred`. The `shred` notices and starts over.
#[test]
fn a_shred_starts_over_when_an_old_writer_replaces_its_marker() {
    for shape in [Shape::Tail, Shape::Compacted] {
        for at in 0..60 {
            let b = Bucket::new(seed(shape, true).0);
            let manifest = b.objects.lock()["app/br/manifest.json"].0.clone();
            let b2 = Arc::clone(&b);
            let v = b.view(false, Some(Box::new(move |i, write| {
                if !write && i == at {
                    b2.put("app/br/snapshots/c00000000-00000000000000ff-abcdefabcdef.ltx", Bytes::from_static(b"chunk"));
                    b2.put("app/br/manifest.json", manifest.clone());
                }
            })));
            let rep = shred_prefix_with_store(v.clone(), BR).unwrap();
            // Written after the last look, it is reported.
            let left = b.objects.lock().keys().filter(|k| k.starts_with("app/br/")).count();
            assert_eq!(rep.remaining_objects, left);
            if v.requests.load(SeqCst) > at + 1 {
                assert_eq!(left, 0, "{shape:?}, replaced before request {at}");
            }
            assert!(!b.objects.lock().keys().any(|k| k.contains("main/branches/")) || left > 0);
        }
    }
}

/// An old `shred` that takes over a marked prefix forgets the pin on the parent. The parent's next
/// cleanup collects it, but never the pin of a branch that is just being created.
#[test]
fn the_parents_cleanup_collects_the_pin_of_a_branch_without_a_trace() {
    for (age_ms, collected) in [(0, false), (2 * 3_600_000, true)] {
        let b = Bucket::new(seed(Shape::Tail, true).0);
        b.objects.lock().retain(|k, _| !k.starts_with("app/br/"));
        let pin = b.objects.lock().keys().find(|k| k.contains("main/branches/")).unwrap().clone();
        let mut record: serde_json::Value = serde_json::from_slice(&b.objects.lock()[&pin].0).unwrap();
        record["created_at_ms"] = (record["created_at_ms"].as_i64().unwrap() - age_ms).into();
        b.put(&pin, serde_json::to_vec(&record).unwrap().into());
        let main = open(&b, MAIN).unwrap();
        main.conn().execute("INSERT INTO t VALUES (30, 'z')", []).unwrap();
        main.compact_and_gc().unwrap();
        assert_eq!(!b.objects.lock().contains_key(&pin), collected);
    }
}
