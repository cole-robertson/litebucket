//! Reading a cloud branch while `shred`, `gc-branches` or `branch --force` deletes it.
//!
//! Whatever the timing, an operation either works on the whole branch or fails. It must never take
//! a half-deleted branch for a branch whose rows were deleted.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    LogicalMergeOptions, S3SqliteDb, S3VfsOptions, SnapshotManifest, branch_sqlite_prefix_with_store_ttl,
    clone_sqlite_prefix_with_store, diff_prefixes_with_store_opts, gc_expired_branches_with_store,
    merge_branch_with_store_opts, promote_branch_with_store, pull_sqlite_file_with_store,
    push_sqlite_file_with_store, shred_prefix_with_store,
};
use parking_lot::{Condvar, Mutex};
use rusqlite::{Connection, types::ValueRef};

const MAIN: &str = "app/main";
const BR: &str = "app/br";
const COPY: &str = "elsewhere/copy";
const SIBLING: &str = "elsewhere/sibling";

type Objects = BTreeMap<String, (Bytes, String)>;
type Hook = Box<dyn Fn(usize, bool) + Send + Sync>;

struct Bucket {
    objects: Mutex<Objects>,
    scope: String,
}

impl Bucket {
    fn new(objects: Objects) -> Arc<Self> {
        let scope = uuid::Uuid::new_v4().to_string();
        Arc::new(Self { objects: Mutex::new(objects), scope })
    }
    /// As in S3, the same content has the same ETag.
    fn put(&self, key: &str, body: Bytes) -> String {
        self.put_if(key, body, |_| true).unwrap()
    }
    /// Looks and writes in one step, as S3 does. Otherwise two processes can both be told that a name is theirs.
    fn put_if(&self, key: &str, body: Bytes, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut hash = DefaultHasher::new();
        body.hash(&mut hash);
        let etag = format!("\"{:x}\"", hash.finish());
        let mut objects = self.objects.lock();
        if !allowed(objects.get(key).map(|(_, e)| e.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        objects.insert(key.into(), (body, etag.clone()));
        Ok(etag)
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
        self.bucket.put_if(key, body.into(), |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.step(true);
        self.bucket.put_if(key, body.into(), |there| there == Some(etag))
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
            // What it reports has to be about the branch that it merged.
            Ok(format!("{}#{} {} {}", read(b, MAIN)?, r.rows_inserted, r.rows_updated, r.rows_deleted))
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
    /// What `shred` did up to 0.8.0: the commits before the manifest.
    OldShred,
    /// `branch --force` of main onto the branch, with main as it was at the fork, or newer and compacted.
    Branch,
    BranchNewer,
    /// Main's snapshot happens to have the txid of the old branch's last commit, and goes on after it.
    BranchSameTxid,
    /// `clone --force` of another branch from the same fork, with more commits and a later snapshot.
    Clone,
    /// It ends at the txid of the old branch's last commit.
    CloneSameTxid,
    /// `push --force` of a small file.
    Push,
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
        Killer::Clone | Killer::CloneSameTxid => drop(clone_sqlite_prefix_with_store(store, SIBLING, BR, None, None, true, None)),
        Killer::Push => {
            let path = std::env::temp_dir().join(format!("push-over-{}", uuid::Uuid::new_v4()));
            let sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'pushed');";
            Connection::open(&path).unwrap().execute_batch(sql).unwrap();
            drop(push_sqlite_file_with_store(store, BR, &path, true));
            std::fs::remove_file(&path).unwrap();
        }
        Killer::Branch | Killer::BranchNewer | Killer::BranchSameTxid => {
            drop(branch_sqlite_prefix_with_store_ttl(store, MAIN, BR, None, true, None, None, true, None));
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

/// The killer makes its first `n` writes before request `at` of the operation, and the others before
/// request `rest`, or only after it. Returns `None` when the operation has fewer requests than that.
#[allow(clippy::too_many_arguments)]
fn place(op: Op, shape: Shape, base: &(Objects, u64), want: &[String], before: &str, killer: Killer, n: usize, at: usize, rest: Option<usize>, t: &mut Tally) -> Option<()> {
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
        let via = b.view(false, Some(Box::new(move |i, write| {
            if !write && i == at {
                g3.let_through(n);
            }
            if !write && Some(i) == rest {
                g3.let_through(usize::MAX);
            }
        })));
        let got = run(op, &b, Arc::clone(&via), base.1);
        judge(op, &b, got, want, before, &format!("{op:?} {shape:?} {killer:?}: {n} writes before request {at}, the rest before {rest:?}"), t);
        let reached = via.requests.load(SeqCst) > rest.unwrap_or(at);
        gate.let_through(usize::MAX);
        reached
    });
    reached.then_some(())
}

fn judge(op: Op, b: &Arc<Bucket>, got: Result<String, String>, want: &[String], before: &str, what: &str, t: &mut Tally) {
    let main = read(b, MAIN).unwrap_or_else(|e| format!("main is unreadable: {e}"));
    let writes_main = matches!(op, Op::Merge | Op::MergeFastForward | Op::Promote);
    let right = want.iter().any(|w| w.split('#').next() == Some(&main));
    let kept = |line: &&str| before.lines().any(|b| b == *line);
    let lost = |line: &str| !main.lines().any(|m| m == line);
    if writes_main && !right && want[0].split('#').next().unwrap().lines().filter(kept).any(lost) {
        t.lost += 1;
    }
    match got {
        Ok(got) if want.contains(&got) => t.whole += 1,
        Ok(got) => t.wrong.push(format!("{what}: reported success with\n{got}")),
        Err(e) if e.starts_with("LATER") => t.broken_later += 1,
        Err(_) if main == before => t.refused += 1,
        // The operation was done, and then something else failed.
        Err(_) if right => t.whole += 1,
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
        // A branch of a database that is being deleted can come out unreadable, because its parent's
        // data is gone. Then reading it gives an error, never wrong rows.
        let branch = name.contains("Branch ");
        wrong += t.wrong.len() + t.lost + if branch { 0 } else { t.broken_later };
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
            let want = vec![want];
            let writes = {
                let v = Bucket::new(base.0.clone()).view(false, Some(Box::new(|_, _| {})));
                kill(killer, v.clone());
                v.writes.load(SeqCst)
            };
            let mut t = Tally::default();
            for n in 1..=writes {
                let mut at = n % stride;
                while place(op, shape, &base, &want, &before, killer, n, at, None, &mut t).is_some() {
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

/// The bucket and what the operation gives, once main has moved on and another branch is there.
fn before_replacement(op: Op, shape: Shape, killer: Killer) -> ((Objects, u64), Vec<String>, String) {
    let ((objects, fork), _, _) = setup(op, shape);
    let b = Bucket::new(objects);
    let branch_head = open(&b, BR).unwrap().current_txid();
    // Commits up to this txid, a snapshot, and one more commit or none.
    let grow = |prefix: &str, to: u64, one_more: bool| {
        let db = open(&b, prefix).unwrap();
        let insert = |v: &str| {
            let id = 100 + db.current_txid() as i64;
            db.conn().execute("INSERT INTO t VALUES (?1, ?2)", (id, format!("{prefix} {v}"))).unwrap();
        };
        while db.current_txid() < to {
            insert("more");
        }
        db.compact_and_gc().unwrap();
        if one_more {
            insert("last");
        }
    };
    if matches!(killer, Killer::Clone | Killer::CloneSameTxid) {
        branch_sqlite_prefix_with_store_ttl(b.store(), MAIN, SIBLING, None, false, None, None, true, None).unwrap();
    }
    match killer {
        Killer::BranchNewer => grow(MAIN, branch_head + 9, true),
        Killer::BranchSameTxid => grow(MAIN, branch_head, true),
        Killer::Clone => grow(SIBLING, branch_head + 9, true),
        Killer::CloneSameTxid => grow(SIBLING, branch_head, false),
        _ => {}
    }
    let objects = b.objects.lock().clone();
    let run_on = |b: &Arc<Bucket>| run(op, b, b.view(false, None), fork);
    let mut want = vec![run_on(&b).unwrap()];
    // What takes the place is a right answer as well, if there is one.
    let b = Bucket::new(objects.clone());
    let before = read(&b, MAIN).unwrap();
    kill(killer, b.store());
    want.extend(run_on(&b));
    ((objects, fork), want, before)
}

/// The branch is replaced while it is read: a part of it before one request, the rest before another, so
/// that the last look at the manifest finds a new one. With `RACE_FULL=1` in every possible way, otherwise
/// in every eleventh in each direction.
fn replace(op: Op) {
    let stride = if std::env::var("RACE_FULL").is_ok() { 1 } else { 11 };
    let mut out = Vec::new();
    for killer in [
        Killer::Branch, Killer::BranchNewer, Killer::BranchSameTxid, Killer::Clone, Killer::CloneSameTxid, Killer::Push,
    ] {
        for &shape in shapes(op) {
            let (base, want, before) = before_replacement(op, shape, killer);
            let writes = {
                let v = Bucket::new(base.0.clone()).view(false, Some(Box::new(|_, _| {})));
                kill(killer, v.clone());
                v.writes.load(SeqCst)
            };
            let mut t = Tally::default();
            for n in 0..=writes {
                for at in (n % stride..).step_by(stride) {
                    let mut rest = at + 1;
                    while place(op, shape, &base, &want, &before, killer, n, at, Some(rest), &mut t).is_some() {
                        rest += stride;
                    }
                    if rest == at + 1 {
                        break;
                    }
                }
            }
            out.push((format!("{op:?} {shape:?} replaced by {killer:?} ({writes} writes)"), t));
        }
    }
    report(&out);
}

#[test]
fn merge_during_a_replacement() {
    replace(Op::Merge);
}
#[test]
fn fast_forward_merge_during_a_replacement() {
    replace(Op::MergeFastForward);
}
#[test]
fn promote_during_a_replacement() {
    replace(Op::Promote);
}
#[test]
fn diff_during_a_replacement() {
    replace(Op::Diff);
}
#[test]
fn pull_during_a_replacement() {
    replace(Op::Pull);
}
#[test]
fn clone_during_a_replacement() {
    replace(Op::Clone);
}

/// `clone --force` onto a database that is there goes the way of `push --force`, so `clone` itself doesn't
/// set the life. It has to be a new one all the same, and whoever was reading has to notice.
#[test]
fn a_clone_over_a_database_starts_a_new_life() {
    let life = |b: &Arc<Bucket>, prefix: &str| {
        let manifest = b.store().get_object(&format!("{prefix}/manifest.json")).unwrap();
        serde_json::from_slice::<SnapshotManifest>(&manifest.body).unwrap().life
    };
    let clone_over = |b: &Arc<Bucket>, to: &str| {
        clone_sqlite_prefix_with_store(b.store(), SIBLING, to, None, None, true, None).unwrap();
        assert_eq!(read(b, to), read(b, SIBLING));
    };
    for shape in SHAPES {
        let ((objects, _), _, _) = before_replacement(Op::Pull, shape, Killer::Clone);
        let b = Bucket::new(objects);
        let mut lives = vec![None, life(&b, BR), life(&b, SIBLING)];
        for _ in 0..2 {
            clone_over(&b, BR);
            let now = life(&b, BR);
            assert!(!lives.contains(&now), "{shape:?}: {now:?} is not new: {lives:?}");
            lives.push(now);
        }
        // A database that an app created has none.
        let app = open(&b, COPY).unwrap();
        app.conn().execute_batch("CREATE TABLE app (id INTEGER PRIMARY KEY)").unwrap();
        app.compact_and_gc().unwrap();
        drop(app);
        assert_eq!(life(&b, COPY), None);
        clone_over(&b, COPY);
        assert!(!lives.contains(&life(&b, COPY)));

        for op in [Op::Merge, Op::Promote, Op::Diff, Op::Pull, Op::Clone] {
            if !shapes(op).contains(&shape) {
                continue;
            }
            let (base, want, _) = before_replacement(op, shape, Killer::Clone);
            let mut noticed = 0;
            for at in 1.. {
                let b = Bucket::new(base.0.clone());
                let replacing = Arc::clone(&b);
                let hook: Hook = Box::new(move |i, write| {
                    if !write && i == at {
                        kill(Killer::Clone, replacing.store());
                    }
                });
                let via = b.view(false, Some(hook));
                match run(op, &b, Arc::clone(&via), base.1) {
                    Ok(got) => assert!(want.contains(&got), "{op:?} {shape:?}, replaced before request {at}: {got}"),
                    Err(e) => noticed += usize::from(e.contains("deleted or replaced")),
                }
                if via.requests.load(SeqCst) <= at {
                    break;
                }
            }
            assert!(noticed > 0, "{op:?} {shape:?}: nobody noticed");
        }
    }
}

/// A refused clone leaves the database that was at its destination as it was. Without one, it leaves an
/// unfinished copy, and has to say so and how to go on.
#[test]
fn a_clone_that_is_refused_says_what_is_left() {
    for old_copy in [false, true] {
        let (base, _, _) = setup(Op::Clone, Shape::Tail);
        let mut refused = 0;
        for at in 0.. {
            let b = Bucket::new(base.0.clone());
            if old_copy {
                clone_sqlite_prefix_with_store(b.store(), MAIN, COPY, None, None, false, None).unwrap();
            }
            let before = read(&b, COPY);
            let replacing = Arc::clone(&b);
            let hook: Hook = Box::new(move |i, write| {
                if !write && i == at {
                    kill(Killer::Branch, replacing.store());
                }
            });
            let via = b.view(false, Some(hook));
            let cloned = clone_sqlite_prefix_with_store(Arc::clone(&via) as _, BR, COPY, None, None, old_copy, None);
            if let Err(e) = cloned.map_err(|e| e.to_string())
                && e.contains("deleted or replaced")
            {
                refused += 1;
                if old_copy {
                    assert!(e.contains("nothing was changed"), "{e}");
                    assert_eq!(read(&b, COPY), before);
                } else {
                    assert!(e.contains("unfinished copy") && e.contains("run the clone again with --force"), "{e}");
                    assert!(read(&b, COPY).is_err(), "an unfinished copy must not pass for a database");
                }
                clone_sqlite_prefix_with_store(b.store(), BR, COPY, None, None, true, None).unwrap();
                assert_eq!(read(&b, COPY), read(&b, BR));
            }
            if via.requests.load(SeqCst) <= at {
                break;
            }
        }
        assert!(refused > 0);
    }
}

/// Compactions keep the life, so they are not taken for a replacement. Neither is the first one of a
/// small database, which has no manifest before it, nor one of a branch that v0.8.0 made, without a life.
#[test]
fn a_compaction_during_a_read_is_fine() {
    a_compaction_during_a_read(|_| {});
    a_compaction_during_a_read(|objects| {
        let (manifest, _) = objects.get_mut("app/br/manifest.json").unwrap();
        let mut old: serde_json::Value = serde_json::from_slice(manifest).unwrap();
        assert!(old.as_object_mut().unwrap().remove("life").is_some());
        *manifest = serde_json::to_vec(&old).unwrap().into();
    });
}

fn a_compaction_during_a_read(change: impl Fn(&mut Objects)) {
    for op in [Op::Merge, Op::Promote, Op::Diff, Op::Pull, Op::Clone] {
        for &shape in shapes(op) {
            let (mut base, want, _) = setup(op, shape);
            change(&mut base.0);
            for at in 0.. {
                let b = Bucket::new(base.0.clone());
                let compacting = Arc::clone(&b);
                let hook: Hook = Box::new(move |i, write| {
                    if !write && i == at {
                        open(&compacting, BR).unwrap().compact_and_gc().unwrap();
                    }
                });
                let via = b.view(false, Some(hook));
                let got = run(op, &b, Arc::clone(&via), base.1);
                assert!(!matches!(&got, Err(e) if e.contains("deleted or replaced")), "{op:?} {shape:?} {at}: {got:?}");
                if let Ok(got) = got {
                    assert_eq!(got, want, "{op:?} {shape:?}, compacted before request {at}");
                }
                if via.requests.load(SeqCst) <= at {
                    break;
                }
            }
        }
    }
}

/// A process that still runs 0.8.0 deletes the manifest last, so what is gone can go unnoticed. The
/// target loses nothing by it. At worst the last commits of the branch are missing.
#[test]
fn a_shred_by_an_old_release_costs_the_target_nothing() {
    let all = placements(&[Op::Merge, Op::MergeFastForward, Op::Promote], Killer::OldShred);
    assert_eq!(all.iter().map(|(_, t)| t.lost).sum::<usize>(), 0);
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
            let bases = shapes.iter().map(|&shape| setup(op, shape));
            let bases: Vec<_> = bases.map(|(base, want, before)| (base, vec![want], before)).collect();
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
