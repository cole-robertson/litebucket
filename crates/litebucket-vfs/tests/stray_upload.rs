//! A process that is behind commits. The number it takes was used before, and cleanup has freed it. The
//! upload succeeds, the check after it fails, or deleting it again does, and it stays in the bucket.
//! Nobody may ever load it as the commit that had that number.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use rusqlite::Connection;

#[derive(Default)]
struct Bucket {
    prefix: String,
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    etags: AtomicUsize,
    /// What fails for the process that is behind: "manifest", "delete", or nothing.
    failing: Mutex<&'static str>,
    /// What the follower asks for.
    asked: Mutex<Vec<String>>,
    /// Runs its cleanup before the follower's n-th request.
    cleaner: Mutex<Option<(usize, S3SqliteDb)>>,
}

#[derive(Clone, Copy, PartialEq)]
enum Who {
    Behind,
    Follower,
    Other,
}

struct Node {
    bucket: Arc<Bucket>,
    who: Who,
}

impl Node {
    fn ask(&self, what: &str, key: &str) -> Result<(), S3Error> {
        if self.who == Who::Follower {
            let name = key.rsplit('/').next().unwrap();
            self.bucket.asked.lock().unwrap().push(format!("{what} {name}"));
            let mut cleaner = self.bucket.cleaner.lock().unwrap();
            match &mut *cleaner {
                Some((0, _)) => {
                    let db = cleaner.take().unwrap().1;
                    db.compact_and_gc().unwrap();
                    // The first one keeps every commit since the snapshot before. With no days to keep, this deletes those too.
                    insert(db.conn(), "cleaner", 99, 1).unwrap();
                    db.compact_and_gc().unwrap();
                }
                Some((n, _)) => *n -= 1,
                None => {}
            }
        }
        let failing = *self.bucket.failing.lock().unwrap();
        let fails = failing == what || (failing == "manifest" && what == "get" && key.ends_with("manifest.json"));
        if self.who == Who::Behind && fails {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "slow down".into() });
        }
        Ok(())
    }
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        self.ask("put", key)?;
        let mut objects = self.bucket.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.bucket.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body, etag.clone()));
        Ok(etag)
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
        Ok(ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.get_range_with_etag(key, start, end_inclusive).map(|(bytes, _)| bytes)
    }
    fn get_range_with_etag(&self, key: &str, start: u64, end_inclusive: u64) -> Result<(Bytes, Option<String>), S3Error> {
        let ObjectData { body, etag } = self.get_object(key)?;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok((body.slice((start as usize).min(end)..end), Some(etag)))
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
    /// Overlays only start from a bucket that they would know again.
    fn bucket_scope(&self) -> Option<String> {
        Some(format!("{} {}", std::process::id(), self.bucket.prefix))
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

impl Bucket {
    fn has_commit(&self, txid: u64) -> bool {
        self.objects.lock().unwrap().contains_key(&format!("{}/ltx/{txid:016x}.ltx", self.prefix))
    }
}

fn bucket() -> Arc<Bucket> {
    static MERGE_SOON: Once = Once::new();
    // With days of retention, cleanup merges the commits of five minutes into one upload once they are
    // five minutes old, and those of an hour after an hour. Here: of one second and of eight, at once.
    // SAFETY: before any other thread of ours starts.
    MERGE_SOON.call_once(|| unsafe {
        std::env::set_var("LITEBUCKET_L1_BUCKET_SECS", "1");
        std::env::set_var("LITEBUCKET_L1_MIN_AGE_SECS", "0");
        std::env::set_var("LITEBUCKET_L2_BUCKET_SECS", "8");
        std::env::set_var("LITEBUCKET_L2_MIN_AGE_SECS", "0");
    });
    static BUCKETS: AtomicUsize = AtomicUsize::new(0);
    Arc::new(Bucket { prefix: format!("stray{}", BUCKETS.fetch_add(1, SeqCst)), ..Default::default() })
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Mode {
    batched: bool,
    lease: bool,
    retain_days: u64,
}

const STRICT: Mode = Mode { batched: false, lease: false, retain_days: 0 };

fn open(bucket: &Arc<Bucket>, who: Who, mode: Mode, set: impl FnOnce(&mut S3VfsOptions)) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(&bucket.prefix);
    if mode.batched {
        o.sync_mode = SyncMode::Batched;
        o.flush_interval_ms = 0; // the test says when
        o.auto_refresh_on_lock = true;
    }
    o.write_lease = mode.lease;
    o.write_lease_ttl_ms = 1_500;
    o.retain_duration_secs = mode.retain_days * 86_400;
    set(&mut o);
    let db = S3SqliteDb::open_with_store(Arc::new(Node { bucket: Arc::clone(bucket), who }), o).unwrap();
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    db
}

fn insert(conn: &Connection, who: &str, first: i64, count: i64) -> rusqlite::Result<usize> {
    conn.execute(
        "WITH RECURSIVE s(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM s WHERE i + 1 < ?3)
         INSERT INTO t SELECT ?2 + i * 100, ?1, hex(randomblob(100)) FROM s",
        rusqlite::params![who, first, count],
    )
}

const TABLE: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, who TEXT, v TEXT); CREATE INDEX t_who ON t(who)";

type Rows = (String, BTreeMap<String, i64>);

fn look(conn: &Connection) -> Rows {
    let ok = conn.query_row("PRAGMA integrity_check(1)", [], |r| r.get::<_, String>(0));
    let rows = conn.prepare("SELECT who, count(*) FROM t NOT INDEXED GROUP BY +who").and_then(|mut s| {
        s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect()
    });
    (ok.unwrap_or_else(|e| e.to_string()), rows.unwrap_or_default())
}

fn rows(expected: &[(&str, i64)]) -> Rows {
    ("ok".into(), expected.iter().map(|&(who, n)| (who.into(), n)).collect())
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum How {
    /// The refresh before a read. With the lease: when the next write takes it.
    NextUse,
    Background,
    Handle,
    Pragma,
}

/// Leaves a stray at the number after `behind`'s version, then looks at what everybody sees.
/// `others`: how many commits another process makes meanwhile. With days of retention, `others.0` of
/// them end up in one merged upload.
fn case(mode: Mode, failing: &'static str, others: (i64, i64), how: How) {
    let bucket = bucket();
    let refresh = move |o: &mut S3VfsOptions| {
        o.auto_refresh_on_lock = true;
        o.refresh_interval_ms = if how == How::Background { 20 } else { 0 };
    };
    let mut behind = open(&bucket, Who::Behind, mode, refresh);
    behind.conn().execute_batch(TABLE).unwrap();
    insert(behind.conn(), "seed", 0, 300).unwrap();
    behind.flush().unwrap();
    // Just as far behind, but knows nothing of the stray.
    let mut unaware = open(&bucket, Who::Other, STRICT, |o| o.auto_refresh_on_lock = false);

    // A long transaction, or a process that is frozen with a commit in memory.
    if mode.batched {
        insert(behind.conn(), "lost", 1, 40).unwrap();
        behind.set_simulated_sigstop(true);
        std::thread::sleep(Duration::from_millis(if mode.lease { 1_700 } else { 0 }));
    } else {
        behind.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
        insert(behind.conn(), "lost", 1, 40).unwrap();
    }
    let other = open(&bucket, Who::Other, mode, |_| ());
    let commit = |i: i64| {
        insert(other.conn(), "other", 2 + i * 1_000_000, 20).unwrap();
        other.flush().unwrap();
        if i == 0 && mode.retain_days == 0 {
            other.compact().unwrap(); // a cleanup keeps the commits since the snapshot before
        }
    };
    if mode.retain_days > 0 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().subsec_millis() as u64;
        std::thread::sleep(Duration::from_millis(1_010 - now));
        (0..others.0).for_each(commit);
        std::thread::sleep(Duration::from_millis(1_100));
    } else {
        (0..others.0).for_each(commit);
    }
    (others.0..others.0 + others.1).for_each(commit);
    other.compact_and_gc().unwrap();
    let free = !bucket.has_commit(behind.current_txid() + 1);
    assert!(mode.retain_days > 0 || free == (others.0 > 32), "{mode:?}, {others:?} others: free is {free}");
    other.release_write_lease();
    drop(other);

    *bucket.failing.lock().unwrap() = failing;
    if mode.batched {
        behind.set_simulated_sigstop(false);
        behind.flush().unwrap_err();
    } else {
        behind.conn().execute_batch("COMMIT").unwrap_err();
        let _ = behind.conn().execute_batch("ROLLBACK");
    }
    *bucket.failing.lock().unwrap() = "";
    let _ = behind.flush(); // batched: tries again, and learns that the commit is lost

    match how {
        How::NextUse => {}
        How::Background => {
            for _ in 0..20 {
                let _ = look(behind.conn());
                std::thread::sleep(Duration::from_millis(25));
            }
        }
        How::Handle => drop(behind.catch_up().unwrap()),
        How::Pragma => behind.conn().execute_batch("PRAGMA litebucket_catch_up").unwrap(),
    }
    let theirs = (others.0 + others.1) * 20;
    let case = format!("{mode:?}, {failing} fails, {others:?} others, {how:?}");
    if !(mode.lease && how == How::NextUse) {
        assert_eq!(look(behind.conn()), rows(&[("other", theirs), ("seed", 300)]), "{case}: its own copy");
    }
    // Rewrites the pages that a stray would have left wrong.
    insert(behind.conn(), "next", 3, 290).unwrap();
    behind.flush().unwrap();
    let everything = rows(&[("next", 290), ("other", theirs), ("seed", 300)]);
    assert_eq!(look(open(&bucket, Who::Other, STRICT, |_| ()).conn()), everything, "{case}: the bucket");
    unaware.catch_up().unwrap();
    assert_eq!(look(unaware.conn()), everything, "{case}: a process that never knew");
}

/// All at once, each with its own bucket. Says every case that failed, not only the first.
fn cases(all: Vec<(Mode, &'static str, (i64, i64), How)>) {
    let failed: Vec<String> = std::thread::scope(|s| {
        let running: Vec<_> = all.into_iter().map(|(m, f, o, h)| s.spawn(move || case(m, f, o, h))).collect();
        let ended = running.into_iter().filter_map(|t| t.join().err());
        ended.map(|e| e.downcast_ref::<String>().cloned().unwrap_or_else(|| "panicked".into())).collect()
    });
    assert!(failed.is_empty(), "{} cases failed:\n{}", failed.len(), failed.join("\n"));
}

const EVERY_WAY: [How; 4] = [How::NextUse, How::Background, How::Handle, How::Pragma];

/// Every option at its default: 32 commits are kept, so the number is free at exactly 33 behind.
#[test]
fn strict() {
    let mut all = vec![(STRICT, "delete", (32, 0), How::Handle), (STRICT, "delete", (34, 0), How::Handle)];
    for how in EVERY_WAY {
        all.push((STRICT, "manifest", (33, 0), how));
        all.push((STRICT, "delete", (33, 0), how));
    }
    cases(all);
}

#[test]
fn batched_with_and_without_the_lease() {
    let mut all = Vec::new();
    for lease in [false, true] {
        for how in EVERY_WAY {
            let mode = Mode { batched: true, lease, retain_days: 0 };
            all.push((mode, "manifest", (33, 0), how));
            all.push((mode, "delete", (33, 0), how));
        }
    }
    cases(all);
}

/// Laravel's default. The number is free once cleanup has merged it into a bigger upload.
#[test]
fn seven_days_of_retention() {
    let mut all = Vec::new();
    for how in EVERY_WAY {
        for before in [1, 2, 3] {
            all.push((Mode { retain_days: 7, ..STRICT }, "delete", (before, 40), how));
        }
        all.push((Mode { retain_days: 7, ..STRICT }, "manifest", (2, 40), how));
        all.push((Mode { batched: true, lease: true, retain_days: 7 }, "delete", (2, 40), how));
    }
    cases(all);
}

/// The process opened the database when there was nothing in it.
#[test]
fn the_first_number_of_all() {
    let bucket = bucket();
    let mut behind = open(&bucket, Who::Behind, STRICT, |o| o.auto_refresh_on_lock = false);
    behind.conn().execute_batch("BEGIN IMMEDIATE; CREATE TABLE lost(x); CREATE TABLE gone(x)").unwrap();
    let other = open(&bucket, Who::Other, STRICT, |_| ());
    // `once` is written in the first commit and never again, so only that commit has its pages.
    let once = "CREATE TABLE once AS WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 90) \
                SELECT i, hex(randomblob(500)) AS v FROM s";
    other.conn().execute_batch(&format!("BEGIN; {once}; {TABLE}; COMMIT")).unwrap();
    other.compact().unwrap(); // a cleanup keeps the commits since the snapshot before
    for i in 0..32 {
        insert(other.conn(), "other", i * 1_000_000, 20).unwrap();
    }
    other.compact_and_gc().unwrap();
    assert!(!bucket.has_commit(1), "the number is not free");
    *bucket.failing.lock().unwrap() = "delete";
    behind.conn().execute_batch("COMMIT").unwrap_err();
    let _ = behind.conn().execute_batch("ROLLBACK");
    *bucket.failing.lock().unwrap() = "";
    behind.catch_up().unwrap();
    assert_eq!(look(behind.conn()), rows(&[("other", 640)]));
    let once: i64 = behind.conn().query_row("SELECT count(*) FROM once WHERE length(v) = 1000", [], |r| r.get(0)).unwrap();
    assert_eq!(once, 90);
}

/// A stray from an older release: a new process never loads it, and the next cleanup removes it.
#[test]
fn a_stray_that_is_already_there() {
    let bucket = bucket();
    let other = open(&bucket, Who::Other, STRICT, |_| ());
    other.conn().execute_batch(TABLE).unwrap();
    for i in 0..40 {
        insert(other.conn(), "other", i * 1_000_000, 20).unwrap();
        if i == 0 {
            other.compact().unwrap(); // a cleanup keeps the commits since the snapshot before
        }
    }
    other.compact_and_gc().unwrap();
    let numbers = || -> Vec<String> {
        let objects = bucket.objects.lock().unwrap();
        objects.keys().filter_map(|k| k.split("/ltx/").nth(1)).map(String::from).collect()
    };
    let first = u64::from_str_radix(&numbers()[0][..16], 16).unwrap();
    assert!(first > 1, "nothing was cleaned up");
    let stray = format!("{:016x}.ltx", first - 1);
    {
        let mut objects = bucket.objects.lock().unwrap();
        let some_commit = objects.iter().find(|(k, _)| k.contains("/ltx/")).unwrap().1.clone();
        objects.insert(format!("{}/ltx/{stray}", bucket.prefix), some_commit);
    }
    assert_eq!(look(open(&bucket, Who::Other, STRICT, |_| ()).conn()), rows(&[("other", 800)]));
    insert(other.conn(), "more", 1, 5).unwrap();
    other.compact_and_gc().unwrap();
    assert!(!numbers().contains(&stray), "still there: {:?}", numbers());
}

/// Whoever keeps up never loads anything anew, also across a cleanup: one listing and one download per commit, and a look at the manifest.
#[test]
fn keeping_up_costs_three_requests() {
    let bucket = bucket();
    let other = open(&bucket, Who::Other, STRICT, |o| o.retain_txids = 4);
    other.conn().execute_batch(TABLE).unwrap();
    let mut follower = open(&bucket, Who::Follower, STRICT, |o| o.auto_refresh_on_lock = false);
    for i in 0..30 {
        insert(other.conn(), "other", i * 1_000_000, 20).unwrap();
        if i % 5 == 4 {
            other.compact_and_gc().unwrap();
        }
        bucket.asked.lock().unwrap().clear();
        assert_eq!(follower.catch_up().unwrap(), 1);
        let asked = std::mem::take(&mut *bucket.asked.lock().unwrap());
        assert_eq!(asked.len(), 3, "commit {i}: {asked:?}");
        assert!(asked[0].starts_with("list") && asked[1..].iter().any(|a| a.starts_with("get 0")), "commit {i}: {asked:?}");
        assert!(asked[1..].iter().any(|a| a == "get manifest.json"), "commit {i}: {asked:?}");
    }
    assert_eq!(look(follower.conn()), rows(&[("other", 600)]));
}

/// The newest version has no upload of its own, as in a new branch: one reload, and then never again.
#[test]
fn the_first_commits_in_a_new_branch() {
    let main = bucket();
    let store = |bucket: &Arc<Bucket>| Arc::new(Node { bucket: Arc::clone(bucket), who: Who::Other });
    let first = open(&main, Who::Other, STRICT, |_| ());
    first.conn().execute_batch(TABLE).unwrap();
    insert(first.conn(), "seed", 0, 300).unwrap();
    first.compact_and_gc().unwrap();
    drop(first);
    let (from, to) = (main.prefix.clone(), format!("{}-branch", main.prefix));
    litebucket_vfs::branch_sqlite_prefix_with_store_keys(store(&main), &from, &to, None, false, None, None, true).unwrap();
    let writer = open(&main, Who::Other, STRICT, |o| o.prefix = to.clone());
    let mut follower = open(&main, Who::Follower, STRICT, |o| (o.prefix, o.auto_refresh_on_lock) = (to, false));
    for i in 1..=3 {
        insert(writer.conn(), "new", i, 10).unwrap();
        main.asked.lock().unwrap().clear();
        follower.catch_up().unwrap();
        let asked = std::mem::take(&mut *main.asked.lock().unwrap());
        assert!(i == 1 || asked.len() == 3, "commit {i}: {asked:?}");
        assert_eq!(look(follower.conn()), rows(&[("new", i * 10), ("seed", 300)]), "commit {i}");
    }
}

/// Going back to an older version writes a new one on top. Whoever has the database open follows.
#[test]
fn a_restore_onto_the_same_name() {
    let bucket = bucket();
    let writer = open(&bucket, Who::Other, STRICT, |_| ());
    writer.conn().execute_batch(TABLE).unwrap();
    insert(writer.conn(), "seed", 0, 300).unwrap();
    let good = writer.current_txid();
    let mut near = open(&bucket, Who::Other, STRICT, |o| o.auto_refresh_on_lock = false);
    insert(writer.conn(), "mistake", 1, 50).unwrap();
    drop(writer);
    let store = Arc::new(Node { bucket: Arc::clone(&bucket), who: Who::Other });
    litebucket_vfs::restore_in_place_with_store(store, &bucket.prefix, good, None).unwrap();
    near.catch_up().unwrap();
    assert_eq!(look(near.conn()), rows(&[("seed", 300)]));
    insert(near.conn(), "after", 1, 5).unwrap();
    assert_eq!(look(open(&bucket, Who::Other, STRICT, |_| ()).conn()), rows(&[("after", 5), ("seed", 300)]));
}

/// Followers of every speed, while the writer commits, shrinks the database, compacts, merges and
/// cleans up. Each of them always ends up with exactly what the writer has.
#[test]
fn nothing_real_is_skipped() {
    std::thread::scope(|s| {
        for (retain_days, keep, pause) in [(0, 1, 0), (0, 3, 0), (0, 32, 0), (7, 1, 60), (7, 3, 60)] {
            s.spawn(move || {
                let bucket = bucket();
                let mode = Mode { retain_days, ..STRICT };
                let writer = open(&bucket, Who::Other, mode, |o| o.retain_txids = keep);
                writer.conn().execute_batch(TABLE).unwrap();
                let quiet = |o: &mut S3VfsOptions| o.auto_refresh_on_lock = false;
                let mut followers: Vec<_> =
                    [1, 2, 3, 7, 11, 40].map(|every| (every, open(&bucket, Who::Other, STRICT, quiet))).into();
                for i in 1..=120 {
                    let done = match i % 25 {
                        24 => writer.conn().execute("DELETE FROM t WHERE id % 3 = 0", []),
                        0 => writer.conn().execute("VACUUM", []),
                        _ => insert(writer.conn(), "w", i % 100 + i / 100 * 1_000_000, 1 + i % 40),
                    };
                    done.unwrap();
                    if i % 8 == 0 {
                        writer.compact_and_gc().unwrap();
                    }
                    for (every, follower) in &mut followers {
                        if i % *every == 0 {
                            follower.catch_up().unwrap();
                            let case = format!("{retain_days} days, {keep} kept, every {every}, commit {i}");
                            assert_eq!(look(follower.conn()), look(writer.conn()), "{case}");
                        }
                    }
                    std::thread::sleep(Duration::from_millis(pause));
                }
            });
        }
    });
}

/// A strict partition with Laravel's days of history. Batched ones look before they upload since #95,
/// but may still have strays from older releases. The history is the same.
const LARAVEL: Mode = Mode { batched: false, lease: false, retain_days: 7 };

type Row = (i64, String, String);

/// Every row, not only how many.
fn dump(conn: &Connection) -> Vec<Row> {
    let ok: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let mut stmt = conn.prepare("SELECT id, who, v FROM t ORDER BY id").unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap().map(Result::unwrap).collect()
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64
}

/// txid -> (when it was committed, every row it had)
type Versions = BTreeMap<u64, (i64, Vec<Row>)>;

fn store(bucket: &Arc<Bucket>) -> Arc<Node> {
    Arc::new(Node { bucket: Arc::clone(bucket), who: Who::Other })
}

/// What `pull` gives back for a point in time, or for now: the txid it says, and every row.
fn pull(bucket: &Arc<Bucket>, prefix: &str, txid: Option<u64>) -> Result<(u64, Vec<Row>), String> {
    static FILES: AtomicUsize = AtomicUsize::new(0);
    let name = format!("litebucket-stray-{}-{}.sqlite3", std::process::id(), FILES.fetch_add(1, SeqCst));
    let path = std::env::temp_dir().join(name);
    let report = litebucket_vfs::pull_sqlite_file_with_store(store(bucket), prefix, &path, txid);
    let got = report.map(|r| (r.txid, dump(&Connection::open(&path).unwrap()))).map_err(|e| e.to_string());
    let _ = std::fs::remove_file(path);
    got
}

/// Every point in time, in every way: exactly what was there then. `versions` begins with the first
/// commit that made the table complete.
fn every_point_is_right(bucket: &Arc<Bucket>, versions: &Versions, case: &str) {
    let history = litebucket_vfs::list_ltx_history_with_store(store(bucket), &bucket.prefix).unwrap();
    let listed: Vec<u64> = history.iter().map(|f| f.txid).filter(|t| versions.contains_key(t)).collect();
    assert!(listed.len() > 5 && listed.last() == versions.keys().last(), "{case}: {listed:?}");
    let (&first, last) = (listed.first().unwrap(), *listed.last().unwrap());
    for (&txid, (at, _)) in versions.range(first..) {
        // Inside a merged upload there are no points any more, but for snapshots that were kept since.
        let point = *listed.iter().rfind(|&&t| t <= txid).unwrap();
        match pull(bucket, &bucket.prefix, Some(txid)) {
            Ok((got, rows)) => {
                assert_eq!(got, txid, "{case}, txid {txid}");
                assert!(rows == versions[&txid].1, "{case}, txid {txid}: {} rows, not its own", rows.len());
            }
            Err(e) => {
                let last = e.split("The last one before it is txid ").nth(1).and_then(|e| e.split('.').next()?.parse().ok());
                assert!(point < txid && last.is_some_and(|t: u64| (point..txid).contains(&t)), "{case}, txid {txid}: {e}");
            }
        }
        let found = litebucket_vfs::resolve_txid_at_timestamp_with_store(store(bucket), &bucket.prefix, *at).unwrap();
        let expected = listed.iter().rfind(|t| versions[t].0 <= *at).unwrap();
        assert_eq!(found.map(|f| f.txid), Some(*expected), "{case}, at the time of {txid}");
    }
    for (n, &txid) in listed.iter().enumerate().filter(|(n, t)| n % 7 == 1 || **t == last) {
        let (clone, branch) = (format!("{}-c{n}", bucket.prefix), format!("{}-b{n}", bucket.prefix));
        litebucket_vfs::clone_sqlite_prefix_with_store(store(bucket), &bucket.prefix, &clone, Some(txid), None, true, None).unwrap();
        litebucket_vfs::branch_sqlite_prefix_with_store_keys(store(bucket), &bucket.prefix, &branch, Some(txid), true, None, None, true).unwrap();
        for copy in [&clone, &branch] {
            assert!(pull(bucket, copy, None).unwrap().1 == versions[&txid].1, "{case}: {copy} of txid {txid}");
        }
    }
}

/// A history with a stray at the number after `base`.
struct Stray {
    bucket: Arc<Bucket>,
    versions: Versions,
    base: u64,
    other: S3SqliteDb,
}

impl Stray {
    fn uploads(&self) -> Vec<String> {
        let objects = self.bucket.objects.lock().unwrap();
        let ltx = format!("{}/ltx/", self.bucket.prefix);
        objects.keys().filter_map(|k| k.strip_prefix(&ltx)).map(|k| k.trim_start_matches('0').to_string()).collect()
    }
    fn commit(&mut self, n: i64) {
        for _ in 0..n {
            let i = self.versions.len() as i64;
            insert(self.other.conn(), "other", 2 + i * 1_000_000, 20).unwrap();
            self.other.flush().unwrap();
            self.versions.insert(self.other.current_txid(), (now_ms(), dump(self.other.conn())));
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

/// `before`: how many commits of another process are merged into the upload that covers the number.
/// `lost`: how many rows the commit has that fails. Starts over if a slow machine missed a second.
fn stray(before: i64, lost: i64) -> Stray {
    (0..9).find_map(|_| try_stray(before, lost)).expect("too slow for the timing of this test")
}

fn try_stray(before: i64, lost: i64) -> Option<Stray> {
    let bucket = bucket();
    let next_second = || std::thread::sleep(Duration::from_millis(1_010 - (now_ms() % 1_000) as u64));
    // The first of eight seconds, so that both kinds of merging can be told apart.
    std::thread::sleep(Duration::from_millis(8_010 - (now_ms() % 8_000) as u64));
    let started = now_ms();
    let behind = open(&bucket, Who::Behind, LARAVEL, |o| {
        o.auto_refresh_on_lock = false;
        o.snapshot_chunk_pages = 64; // a commit of more than that is uploaded as a whole new version
    });
    behind.conn().execute_batch(TABLE).unwrap();
    insert(behind.conn(), "seed", 0, 300).unwrap();
    let base = behind.current_txid();
    let versions = Versions::from([(base, (now_ms(), dump(behind.conn())))]);
    behind.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
    insert(behind.conn(), "lost", 1, lost).unwrap();
    let other = open(&bucket, Who::Other, LARAVEL, |_| ());
    let mut stray = Stray { bucket, versions, base, other };
    next_second();
    stray.commit(before);
    next_second();
    stray.commit(40);
    stray.other.compact_and_gc().unwrap();
    let name = format!("{:x}.ltx", base + 1);
    if stray.uploads().contains(&name) {
        return None; // not merged, so not free
    }
    *stray.bucket.failing.lock().unwrap() = "delete";
    behind.conn().execute_batch("COMMIT").unwrap_err();
    *stray.bucket.failing.lock().unwrap() = "";
    assert!(stray.uploads().contains(&name), "no stray: {:?}", stray.uploads());
    (now_ms() / 8_000 == started / 8_000).then_some(stray)
}

/// A stray must not change any version of the past, and the next cleanup removes it.
#[test]
fn a_stray_changes_no_point_in_time() {
    std::thread::scope(|s| {
        for (before, lost) in [(2, 40), (3, 40), (6, 40), (3, 2_000)] {
            s.spawn(move || {
                let mut stray = stray(before, lost);
                let case = format!("{before} merged, {lost} rows lost");
                every_point_is_right(&stray.bucket, &stray.versions, &case);
                std::thread::sleep(Duration::from_millis(1_100));
                stray.commit(17);
                stray.other.compact_and_gc().unwrap();
                let name = format!("{:x}.ltx", stray.base + 1);
                assert!(!stray.uploads().contains(&name), "{case}: still there: {:?}", stray.uploads());
                every_point_is_right(&stray.bucket, &stray.versions, &format!("{case}, after a cleanup"));
            });
        }
    });
}

/// Going back to a version after the stray, onto the same name.
#[test]
fn a_restore_across_a_stray() {
    let stray = stray(3, 40);
    // On a slow machine, some of the versions after the stray are merged too, and have no point of their own.
    let history = litebucket_vfs::list_ltx_history_with_store(store(&stray.bucket), &stray.bucket.prefix).unwrap();
    let good = history.iter().map(|f| f.txid).find(|&t| t > stray.base + 4).unwrap();
    drop(stray.other);
    litebucket_vfs::restore_in_place_with_store(store(&stray.bucket), &stray.bucket.prefix, good, None).unwrap();
    assert!(pull(&stray.bucket, &stray.bucket.prefix, None).unwrap().1 == stray.versions[&good].1);
}

/// An older release has merged a stray into a bigger upload, and the original is gone. Nobody can tell
/// the versions after it, so they are an error. The others, and the current one, are still right.
#[test]
fn a_stray_that_was_merged_already() {
    let stray = stray(2, 40);
    // Older releases don't look at the merged upload that covers the stray. Out of sight, this one can't.
    let covers = format!("{}/ltx/{:016x}-l1-{:016x}.ltx", stray.bucket.prefix, stray.base + 2, stray.base + 2);
    let hidden = stray.bucket.objects.lock().unwrap().remove(&covers).expect("a merged upload");
    std::thread::sleep(Duration::from_millis(8_010 - (now_ms() % 8_000) as u64));
    stray.other.compact_and_gc().unwrap();
    stray.bucket.objects.lock().unwrap().insert(covers, hidden);
    let poisoned = format!("{0:x}-l2-{0:016x}.ltx", stray.base + 1);
    assert!(stray.uploads().contains(&poisoned), "not merged: {:?}", stray.uploads());

    let history = litebucket_vfs::list_ltx_history_with_store(store(&stray.bucket), &stray.bucket.prefix).unwrap();
    assert!(history.iter().all(|f| f.txid != stray.base + 1), "lists the merged stray");
    for listed in history.iter().map(|f| f.txid) {
        let (got, rows) = pull(&stray.bucket, &stray.bucket.prefix, Some(listed)).unwrap_or_else(|e| panic!("txid {listed} is listed, but: {e}"));
        assert_eq!(got, listed);
        assert!(stray.versions.get(&got).is_none_or(|(_, own)| rows == *own), "txid {listed}: not its rows");
    }
    for txid in [stray.base + 1, stray.base + 2, stray.base + 9, stray.base + 20] {
        let error = pull(&stray.bucket, &stray.bucket.prefix, Some(txid)).unwrap_err();
        assert!(error.contains("can't be restored"), "txid {txid}: {error}");
        let restore = litebucket_vfs::restore_in_place_with_store(store(&stray.bucket), &stray.bucket.prefix, txid, None);
        assert!(restore.is_err(), "txid {txid}");
    }
    let now = stray.versions.values().last().unwrap();
    assert!(pull(&stray.bucket, &stray.bucket.prefix, None).unwrap().1 == now.1, "the current version");
}

/// Another process's cleanup finishes while somebody restores, before each request in turn. They get exactly
/// the commit they asked for, or an error, never an older one.
#[test]
fn a_cleanup_during_a_restore() {
    // The smallest that can be set: then the newest commit is the only one that is never merged or deleted.
    std::thread::scope(|s| {
        for retain_days in [7, 0] {
            s.spawn(move || cleanup_during_a_restore(retain_days));
        }
    });
}

fn cleanup_during_a_restore(retain_days: u64) {
    let first = bucket();
    let days = |b: &Arc<Bucket>, who| open(b, who, Mode { retain_days, ..STRICT }, |o| o.retain_txids = 0);
    let writer = days(&first, Who::Other);
    writer.conn().execute_batch(TABLE).unwrap();
    let mut versions = Versions::new();
    for i in 1..=24 {
        insert(writer.conn(), "w", i, 1 + i % 5).unwrap();
        versions.insert(writer.current_txid(), (now_ms(), dump(writer.conn())));
        if i == 14 {
            writer.compact_and_gc().unwrap(); // so that some are merged already
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    drop(writer);
    let (mut exact, mut refused) = (0, 0);
    for (&txid, (_, rows)) in &versions {
        for n in 0.. {
            let objects = Mutex::new(first.objects.lock().unwrap().clone());
            let bucket = Arc::new(Bucket { prefix: first.prefix.clone(), objects, ..Default::default() });
            *bucket.cleaner.lock().unwrap() = Some((n, days(&bucket, Who::Other)));
            let follower = Arc::new(Node { bucket: bucket.clone(), who: Who::Follower });
            let opts = S3VfsOptions { pin_txid: Some(txid), disk_cache_bytes: 0, ..S3VfsOptions::new(&bucket.prefix) };
            let then = S3SqliteDb::open_with_store(follower, opts).map(|db| (db.current_txid(), dump(db.conn())));
            match then {
                Ok((got, is)) => {
                    assert_eq!(got, txid, "cleanup before request {n}");
                    assert!(is == *rows, "txid {txid}, cleanup before request {n}: not its rows");
                    exact += 1;
                }
                Err(_) => refused += 1,
            }
            if bucket.cleaner.lock().unwrap().is_some() {
                break; // it was done before
            }
            let there = |txid: u64| bucket.objects.lock().unwrap().contains_key(&format!("{}/ltx/{txid:016x}.ltx", bucket.prefix));
            assert!(retain_days > 0 || !(1..=25).any(there), "the cleanup leaves commits that the restore needs");
        }
    }
    let newest = open(&first, Who::Other, STRICT, |o| o.pin_txid = versions.keys().last().copied());
    assert_eq!(dump(newest.conn()), versions.values().last().unwrap().1);
    assert!(exact > 20 && refused > 20, "{retain_days} days: {exact} exact, {refused} refused");
}

/// A number above the newest one is an error for every command, and says what the newest one is.
#[test]
fn a_txid_that_does_not_exist_yet() {
    use litebucket_vfs::*;
    let bucket = bucket();
    let db = open(&bucket, Who::Other, STRICT, |_| {});
    db.conn().execute_batch(TABLE).unwrap();
    insert(db.conn(), "w", 1, 3).unwrap();
    let head = db.current_txid();
    let (s, p) = (|| store(&bucket) as Arc<dyn BlockingObjectStore>, bucket.prefix.as_str());
    for compacted in [false, true] {
        if compacted {
            db.compact_and_gc().unwrap();
        }
        assert_eq!(pull(&bucket, p, Some(head)).unwrap().0, head);
        let copy = |how: &str| format!("{p}-{how}-{compacted}");
        let results = [
            pull(&bucket, p, Some(999)).map(drop),
            restore_in_place_with_store(s(), p, 999, None).map(drop).map_err(|e| e.to_string()),
            clone_sqlite_prefix_with_store(s(), p, &copy("c"), Some(999), None, false, None).map(drop).map_err(|e| e.to_string()),
            branch_sqlite_prefix_with_store_ttl(s(), p, &copy("b"), Some(999), false, None, None, true, None).map(drop).map_err(|e| e.to_string()),
            S3SqliteDb::open_with_store(s(), S3VfsOptions { pin_txid: Some(head + 1), ..S3VfsOptions::new(p) }).map(drop).map_err(|e| e.to_string()),
        ];
        for (n, result) in results.into_iter().enumerate() {
            let e = result.expect_err("it does not exist");
            assert!(e.contains(&format!("doesn't exist yet, the newest one is txid {head}")), "{n}: {e}");
        }
        assert!(s().list_prefix(&copy("")[..p.len() + 1]).unwrap().is_empty(), "a refused copy left something");
        assert_eq!(open(&bucket, Who::Other, STRICT, |_| {}).current_txid(), head, "a refused restore changed the database");
    }
}

/// No stray at all: a writer that inserts, deletes, shrinks the database, commits a lot at once,
/// compacts, merges and cleans up. Every point in time is exactly what was there then.
#[test]
fn every_point_in_time_of_a_busy_history() {
    std::thread::scope(|s| {
        for (keep, compact_every) in [(1, 8), (3, 16), (32, 16)] {
            s.spawn(move || {
                let bucket = bucket();
                let writer = open(&bucket, Who::Other, Mode { retain_days: 7, ..STRICT }, |o| {
                    o.retain_txids = keep;
                    o.snapshot_chunk_pages = 64; // more than that at once is a whole new version
                });
                writer.conn().execute_batch(TABLE).unwrap();
                let mut versions = Versions::new();
                for i in 1..=150 {
                    let done = match i % 25 {
                        24 => writer.conn().execute("DELETE FROM t WHERE id % 3 = 0", []),
                        0 => writer.conn().execute("VACUUM", []),
                        _ => insert(writer.conn(), "w", i % 100 + i / 100 * 1_000_000, if i == 90 { 900 } else { 1 + i % 40 }),
                    };
                    done.unwrap();
                    versions.insert(writer.current_txid(), (now_ms(), dump(writer.conn())));
                    if i % compact_every == 0 {
                        writer.compact_and_gc().unwrap();
                    }
                    std::thread::sleep(Duration::from_millis(60));
                }
                writer.compact_and_gc().unwrap();
                every_point_is_right(&bucket, &versions, &format!("{keep} kept, compacts every {compact_every}"));
            });
        }
    });
}

/// Without a number, an overlay takes the newest version. With one, exactly that, or none is created.
#[test]
fn an_overlay_starts_at_the_newest_or_at_exactly_its_txid() {
    use litebucket_vfs::{OverlayOptions, OverlaySession};
    let bucket = bucket();
    let db = open(&bucket, Who::Other, STRICT, |_| {});
    db.conn().execute_batch(TABLE).unwrap();
    let mut versions = Versions::new();
    for i in 1..=3 {
        insert(db.conn(), "w", i, 1).unwrap();
        versions.insert(db.current_txid(), (now_ms(), dump(db.conn())));
    }
    let head = db.current_txid();
    let dir = std::env::temp_dir().join(format!("litebucket-overlay-pin-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut files = 0;
    let mut overlay = |txid: Option<u64>| {
        files += 1;
        let path = dir.join(format!("{files}.lbo"));
        let opts = OverlayOptions { source: format!("litebucket://{}", bucket.prefix), txid, ..Default::default() };
        let made = OverlaySession::create_with_store(&path, opts, store(&bucket), None);
        assert_eq!(made.is_ok(), path.exists(), "{txid:?}");
        made.map(|session| dump(session.conn())).map_err(|e| e.to_string())
    };
    assert!(overlay(None).unwrap() == versions[&head].1);
    assert!(overlay(Some(head - 1)).unwrap() == versions[&(head - 1)].1);
    assert!(overlay(Some(head + 1)).unwrap_err().contains("doesn't exist yet"));
    let _ = std::fs::remove_dir_all(&dir);
}
