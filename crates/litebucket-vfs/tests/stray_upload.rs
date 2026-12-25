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

fn bucket() -> Arc<Bucket> {
    static MERGE_SOON: Once = Once::new();
    // With days of retention, cleanup merges the commits of five minutes into one upload once they are
    // five minutes old. Here: of one second, at once. SAFETY: before any other thread of ours starts.
    MERGE_SOON.call_once(|| unsafe {
        std::env::set_var("LITEBUCKET_L1_BUCKET_SECS", "1");
        std::env::set_var("LITEBUCKET_L1_MIN_AGE_SECS", "0");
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
    for i in 0..32 {
        insert(other.conn(), "other", i * 1_000_000, 20).unwrap();
    }
    other.compact_and_gc().unwrap();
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
    }
    other.compact_and_gc().unwrap();
    let numbers = || -> Vec<String> {
        let objects = bucket.objects.lock().unwrap();
        objects.keys().filter_map(|k| k.split("/ltx/").nth(1)).map(String::from).collect()
    };
    let first = u64::from_str_radix(&numbers()[0][..16], 16).unwrap();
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

/// Whoever keeps up pays nothing: one listing and one download per commit, also across a cleanup.
#[test]
fn keeping_up_costs_no_extra_request() {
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
        assert_eq!(asked.len(), 2, "commit {i}: {asked:?}");
        assert!(asked[0].starts_with("list") && asked[1].starts_with("get 0"), "commit {i}: {asked:?}");
    }
    assert_eq!(look(follower.conn()), rows(&[("other", 600)]));
}

/// The newest version has no upload of its own, as in a new branch: one reload, and then never again.
#[test]
fn the_first_commits_in_a_new_branch() {
    let mut main = bucket();
    let store = |bucket: &Arc<Bucket>| Arc::new(Node { bucket: Arc::clone(bucket), who: Who::Other });
    let first = open(&main, Who::Other, STRICT, |_| ());
    first.conn().execute_batch(TABLE).unwrap();
    insert(first.conn(), "seed", 0, 300).unwrap();
    first.compact_and_gc().unwrap();
    drop(first);
    let (from, to) = (main.prefix.clone(), format!("{}-branch", main.prefix));
    litebucket_vfs::branch_sqlite_prefix_with_store_keys(store(&main), &from, &to, None, false, None, None, true).unwrap();
    Arc::get_mut(&mut main).unwrap().prefix = to;
    let writer = open(&main, Who::Other, STRICT, |_| ());
    let mut follower = open(&main, Who::Follower, STRICT, |o| o.auto_refresh_on_lock = false);
    for i in 1..=3 {
        insert(writer.conn(), "new", i, 10).unwrap();
        main.asked.lock().unwrap().clear();
        follower.catch_up().unwrap();
        let asked = std::mem::take(&mut *main.asked.lock().unwrap());
        assert!(i == 1 || asked.len() == 2, "commit {i}: {asked:?}");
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
