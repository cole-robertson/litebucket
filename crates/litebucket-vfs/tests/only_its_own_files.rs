//! `a/snapshots/b`, `a/ltx/b` and `a/branches/b` are databases of their own. Whatever is done to `a` must not touch them, and
//! `a` must not take their files for its own.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{
    LogicalMergeOptions, OverlayOptions, OverlaySession, S3SqliteDb, ShredReport, S3VfsOptions, VfsError, WalReplicator, WalReplicatorConfig,
    branch_sqlite_prefix_with_store_ttl, clone_sqlite_prefix_with_store, diff_prefixes_with_store,
    gc_expired_branches_with_store, inspect_prefix_with_store, list_ltx_history_with_store, merge_branch_with_store_opts, poll_cdc_events_with_store,
    promote_branch_with_store, pull_sqlite_file_with_store_opts, push_sqlite_file_with_store, s3_prefix_exists_and_prefetch, set_branch_ttl_with_store, shred_prefix_with_store,
    verify_prefix_streaming_with_store,
};
use parking_lot::Mutex;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    /// Requests come one after the other.
    one_by_one: bool,
    scope: OnceLock<String>,
    /// Requests that read something with this in its name fail.
    unreadable: Mutex<Option<String>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
    }

    fn read(&self, key: &str) -> Result<(), S3Error> {
        if self.unreadable.lock().as_ref().is_some_and(|part| key.contains(part.as_str())) {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "SlowDown".into() });
        }
        Ok(())
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.read(key)?;
        let found = self.objects.lock().get(key).cloned();
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.put(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.read(prefix)?;
        let objects = self.objects.lock();
        let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        !self.one_by_one
    }
    /// Overlays only start from a bucket that they would know again.
    fn bucket_scope(&self) -> Option<String> {
        Some(self.scope.get_or_init(|| uuid::Uuid::new_v4().to_string()).clone())
    }
}

/// Databases that lie below `a`, and one next to it for comparison.
const OTHERS: [&str; 8] =
    ["a/snapshots/b", "a/ltx/b", "a/branches/b", "a/snapshots", "a/ltx", "a/branches", "a/b", "a/snapshots/b/ltx/c"];

fn open(b: &Arc<Bucket>, prefix: &str) -> S3SqliteDb {
    open_with(b, prefix, |_| ())
}

fn open_with(b: &Arc<Bucket>, prefix: &str, change: impl Fn(&mut S3VfsOptions)) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.disk_cache_bytes = 0;
    o.snapshot_chunk_pages = 8;
    o.retain_txids = 1;
    o.retain_duration_secs = 0;
    change(&mut o);
    S3SqliteDb::open_with_store(b.clone(), o).unwrap()
}

/// 60 rows of a page each.
fn new_database(b: &Arc<Bucket>, prefix: &str) -> S3SqliteDb {
    let db = open(b, prefix);
    let rows = "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 60) INSERT INTO t SELECT x, hex(randomblob(1500)) FROM n;";
    db.conn().execute_batch(&format!("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); {rows}")).unwrap();
    db
}

/// With `commits` commits, a compaction, and `after` more commits.
fn database(b: &Arc<Bucket>, prefix: &str, commits: usize, after: usize) {
    let db = new_database(b, prefix);
    for _ in 0..commits {
        db.conn().execute("UPDATE t SET v = hex(randomblob(1500)) WHERE id = 1", []).unwrap();
    }
    db.compact_and_gc().unwrap();
    for _ in 0..after {
        db.conn().execute("UPDATE t SET v = hex(randomblob(1500)) WHERE id = 2", []).unwrap();
    }
}

/// Every txid from 1 to 40 is still there. So it also has exactly the ones that somebody who reads `a` is looking for.
fn every_txid(b: &Arc<Bucket>, prefix: &str) {
    let db = new_database(b, prefix);
    while db.current_txid() < 40 {
        let changed = db.conn().execute("UPDATE t SET v = hex(randomblob(1500)) WHERE id = 1 + 3 * ?1 % 60", [db.current_txid() as i64]).unwrap();
        assert_eq!(changed, 1);
    }
}

type Neighbour = (&'static str, fn(&Arc<Bucket>, &str));
/// Something to do with the bucket, and its name.
type Does<'a, Out> = (&'a str, &'a dyn Fn(&Arc<Bucket>) -> Out);
const NEIGHBOURS: [Neighbour; 3] = [
    ("1 commit", |b, prefix| database(b, prefix, 0, 1)),
    ("12 commits, a compaction and 3 more", |b, prefix| database(b, prefix, 12, 3)),
    ("every txid", every_txid),
];

/// `commits` small commits, which touch every row from 12 on, and a compaction. A commit that rewrites most of the database
/// brings its own manifest, and then the compaction deletes no pieces.
fn work(b: &Arc<Bucket>, prefix: &str, commits: usize) {
    let db = open(b, prefix);
    for i in 0..commits as u32 {
        db.conn().execute("UPDATE t SET v = hex(randomblob(1500)) WHERE id % 12 = ?1", [i % 12]).unwrap();
    }
    db.compact_and_gc().unwrap();
}

/// Without this, a cleanup that deletes nothing would pass for one that deletes nothing of the others: of the commits and pieces
/// that `db` has before, all have to go.
fn deletes_something_of(b: &Arc<Bucket>, db: &str, run: impl FnOnce()) {
    // With its ETag: the database that comes in its place can use the same name.
    let files = |folder: &str| -> BTreeSet<_> {
        let start = format!("{db}{folder}");
        let own = |k: &str| k.strip_prefix(&start).is_some_and(|name| !name.contains('/') && name.ends_with(".ltx"));
        b.objects.lock().iter().filter(|(k, _)| own(k)).map(|(k, (_, etag))| (k.clone(), etag.clone())).collect()
    };
    let before = ["/ltx/", "/snapshots/c0"].map(files);
    run();
    for (before, folder) in before.iter().zip(["/ltx/", "/snapshots/c0"]) {
        let stay: Vec<_> = before.intersection(&files(folder)).cloned().collect();
        assert!(!before.is_empty() && stay.is_empty(), "of {before:?}, these are still there: {stay:?}");
    }
}

/// A cleanup deletes up to an older snapshot, so it takes more than one to get rid of everything.
fn work_and_compact(b: &Arc<Bucket>) {
    deletes_something_of(b, "a", || (0..4).for_each(|_| work(b, "a", 12)));
}

fn local_file() -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("lb-own-{}.sqlite3", uuid::Uuid::new_v4()));
    rusqlite::Connection::open(&path).unwrap().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);").unwrap();
    path
}

/// Does `run` with every one of `OTHERS` next to `a`. Not one byte of them may change. They are made after `a`, with
/// fewer commits and with more.
fn leaves_the_others_alone(what: &str, others: &[&str], run: impl Fn(&Arc<Bucket>)) {
    for other in others {
        for (commits, after) in [(0, 1), (0, 0), (12, 3)] {
            let b = Arc::new(Bucket::default());
            database(&b, "source", 1, 1);
            database(&b, "a", 3, 1);
            database(&b, other, commits, after);
            let files = |b: &Arc<Bucket>| -> BTreeMap<_, _> {
                b.objects.lock().iter().filter(|(k, _)| k.starts_with(&format!("{other}/"))).map(|(k, v)| (k.clone(), v.clone())).collect()
            };
            let before = files(&b);
            assert!(before.len() > 2, "{other}: {before:?}");
            // `a` keeps its own files in the same folders as the databases `a/snapshots` and `a/ltx`.
            let of_a = |k: &String| {
                let rest = &k[other.len() + 1..];
                rest.starts_with(".retiring/") || !rest.contains('/') && [".ltx", ".lbp", ".manifest"].iter().any(|end| rest.ends_with(end))
            };
            deletes_something_of(&b, "a", || run(&b));
            let after = files(&b);
            for (key, file) in before.iter().filter(|(k, _)| !of_a(k)) {
                assert!(after.get(key) == Some(file), "{what}: {key} of {other} is gone or has changed");
            }
        }
    }
}

#[test]
fn a_cleanup() {
    leaves_the_others_alone("compact", &OTHERS, work_and_compact);
}

#[test]
fn a_push_over_it() {
    let file = local_file();
    leaves_the_others_alone("push --force", &OTHERS, |b| {
        let txid = push_sqlite_file_with_store(b.clone(), "a", &file, true).unwrap().txid;
        assert_eq!(txid, 7, "its newest commit was 6");
    });
    std::fs::remove_file(file).unwrap();
}

#[test]
fn a_clone_over_it() {
    leaves_the_others_alone("clone --force", &OTHERS, |b| {
        clone_sqlite_prefix_with_store(b.clone(), "source", "a", None, None, true, None).unwrap();
    });
    leaves_the_others_alone("clone --force --redact", &OTHERS, |b| {
        clone_sqlite_prefix_with_store(b.clone(), "source", "a", None, Some("DELETE FROM t WHERE id = 3"), true, None).unwrap();
    });
}

#[test]
fn a_branch_over_it() {
    leaves_the_others_alone("branch --force", &OTHERS, |b| {
        branch_sqlite_prefix_with_store_ttl(b.clone(), "source", "a", None, true, None, None, true, None).unwrap();
    });
}

#[test]
fn its_time_is_up() {
    leaves_the_others_alone("gc-branches", &OTHERS, |b| {
        set_branch_ttl_with_store(b.clone(), "a", Some(60)).unwrap();
        let later = chrono::Utc::now().timestamp_millis() + 3_600_000;
        assert_eq!(gc_expired_branches_with_store(b.clone(), None, Some(later), false).unwrap().reaped_prefixes, ["a"]);
    });
}

fn rows(b: &Arc<Bucket>, prefix: &str) -> Vec<String> {
    rows_in(open(b, prefix).conn()).unwrap_or_else(|e| panic!("{prefix}: {e}"))
}

fn rows_in(conn: &rusqlite::Connection) -> rusqlite::Result<Vec<String>> {
    conn.prepare("SELECT id || v FROM t ORDER BY id")?.query_map([], |r| r.get(0))?.collect()
}

/// Each of the two only reads its own commits, whichever was there first and whichever has more of them.
#[test]
fn they_live_side_by_side() {
    for other in OTHERS {
        for (first, second) in [("a", other), (other, "a")] {
            for (few, many) in [(1, 9), (9, 1)] {
                let what = format!("{second} next to {first}, {many} and {few} commits");
                let b = Arc::new(Bucket::default());
                database(&b, first, few, 2);
                let before = rows(&b, first);
                database(&b, second, many, 2);
                assert_eq!(rows(&b, first), before, "{what}");
                let txid = inspect_prefix_with_store(b.clone(), first).unwrap().head_txid;
                let old = rows(&b, second);
                let open_all_along = open(&b, first);
                work(&b, second, few + many);
                assert_ne!(rows(&b, second), old, "{what}");
                assert_eq!(inspect_prefix_with_store(b.clone(), first).unwrap().head_txid, txid, "{what}");
                assert_eq!(list_ltx_history_with_store(b.clone(), first).unwrap().last().unwrap().txid, txid, "{what}");
                assert!(verify_prefix_streaming_with_store(b.clone(), first, None, None).unwrap().ok, "{what}");
                // Whoever has it open takes nothing of the other for a newer version, and can go on writing.
                open_all_along.conn().execute("UPDATE t SET v = 'mine' WHERE id = 7", []).unwrap();
                drop(open_all_along);
                let mut mine = before;
                mine[6] = "7mine".into();
                assert_eq!(rows(&b, first), mine, "{what}");
            }
        }
    }
}

fn branch(b: &Arc<Bucket>, from: &str, to: &str) {
    let r = branch_sqlite_prefix_with_store_ttl(b.clone(), from, to, None, false, None, None, true, None);
    assert!(r.unwrap().virtual_branch);
}

/// `kid` is a branch of the database below `a`, and only a marker in there says so. Nothing that is done to `a` takes it away.
#[test]
fn the_branches_of_the_others_keep_their_data() {
    let file = local_file();
    let what: [Does<()>; 6] = [
        ("compact", &work_and_compact),
        ("push --force", &|b| drop(push_sqlite_file_with_store(b.clone(), "a", &file, true).unwrap())),
        ("clone --force", &|b| drop(clone_sqlite_prefix_with_store(b.clone(), "source", "a", None, None, true, None).unwrap())),
        ("clone --force --redact", &|b| {
            clone_sqlite_prefix_with_store(b.clone(), "source", "a", None, Some("DELETE FROM t WHERE id = 3"), true, None).unwrap();
        }),
        ("branch --force", &|b| {
            branch_sqlite_prefix_with_store_ttl(b.clone(), "source", "a", None, true, None, None, true, None).unwrap();
        }),
        ("gc-branches", &|b| {
            set_branch_ttl_with_store(b.clone(), "a", Some(60)).unwrap();
            let later = chrono::Utc::now().timestamp_millis() + 3_600_000;
            assert_eq!(gc_expired_branches_with_store(b.clone(), None, Some(later), false).unwrap().reaped_prefixes, ["a"]);
        }),
    ];
    for other in ["a/ltx/b", "a/branches/b", "a/ltx", "a/branches", "a/b"] {
        for (name, run) in &what {
            let b = Arc::new(Bucket::default());
            database(&b, "source", 1, 1);
            database(&b, "a", 3, 1);
            database(&b, other, 3, 1);
            branch(&b, other, "kid");
            let before = rows(&b, "kid");
            deletes_something_of(&b, "a", || run(&b));
            // Without its branch, `other` would lose everything from then.
            let without = Arc::new(Bucket { objects: Mutex::new(b.objects.lock().clone()), writes: AtomicU64::new(1_000_000), ..Default::default() });
            shred_prefix_with_store(without.clone(), "kid").unwrap();
            deletes_something_of(&without, other, || (0..4).for_each(|_| work(&without, other, 12)));
            for _ in 0..4 {
                work(&b, other, 12);
            }
            assert_eq!(rows(&b, "kid"), before, "{name} onto a, and then {other} cleaned up");
        }
    }
    std::fs::remove_file(file).unwrap();
}

/// What goes from there into `a` belongs to `a`, and stays when the other database goes.
#[test]
fn what_was_promoted_or_merged_stays() {
    for other in OTHERS {
        for promote in [true, false] {
            let b = Arc::new(Bucket::default());
            database(&b, "a", 3, 1);
            branch(&b, "a", other);
            work(&b, other, 12);
            let wanted = rows(&b, other);
            if promote {
                promote_branch_with_store(b.clone(), other, "a", None, true, None, None).unwrap();
            } else {
                let r = merge_branch_with_store_opts(b.clone(), other, "a", None, None, &LogicalMergeOptions::default(), None, None);
                assert!(r.unwrap().applied);
            }
            assert_eq!(rows(&b, "a"), wanted, "{other}");
            work(&b, other, 12);
            assert_eq!(shred_prefix_with_store(b.clone(), other).unwrap().remaining_objects, 0, "{other}");
            assert_eq!(rows(&b, "a"), wanted, "{other}, promote: {promote}");
            work_and_compact(&b);
            assert_eq!(rows(&b, "a").len(), 60);
        }
    }
}

/// `gc-branches` over everything finds a database called `a/branches/b`, whose manifest lies where markers do.
#[test]
fn a_database_below_branches_can_expire() {
    for other in OTHERS {
        let other = format!("apps/{other}");
        for everything_below in [None, Some("apps")] {
            let b = Arc::new(Bucket::default());
            database(&b, "apps/a", 3, 1);
            database(&b, &other, 1, 1);
            set_branch_ttl_with_store(b.clone(), &other, Some(60)).unwrap();
            let later = chrono::Utc::now().timestamp_millis() + 3_600_000;
            let gone = gc_expired_branches_with_store(b.clone(), everything_below, Some(later), false).unwrap();
            assert_eq!(gone.reaped_prefixes, [other.as_str()], "{everything_below:?}");
            assert_eq!(rows(&b, "apps/a").len(), 60);
        }
    }
}

/// v0.8.1 went on counting after the commits of `a/ltx/b`. Its last commits can't be used without the ones in between.
#[test]
fn a_gap_from_an_older_version_says_why() {
    let b = Arc::new(Bucket::default());
    database(&b, "a", 3, 0);
    let then = rows(&b, "a");
    for id in [2, 3, 4] {
        open(&b, "a").conn().execute("UPDATE t SET v = 'new' WHERE id = ?1", [id]).unwrap();
    }
    database(&b, "a/ltx/b", 9, 1);
    for gone in ["a/ltx/0000000000000006.ltx", "a/ltx/0000000000000007.ltx"] {
        b.objects.lock().remove(gone).unwrap();
    }
    let said = S3SqliteDb::open_with_store(b.clone(), S3VfsOptions::new("a")).err().expect("a commit is missing").to_string();
    for part in ["no commits for txid 6..=7", "'a/ltx/b', which lies in a folder of 'a'", "`litebucket history --prefix 'a'`", "`litebucket pull --prefix 'a' --txid <N>"] {
        assert!(said.contains(part), "{said}");
    }
    // What it says works.
    let last_before = list_ltx_history_with_store(b.clone(), "a").unwrap().iter().map(|c| c.txid).filter(|txid| *txid < 6).max();
    assert_eq!(last_before, Some(5));
    let file = local_file();
    std::fs::remove_file(&file).unwrap();
    pull_sqlite_file_with_store_opts(b.clone(), "a", &file, last_before, None).unwrap();
    assert!(rows_in(&rusqlite::Connection::open(&file).unwrap()).unwrap() == then);
    std::fs::remove_file(file).unwrap();
}

/// If a commit is gone for another reason, nobody blames a database that hasn't come that far. And what the error says can be
/// copied, also with a space in the name.
#[test]
fn a_gap_is_blamed_on_nobody_who_cannot_have_made_it() {
    for (commits, blamed) in [(1, false), (9, true)] {
        let b = Arc::new(Bucket::default());
        database(&b, "my app/it's a", 3, 0);
        for id in [2, 3, 4] {
            open(&b, "my app/it's a").conn().execute("UPDATE t SET v = 'new' WHERE id = ?1", [id]).unwrap();
        }
        database(&b, "my app/it's a/ltx/b", commits, 0);
        b.objects.lock().remove("my app/it's a/ltx/0000000000000007.ltx").unwrap();
        let said = S3SqliteDb::open_with_store(b.clone(), S3VfsOptions::new("my app/it's a")).err().expect("a commit is missing").to_string();
        assert!(said.contains("no commits for txid 7..=7"), "{said}");
        assert_eq!(said.contains("lies in a folder of"), blamed, "{said}");
        assert_eq!(said.contains(r"litebucket history --prefix 'my app/it'\''s a'`"), blamed, "{said}");
    }
}

fn push_an_overlay(b: &Arc<Bucket>, from: &str, to: &str) {
    let path = std::env::temp_dir().join(format!("lb-own-{}.lbo", uuid::Uuid::new_v4()));
    let options = OverlayOptions { source: format!("litebucket://{from}"), ..Default::default() };
    let overlay = OverlaySession::create_with_store(&path, options, b.clone(), None).unwrap();
    overlay.conn().execute("UPDATE t SET v = 'overlay' WHERE id = 9", []).unwrap();
    overlay.push_with_store(b.clone(), to, 60).unwrap();
    drop(overlay);
    let _ = std::fs::remove_file(path);
}

fn txids<T>(found: Result<Vec<T>, VfsError>, txid: impl Fn(&T) -> u64) -> String {
    format!("{:?}", found.map(|list| list.iter().map(txid).collect::<Vec<_>>()).map_err(|e| e.to_string()))
}

/// What every command that reads says about `a` is the same as if `a` were alone.
#[test]
fn every_command_reads_only_a() {
    let what: [Does<String>; 15] = [
        ("open", &|b| rows(b, "a").concat()),
        ("open at an earlier point", &|b| {
            let at = |txid| rows_in(open_with(b, "a", |o| o.pin_txid = Some(txid)).conn()).unwrap().concat();
            [2, 3, 4, 5, 6].map(at).concat()
        }),
        ("open on a server that others send their commits to", &|b| {
            let app = open_with(b, "a", |o| {
                o.write_lease = true;
                o.advertise_addr = Some("http://127.0.0.1:9".into());
            });
            rows_in(app.conn()).unwrap().concat()
        }),
        ("look for news in the background", &|b| {
            let app = open_with(b, "a", |o| {
                o.auto_refresh_on_lock = true;
                o.refresh_interval_ms = 1;
            });
            for _ in 0..10 {
                let _ = rows_in(app.conn());
                std::thread::sleep(Duration::from_millis(3));
            }
            let before = rows_in(app.conn()).unwrap();
            // Its version is gone now, so it has to load everything again.
            shred_prefix_with_store(b.clone(), "of-a").unwrap();
            work(b, "a", 12);
            work(b, "a", 12);
            assert!(!b.objects.lock().contains_key("a/ltx/0000000000000006.ltx"));
            assert!(inspect_prefix_with_store(b.clone(), "a").unwrap().head_txid < 40, "a neighbour with every txid has to have newer ones");
            let (now, start) = (rows(b, "a"), Instant::now());
            while rows_in(app.conn()).ok().as_ref() != Some(&now) {
                assert!(start.elapsed() < Duration::from_secs(20), "it never gets there");
                std::thread::sleep(Duration::from_millis(3));
            }
            before.concat()
        }),
        ("push an overlay", &|b| {
            push_an_overlay(b, "a", "z");
            rows(b, "z").concat()
        }),
        ("history", &|b| txids(list_ltx_history_with_store(b.clone(), "a"), |c| c.txid)),
        ("tail", &|b| txids(poll_cdc_events_with_store(b.clone(), "a", 0), |c| c.txid)),
        ("tail from the last commit on", &|b| txids(poll_cdc_events_with_store(b.clone(), "a", 6), |c| c.txid)),
        ("inspect", &|b| {
            let r = inspect_prefix_with_store(b.clone(), "a").unwrap();
            format!("{} {} {}", r.head_txid, r.uncompacted_ltx_count, r.total_history_points)
        }),
        ("verify", &|b| {
            let r = verify_prefix_streaming_with_store(b.clone(), "a", None, None).unwrap();
            format!("{} {} {}", r.ok, r.txid, r.verified_ltx_max_txid)
        }),
        ("diff", &|b| {
            let r = diff_prefixes_with_store(b.clone(), "a", "of-a", None, None, true).unwrap();
            format!("{} {} {} {}", r.base_txid, r.base_tail_ltx_frames, r.branch_tail_ltx_frames, r.estimated_changed_bytes)
        }),
        ("clone", &|b| {
            clone_sqlite_prefix_with_store(b.clone(), "a", "z", None, None, false, None).unwrap();
            rows(b, "z").concat()
        }),
        ("branch", &|b| {
            branch(b, "a", "z");
            rows(b, "z").concat()
        }),
        ("merge", &|b| {
            let r = merge_branch_with_store_opts(b.clone(), "of-a", "a", None, None, &LogicalMergeOptions::default(), None, None);
            assert!(r.unwrap().applied);
            rows(b, "a").concat()
        }),
        ("replicate over it", &|b| {
            let file = local_file();
            let config = WalReplicatorConfig { persist_position: false, allow_destructive_shrink: true, ..Default::default() };
            let said = WalReplicator::with_config(b.clone(), &file, "a", None, config).sync_once().map(|_| ()).map_err(|e| e.to_string());
            std::fs::remove_file(file).unwrap();
            format!("{said:?} {}", inspect_prefix_with_store(b.clone(), "a").unwrap().head_txid)
        }),
    ];
    let b = Arc::new(Bucket::default());
    database(&b, "a", 3, 0);
    branch(&b, "a", "of-a");
    let change = |prefix: &str, id: i32| open(&b, prefix).conn().execute("UPDATE t SET v = 'new' WHERE id = ?1", [id]).unwrap();
    change("a", 5);
    change("of-a", 50);
    let copy = |one_by_one: bool| {
        Arc::new(Bucket { objects: Mutex::new(b.objects.lock().clone()), writes: AtomicU64::new(1_000_000), one_by_one, ..Default::default() })
    };
    for (name, run) in what {
        let alone = run(&copy(false));
        for other in OTHERS {
            for (kind, neighbour) in NEIGHBOURS {
                for one_by_one in [false, true] {
                    let next_to_it = copy(one_by_one);
                    neighbour(&next_to_it, other);
                    assert!(run(&next_to_it) == alone, "{name}: next to {other} with {kind}, one by one: {one_by_one}");
                }
            }
        }
    }
}

/// `diff` skips the tables that nobody has touched since the fork. What the other database has written doesn't count.
#[test]
fn a_diff_compares_only_what_a_has_changed() {
    let b = Arc::new(Bucket::default());
    open(&b, "a").conn().execute_batch("CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO u VALUES (1, 'old');").unwrap();
    new_database(&b, "a").compact_and_gc().unwrap();
    branch(&b, "a", "of-a");
    open(&b, "a").conn().execute("UPDATE u SET v = 'new'", []).unwrap();
    let skipped = || {
        let r = diff_prefixes_with_store(b.clone(), "a", "of-a", None, None, true).unwrap();
        (r.total_tables_compared, r.tables_skipped)
    };
    assert_eq!(skipped(), (2, 1));
    every_txid(&b, "a/ltx/b");
    assert_eq!(skipped(), (2, 1));
}

/// Old commits that a cleanup has left behind are no points to go back to: there is a gap between them and the next snapshot of
/// `a`. A snapshot of the other database with a number in between doesn't change that.
#[test]
fn a_snapshot_of_the_other_database_closes_no_gap() {
    let b = Arc::new(Bucket::default());
    drop(new_database(&b, "a"));
    let old = ["a/ltx/0000000000000001.ltx", "a/ltx/0000000000000002.ltx"].map(|k| (k, b.objects.lock()[k].0.to_vec()));
    work_and_compact(&b);
    for (key, body) in old {
        assert!(!b.objects.lock().contains_key(key), "{key} is still there");
        b.put(key, body);
    }
    let points = || list_ltx_history_with_store(b.clone(), "a").unwrap().iter().map(|c| c.txid).collect::<Vec<_>>();
    let at_1 = || pull_sqlite_file_with_store_opts(b.clone(), "a", &local_file(), Some(1), None).map(|r| r.txid).map_err(|e| e.to_string());
    let alone = points();
    assert!(!alone.contains(&1) && at_1().is_err(), "{alone:?}");
    database(&b, "a/snapshots/b", 1, 0);
    let kept: Vec<_> = b.objects.lock().keys().filter(|k| k.starts_with("a/snapshots/b/snapshots/base-")).cloned().collect();
    assert_eq!(kept, ["a/snapshots/b/snapshots/base-0000000000000002.manifest"]);
    assert_eq!(points(), alone);
    assert!(at_1().is_err(), "it takes what is left of the commits for the database");
}

/// `a` isn't there yet, and nothing takes the other database for it.
#[test]
fn a_can_come_later() {
    let file = local_file();
    let large = local_file();
    let rows_60 = "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 60) INSERT INTO t SELECT x, hex(randomblob(150000)) FROM n;";
    rusqlite::Connection::open(&large).unwrap().execute_batch(rows_60).unwrap();
    let what: [Does<()>; 6] = [
        ("an app", &|b| database(b, "a", 1, 1)),
        ("push", &|b| drop(push_sqlite_file_with_store(b.clone(), "a", &file, false).unwrap())),
        ("push, over 16 MB", &|b| drop(push_sqlite_file_with_store(b.clone(), "a", &large, false).unwrap())),
        ("clone", &|b| drop(clone_sqlite_prefix_with_store(b.clone(), "source", "a", None, None, false, None).unwrap())),
        ("clone --redact", &|b| {
            clone_sqlite_prefix_with_store(b.clone(), "source", "a", None, Some("DELETE FROM t WHERE id = 3"), false, None).unwrap();
        }),
        ("branch", &|b| branch(b, "source", "a")),
    ];
    for other in OTHERS {
        for (name, run) in &what {
            let b = Arc::new(Bucket::default());
            database(&b, "source", 1, 1);
            database(&b, other, 3, 1);
            let before = rows(&b, other);
            for one_by_one in [false, true] {
                let b = Bucket { objects: Mutex::new(b.objects.lock().clone()), one_by_one, ..Default::default() };
                assert!(!s3_prefix_exists_and_prefetch(&b, &uuid::Uuid::new_v4().to_string(), "a").unwrap(), "{other}");
            }
            run(&b);
            assert!(s3_prefix_exists_and_prefetch(b.as_ref(), &uuid::Uuid::new_v4().to_string(), "a").unwrap());
            assert_eq!(rows(&b, other), before, "{name} next to {other}");
            rows(&b, "a");
        }
    }
    std::fs::remove_file(file).unwrap();
    std::fs::remove_file(large).unwrap();
}

/// Whoever has `a` open takes no commit of the others for a newer one, neither when it looks for news nor when it begins to
/// write.
#[test]
fn whoever_has_a_open_stays_with_a() {
    for other in OTHERS {
        for (kind, neighbour) in NEIGHBOURS {
            for lease in [false, true] {
                let what = format!("{other} with {kind}, lease {lease}");
                let b = Arc::new(Bucket::default());
                database(&b, "a", 3, 1);
                let mut app = open_with(&b, "a", |o| {
                    o.refresh_interval_ms = 0;
                    o.write_lease = lease;
                });
                let count = |app: &S3SqliteDb| app.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
                let txid = app.current_txid();
                assert_eq!(count(&app), 60);
                neighbour(&b, other);
                let new_commits = app.catch_up().unwrap();
                assert_eq!((new_commits, app.current_txid(), count(&app)), (0, txid, 60), "{what}");
                if !lease {
                    open(&b, "a").conn().execute("DELETE FROM t WHERE id = 60", []).unwrap();
                    let new_commits = app.catch_up().unwrap();
                    assert_eq!((new_commits, app.current_txid(), count(&app)), (1, txid + 1, 59), "{what}: it doesn't see the new commit");
                }
                app.conn().execute_batch("BEGIN; SELECT count(*) FROM t; UPDATE t SET v = 'mine' WHERE id = 7; COMMIT;").unwrap_or_else(|e| panic!("{what}: {e}"));
                drop(app);
                assert_eq!(rows(&b, "a")[6], "7mine", "{what}");
            }
        }
    }
}

/// The one exception, as documented: `shred` deletes everything below the name.
#[test]
fn shred_deletes_what_lies_below() {
    let b = Arc::new(Bucket::default());
    database(&b, "a", 1, 1);
    database(&b, "a/snapshots/b", 1, 1);
    database(&b, "ab", 1, 1);
    shred_prefix_with_store(b.clone(), "a").unwrap();
    assert!(b.objects.lock().keys().all(|k| k.starts_with("ab/")));
}

fn said(shredded: Result<ShredReport, VfsError>) -> String {
    shredded.expect_err("it went through").to_string()
}

/// A branch that lies somewhere else can need any of the databases that go.
#[test]
fn shred_asks_the_branches_of_every_database_that_goes() {
    for (name, database_there) in [
        ("prod", "prod"),
        ("prod", "prod/b"),
        ("prod", "prod/ltx/b"),
        ("prod", "prod/snapshots/b"),
        ("prod", "prod/branches/b"),
        ("prod", "prod/x/y/z"),
        ("prod/", "prod/b"),
        ("prod/snapshots", "prod/snapshots/b"),
        ("prod/snapshots/b", "prod/snapshots/b"),
        ("db-snapshots", "db-snapshots/prod"),
        ("db-snapshots/prod", "db-snapshots/prod"),
    ] {
        for (above, working) in [(false, false), (true, false), (false, true)] {
            // After a compaction, nobody can open a branch of such a database.
            if working && database_there.starts_with("db-snapshots") {
                continue;
            }
            let what = format!("shred {name}, a branch of {database_there}, above {above}, working {working}");
            let b = Arc::new(Bucket::default());
            database(&b, database_there, 3, 1);
            if above && name.trim_matches('/') != database_there {
                database(&b, name, 3, 1);
            }
            branch(&b, database_there, "kid");
            if working {
                // It still shares most of its chunks after its own compaction.
                let kid = open(&b, "kid");
                kid.conn().execute("UPDATE t SET v = 'mine' WHERE id = 3", []).unwrap();
                kid.compact_and_gc().unwrap();
            }
            let kid = rows(&b, "kid");
            let before = b.objects.lock().clone();
            let why = said(shred_prefix_with_store(b.clone(), name));
            let once = format!("1 branch(es) elsewhere still need what is in '{name}': 'kid' needs '{database_there}'. ");
            assert!(why.contains(&once), "{what}: {why}");
            assert!(*b.objects.lock() == before, "{what}: something is gone");
            assert!(rows(&b, "kid") == kid, "{what}");
            // The way out in the error.
            clone_sqlite_prefix_with_store(b.clone(), "kid", "kept", None, None, false, None).unwrap();
            shred_prefix_with_store(b.clone(), "kid").unwrap();
            assert_eq!(shred_prefix_with_store(b.clone(), name).unwrap().remaining_objects, 0, "{what}");
            assert!(rows(&b, "kept") == kid, "{what}");
            // Only the marker that `branch` puts into the wrong folder stays, where `shred` doesn't delete.
            let elsewhere = |k: &str| k.starts_with("db-branches/") || name != "prod" && k.starts_with("prod/branches/");
            let left: Vec<_> = b.objects.lock().keys().filter(|k| !k.starts_with("kept/") && !elsewhere(k)).cloned().collect();
            assert_eq!(left, Vec::<String>::new(), "{what}");
        }
    }
}

/// Up to v0.8.2, `branch` put the marker for `db-snapshots/prod` into `db-branches/`, and nowhere else.
#[test]
fn shred_finds_the_markers_that_v081_put_into_the_wrong_folder() {
    for (name, database_there, folder) in [
        ("db-snapshots/prod", "db-snapshots/prod", "db-branches/"),
        ("db-snapshots", "db-snapshots/prod", "db-branches/"),
        ("snapshots/prod", "snapshots/prod", "branches/"),
        ("snapshots", "snapshots/prod", "branches/"),
        ("my-snapshots/ltx", "my-snapshots/ltx/x", "my-branches/"),
        ("prod/db-snapshots/x", "prod/db-snapshots/x", "prod/db-branches/"),
        ("tenants/snapshots/main", "tenants/snapshots/main", "tenants/branches/"),
        ("prod/snapshots", "prod/snapshots/x", "prod/branches/"),
    ] {
        let b = Arc::new(Bucket::default());
        database(&b, database_there, 3, 1);
        branch(&b, database_there, "kid");
        // This version puts one where it belongs, too.
        let mut markers = b.objects.lock().keys().filter(|k| k.ends_with(".json") && k.contains("branches/")).cloned().collect::<Vec<_>>();
        markers.retain(|marker| {
            let right = marker.starts_with(&format!("{database_there}/branches/"));
            right.then(|| b.objects.lock().remove(marker));
            !right
        });
        assert!(matches!(&markers[..], [marker] if marker.rsplit_once('/').unwrap().0 == folder.trim_end_matches('/')), "{markers:?}");
        let (kid, before) = (rows(&b, "kid"), b.objects.lock().clone());
        let why = said(shred_prefix_with_store(b.clone(), name));
        assert!(why.contains(&format!("'kid' needs '{database_there}'")), "{name}: {why}");
        assert!(*b.objects.lock() == before && rows(&b, "kid") == kid, "{name}");
        // Another file there is no marker.
        shred_prefix_with_store(b.clone(), "kid").unwrap();
        b.put(&format!("{folder}notes.json"), b"{}".to_vec());
        b.put(&format!("{folder}x/0123456789abcdef.json"), b"{}".to_vec());
        assert_eq!(shred_prefix_with_store(b.clone(), name).unwrap().remaining_objects, 0, "{name}");
    }
}

/// A branch that goes, too, doesn't need anything afterwards. Neither does one that is gone already.
#[test]
fn shred_does_not_ask_a_branch_that_goes_too() {
    for (parent, kid) in [("prod", "prod/kid"), ("prod/b", "prod/kid"), ("prod/b", "prod/b/kid"), ("prod/ltx/b", "prod/branches/kid")] {
        let b = Arc::new(Bucket::default());
        database(&b, parent, 3, 1);
        database(&b, "product", 1, 1);
        branch(&b, parent, kid);
        branch(&b, parent, "gone");
        // The markers of overlays don't lie below `prod`, and go all the same.
        push_an_overlay(&b, parent, "gone-too");
        if parent != "prod" {
            push_an_overlay(&b, parent, "prod/preview");
        }
        b.objects.lock().retain(|k, _| !k.starts_with("gone/") && !k.starts_with("gone-too/"));
        assert!(b.objects.lock().keys().any(|k| k.starts_with("_litebucket_overlay_pins/")));
        assert_eq!(shred_prefix_with_store(b.clone(), "prod").unwrap().remaining_objects, 0);
        assert!(b.objects.lock().keys().all(|k| k.starts_with("product/")), "{parent}, {kid}");
        assert_eq!(rows(&b, "product").len(), 60);
    }
}

/// The markers for overlays are in a folder of their own. The one for `db-snapshots/prod` is next to those for `db-snapshots/other`.
#[test]
fn shred_finds_the_markers_that_lie_elsewhere() {
    let b = Arc::new(Bucket::default());
    database(&b, "prod/b", 3, 0);
    push_an_overlay(&b, "prod/b", "preview");
    let preview = rows(&b, "preview");
    let why = said(shred_prefix_with_store(b.clone(), "prod"));
    assert!(why.contains("'preview' needs 'prod/b'"), "{why}");
    assert!(rows(&b, "preview") == preview);
    shred_prefix_with_store(b.clone(), "preview").unwrap();
    shred_prefix_with_store(b.clone(), "prod").unwrap();
    assert!(b.objects.lock().is_empty(), "{:?}", b.objects.lock().keys());

    let b = Arc::new(Bucket::default());
    for db in ["db-snapshots/prod", "db-snapshots/other"] {
        database(&b, db, 3, 1);
    }
    branch(&b, "db-snapshots/other", "kid");
    let kid = rows(&b, "kid");
    let markers = |b: &Arc<Bucket>| b.objects.lock().keys().filter(|k| k.contains("branches/")).cloned().collect::<Vec<_>>();
    let before = markers(&b);
    shred_prefix_with_store(b.clone(), "db-snapshots/prod").unwrap();
    assert_eq!(markers(&b), before);
    assert!(rows(&b, "kid") == kid);
}

/// An answer that doesn't come is no "there are none".
#[test]
fn shred_refuses_if_it_cannot_read_who_needs_something() {
    for (db, unreadable) in [
        ("prod/b", "_litebucket_overlay_pins/"),
        ("prod/b", "/branches/"),
        ("prod/b", "kid/manifest.json"),
        ("prod/b", "prod/"),
        ("db-snapshots/prod", "db-branches/"),
    ] {
        let b = Arc::new(Bucket::default());
        database(&b, db, 3, 1);
        branch(&b, db, "kid");
        let before = b.objects.lock().clone();
        let name = db.split('/').next().unwrap();
        for branch_is_there in [true, false] {
            if !branch_is_there {
                b.objects.lock().retain(|k, _| !k.starts_with("kid/"));
            }
            *b.unreadable.lock() = Some(unreadable.into());
            said(shred_prefix_with_store(b.clone(), name));
            *b.unreadable.lock() = None;
            assert!(b.objects.lock().iter().all(|(k, v)| before.get(k) == Some(v)), "{db}, {unreadable}");
            assert!(b.objects.lock().len() + 5 > before.len(), "{db}, {unreadable}");
        }
        assert_eq!(shred_prefix_with_store(b.clone(), name).unwrap().remaining_objects, 0);
    }
    // Neither is a marker that nobody can read.
    let b = Arc::new(Bucket::default());
    database(&b, "prod/b", 3, 1);
    b.put("prod/b/branches/0123456789abcdef.json", b"half a marker".to_vec());
    let why = said(shred_prefix_with_store(b.clone(), "prod"));
    assert!(why.contains("prod/b/branches/0123456789abcdef.json"), "{why}");
    assert_eq!(rows(&b, "prod/b").len(), 60);
}

/// But not a file of the database above, also if the name is the folder that they lie in.
#[test]
fn shred_deletes_nothing_of_the_one_above() {
    for other in OTHERS {
        let b = Arc::new(Bucket::default());
        database(&b, "a", 3, 1);
        branch(&b, "a", "kid");
        let (before, kid) = (rows(&b, "a"), rows(&b, "kid"));
        let of_a: Vec<_> = b.objects.lock().keys().filter(|k| k.starts_with("a/")).cloned().collect();
        database(&b, other, 3, 1);
        database(&b, &format!("{other}/deeper"), 1, 1);
        assert_eq!(shred_prefix_with_store(b.clone(), other).unwrap().remaining_objects, 0, "{other}");
        let left: Vec<_> = b.objects.lock().keys().filter(|k| k.starts_with("a/")).cloned().collect();
        assert_eq!(left, of_a, "{other}");
        assert_eq!(rows(&b, "a"), before, "{other}");
        for _ in 0..3 {
            work(&b, "a", 12);
        }
        assert_eq!(rows(&b, "kid"), kid, "{other}");
    }
}
