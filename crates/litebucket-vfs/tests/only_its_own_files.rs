//! `a/snapshots/b`, `a/ltx/b` and `a/branches/b` are databases of their own. Whatever is done to `a` must not touch them, and
//! `a` must not take their files for its own.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::ltx::{LTX_FLAG_INCREMENTAL, LTX_HEADER_SIZE, LtxHeader, decode_ltx_pages_with_key, encode_ltx};
use litebucket_vfs::{
    EncryptionKey, LogicalMergeOptions, OverlayOptions, OverlaySession, S3SqliteDb, ShredReport, S3VfsOptions, SnapshotManifest, VfsError, WalReplicator, WalReplicatorConfig,
    branch_sqlite_prefix_with_store_ttl, clone_sqlite_prefix_with_store, diff_prefixes_with_store,
    gc_expired_branches_with_store, inspect_prefix_with_store, list_ltx_history_with_store, merge_branch_with_store_opts, poll_cdc_events_with_store,
    promote_branch_with_store, pull_sqlite_file_with_store_opts, push_sqlite_file_with_store, s3_prefix_exists_and_prefetch, set_branch_ttl_with_store, shred_prefix_with_databases_below, shred_prefix_with_store,
    verify_prefix_streaming_with_store, wal_pos_path_for,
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
    /// The key may not list this folder.
    unlistable: Mutex<Option<String>>,
    /// The next write to this gets no answer and doesn't arrive.
    lost: Mutex<Option<String>>,
    /// What the bucket has right after the next listing of `a/ltx/`.
    after_list: Mutex<Option<BTreeMap<String, (Bytes, String)>>>,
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
        if self.lost.lock().take_if(|lost| lost.as_str() == key).is_some() {
            return Err(S3Error::Status { status: 504, key: key.into(), body: String::new() });
        }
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
        if self.unlistable.lock().as_deref() == Some(prefix) {
            return Err(S3Error::Status { status: 403, key: prefix.into(), body: "AccessDenied".into() });
        }
        let mut objects = self.objects.lock();
        let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        let found = found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect();
        if let Some(later) = self.after_list.lock().take_if(|_| prefix == "a/ltx/") {
            *objects = later;
        }
        Ok(found)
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
    for other in OTHERS {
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
    says(
        &refused(&b, "a"),
        &[
            "no commits for txid 6..=7, before a/ltx/0000000000000008.ltx",
            "'a/ltx/b', which lies in a folder of 'a'",
            "don't push yet",
            "https://github.com/cole-robertson/litebucket/releases/tag/v0.8.0",
            "`litebucket pull --prefix 'a' --txid 5 -o before.sqlite3`",
            "`litebucket push --prefix 'a' --force before.sqlite3`",
        ],
    );
    // What it says works.
    let file = local_file();
    std::fs::remove_file(&file).unwrap();
    pull_sqlite_file_with_store_opts(b.clone(), "a", &file, Some(5), None).unwrap();
    assert!(rows_in(&rusqlite::Connection::open(&file).unwrap()).unwrap() == then);
    push_sqlite_file_with_store(b.clone(), "a", &file, true).unwrap();
    assert!(rows(&b, "a") == then);
    std::fs::remove_file(file).unwrap();
}

fn refused(b: &Arc<Bucket>, prefix: &str) -> String {
    S3SqliteDb::open_with_store(b.clone(), S3VfsOptions::new(prefix)).err().expect("commits are missing").to_string()
}

/// With v0.8.1, an app that began to write to `a` next to `a/ltx/b` had the rows of both. That has to stop, also if its first commit
/// has every page in it, as the one of a backup has.
#[test]
fn an_app_that_began_on_top_of_another_one_stops() {
    let b = Arc::new(Bucket::default());
    let other = open(&b, "a/ltx/b");
    other.conn().execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", []).unwrap();
    for id in 2..=9 {
        other.conn().execute("INSERT INTO t VALUES (?1, 'theirs')", [id]).unwrap();
    }
    let commit = |folder: &str, txid: u64| format!("{folder}/ltx/{txid:016x}.ltx");
    for txid in 1..=9 {
        b.copy_object(&commit("a/ltx/b", txid), &commit("a", txid)).unwrap();
    }
    open(&b, "a").conn().execute("INSERT INTO t VALUES (10, 'mine')", []).unwrap();
    assert_eq!(rows(&b, "a").len(), 9);
    for txid in 1..=9 {
        b.delete_object(&commit("a", txid)).unwrap();
    }
    let first = LtxHeader::decode(&b.get_object(&commit("a", 10)).unwrap().body).unwrap();
    assert_eq!((first.page_count, first.min_txid), (first.commit_pages, 10));
    says(
        &refused(&b, "a"),
        &[
            "no commits for txid 1..=9, before a/ltx/000000000000000a.ltx",
            "'a/ltx/b', which lies in a folder of 'a'",
            "`litebucket pull --prefix 'a' --txid 10 -o newest.sqlite3`",
            "Delete the rows of 'a/ltx/b' from newest.sqlite3",
            "`litebucket push --prefix 'a' --force newest.sqlite3`",
        ],
    );
    // Only `pull` of a certain commit gets that. The others name the newest one themselves, and nobody has asked for it.
    let file = local_file();
    std::fs::remove_file(&file).unwrap();
    pull_sqlite_file_with_store_opts(b.clone(), "a", &file, Some(10), None).unwrap();
    std::fs::remove_file(file).unwrap();
    database(&b, "other", 1, 1);
    let before = b.objects.lock().clone();
    let overlay = std::env::temp_dir().join(format!("lb-own-{}.lbo", uuid::Uuid::new_v4()));
    let missing = |e: VfsError| assert!(e.to_string().contains("no commits for txid 1..=9"), "{e}");
    for txid in [None, Some(10)] {
        let options = OverlayOptions { source: "litebucket://a".into(), txid, ..Default::default() };
        missing(OverlaySession::create_with_store(&overlay, options, b.clone(), None).err().expect("an overlay"));
    }
    for (from, to) in [("a", "other"), ("other", "a")] {
        missing(diff_prefixes_with_store(b.clone(), from, to, None, None, true).expect_err("a diff"));
        let merged = merge_branch_with_store_opts(b.clone(), from, to, None, None, &LogicalMergeOptions::default(), None, None);
        assert!(merged.is_err(), "merged {from} into {to}");
    }
    missing(open_error(&b, |o| o.pin_txid = Some(10)));
    assert!(*b.objects.lock() == before);
}

/// The same commit, as v0.8.1 or older would have written it: without the flag that says that `a` was read without the ones below.
fn as_an_older_version_writes(commit: &[u8]) -> Vec<u8> {
    let mut commit = commit.to_vec();
    let flags = u32::from_be_bytes(commit[4..8].try_into().unwrap()) & 0b1111;
    commit[4..8].copy_from_slice(&flags.to_be_bytes());
    let checksum = crc::Crc::<u64>::new(&crc::CRC_64_XZ).checksum(&commit[..56]);
    commit[56..64].copy_from_slice(&checksum.to_be_bytes());
    commit
}

/// As if v0.8.1 or older had written everything that is there.
fn all_from_an_older_version(b: &Arc<Bucket>) {
    for (body, _) in b.objects.lock().iter_mut().filter(|(key, _)| key.ends_with(".ltx")).map(|(_, object)| object) {
        *body = as_an_older_version_writes(body).into();
    }
}

/// Up to v0.8.1, an app that opened `a` also had the commits of `a/ltx/b` that came after its last compaction. This is what it wrote then.
fn an_older_version_writes(b: &Arc<Bucket>, sql: &str) {
    let file = local_file();
    std::fs::remove_file(&file).unwrap();
    let head = inspect_prefix_with_store(b.clone(), "a").unwrap().head_txid;
    let own = pull_sqlite_file_with_store_opts(b.clone(), "a", &file, Some(head), None).unwrap();
    let mut pages: BTreeMap<u32, Vec<u8>> = (1..).zip(std::fs::read(&file).unwrap().chunks(4096).map(<[u8]>::to_vec)).collect();
    std::fs::remove_file(&file).unwrap();
    let compacted = b.get_object("a/manifest.json").map_or(0, |m| serde_json::from_slice::<SnapshotManifest>(&m.body).unwrap().snapshot_txid);
    let (mut size, mut last) = (own.commit_pages, own.txid);
    for file in b.list_prefix("a/ltx/b/ltx/").unwrap() {
        let (header, theirs) = decode_ltx_pages_with_key(&b.get_object(&file.key).unwrap().body, None).unwrap();
        assert!(!theirs.is_empty(), "a commit in pieces, and no older version takes those for its own");
        if header.max_txid > compacted {
            pages.extend(theirs);
            (size, last) = (header.commit_pages, last.max(header.max_txid));
        }
    }
    pages.retain(|page, _| *page <= size);
    let what_it_saw = Arc::new(Bucket::default());
    what_it_saw.put(&format!("a/ltx/{last:016x}.ltx"), encode_ltx(LTX_FLAG_INCREMENTAL, 4096, size, 1, last, 0, &pages).unwrap());
    in_one_piece(&what_it_saw, "a").conn().execute_batch(sql).unwrap();
    let key = format!("a/ltx/{:016x}.ltx", last + 1);
    let commit = what_it_saw.get_object(&key).unwrap().body;
    b.put_if_none_match(&key, as_an_older_version_writes(&commit)).unwrap();
}

fn insert(who: &str, from: u32, count: u32) -> String {
    format!(
        "WITH RECURSIVE n(x) AS (VALUES({from}) UNION ALL SELECT x + 1 FROM n WHERE x < {}) \
         INSERT INTO t SELECT printf('{who} %04d', x), hex(zeroblob(150)) FROM n;",
        from + count - 1
    )
}

/// A commit that is larger than a piece brings pieces and a manifest of its own.
fn in_one_piece(b: &Arc<Bucket>, prefix: &str) -> S3SqliteDb {
    open_with(b, prefix, |o| o.snapshot_chunk_pages = 4096)
}

/// `a` and `a/ltx/b` with one commit each, and then one more in `a`. No number is missing, so the commits don't tell.
fn two_that_an_older_version_has_mixed(index: &str, rows: [u32; 3]) -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    let tables = format!("CREATE TABLE t (id TEXT, v TEXT); {index}");
    for (name, count) in [("a", rows[0]), ("a/ltx/b", rows[1])] {
        in_one_piece(&b, name).conn().execute_batch(&format!("BEGIN; {tables} {} COMMIT;", insert(name, 1, count))).unwrap();
        std::thread::sleep(Duration::from_millis(5));
    }
    all_from_an_older_version(&b);
    an_older_version_writes(&b, &insert("a", rows[0] + 1, rows[2]));
    b
}

const INDEX: &str = "CREATE INDEX i ON t(id);";

fn names_in(conn: &rusqlite::Connection) -> Vec<String> {
    conn.prepare("SELECT id FROM t ORDER BY id").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// Both have as many commits. Up to v0.8.1, the rows of the wrong one were in `a`, and it still was a sound database. Read without the
/// other one's pages, it is damaged, and an app must not go on writing to that.
#[test]
fn a_mix_without_a_gap_stops() {
    let b = two_that_an_older_version_has_mixed(INDEX, [40, 200, 20]);
    let before = b.objects.lock().clone();
    let way_back = [
        "'a/ltx/b', which lies in a folder of 'a'",
        "https://github.com/cole-robertson/litebucket/releases/tag/v0.8.0",
        "`litebucket pull --prefix 'a' --txid 1 -o before.sqlite3`",
        "Delete the rows of 'a/ltx/b' from before.sqlite3",
        "`litebucket push --prefix 'a' --force before.sqlite3`",
    ];
    let file = local_file();
    let newest = |txid| pull_sqlite_file_with_store_opts(b.clone(), "a", &file, txid, None);
    says(&refused(&b, "a"), &way_back);
    says(&refused(&b, "a"), &way_back);
    says(&verify_prefix_streaming_with_store(b.clone(), "a", None, None).expect_err("damaged").to_string(), &way_back);
    says(&newest(None).expect_err("damaged").to_string(), &way_back);
    says(&newest(Some(2)).unwrap().integrity_check, &way_back);
    let copy = branch_sqlite_prefix_with_store_ttl(b.clone(), "a", "copy", None, false, None, None, true, None);
    says(&copy.expect_err("a branch of a damaged one").to_string(), &way_back);
    says(&clone_sqlite_prefix_with_store(b.clone(), "a", "copy", None, None, false, None).expect_err("a clone of a damaged one").to_string(), &way_back);
    assert!(*b.objects.lock() == before);

    // What it says works, and then nobody asks again.
    std::fs::remove_file(&file).unwrap();
    assert_eq!(newest(Some(1)).unwrap().integrity_check, "ok");
    assert_eq!(names_in(&rusqlite::Connection::open(&file).unwrap()).len(), 40);
    push_sqlite_file_with_store(b.clone(), "a", &file, true).unwrap();
    assert_eq!(names_in(open(&b, "a").conn()).len(), 40);
    assert_eq!(names_in(open(&b, "a/ltx/b").conn()).len(), 200);
    std::fs::remove_file(file).unwrap();
}

/// `branch` and `clone` copy most databases without opening them. The copy has nothing below it any more, so nobody could tell.
#[test]
fn a_mix_is_not_copied_without_a_word() {
    let b = Arc::new(Bucket::default());
    database(&b, "a", 3, 1);
    std::thread::sleep(Duration::from_millis(5));
    let head = inspect_prefix_with_store(b.clone(), "a").unwrap().head_txid;
    let other = in_one_piece(&b, "a/ltx/b");
    other.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    while other.current_txid() < head {
        let more = "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 100) INSERT INTO t(v) SELECT hex(randomblob(1500)) FROM n";
        other.conn().execute(more, []).unwrap();
    }
    drop(other);
    all_from_an_older_version(&b);
    let copies: [Does<Result<(), VfsError>>; 2] = [
        ("branch", &|b| branch_sqlite_prefix_with_store_ttl(b.clone(), "a", "copy", None, false, None, None, true, None).map(|r| assert!(r.virtual_branch))),
        ("clone", &|b| clone_sqlite_prefix_with_store(b.clone(), "a", "copy", None, None, false, None).map(|r| assert!(r.zero_copy))),
    ];
    for (how, copy) in copies {
        copy(&fork(&b)).unwrap_or_else(|e| panic!("{how} of a healthy one: {e}"));
    }
    an_older_version_writes(&b, "INSERT INTO t VALUES ((SELECT max(id) + 1 FROM t), 'mine')");
    let before = b.objects.lock().clone();
    for (how, copy) in copies {
        let why = copy(&b).expect_err(how).to_string();
        says(&why, &["'a/ltx/b', which lies in a folder of 'a'", &format!("`litebucket pull --prefix 'a' --txid {head} -o before.sqlite3`")]);
        assert!(*b.objects.lock() == before, "{how}");
    }
}

/// The same commit, written at another time.
fn move_in_time(b: &Arc<Bucket>, folder: &str, ms: i64) {
    for (_, (body, _)) in b.objects.lock().iter_mut().filter(|(key, _)| key.starts_with(folder) && !key[folder.len()..].contains('/')) {
        let when = LtxHeader::decode(body).unwrap().timestamp_ms + ms;
        let mut moved = body.to_vec();
        moved[32..40].copy_from_slice(&when.to_be_bytes());
        *body = as_an_older_version_writes(&moved).into();
    }
}

/// Whoever wasn't there yet hasn't been mixed in. The clocks of two servers differ, so an hour doesn't count.
#[test]
fn only_what_was_there_before_can_be_mixed_in() {
    const HOUR: i64 = 3_600_000;
    let b = two_that_an_older_version_has_mixed(INDEX, [40, 200, 20]);
    for (later_by, blamed) in [(HOUR / 2, true), (2 * HOUR, false)] {
        let b = fork(&b);
        move_in_time(&b, "a/ltx/b/ltx/", later_by);
        assert_eq!(S3SqliteDb::open_with_store(b.clone(), S3VfsOptions::new("a")).is_err(), blamed, "{later_by} ms");
        // Its first commits are gone, so nobody knows since when it has been there.
        let first = b.objects.lock().remove("a/ltx/b/ltx/0000000000000001.ltx").unwrap().0;
        let (header, pages) = decode_ltx_pages_with_key(&first, None).unwrap();
        let commit = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, header.commit_pages, 7, 7, header.timestamp_ms, &pages.into_iter().collect()).unwrap();
        b.put("a/ltx/b/ltx/0000000000000007.ltx", commit);
        assert!(S3SqliteDb::open_with_store(b.clone(), S3VfsOptions::new("a")).is_err(), "{later_by} ms");
    }
}

/// Whatever lies below: it must not keep `a` from being opened. After a compaction, all that is left of `a/ltx/b` can be pieces and what
/// an app reads first when it starts. A file can be damaged, or a cleanup deletes it at that moment.
#[test]
fn what_lies_below_never_keeps_a_from_being_opened() {
    let whole = Arc::new(Bucket::default());
    database(&whole, "a", 3, 1);
    database(&whole, "a/ltx/b", 3, 1);
    whole.put("a/ltx/b/snapshots/boot-0000000000000004.lbp", b"no commit".to_vec());
    all_from_an_older_version(&whole);
    let mine = rows(&whole, "a");
    let first = |b: &Arc<Bucket>| b.objects.lock().keys().find(|key| key.starts_with("a/ltx/b/ltx/")).unwrap().clone();
    let states: [Does<()>; 5] = [
        ("everything", &|_| ()),
        ("only pieces", &|b| b.objects.lock().retain(|key, _| !key.starts_with("a/ltx/b/ltx/"))),
        ("only a pack", &|b| b.objects.lock().retain(|key, _| !key.starts_with("a/ltx/b/") || key.ends_with(".lbp"))),
        ("a damaged commit", &|b| drop(b.put(&first(b), b"half a commit".to_vec()))),
        ("one that is just being deleted", &|b| {
            let mut without = b.objects.lock().clone();
            without.remove(&first(b));
            *b.after_list.lock() = Some(without);
        }),
    ];
    for (what, change) in states {
        for one_by_one in [false, true] {
            let b = Arc::new(Bucket { objects: Mutex::new(whole.objects.lock().clone()), one_by_one, ..Default::default() });
            change(&b);
            assert!(rows(&b, "a") == mine, "{what}");
        }
    }
}

/// The last commit from before the other one was there, not only the first one.
#[test]
fn the_way_back_is_as_short_as_it_can_be() {
    let b = Arc::new(Bucket::default());
    let write = |name: &str, sql: &str| {
        in_one_piece(&b, name).conn().execute_batch(&format!("BEGIN; {sql} COMMIT;")).unwrap();
        std::thread::sleep(Duration::from_millis(5));
    };
    let table = format!("CREATE TABLE t (id TEXT, v TEXT); {INDEX}");
    write("a", &(table.clone() + &insert("a", 1, 40)));
    write("a", &insert("a", 41, 10));
    write("a", &insert("a", 51, 10));
    write("a/ltx/b", &(table + &insert("b", 1, 200)));
    write("a/ltx/b", &insert("b", 201, 10));
    all_from_an_older_version(&b);
    an_older_version_writes(&b, &insert("a", 61, 20));
    says(&refused(&b, "a"), &["`litebucket pull --prefix 'a' --txid 3 -o before.sqlite3`"]);
    // The clock of the other server was behind, so the text names a commit that is mixed, too. Then `pull` names one before that.
    let late = fork(&b);
    move_in_time(&late, "a/ltx/b/ltx/", 60_000);
    an_older_version_writes(&late, &insert("a", 81, 1));
    says(&refused(&late, "a"), &["`litebucket pull --prefix 'a' --txid 4 -o before.sqlite3`"]);
    let file = local_file();
    std::fs::remove_file(&file).unwrap();
    let mixed = pull_sqlite_file_with_store_opts(late, "a", &file, Some(4), None).unwrap().integrity_check;
    says(&mixed, &["`litebucket pull --prefix 'a' --txid 3 -o before.sqlite3`"]);
    std::fs::remove_file(file).unwrap();
    let file = local_file();
    std::fs::remove_file(&file).unwrap();
    assert_eq!(pull_sqlite_file_with_store_opts(b.clone(), "a", &file, Some(3), None).unwrap().integrity_check, "ok");
    assert_eq!(names_in(&rusqlite::Connection::open(&file).unwrap()).len(), 60);
    std::fs::remove_file(file).unwrap();
}

/// If there is more than one below, the first one of them counts. And before a gap, there can be a mix, too: 1 is the last commit from
/// before `a/ltx/b`, 2 is mixed, and then the older version has gone on counting after the others.
#[test]
fn the_state_from_before_the_gap_can_be_a_mix() {
    let b = two_that_an_older_version_has_mixed(INDEX, [40, 200, 20]);
    let one_more = format!("CREATE TABLE t (id TEXT, v TEXT); {INDEX} {}", insert("c", 1, 3));
    in_one_piece(&b, "a/ltx/a").conn().execute_batch(&one_more).unwrap();
    all_from_an_older_version(&b);
    says(&refused(&b, "a"), &["'a/ltx/b', which lies in a folder of 'a'", "`litebucket pull --prefix 'a' --txid 1 -o before.sqlite3`"]);
    let far = in_one_piece(&b, "a/ltx/c");
    far.conn().execute_batch("CREATE TABLE t (id)").unwrap();
    while far.current_txid() < 6 {
        far.conn().execute("INSERT INTO t VALUES (1)", []).unwrap();
    }
    let commit = b.get_object("a/ltx/0000000000000002.ltx").unwrap().body;
    let (header, pages) = decode_ltx_pages_with_key(&commit, None).unwrap();
    let after_the_gap = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, header.commit_pages, 7, 7, header.timestamp_ms, &pages.into_iter().collect()).unwrap();
    b.put("a/ltx/0000000000000007.ltx", as_an_older_version_writes(&after_the_gap));
    let said = refused(&b, "a");
    says(&said, &["no commits for txid 3..=6", "`litebucket pull --prefix 'a' --txid 1 -o before.sqlite3`"]);
    assert!(!said.contains("--txid 2 "), "that one is mixed: {said}");
}

/// The check needs the key of the app.
#[test]
fn an_encrypted_one_is_checked_with_its_key() {
    for envelope in [false, true] {
        let b = Arc::new(Bucket::default());
        let with_key = |o: &mut S3VfsOptions| {
            o.encryption_key = Some(EncryptionKey::from_bytes([7; 32]));
            o.envelope_encryption = envelope;
        };
        for name in ["a", "a/ltx/b"] {
            open_with(&b, name, with_key).conn().execute_batch("CREATE TABLE t (id TEXT); INSERT INTO t VALUES ('mine')").unwrap();
        }
        all_from_an_older_version(&b);
        assert_eq!(names_in(open_with(&b, "a", with_key).conn()), ["mine"], "envelope: {envelope}");
    }
}

/// A healthy one that an older version has written is looked at until this version writes to it. One without others below never is.
#[test]
fn nobody_looks_below_once_this_version_has_written() {
    for (commits, compact) in [(0, false), (3, false), (3, true)] {
        let what = format!("{commits} commits, compacted: {compact}");
        let b = Arc::new(Bucket::default());
        for name in ["a", "a/ltx/b", "alone"] {
            if commits == 0 {
                drop(new_database(&b, name));
            } else {
                database(&b, name, commits, 1);
            }
        }
        all_from_an_older_version(&b);
        let below = || *b.unreadable.lock() = Some("a/ltx/b/ltx/0".into());
        below();
        assert!(S3SqliteDb::open_with_store(b.clone(), S3VfsOptions::new("a")).is_err(), "{what}: nobody has looked");
        *b.unreadable.lock() = Some("/ltx/b".into());
        open(&b, "alone");
        *b.unreadable.lock() = None;
        let mut mine = rows(&b, "a");
        let app = open(&b, "a");
        let before = app.current_txid();
        app.conn().execute("UPDATE t SET v = 'new' WHERE id = 1", []).unwrap();
        assert_eq!(app.current_txid(), before + 1, "{what}: nobody asks twice about the same state");
        if compact {
            app.compact_and_gc().unwrap();
        }
        drop(app);
        mine[0] = "1new".into();
        below();
        assert!(rows(&b, "a") == mine, "{what}");
        assert_eq!(verify_prefix_streaming_with_store(b.clone(), "a", None, None).unwrap().integrity_check, "ok", "{what}");
    }
}

/// While it is opened, a compaction comes in between. Then it goes on with the newer manifest and what it has listed before.
#[test]
fn others_below_are_seen_although_a_compaction_comes_in_between() {
    let b = Arc::new(Bucket { one_by_one: true, ..Default::default() });
    database(&b, "a", 3, 3);
    database(&b, "a/ltx/b", 1, 1);
    let compacted = fork(&b);
    open(&compacted, "a").compact_and_gc().unwrap();
    for state in [&b, &compacted] {
        all_from_an_older_version(state);
    }
    *b.after_list.lock() = Some(compacted.objects.lock().clone());
    *b.unreadable.lock() = Some("a/ltx/b/ltx/0".into());
    let said = S3SqliteDb::open_with_store(b.clone(), S3VfsOptions::new("a")).err().expect("nobody has looked").to_string();
    assert!(b.after_list.lock().is_none() && said.contains("a/ltx/b/ltx/0"), "{said}");
}

/// If the pages of both fit together, SQLite finds nothing. Then a line has to say what may have happened, once per process.
#[test]
fn a_mix_that_nobody_can_find_gets_a_line() {
    let name = "a_mix_that_nobody_can_find_gets_a_line";
    if std::env::var_os("LITEBUCKET_TEST_LINE").is_some() {
        let b = two_that_an_older_version_has_mixed("", [3, 5, 1]);
        if std::env::var("LITEBUCKET_TEST_LINE").unwrap() == "only a manifest" {
            // The older version's cleanup of `a` has deleted the rest.
            b.objects.lock().retain(|key, _| !key.starts_with("a/ltx/b/"));
            b.put("a/ltx/b/manifest.json", b"{}".to_vec());
        }
        for _ in 0..3 {
            // Only one of its four rows is left, next to the five of the other one.
            let mine = names_in(open(&b, "a").conn()).iter().filter(|name| name.starts_with("a 0")).count();
            assert_eq!(mine, 1);
        }
        return;
    }
    let before = "`litebucket pull --prefix 'a' --txid 1 -o before.sqlite3`";
    for (what, knows_since_when) in [("everything", true), ("only a manifest", false)] {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([name, "--exact", "--nocapture"])
            .env("LITEBUCKET_TEST_LINE", what)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&child.stderr).into_owned();
        assert!(child.status.success(), "{said}");
        let about_the_mix = said.lines().filter(|line| line.contains("SQLite finds nothing wrong in 'a', but look at its rows.")).collect::<Vec<_>>();
        assert_eq!(about_the_mix.len(), 1, "{what}: {said}");
        // The newest state is sound, so it is the one to go on with.
        says(about_the_mix[0], &["'a/ltx/b', which lies in a folder of 'a'", "`litebucket pull --prefix 'a' --txid 2 -o newest.sqlite3`", "--force newest.sqlite3`"]);
        assert_eq!(about_the_mix[0].contains(before), knows_since_when, "{what}: {said}");
    }
}

fn open_error(b: &Arc<Bucket>, change: impl Fn(&mut S3VfsOptions)) -> VfsError {
    let mut o = S3VfsOptions::new("a");
    change(&mut o);
    S3SqliteDb::open_with_store(b.clone(), o).err().expect("commits are missing")
}

/// People type such commands over ssh, without the variables of the app. The push would then replace the database with one in clear text.
#[test]
fn the_error_says_that_the_commands_need_the_key() {
    for encrypted in [false, true] {
        let b = Arc::new(Bucket::default());
        let key = encrypted.then(|| EncryptionKey::from_bytes([7; 32]));
        let app = open_with(&b, "a", |o| o.encryption_key = key.clone());
        app.conn().execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", []).unwrap();
        for id in 2..=6 {
            app.conn().execute("INSERT INTO t VALUES (?1, 'mine')", [id]).unwrap();
        }
        drop(app);
        b.delete_object("a/ltx/0000000000000003.ltx").unwrap();
        every_txid(&b, "a/ltx/b");
        let said = open_error(&b, |o| o.encryption_key = key.clone()).to_string();
        says(&said, &["`litebucket pull --prefix 'a' --txid 6 -o newest.sqlite3`"]);
        let hint = said.find("'a' is encrypted, so do this where LITEBUCKET_ENCRYPTION_KEY is set");
        assert_eq!(hint.is_some_and(|at| at < said.find("`litebucket ").unwrap()), encrypted, "{said}");
    }
}

/// Has all `parts`, and says what a `push` deletes before it names that command: people type while they read.
fn says(said: &str, parts: &[&str]) {
    for part in parts {
        assert!(said.contains(part), "no {part} in: {said}");
    }
    for (at, _) in said.match_indices("push --prefix") {
        assert!(said[..at].contains("don't push yet") && said[..at].contains("deletes everything that the bucket has of"), "too late: {said}");
    }
}

/// The first commit after the first gap holds every page. After the second one it doesn't any more, because `a` has grown. So
/// `pull --txid` only gets as far as the second gap.
#[test]
fn the_error_names_a_commit_that_can_be_read() {
    let b = Arc::new(Bucket::default());
    let app = open(&b, "a");
    app.conn().execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", []).unwrap();
    for id in 2..=8 {
        app.conn().execute("INSERT INTO t VALUES (?1, 'x')", [id]).unwrap();
    }
    for id in 9..=20 {
        app.conn().execute("INSERT INTO t VALUES (?1, hex(randomblob(1500)))", [id]).unwrap();
    }
    drop(app);
    for (gone, readable) in [(vec![3, 4], 20), (vec![3, 4, 15, 16], 14)] {
        for txid in gone {
            b.objects.lock().remove(&format!("a/ltx/{txid:016x}.ltx"));
        }
        let other = Arc::new(Bucket::default());
        every_txid(&other, "a/ltx/b");
        b.objects.lock().extend(other.objects.lock().clone());
        says(
            &refused(&b, "a"),
            &[
                "no commits for txid 3..=4, before a/ltx/0000000000000005.ltx",
                &format!("`litebucket pull --prefix 'a' --txid {readable} -o newest.sqlite3` gets commit {readable}."),
                "`litebucket pull --prefix 'a' --txid 2 -o before.sqlite3`",
            ],
        );
        let file = local_file();
        for (txid, rows) in [(readable, readable - 1), (2, 1)] {
            std::fs::remove_file(&file).unwrap();
            pull_sqlite_file_with_store_opts(b.clone(), "a", &file, Some(txid), None).unwrap();
            assert_eq!(rows_in(&rusqlite::Connection::open(&file).unwrap()).unwrap().len() as u64, rows, "txid {txid}");
        }
        std::fs::remove_file(file).unwrap();
    }
}

/// The same with a larger one. Only an app on an older version can still show what is in there.
#[test]
fn a_large_one_on_top_of_another_one_stops_too() {
    let b = Arc::new(Bucket::default());
    let commit = |folder: &str, txid: u64| format!("{folder}/ltx/{txid:016x}.ltx");
    // Row by row: with a large commit in `a/ltx/b`, no older version opens `a`, so an app can't write on top of it either.
    let other = open(&b, "a/ltx/b");
    other.conn().execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", []).unwrap();
    for id in 2..=20 {
        other.conn().execute("INSERT INTO t VALUES (?1, hex(randomblob(1500)))", [id]).unwrap();
    }
    for txid in 1..=20 {
        b.copy_object(&commit("a/ltx/b", txid), &commit("a", txid)).unwrap();
    }
    open(&b, "a").conn().execute("UPDATE t SET v = 'mine' WHERE id = 7", []).unwrap();
    for txid in 1..=20 {
        b.delete_object(&commit("a", txid)).unwrap();
    }
    says(
        &refused(&b, "a"),
        &[
            "no commits for txid 1..=20, before a/ltx/0000000000000015.ltx",
            "There is no state from before that, so make new.sqlite3 yourself",
            "`litebucket push --prefix 'a' --force new.sqlite3`",
        ],
    );
    let file = local_file();
    std::fs::remove_file(&file).unwrap();
    let asked = pull_sqlite_file_with_store_opts(b.clone(), "a", &file, Some(21), None);
    assert!(asked.is_err_and(|e| e.to_string().contains("no commits for txid 1..=20")));
}

/// Up to v0.8.1, `replicate` gave the next commit of `a` a number after those of `a/ltx/b`. It still says OK, and nobody can restore
/// that. But it has the file, so it uploads it once more, as a version that needs no commit before it.
#[test]
fn replicate_repairs_its_own_backup() {
    for other in ["a/ltx/b", "a/ltx/-b"] {
        for (commits, remembers, arrives) in [(1, true, true), (1, false, true), (2, true, true), (1, true, false)] {
            let case = format!("{other}, {commits} commits, the position is remembered: {remembers}, the manifest arrives: {arrives}");
            let b = Arc::new(Bucket { one_by_one: true, ..Default::default() });
            let file = local_file();
            let app = rusqlite::Connection::open(&file).unwrap();
            app.execute_batch("PRAGMA journal_mode = WAL").unwrap();
            let write = |id: u64| assert_eq!(app.execute("INSERT INTO t VALUES (?1, 'mine')", [id as i64]).unwrap(), 1);
            let config = WalReplicatorConfig { persist_position: remembers, look_every: Some(Duration::ZERO), ..Default::default() };
            let replicate = || WalReplicator::with_config(b.clone(), &file, "a", None, config.clone());
            let mut old = replicate();
            for id in 1..=commits {
                write(id);
                assert_eq!(old.sync_once().unwrap().txid, id);
            }
            drop(old);
            // The last one, with the number that an older version would have given it.
            let mut commit = b.objects.lock().remove(&format!("a/ltx/{commits:016x}.ltx")).unwrap().0.to_vec();
            let mut header = LtxHeader::decode(&commit).unwrap();
            (header.min_txid, header.max_txid) = (10, 10);
            commit[..LTX_HEADER_SIZE].copy_from_slice(&header.encode());
            b.put("a/ltx/000000000000000a.ltx", commit);
            if remembers {
                let mut position: serde_json::Value = serde_json::from_slice(&std::fs::read(wal_pos_path_for(&file)).unwrap()).unwrap();
                position["txid"] = 10.into();
                std::fs::write(wal_pos_path_for(&file), position.to_string()).unwrap();
            }
            database(&b, other, 9, 1);
            let theirs = rows(&b, other);
            let mine: Vec<_> = (1..=commits).map(|id| format!("{id}mine")).collect();
            says(&refused(&b, "a"), &[&format!("no commits for txid {commits}..=9")]);

            let mut new = replicate();
            if !arrives {
                *b.lost.lock() = Some("a/manifest.json".into());
                let said = new.sync_once().unwrap_err().to_string();
                assert!(said.contains("nobody can restore the backup 'a' yet"), "{case}: {said}");
            }
            assert!(new.sync_once().unwrap().txid > 10, "{case}");
            assert_eq!(rows(&b, "a"), mine, "{case}");
            assert!(open(&b, "a").verify_ltx_chain().unwrap() > 10, "{case}");
            // Once is enough, also after a restart.
            assert_eq!(new.sync_once().unwrap().mode, "noop", "{case}");
            drop(new);
            let mut new = replicate();
            assert_eq!(new.sync_once().unwrap().bytes_uploaded == 0, remembers, "{case}");
            for id in 11..=14 {
                write(id);
                assert_eq!(new.sync_once().unwrap().mode, "incremental_wal", "{case}");
            }
            assert_eq!(rows(&b, "a").len(), commits as usize + 4, "{case}");
            assert!(!new.is_broken(), "{case}");
            assert_eq!(rows(&b, other), theirs, "{case}");
            for path in [file.clone(), wal_pos_path_for(&file)] {
                let _ = std::fs::remove_file(path);
            }
        }
    }
}

/// The server with the file is gone. Whoever asks for that commit still gets the backup: it is the whole file.
#[test]
fn a_backup_that_nobody_repairs_can_still_be_restored() {
    for (other, commits) in [("a/ltx/b", 9), ("a/ltx/-b", 9), ("a/ltx/b", 30)] {
        let b = Arc::new(Bucket::default());
        let file = local_file();
        let app = rusqlite::Connection::open(&file).unwrap();
        app.execute("INSERT INTO t VALUES (1, 'mine')", []).unwrap();
        let config = WalReplicatorConfig { persist_position: false, ..Default::default() };
        WalReplicator::with_config(b.clone(), &file, "a", None, config).sync_once().unwrap();
        let mut commit = b.objects.lock().remove("a/ltx/0000000000000001.ltx").unwrap().0.to_vec();
        let mut header = LtxHeader::decode(&commit).unwrap();
        (header.min_txid, header.max_txid) = (10, 10);
        commit[..LTX_HEADER_SIZE].copy_from_slice(&header.encode());
        b.put("a/ltx/000000000000000a.ltx", commit);
        database(&b, other, commits, 1);
        let theirs = rows(&b, other);

        says(&refused(&b, "a"), &["`litebucket pull --prefix 'a' --txid 10 -o newest.sqlite3`", "`litebucket push --prefix 'a' --force newest.sqlite3`"]);
        std::fs::remove_file(&file).unwrap();
        pull_sqlite_file_with_store_opts(b.clone(), "a", &file, Some(10), None).unwrap();
        assert_eq!(rows_in(&rusqlite::Connection::open(&file).unwrap()).unwrap(), ["1mine"], "{other}");
        push_sqlite_file_with_store(b.clone(), "a", &file, true).unwrap();
        assert_eq!(rows(&b, "a"), ["1mine"], "{other}");
        assert_eq!(rows(&b, other), theirs);
        std::fs::remove_file(file).unwrap();
    }
}

/// It would never get rid of a manifest that nobody can read, and upload everything with each pass. So it goes on as before.
#[test]
fn replicate_repairs_nothing_behind_a_manifest_that_nobody_can_read() {
    let b = Arc::new(Bucket { one_by_one: true, ..Default::default() });
    let file = local_file();
    let app = rusqlite::Connection::open(&file).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL").unwrap();
    let config = WalReplicatorConfig { persist_position: false, ..Default::default() };
    let replicate = || WalReplicator::with_config(b.clone(), &file, "a", None, config.clone());
    let mut old = replicate();
    for id in 1..=3 {
        app.execute("INSERT INTO t VALUES (?1, 'mine')", [id]).unwrap();
        old.sync_once().unwrap();
    }
    b.delete_object("a/ltx/0000000000000001.ltx").unwrap();
    b.put("a/manifest.json", b"not a manifest".to_vec());
    let mut new = replicate();
    assert_ne!(new.sync_once().unwrap().mode, "bootstrap");
    for _ in 0..3 {
        assert_eq!(new.sync_once().unwrap().mode, "noop");
    }
    std::fs::remove_file(file).unwrap();
}

/// `replicate` looks whether everything is still there that a restore needs. The commits of `a/ltx/b` say nothing about that: after a
/// cleanup, they begin far above those of `a`, and nothing is missing in between.
#[test]
fn a_backup_is_not_broken_because_of_another_one() {
    for other in ["elsewhere", "a/ltx/b"] {
        let b = Arc::new(Bucket { one_by_one: true, ..Default::default() });
        let file = local_file();
        let app = rusqlite::Connection::open(&file).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL").unwrap();
        let config = WalReplicatorConfig { persist_position: false, look_every: Some(Duration::ZERO), ..Default::default() };
        let mut replicator = WalReplicator::with_config(b.clone(), &file, "a", None, config);
        // It takes more than one cleanup until its first commits are gone.
        database(&b, other, 3, 1);
        (0..3).for_each(|_| work(&b, other, 12));
        let first = b.objects.lock().keys().find(|key| key.starts_with(&format!("{other}/ltx/"))).unwrap().clone();
        assert!(first > format!("{other}/ltx/{:016x}.ltx", 9), "{first}");
        for id in 1..=9 {
            app.execute("INSERT INTO t VALUES (?1, 'mine')", [id]).unwrap();
            assert_eq!(replicator.sync_once().unwrap().txid, id as u64);
            // Two looks have to find something, and their answer comes with the next one.
            assert_eq!(replicator.is_broken(), id == 9, "{other}, commit {id}");
            if id == 6 {
                b.delete_object("a/ltx/0000000000000002.ltx").unwrap();
            }
        }
        std::fs::remove_file(file).unwrap();
    }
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
        assert_eq!(said.contains(r"`litebucket pull --prefix 'my app/it'\''s a' --txid 6 -o before.sqlite3`"), blamed, "{said}");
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

/// The one exception, if somebody says so: `shred` deletes everything below the name.
#[test]
fn shred_deletes_what_lies_below() {
    let b = Arc::new(Bucket::default());
    database(&b, "a", 1, 1);
    database(&b, "a/snapshots/b", 1, 1);
    database(&b, "ab", 1, 1);
    shred_all(&b, "a").unwrap();
    assert!(b.objects.lock().keys().all(|k| k.starts_with("ab/")));
}

/// The database, and every other one below its name.
fn shred_all(b: &Arc<Bucket>, name: &str) -> Result<ShredReport, VfsError> {
    shred_prefix_with_databases_below(b.clone(), name)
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
            let why = said(shred_all(&b, name));
            let once = format!("1 branch(es) elsewhere still need what is in '{name}': 'kid' needs '{database_there}'. To keep a branch, copy it first: ");
            assert!(why.contains(&once), "{what}: {why}");
            assert!(*b.objects.lock() == before, "{what}: something is gone");
            assert!(rows(&b, "kid") == kid, "{what}");
            // The way out in the error.
            clone_sqlite_prefix_with_store(b.clone(), "kid", "kept", None, None, false, None).unwrap();
            shred_all(&b, "kid").unwrap();
            assert_eq!(shred_all(&b, name).unwrap().remaining_objects, 0, "{what}");
            assert!(rows(&b, "kept") == kid, "{what}");
            // Only the marker that `branch` puts into the wrong folder stays, where `shred` doesn't delete.
            let elsewhere = |k: &str| k.starts_with("db-branches/") || name != "prod" && k.starts_with("prod/branches/");
            let left: Vec<_> = b.objects.lock().keys().filter(|k| !k.starts_with("kept/") && !elsewhere(k)).cloned().collect();
            assert_eq!(left, Vec::<String>::new(), "{what}");
        }
    }
}

fn markers_in(b: &Arc<Bucket>) -> Vec<String> {
    b.objects.lock().keys().filter(|k| k.ends_with(".json") && k.contains("branches/")).cloned().collect()
}

/// A branch reads the pieces of its parent that it hasn't changed. With `snapshots` in the parent's name, it took `db-` for the
/// parent of `db-snapshots`, and nobody could open the branch after its first own compaction.
#[test]
fn a_branch_knows_its_parent_by_any_name() {
    for parent in ["db-snapshots", "db-snapshots/prod", "snapshots/prod", "prod/snapshots", "prod/snapshots/x", "prod/snapshots/x/snapshots/y", "prod"] {
        // `prod` as a branch of `prod/snapshots/x` has pieces of its parent below its own `snapshots/`.
        for (kid, grandkid) in [("kid", "grandkid"), ("prod", "kid"), ("kid", "prod"), ("kid-snapshots", "snapshots/kid")] {
            if [kid, grandkid].contains(&parent) {
                continue;
            }
            let what = format!("{grandkid} from {kid} from {parent}");
            let b = Arc::new(Bucket::default());
            database(&b, parent, 3, 0);
            branch(&b, parent, kid);
            let mut before = Vec::new();
            for (name, id) in [(kid, 11), (grandkid, 33)] {
                if name == grandkid {
                    branch(&b, kid, grandkid);
                }
                let db = open(&b, name);
                db.conn().execute("UPDATE t SET v = 'mine' WHERE id = ?1", [id]).unwrap();
                db.compact_and_gc().unwrap();
                drop(db);
                let manifest: SnapshotManifest = serde_json::from_slice(&b.get_object(&format!("{name}/manifest.json")).unwrap().body).unwrap();
                let parents = if name == kid { vec![parent] } else { vec![kid, parent] };
                assert_eq!(manifest.parent_prefixes.iter().map(String::as_str).collect::<BTreeSet<_>>(), parents.into_iter().collect(), "{what}: {name}");
                before.push((name, rows(&b, name)));
            }
            let mut folders: Vec<_> = markers_in(&b).iter().map(|marker| marker.rsplit_once('/').unwrap().0.to_string()).collect();
            folders.sort();
            let mut right = [parent, parent, kid].map(|owner| format!("{owner}/branches"));
            right.sort();
            assert_eq!(folders, right, "{what}");
            // Whatever the parent and the first branch clean up now, everything that is still read stays.
            for _ in 0..4 {
                work(&b, parent, 12);
            }
            for (name, rows_before) in &before {
                assert_eq!(rows(&b, name), *rows_before, "{what}: {name} after a cleanup of {parent}");
            }
            for _ in 0..4 {
                work(&b, kid, 12);
            }
            assert_eq!(rows(&b, grandkid), before[1].1, "{what}: after a cleanup of {kid}");
            // And no marker stays behind.
            if grandkid == "prod" && parent.starts_with("prod/") {
                continue; // `shred` would take the parent along, and `kid` still needs it
            }
            for name in [grandkid, kid] {
                shred_all(&b, name).unwrap_or_else(|e| panic!("{what}: {e}"));
            }
            assert_eq!(markers_in(&b), Vec::<String>::new(), "{what}");
        }
    }
}

/// Up to v0.8.1, `branch` put the marker for `db-snapshots/prod` into `db-branches/`.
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
        let [marker] = &markers_in(&b)[..] else { panic!("{:?}", markers_in(&b)) };
        assert!(marker.starts_with(&format!("{database_there}/branches/")), "{marker}");
        let (body, _) = b.objects.lock().remove(marker).unwrap();
        b.put(&format!("{folder}{}", marker.rsplit_once('/').unwrap().1), body.to_vec());
        let (kid, before) = (rows(&b, "kid"), b.objects.lock().clone());
        let why = said(shred_all(&b, name));
        assert!(why.contains(&format!("'kid' needs '{database_there}'")), "{name}: {why}");
        assert!(*b.objects.lock() == before && rows(&b, "kid") == kid, "{name}");
        // Another file there is no marker.
        shred_all(&b, "kid").unwrap();
        b.put(&format!("{folder}notes.json"), b"{}".to_vec());
        b.put(&format!("{folder}x/0123456789abcdef.json"), b"{}".to_vec());
        assert_eq!(shred_all(&b, name).unwrap().remaining_objects, 0, "{name}");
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
        assert_eq!(shred_all(&b, "prod").unwrap().remaining_objects, 0);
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
    let why = said(shred_all(&b, "prod"));
    assert!(why.contains("'preview' needs 'prod/b'"), "{why}");
    assert!(rows(&b, "preview") == preview);
    shred_all(&b, "preview").unwrap();
    shred_all(&b, "prod").unwrap();
    assert!(b.objects.lock().is_empty(), "{:?}", b.objects.lock().keys());

    let b = Arc::new(Bucket::default());
    for db in ["db-snapshots/prod", "db-snapshots/other"] {
        database(&b, db, 3, 1);
    }
    branch(&b, "db-snapshots/other", "kid");
    let kid = rows(&b, "kid");
    let markers = |b: &Arc<Bucket>| b.objects.lock().keys().filter(|k| k.contains("branches/")).cloned().collect::<Vec<_>>();
    let before = markers(&b);
    shred_all(&b, "db-snapshots/prod").unwrap();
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
            said(shred_all(&b, name));
            *b.unreadable.lock() = None;
            assert!(b.objects.lock().iter().all(|(k, v)| before.get(k) == Some(v)), "{db}, {unreadable}");
            assert!(b.objects.lock().len() + 5 > before.len(), "{db}, {unreadable}");
        }
        assert_eq!(shred_all(&b, name).unwrap().remaining_objects, 0);
    }
    // Neither is a marker that nobody can read.
    let b = Arc::new(Bucket::default());
    database(&b, "prod/b", 3, 1);
    b.put("prod/b/branches/0123456789abcdef.json", b"half a marker".to_vec());
    let why = said(shred_all(&b, "prod"));
    assert!(why.contains("prod/b/branches/0123456789abcdef.json"), "{why}");
    assert_eq!(rows(&b, "prod/b").len(), 60);
}

/// Also what somebody else has put there: the exports and uploads of a customer. Below `shop/snapshots/acme` they are no files of `shop`.
#[test]
fn shred_deletes_what_others_have_put_there() {
    let files = [
        "export.csv", "uploads/ab/passport.jpg", "backup.sqlite3", "branches/list.json", "2026/scan.ltx",
        "generations/0123456789abcdef/snapshots/00000000.snapshot.lz4", "generations/0123456789abcdef/wal/00000000_00000000.wal.lz4",
        "0/0000000000000001-0000000000000001.ltx",
    ];
    // How many files of `shop` lie below that name.
    for (name, of_shop) in [
        ("customers/acme", false), ("shop/snapshots/acme", false), ("shop/ltx/acme", false), ("shop/branches/acme", false), ("shop/snapshots/eu/acme", false),
        ("shop/snapshots", true), ("shop/ltx", true), ("shop/branches", true),
    ] {
        let b = Arc::new(Bucket::default());
        database(&b, "shop", 3, 1);
        branch(&b, "shop", "preview");
        push_an_overlay(&b, "shop", "overlay");
        // A cleanup of `shop` that was killed has left this.
        b.put("shop/snapshots/.retiring/0b6c5a52-6d0f-4b0e-9a3e-0d8c1f7a2b11", b"[]".to_vec());
        let shop = [rows(&b, "shop"), rows(&b, "preview"), rows(&b, "overlay")];
        let before = b.objects.lock().clone();
        let below = before.keys().filter(|key| key.starts_with(&format!("{name}/"))).count();
        assert_eq!(below > 0, of_shop, "{name}");
        database(&b, name, 1, 1);
        for file in files {
            b.put(&format!("{name}/{file}"), b"customer data".to_vec());
        }
        // What the command prints.
        let report = serde_json::to_value(shred_prefix_with_store(b.clone(), name).unwrap()).unwrap();
        let left = if of_shop { serde_json::json!({ "shop": below }) } else { serde_json::Value::Null };
        assert_eq!((&report["remaining_objects"], &report["left_for_others"]), (&0.into(), &left), "{name}");
        assert!(*b.objects.lock() == before, "{name}");
        assert!([rows(&b, "shop"), rows(&b, "preview"), rows(&b, "overlay")] == shop, "{name}");
    }
}

/// A file that could belong to the database above stays. Then it's not all gone, and that has to be said.
#[test]
fn shred_says_what_it_is_not_sure_of() {
    for (name, file) in [
        ("shop/snapshots", "shop/snapshots/acme.ltx"), ("shop/ltx", "shop/ltx/deadbeef.lbp"), ("shop/ltx", "shop/ltx/base-notes.manifest"),
        ("shop/snapshots", "shop/snapshots/c00000000-notes.ltx"), ("shop/snapshots", "shop/snapshots/chunk-000001-old.ltx"),
    ] {
        let b = Arc::new(Bucket::default());
        database(&b, "shop", 3, 1);
        database(&b, name, 1, 1);
        b.put(file, b"whose is this?".to_vec());
        b.put(&format!("{name}/export.csv"), b"customer data".to_vec());
        for _ in 0..2 {
            let said = shred_prefix_with_store(b.clone(), name).unwrap_err().to_string();
            assert!(said.contains(&format!("'{name}' is NOT fully deleted: 1 file(s) are left")) && said.contains(&format!("'{file}'")), "{said}");
        }
        assert!(b.objects.lock().contains_key(file));
        assert!(!b.objects.lock().contains_key(&format!("{name}/export.csv")));
        b.delete_object(file).unwrap();
        assert_eq!(shred_prefix_with_store(b.clone(), name).unwrap().remaining_objects, 0);
        assert_eq!(rows(&b, "shop").len(), 60);
    }
}

/// While an overlay is being published, its manifest is `pending overlay ...`. Nobody can tell then what it needs, so nothing goes.
#[test]
fn shred_refuses_if_a_branch_has_a_manifest_that_nobody_can_read() {
    for name in ["prod", "prod/b"] {
        let b = Arc::new(Bucket::default());
        database(&b, "prod/b", 1, 1);
        branch(&b, "prod/b", "kid");
        b.put("kid/manifest.json", b"pending overlay 0b6c5a52-6d0f-4b0e-9a3e-0d8c1f7a2b11".to_vec());
        let before = b.objects.lock().clone();
        let said = said(shred_all(&b, name));
        assert!(said.contains("nothing was deleted. Nobody can say whether a branch still needs") && said.contains("read: 'kid/manifest.json'"), "{said}");
        assert!(!said.contains("shred the branch"), "nobody knows whose 'kid' is: {said}");
        assert!(*b.objects.lock() == before, "{name}");
        // It wasn't published in the end.
        b.objects.lock().retain(|key, _| !key.starts_with("kid/"));
        shred_all(&b, name).unwrap();
        assert!(b.objects.lock().is_empty(), "{name}");
    }
}

/// Somebody whose key sees one customer, and the markers for that one, can still delete everything of that customer.
#[test]
fn shred_looks_at_no_other_ones_markers() {
    for name in ["tenants/acme/main", "tenants/acme"] {
        let b = Arc::new(Bucket::default());
        for db in ["tenants/acme/main", "tenants/acme/cache", "tenants/other/main"] {
            database(&b, db, 1, 1);
        }
        push_an_overlay(&b, "tenants/other/main", "preview");
        *b.unlistable.lock() = Some("_litebucket_overlay_pins/".into());
        assert_eq!(shred_all(&b, name).unwrap().remaining_objects, 0);
        *b.unlistable.lock() = None;
        assert!(!b.objects.lock().keys().any(|key| key.starts_with(&format!("{name}/"))));
        assert_eq!(rows(&b, "preview").len(), 60);
    }
}

/// Without a look into that folder, nobody can tell whether a branch still needs it. Then it says which right is missing.
#[test]
fn shred_says_which_folder_a_key_has_to_see() {
    let b = Arc::new(Bucket::default());
    database(&b, "db-snapshots/prod", 1, 1);
    let before = b.objects.lock().clone();
    *b.unlistable.lock() = Some("db-branches/".into());
    let said = said(shred_prefix_with_store(b.clone(), "db-snapshots/prod"));
    assert!(said.contains("nothing was deleted. This key may not list 'db-branches/'") && said.contains("'db-snapshots/prod'"), "{said}");
    assert!(*b.objects.lock() == before);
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
        assert_eq!(shred_all(&b, other).unwrap().remaining_objects, 0, "{other}");
        let left: Vec<_> = b.objects.lock().keys().filter(|k| k.starts_with("a/")).cloned().collect();
        assert_eq!(left, of_a, "{other}");
        assert_eq!(rows(&b, "a"), before, "{other}");
        for _ in 0..3 {
            work(&b, "a", 12);
        }
        assert_eq!(rows(&b, "kid"), kid, "{other}");
    }
}

/// A copy of the bucket, to try something on.
fn fork(b: &Arc<Bucket>) -> Arc<Bucket> {
    Arc::new(Bucket { objects: Mutex::new(b.objects.lock().clone()), writes: AtomicU64::new(1_000_000), ..Default::default() })
}

/// As v0.8.1 has left it: the marker that holds the pieces is in the folder of another name, and the parent has none.
fn put_the_marker_where_v081_did(b: &Arc<Bucket>, parent: &str, folder: &str) -> String {
    let markers = markers_in(b);
    let marker = markers.iter().find(|marker| marker.starts_with(&format!("{parent}/branches/"))).unwrap();
    let (body, _) = b.objects.lock().remove(marker).unwrap();
    let mut pin: serde_json::Value = serde_json::from_slice(&body).unwrap();
    pin.as_object_mut().unwrap().remove("fork_manifest");
    pin["created_at_ms"] = 1.into();
    assert!(!pin["pinned_keys"].as_array().unwrap().is_empty());
    let there = format!("{folder}{}", marker.rsplit_once('/').unwrap().1);
    b.put(&there, serde_json::to_vec(&pin).unwrap());
    there
}

/// New markers are in the right folder. The ones that are there already protect their branches from now on, too.
#[test]
fn a_branch_of_an_older_version_keeps_its_data() {
    let file = local_file();
    for (parent, folder) in [
        ("db-snapshots", "db-branches/"), ("db-snapshots/prod", "db-branches/"), ("snapshots/prod", "branches/"), ("prod/snapshots", "prod/branches/"),
        ("prod/snapshots/x", "prod/branches/"), ("prod/ltx/snapshots", "prod/ltx/branches/"),
    ] {
        let b = Arc::new(Bucket::default());
        database(&b, "source", 1, 1);
        database(&b, "prod", 3, 1);
        branch(&b, "prod", "of-prod");
        database(&b, parent, 3, 1);
        branch(&b, parent, "kid");
        let marker = put_the_marker_where_v081_did(&b, parent, folder);
        let (kid, of_prod) = (rows(&b, "kid"), rows(&b, "of-prod"));
        let pieces = |b: &Arc<Bucket>| -> usize {
            let pin: serde_json::Value = serde_json::from_slice(&b.get_object(&marker).unwrap().body).unwrap();
            let there = b.objects.lock();
            pin["pinned_keys"].as_array().unwrap().iter().filter(|key| there.contains_key(key.as_str().unwrap())).count()
        };
        let all = pieces(&b);

        // Whoever would delete what is there asks the branch, as with every other one.
        let force = |b: &Arc<Bucket>, how: &str| match how {
            "clone" => clone_sqlite_prefix_with_store(b.clone(), "source", parent, None, None, true, None).map(drop),
            _ => branch_sqlite_prefix_with_store_ttl(b.clone(), "source", parent, None, true, None, None, true, None).map(drop),
        };
        for how in ["clone", "branch"] {
            let why = force(&fork(&b), how).unwrap_err().to_string();
            assert!(why.contains("active child branch(es): kid"), "{how} onto {parent}: {why}");
        }
        let pushed = fork(&b);
        push_sqlite_file_with_store(pushed.clone(), parent, &file, true).unwrap();
        for (what, b) in [("a cleanup", &b), ("push --force", &pushed)] {
            for _ in 0..4 {
                if what == "a cleanup" {
                    work(b, parent, 12);
                    work(b, "prod", 12);
                }
            }
            assert_eq!((rows(b, "kid"), pieces(b)), (kid.clone(), all), "{what} of {parent}");
            assert_eq!(rows(b, "of-prod"), of_prod, "{what} of {parent}");
            // Once the branch is gone, so are the pieces. Its marker stays, because the folder isn't ours.
            shred_prefix_with_store(b.clone(), "kid").unwrap();
            assert!(b.objects.lock().contains_key(&marker), "{what} of {parent}");
            if what == "a cleanup" {
                for _ in 0..4 {
                    work(b, parent, 12);
                }
            } else {
                push_sqlite_file_with_store(b.clone(), parent, &file, true).unwrap();
            }
            assert_eq!(pieces(b), 0, "{what} of {parent}");
            assert!(b.objects.lock().contains_key(&marker), "{what} of {parent}");
        }
    }
    std::fs::remove_file(file).unwrap();
}

/// `branch` writes the marker first, and v0.8.1 may be doing that while this version cleans up. That holds back nobody who replaces the
/// parent, since the branch may as well be gone.
#[test]
fn a_cleanup_waits_for_a_branch_that_is_just_being_made() {
    let file = local_file();
    for (age_ms, stay) in [(60_000, true), (2 * 3_600_000, false)] {
        let b = Arc::new(Bucket::default());
        database(&b, "db-snapshots", 3, 1);
        branch(&b, "db-snapshots", "kid");
        let marker = put_the_marker_where_v081_did(&b, "db-snapshots", "db-branches/");
        let mut pin: serde_json::Value = serde_json::from_slice(&b.get_object(&marker).unwrap().body).unwrap();
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
        pin["created_at_ms"] = (now - age_ms).into();
        b.put(&marker, serde_json::to_vec(&pin).unwrap());
        b.objects.lock().retain(|key, _| !key.starts_with("kid/"));
        for _ in 0..4 {
            work(&b, "db-snapshots", 12);
        }
        let there = pin["pinned_keys"].as_array().unwrap().iter().filter(|key| b.objects.lock().contains_key(key.as_str().unwrap())).count();
        assert_eq!(there > 0, stay, "{age_ms} ms: {there} pieces");
        push_sqlite_file_with_store(b.clone(), "db-snapshots", &file, true).unwrap();
        clone_sqlite_prefix_with_store(b.clone(), "db-snapshots", "copy", None, None, false, None).unwrap();
        clone_sqlite_prefix_with_store(b.clone(), "copy", "db-snapshots", None, None, true, None).unwrap();
    }
    std::fs::remove_file(file).unwrap();
}

/// A marker of v0.8.1 stays when its branch goes. By now, the name of the branch, or one below it, can belong to somebody else.
#[test]
fn shred_is_not_held_back_by_a_branch_that_is_gone() {
    for (parent, folder) in [("db-snapshots", "db-branches/"), ("prod", "prod/branches/"), ("prod/snapshots/x", "prod/branches/")] {
        for (theirs, commits) in [("kid", 0), ("kid", 3), ("kid/2026", 0), ("kid/2026", 3)] {
            for replaced in [false, true] {
                let what = format!("{parent}, {theirs}, {commits} commits, replaced: {replaced}");
                let b = Arc::new(Bucket::default());
                database(&b, parent, 3, 1);
                branch(&b, parent, "kid");
                let marker = b.objects.lock().iter().find(|(key, _)| key.contains("branches/")).map(|(key, (body, _))| (key.clone(), body.clone())).unwrap();
                shred_prefix_with_store(b.clone(), "kid").unwrap();
                b.put(&format!("{folder}{}", marker.0.rsplit_once('/').unwrap().1), marker.1.to_vec());
                if commits == 0 {
                    drop(new_database(&b, theirs));
                } else {
                    database(&b, theirs, commits, 1);
                }
                let before = rows(&b, theirs);
                if replaced {
                    clone_sqlite_prefix_with_store(b.clone(), theirs, parent, None, None, true, None).unwrap_or_else(|e| panic!("{what}: {e}"));
                } else {
                    shred_prefix_with_store(b.clone(), parent).unwrap_or_else(|e| panic!("{what}: {e}"));
                }
                assert!(rows(&b, theirs) == before, "{what}");
            }
        }
    }
}

/// If nobody can say what is in that folder, the cleanup deletes nothing.
#[test]
fn a_cleanup_that_cannot_read_an_old_marker_deletes_nothing() {
    for unreadable in ["db-branches/", "db-branches/0"] {
        let b = Arc::new(Bucket::default());
        database(&b, "db-snapshots", 3, 1);
        b.put("db-branches/0123456789abcdef.json", if unreadable.ends_with('/') { b"{}".to_vec() } else { b"{".to_vec() });
        if unreadable.ends_with('/') {
            *b.unreadable.lock() = Some(unreadable.into());
        }
        let before: Vec<_> = b.objects.lock().keys().cloned().collect();
        work(&b, "db-snapshots", 12);
        assert!(before.iter().all(|key| b.objects.lock().contains_key(key)), "{unreadable}");
    }
}

/// `prod` with a branch, two branches of that one, one of an older state, and one that has nothing of `prod` left.
fn with_branches(b: &Arc<Bucket>) -> Vec<&'static str> {
    database(b, "prod", 3, 1);
    branch(b, "prod", "prod/sandboxes/a");
    branch(b, "prod/sandboxes/a", "prod/sandboxes/a/checkpoints/1");
    branch(b, "prod/sandboxes/a", "prod/before");
    // Of an older state: that is copied, and still a branch.
    let txid = inspect_prefix_with_store(b.clone(), "prod").unwrap().head_txid - 1;
    let r = branch_sqlite_prefix_with_store_ttl(b.clone(), "prod", "prod/older", Some(txid), false, None, None, true, None).unwrap();
    assert!(!r.virtual_branch);
    branch(b, "prod", "prod/on-its-own");
    let db = open(b, "prod/on-its-own");
    db.conn().execute("UPDATE t SET v = hex(randomblob(1500))", []).unwrap();
    db.compact_and_gc().unwrap();
    drop(db);
    // It reads nothing of `prod` any more, and comes before its parent in the alphabet.
    branch(b, "prod/on-its-own", "prod/a-second-one");
    let manifest: SnapshotManifest = serde_json::from_slice(&b.get_object("prod/a-second-one/manifest.json").unwrap().body).unwrap();
    assert_eq!(manifest.parent_prefixes, ["prod/on-its-own"]);
    vec!["prod/a-second-one", "prod/before", "prod/older", "prod/on-its-own", "prod/sandboxes/a", "prod/sandboxes/a/checkpoints/1"]
}

fn others_below(shredded: Result<ShredReport, VfsError>) -> Vec<String> {
    match shredded {
        Err(VfsError::DatabasesBelow { others, .. }) => others,
        other => panic!("{other:?}"),
    }
}

/// A database only belongs to the one above if its own manifest says that it came from there, whatever its name is.
#[test]
fn shred_only_takes_branches_along() {
    let b = Arc::new(Bucket::default());
    let branches = with_branches(&b);
    database(&b, "elsewhere", 1, 1);
    // They all stop the deletion, and nothing is gone.
    type Make = fn(&Arc<Bucket>, &str);
    let others: [(&str, Make); 6] = [
        ("prod/queue", |b, name| database(b, name, 3, 1)),
        ("prod/small", |b, name| {
            open(b, name).conn().execute_batch("CREATE TABLE t (id)").unwrap();
            assert!(!b.objects.lock().contains_key(&format!("{name}/manifest.json")));
        }),
        // `litebucket clone`, and `litebucket branch --copy`
        ("prod/clone", |b, name| drop(clone_sqlite_prefix_with_store(b.clone(), "prod", name, None, None, false, None).unwrap())),
        ("prod/sandboxes/of-elsewhere", |b, name| branch(b, "elsewhere", name)),
        ("prod/sandboxes/a/queue", |b, name| database(b, name, 0, 0)),
        ("prod/unreadable", |b, name| {
            branch(b, "prod", name);
            b.put(&format!("{name}/manifest.json"), b"{".to_vec());
        }),
    ];
    for (name, make) in others {
        let b = fork(&b);
        make(&b, name);
        let before = b.objects.lock().clone();
        let refused = shred_prefix_with_store(b.clone(), "prod");
        assert_eq!(refused.as_ref().unwrap_err().to_string(), format!("nothing was deleted. Below 'prod' there are databases that aren't its branches (1): '{name}'"));
        assert_eq!(others_below(refused), [name]);
        assert!(*b.objects.lock() == before, "{name}");
        shred_all(&b, "prod").unwrap();
        assert!(b.objects.lock().keys().all(|k| k.starts_with("elsewhere/")), "{name}");
    }
    assert!(branches.iter().all(|name| b.objects.lock().keys().any(|k| k.starts_with(&format!("{name}/")))));
    assert_eq!(shred_prefix_with_store(b.clone(), "prod/").unwrap().remaining_objects, 0);
    assert!(b.objects.lock().keys().all(|k| !k.starts_with("prod/")));

    // The branch in the middle lies elsewhere, and needs `prod`.
    let b = Arc::new(Bucket::default());
    database(&b, "prod", 3, 1);
    branch(&b, "prod", "outside");
    branch(&b, "outside", "prod/from-outside");
    assert!(said(shred_prefix_with_store(b.clone(), "prod")).contains("'outside' needs 'prod'"));

    // Locks and leases without any rows are no database.
    let b = Arc::new(Bucket::default());
    database(&b, "prod", 3, 1);
    b.put("prod/queue/write_lock.json", b"{}".to_vec());
    b.put("prod/cache/lease.json", b"{}".to_vec());
    shred_prefix_with_store(b.clone(), "prod").unwrap();
    assert!(b.objects.lock().is_empty());

    // A name that is no database itself has no branches, however many databases lie below it.
    let b = Arc::new(Bucket::default());
    let names: Vec<_> = (0..12).map(|n| format!("customers/{n:02}/main")).collect();
    names.iter().for_each(|name| database(&b, name, 0, 0));
    let refused = shred_prefix_with_store(b.clone(), "customers");
    let said = refused.as_ref().unwrap_err().to_string();
    assert!(said.contains("(12): 'customers/00/main', ") && said.ends_with(", 'customers/09/main', and 2 more"), "{said}");
    assert_eq!(others_below(refused), names);
}

/// The branch in the middle is gone. Whatever still reads pieces of `prod` is one of its branches all the same.
#[test]
fn shred_takes_a_branch_along_whose_own_parent_is_gone() {
    let b = Arc::new(Bucket::default());
    database(&b, "prod", 3, 1);
    branch(&b, "prod", "prod/a");
    branch(&b, "prod/a", "prod/b");
    shred_prefix_with_store(b.clone(), "prod/a").unwrap();
    shred_prefix_with_store(b.clone(), "prod").unwrap();
    assert!(b.objects.lock().is_empty());
}

/// Up to v0.8.3, a branch noted its origin as somebody typed it. Once it reads nothing of its parent any more, nothing else says so.
#[test]
fn a_branch_of_a_typed_name_is_a_branch_all_the_same() {
    let b = Arc::new(Bucket::default());
    database(&b, "app/production", 1, 1);
    branch(&b, "app/production", "app/production/kid");
    let db = open(&b, "app/production/kid");
    db.conn().execute("UPDATE t SET v = hex(randomblob(1500))", []).unwrap();
    db.compact_and_gc().unwrap();
    drop(db);
    let key = "app/production/kid/manifest.json";
    let mut manifest: serde_json::Value = serde_json::from_slice(&b.get_object(key).unwrap().body).unwrap();
    assert_eq!((&manifest["fork_parent_prefix"], manifest.get("parent_prefixes")), (&"app/production".into(), None));
    manifest["fork_parent_prefix"] = "/app//production".into();
    b.put(key, serde_json::to_vec(&manifest).unwrap());
    shred_prefix_with_store(b.clone(), "app/production").unwrap();
    assert!(b.objects.lock().is_empty());
}

/// A manifest that can't be read just now says nothing about whose the database is.
#[test]
fn shred_deletes_nothing_if_a_manifest_cannot_be_read() {
    let b = Arc::new(Bucket::default());
    for unreadable in with_branches(&b).into_iter().map(|name| format!("{name}/manifest.json")) {
        let before = b.objects.lock().clone();
        *b.unreadable.lock() = Some(unreadable.clone());
        let why = shred_prefix_with_store(b.clone(), "prod").unwrap_err().to_string();
        assert!(why.contains("503") && why.contains(&unreadable), "{why}");
        assert!(*b.objects.lock() == before, "{unreadable}");
    }
}

/// Manifests aren't encrypted, so whoever deletes a customer needs no key.
#[test]
fn shred_needs_no_key_to_know_the_branches() {
    let b = Arc::new(Bucket::default());
    let key = |customer: &str| Some(EncryptionKey::from_bytes([7; 32]).derive_for_tenant(customer).unwrap());
    for (customer, name) in [("acme", "acme"), ("other", "acme/queue")] {
        let db = open_with(&b, name, |o| o.encryption_key = key(customer));
        db.conn().execute_batch("CREATE TABLE t (id, v); INSERT INTO t VALUES (1, hex(randomblob(90000)))").unwrap();
        db.compact_and_gc().unwrap();
    }
    for (to, txid) in [("acme/preview", None), ("acme/older", Some(2))] {
        branch_sqlite_prefix_with_store_ttl(b.clone(), "acme", to, txid, false, key("acme"), key("acme"), true, None).unwrap();
    }
    assert_eq!(others_below(shred_prefix_with_store(b.clone(), "acme")), ["acme/queue"]);
    b.objects.lock().retain(|k, _| !k.starts_with("acme/queue/"));
    shred_prefix_with_store(b.clone(), "acme").unwrap();
    assert!(b.objects.lock().is_empty());
}
