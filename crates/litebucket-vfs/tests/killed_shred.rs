//! A `shred` that is stopped halfway: it says so, the next one finishes, and nobody who uses the name
//! again meanwhile gets a part of the old database.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Once};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{
    S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_ttl, clone_sqlite_prefix_with_store,
    VfsError, gc_expired_branches_with_store, push_sqlite_file_with_store, shred_prefix_with_databases_below, shred_prefix_with_store,
};
use parking_lot::Mutex;

type Objects = BTreeMap<String, (Bytes, String)>;
type Happens = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<Objects>,
    writes: AtomicU64,
    /// So many more deletions work, then none.
    deletions: Mutex<Option<usize>>,
    /// What `put_object` answers instead of writing.
    no_put: Mutex<Option<u16>>,
    /// After so many more requests, this happens before the next one.
    meanwhile: Mutex<Option<(usize, Happens)>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
    }
    fn request(&self) {
        let mut meanwhile = self.meanwhile.lock();
        let now = meanwhile.take_if(|(left, _)| *left == 0);
        if let Some((left, _)) = meanwhile.as_mut() {
            *left -= 1;
        }
        drop(meanwhile);
        if let Some((_, happens)) = now {
            happens();
        }
    }
    fn keys(&self, prefix: &str) -> Vec<String> {
        self.objects.lock().keys().filter(|k| k.starts_with(prefix)).cloned().collect()
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.request();
        let found = self.objects.lock().get(key).cloned();
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.request();
        if let Some(status) = *self.no_put.lock() {
            return Err(S3Error::Status { status, key: key.into(), body: "<Code>AccessDenied</Code>".into() });
        }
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
        self.request();
        if let Some(left) = self.deletions.lock().as_mut() {
            if *left == 0 {
                return Err(S3Error::Status { status: 403, key: key.into(), body: String::new() });
            }
            *left -= 1;
        }
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.request();
        let objects = self.objects.lock();
        let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        true
    }
}

const MAIN: &str = "app/main";
const OLD: &str = "app/old";

fn try_open(b: &Arc<Bucket>, prefix: &str) -> Result<S3SqliteDb, String> {
    let mut o = S3VfsOptions::new(prefix);
    o.disk_cache_bytes = 0;
    o.snapshot_chunk_pages = 4;
    S3SqliteDb::open_with_store(b.clone(), o).map_err(|e| e.to_string())
}

/// Every table with its rows, or why there is no answer.
fn read(b: &Arc<Bucket>, prefix: &str) -> Result<Vec<String>, String> {
    let db = try_open(b, prefix)?;
    let list = |q: &str| -> rusqlite::Result<Vec<String>> { db.conn().prepare(q)?.query_map([], |r| r.get(0))?.collect() };
    let mut out = Vec::new();
    for t in list("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY 1").map_err(|e| e.to_string())? {
        let rows = list(&format!("SELECT id || '=' || length(v) FROM {t} ORDER BY id")).map_err(|e| e.to_string())?;
        out.push(format!("{t}: {}", rows.join(" ")));
    }
    Ok(out)
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    /// Never compacted: every commit since the first.
    Small,
    /// A snapshot, and every commit since the first.
    Snapshot,
    /// A snapshot and the last 32 commits. The older ones were cleaned up.
    CleanedUp,
    /// The same, with older commits merged into larger files.
    RolledUp,
    /// One big commit in the middle, which holds the whole database.
    BigCommit,
    /// Branches that share the parent's data: with commits only, and with a snapshot of their own.
    Branch,
    CompactedBranch,
}
const SHAPES: [Shape; 7] = [
    Shape::Small, Shape::Snapshot, Shape::CleanedUp, Shape::RolledUp, Shape::BigCommit, Shape::Branch,
    Shape::CompactedBranch,
];

fn commit(db: &S3SqliteDb, n: usize) {
    for _ in 0..n {
        db.conn().execute("INSERT INTO t (v) VALUES (randomblob(50))", []).unwrap();
    }
}

/// `app/old`, which is about to be deleted.
fn old(shape: Shape) -> Objects {
    static ENV: Once = Once::new();
    // Merge commits at once instead of after some minutes. No other thread reads the environment yet:
    // every test comes through here first.
    ENV.call_once(|| unsafe {
        std::env::set_var("LITEBUCKET_L1_ROLLUP_WINDOW", "4");
        std::env::set_var("LITEBUCKET_L1_MIN_AGE_SECS", "0");
    });
    let b = Arc::new(Bucket::default());
    let is_branch = matches!(shape, Shape::Branch | Shape::CompactedBranch);
    let mut db = try_open(&b, if is_branch { MAIN } else { OLD }).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)").unwrap();
    commit(&db, 3);
    match shape {
        Shape::Small => {}
        Shape::Snapshot => {
            db.compact_and_gc().unwrap();
        }
        Shape::CleanedUp => {
            commit(&db, 40);
            db.compact_and_gc().unwrap();
        }
        Shape::RolledUp => {
            commit(&db, 40);
            db.compact().unwrap();
            let mut o = S3VfsOptions::new(OLD);
            o.disk_cache_bytes = 0;
            o.snapshot_chunk_pages = 4;
            // Keep a day of history: nothing is dropped, and what is older than 32 commits is merged.
            o.retain_duration_secs = 86_400;
            S3SqliteDb::open_with_store(b.clone(), o).unwrap().compact_and_gc().unwrap();
            assert!(b.keys("app/old/ltx/").iter().any(|k| k.contains("-l1-")), "nothing was merged");
        }
        Shape::BigCommit => {
            db.conn().execute("INSERT INTO t (v) VALUES (randomblob(60000))", []).unwrap();
        }
        Shape::Branch | Shape::CompactedBranch => {
            db.compact_and_gc().unwrap();
            commit(&db, 2);
            let r = branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, OLD, None, false, None, None, true, Some(60));
            assert!(r.unwrap().virtual_branch);
            db = try_open(&b, OLD).unwrap();
        }
    }
    commit(&db, 2);
    if matches!(shape, Shape::CompactedBranch) {
        db.compact_and_gc().unwrap();
        commit(&db, 2);
    }
    drop(db);
    b.objects.lock().clone()
}

/// Calls `then` for every point at which a `shred` of `app/old` can stop: how many deletions worked, and
/// the bucket. Before that, checks that it said so.
fn stopped_everywhere(shape: Shape, mut then: impl FnMut(usize, &Arc<Bucket>)) {
    let objects = old(shape);
    let total = objects.keys().filter(|k| k.starts_with("app/old/")).count();
    let markers = objects.keys().filter(|k| k.starts_with("app/main/branches/")).count();
    for n in 0..total {
        let b = Arc::new(Bucket::default());
        *b.objects.lock() = objects.clone();
        b.writes.store(1 << 30, SeqCst);
        *b.deletions.lock() = Some(markers + n);
        let error = shred_prefix_with_store(b.clone(), OLD).unwrap_err().to_string();
        *b.deletions.lock() = None;
        assert!(error.contains("NOT fully deleted") && error.contains("Run shred again"), "{shape:?} {n}: {error}");
        assert_eq!(b.keys("app/old/").len(), total - n);
        then(n, &b);
    }
}

#[test]
fn the_next_shred_finishes() {
    for shape in SHAPES {
        stopped_everywhere(shape, |n, b| {
            let report = shred_prefix_with_store(b.clone(), OLD).unwrap();
            assert_eq!(report.remaining_objects, 0, "{shape:?} {n}");
            assert!(report.deleted_objects > 0);
            assert_eq!(b.keys("app/old/"), Vec::<String>::new());
            assert_eq!(b.keys("app/main/branches/"), Vec::<String>::new());
        });
    }
}

/// What a stopped `shred` leaves opens as the whole old database or not at all, never as a part of it.
/// So a new database under the name can't take a leftover commit for its own.
#[test]
fn a_new_database_never_gets_a_part_of_the_old_one() {
    for shape in SHAPES {
        let whole = {
            let b = Arc::new(Bucket::default());
            *b.objects.lock() = old(shape);
            read(&b, OLD).unwrap()
        };
        let rows = whole[0].split(' ').count();
        let (mut still_whole, mut refused, mut empty) = (0, 0, 0);
        stopped_everywhere(shape, |n, b| {
            let what = format!("{shape:?}, stopped after {n} deletions");
            let created = try_open(b, OLD).and_then(|db| {
                db.conn().execute_batch("CREATE TABLE new (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO new VALUES (1, 'abc');").map_err(|e| e.to_string())?;
                // It lives on: more commits, a compaction, and a cleanup.
                for _ in 0..40 {
                    db.conn().execute("UPDATE new SET v = randomblob(3)", []).map_err(|e| e.to_string())?;
                }
                db.compact_and_gc().map_err(|e| e.to_string()).map(drop)
            });
            match created {
                Err(e) => {
                    assert!(e.contains("no commits for txid"), "{what}: {e}");
                    refused += 1;
                }
                Ok(()) => {
                    let mut now = read(b, OLD).unwrap();
                    assert_eq!(now.remove(0), "new: 1=3", "{what}");
                    if now.is_empty() {
                        empty += 1;
                    } else {
                        assert_eq!(now[0].split(' ').count(), rows, "{what}: a part of the old rows");
                        still_whole += 1;
                    }
                }
            }
        });
        println!("{shape:?}: the old database is still whole {still_whole}, refused {refused}, only the new one {empty}");
    }
}

/// `push`, `branch` and `clone` onto the name: they are refused, or the name then holds exactly what
/// was put there. A later gc for the old TTL leaves it alone.
#[test]
fn a_copy_under_the_name_is_exactly_that_copy() {
    let file = std::env::temp_dir().join(format!("lb-killed-shred-{}.sqlite3", uuid::Uuid::new_v4()));
    let sql = "CREATE TABLE new (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO new VALUES (1, 'abc');";
    rusqlite::Connection::open(&file).unwrap().execute_batch(sql).unwrap();
    for shape in SHAPES {
        for how in ["push", "push --force", "branch", "branch --force", "clone", "clone --force"] {
            let (mut refused, mut done) = (0, 0);
            stopped_everywhere(shape, |n, b| {
                let what = format!("{how}, {shape:?}, stopped after {n} deletions");
                let force = how.ends_with("--force");
                try_open(b, "app/other").unwrap().conn().execute_batch(sql).unwrap();
                let r = match how.split(' ').next().unwrap() {
                    "push" => push_sqlite_file_with_store(b.clone(), OLD, &file, force).map(drop),
                    "branch" => branch_sqlite_prefix_with_store_ttl(b.clone(), "app/other", OLD, None, force, None, None, true, None).map(drop),
                    _ => clone_sqlite_prefix_with_store(b.clone(), "app/other", OLD, None, None, force, None).map(drop),
                };
                match r {
                    Err(e) if force => panic!("{what}: {e}"),
                    Err(_) => refused += 1,
                    Ok(()) => {
                        gc_expired_branches_with_store(b.clone(), None, Some(4_000_000_000_000), false).unwrap();
                        assert_eq!(read(b, OLD).unwrap(), ["new: 1=3"], "{what}");
                        try_open(b, OLD).unwrap().compact_and_gc().unwrap();
                        assert_eq!(read(b, OLD).unwrap(), ["new: 1=3"], "{what}");
                        done += 1;
                    }
                }
            });
            println!("{how} over {shape:?}: refused {refused}, done {done}");
        }
    }
    std::fs::remove_file(&file).unwrap();
}

const NOTE: &str = "app/main/shredding.json";

fn bucket_with(objects: &Objects) -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    *b.objects.lock() = objects.clone();
    b.writes.store(1 << 30, SeqCst);
    b
}

fn branch(b: &Arc<Bucket>, from: &str, to: &str, txid: Option<u64>) -> S3SqliteDb {
    let r = branch_sqlite_prefix_with_store_ttl(b.clone(), from, to, txid, false, None, None, true, None);
    assert_eq!(r.unwrap().virtual_branch, txid.is_none());
    try_open(b, to).unwrap()
}

/// `app/main` with branches of every kind below it. Everything in the bucket goes with it.
fn with_branches() -> Objects {
    let b = Arc::new(Bucket::default());
    let db = try_open(&b, MAIN).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)").unwrap();
    commit(&db, 5);
    db.compact_and_gc().unwrap();
    drop(db);
    // It has nothing but a manifest, and the last one here reads nothing of anybody: only its manifest says that it came from there.
    drop(branch(&b, MAIN, "app/main/a", None));
    assert_eq!(b.keys("app/main/a/"), ["app/main/a/manifest.json"]);
    commit(&branch(&b, "app/main/a", "app/main/a/kid", None), 2);
    let db = branch(&b, MAIN, "app/main/m", None);
    commit(&db, 1);
    db.compact_and_gc().unwrap();
    commit(&db, 1);
    drop(db);
    drop(branch(&b, MAIN, "app/main/older", Some(3)));
    assert!(b.keys("app/main/older/").contains(&"app/main/older/ltx/0000000000000001.ltx".to_string()), "{:?}", b.keys("app/main/older/"));
    let db = branch(&b, "app/main/a", "app/main/z", None);
    db.conn().execute("UPDATE t SET v = randomblob(60)", []).unwrap();
    db.compact_and_gc().unwrap();
    drop(db);
    let manifest = String::from_utf8(b.get_object("app/main/z/manifest.json").unwrap().body.to_vec()).unwrap();
    assert!(manifest.contains(r#""fork_parent_prefix":"app/main/a""#) && !manifest.contains("parent_prefixes"), "{manifest}");
    b.objects.lock().clone()
}

/// `shred` of `app/main` with its branches, stopped at every deletion, also at the one of its own note.
fn stopped_with_branches(mut then: impl FnMut(usize, Arc<Bucket>)) {
    let objects = with_branches();
    for n in 0..=objects.len() {
        let b = bucket_with(&objects);
        *b.deletions.lock() = Some(n);
        let error = shred_prefix_with_store(b.clone(), MAIN).unwrap_err().to_string();
        *b.deletions.lock() = None;
        assert!(error.contains("Run shred again"), "{n}: {error}");
        assert_eq!(b.keys("").len(), objects.len() + 1 - n);
        then(n, b);
    }
}

/// The manifests go first, and only they say that these are branches.
#[test]
fn the_next_shred_finishes_the_branches_too() {
    stopped_with_branches(|n, b| {
        let again = bucket_with(&b.objects.lock());
        let r = shred_prefix_with_store(again.clone(), MAIN).unwrap();
        assert_eq!((r.deleted_objects, r.remaining_objects), (b.keys("").len(), 0), "{n}");
        assert_eq!(again.keys(""), Vec::<String>::new(), "{n}");
        // It gets there however often it stops.
        for left in (0..b.keys("").len()).rev() {
            *b.deletions.lock() = Some(1);
            let r = shred_prefix_with_store(b.clone(), MAIN);
            assert_eq!((r.is_ok(), b.keys("").len()), (left == 0, left), "{n}: {r:?}");
        }
    });
}

/// Between two runs, somebody uses the name of a branch for something else. That isn't a branch any more, and nobody has said that it can go.
#[test]
fn a_branch_name_that_is_used_again_stops_the_next_shred() {
    type Make = fn(&Arc<Bucket>, &str);
    let new: [(&str, Make); 4] = [
        ("a small database", |b, name| drop(new_database(b, name))),
        ("a compacted one", |b, name| drop(new_database(b, name).compact_and_gc().unwrap())),
        ("a clone", |b, name| drop(clone_sqlite_prefix_with_store(b.clone(), "other", name, None, None, false, None).unwrap())),
        ("a branch of another one", |b, name| drop(branch(b, "other", name, None))),
    ];
    stopped_with_branches(|n, stopped| {
        // The second one is a full copy, so it had a commit with the number 1, like every new database.
        for (name, (what, make)) in ["app/main/m", "app/main/older"].into_iter().flat_map(|name| new.map(|new| (name, new))) {
            let b = bucket_with(&stopped.objects.lock());
            new_database(&b, "other").compact_and_gc().unwrap();
            shred_prefix_with_store(b.clone(), name).unwrap();
            make(&b, name);
            let before = b.objects.lock().clone();
            match shred_prefix_with_store(b.clone(), MAIN) {
                Err(VfsError::DatabasesBelow { others, .. }) => assert_eq!(others, [name], "{n}, {what}"),
                other => panic!("{n}, {what} at {name}: {other:?}"),
            }
            assert!(*b.objects.lock() == before, "{n}, {what} at {name}");
            shred_prefix_with_databases_below(b.clone(), MAIN).unwrap();
            assert_eq!(b.keys("app/"), Vec::<String>::new(), "{n}, {what}");
        }
    });
}

fn new_database(b: &Arc<Bucket>, name: &str) -> S3SqliteDb {
    let db = try_open(b, name).unwrap();
    db.conn().execute_batch("CREATE TABLE new (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO new VALUES (1, 'abc')").unwrap();
    db
}

/// A second `shred` begins between any two requests of the first one. It gets so far, and to its end so many requests later. Neither
/// takes what the other one has left for another database.
#[test]
fn two_shreds_at_the_same_moment() {
    let objects = with_branches();
    for gets_to in [0, 1, 3, 5, 8, 12, objects.len()] {
        for later in [0, 1, 2, 3, 5, 8, 13] {
            for n in 0.. {
                let b = bucket_with(&objects);
                let (other, begun) = (b.clone(), Arc::new(AtomicU64::new(0)));
                let now = begun.clone();
                let ends = |b: Arc<Bucket>| assert!(shred_prefix_with_store(b, MAIN).is_ok());
                let begins = move || {
                    now.store(1, SeqCst);
                    *other.deletions.lock() = Some(gets_to);
                    assert_eq!(shred_prefix_with_store(other.clone(), MAIN).is_ok(), other.keys("").is_empty());
                    *other.deletions.lock() = None;
                    let b = other.clone();
                    *other.meanwhile.lock() = Some((later, Box::new(move || ends(b))));
                };
                *b.meanwhile.lock() = Some((n, Box::new(begins)));
                let r = shred_prefix_with_store(b.clone(), MAIN);
                *b.meanwhile.lock() = None;
                // It can find something gone that it has just listed, and says so.
                assert!(!matches!(r, Err(VfsError::DatabasesBelow { .. })), "at request {n}, {gets_to} deletions, the end {later} requests later: {r:?}");
                if let Err(e) = r {
                    assert!(e.to_string().contains("can't be read"), "{e}");
                    shred_prefix_with_store(b.clone(), MAIN).unwrap();
                }
                assert_eq!(b.keys(""), Vec::<String>::new(), "at request {n}, {gets_to} deletions, the end {later} requests later");
                if begun.load(SeqCst) == 0 {
                    assert!(n > objects.len(), "{n}");
                    break;
                }
            }
        }
    }
}

/// Without its note, a deletion that breaks off couldn't be finished. So nothing goes before it is there, not even the marker that keeps
/// a parent from cleaning up what `app/main` still reads.
#[test]
fn without_the_note_nothing_is_deleted() {
    let b = Arc::new(Bucket::default());
    new_database(&b, "app/base").compact_and_gc().unwrap();
    drop(branch(&b, "app/base", MAIN, None));
    drop(branch(&b, MAIN, "app/main/a", None));
    let before = b.objects.lock().clone();
    assert!(before.keys().any(|k| k.starts_with("app/base/branches/")));
    for (status, says) in [(403, "This key may not write 'app/main/shredding.json' (s3:PutObject)"), (503, "'app/main/shredding.json' can't be written")] {
        *b.no_put.lock() = Some(status);
        let error = shred_prefix_with_store(b.clone(), MAIN).unwrap_err().to_string();
        assert!(error.contains("nothing was deleted") && error.contains(says), "{error}");
        assert!(*b.objects.lock() == before, "{status}");
    }
    // Without branches there is no note, so such a key can go on deleting.
    shred_prefix_with_store(b.clone(), "app/main/a").unwrap();
    shred_prefix_with_store(b.clone(), MAIN).unwrap();
    assert!(b.keys("app/main/").is_empty() && !b.keys("app/base/").is_empty());
}

/// If the very last deletion fails, only the note is left. It isn't a database, and it is in nobody's way.
#[test]
fn a_note_that_stays_behind_is_no_database() {
    let file = std::env::temp_dir().join(format!("litebucket-note-{}.sqlite3", uuid::Uuid::new_v4()));
    rusqlite::Connection::open(&file).unwrap().execute_batch("CREATE TABLE new (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO new VALUES (1, 'abc')").unwrap();
    let mut last = None;
    stopped_with_branches(|_, b| last = Some(b.objects.lock().clone()));
    let last = last.unwrap();
    assert_eq!(last.keys().collect::<Vec<_>>(), [NOTE]);
    assert_eq!(shred_prefix_with_store(bucket_with(&last), "app").unwrap().remaining_objects, 0);
    type Make<'a> = &'a dyn Fn(&Arc<Bucket>);
    let new: [(&str, Make); 4] = [
        ("an app", &|b| drop(new_database(b, MAIN))),
        ("clone", &|b| drop(clone_sqlite_prefix_with_store(b.clone(), "other", MAIN, None, None, false, None).unwrap())),
        ("branch", &|b| drop(branch(b, "other", MAIN, None))),
        ("push", &|b| drop(push_sqlite_file_with_store(b.clone(), MAIN, &file, false).unwrap())),
    ];
    for (what, make) in new {
        let b = bucket_with(&last);
        new_database(&b, "other").compact_and_gc().unwrap();
        make(&b);
        assert_eq!(read(&b, MAIN).unwrap(), ["new: 1=3"], "{what}");
        shred_prefix_with_store(b.clone(), MAIN).unwrap();
        assert_eq!(b.keys("app/"), Vec::<String>::new(), "{what}");
    }
    std::fs::remove_file(&file).unwrap();
}
