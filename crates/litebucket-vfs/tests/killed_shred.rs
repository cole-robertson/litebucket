//! A `shred` that is stopped halfway: it says so, the next one finishes, and nobody who uses the name
//! again meanwhile gets a part of the old database.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Once};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{
    S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_ttl, clone_sqlite_prefix_with_store,
    gc_expired_branches_with_store, push_sqlite_file_with_store, shred_prefix_with_store,
};
use parking_lot::Mutex;

type Objects = BTreeMap<String, (Bytes, String)>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<Objects>,
    writes: AtomicU64,
    /// So many more deletions work, then none.
    deletions: Mutex<Option<usize>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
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
    let objects = b.objects.lock().clone();
    objects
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
