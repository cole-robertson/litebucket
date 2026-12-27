//! `branch` shares the parent's chunks. It reads the parent's manifest, and then writes a marker that
//! tells the parent's cleanup to keep them. A compaction can land in between and delete them.
//!
//! `clone` copies the chunks. It reads the manifest, and then lists the commits after it. A compaction in
//! between can delete the first of these.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{
    S3SqliteDb, S3VfsOptions, SnapshotManifest, branch_sqlite_prefix_with_store_ttl, clone_sqlite_prefix_with_store,
};
use parking_lot::Mutex;

type Hook = Box<dyn FnMut() + Send>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    /// Runs each time before a marker (`branches/*.json`) is written.
    before_marker: Mutex<Option<Hook>>,
    /// Runs once, before the next list of the parent's commits.
    before_list: Mutex<Option<Hook>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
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
        if key.contains("/branches/") {
            let hook = self.before_marker.lock().take();
            if let Some(mut run) = hook {
                run();
                *self.before_marker.lock() = Some(run);
            }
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
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        if prefix == format!("{MAIN}/ltx/") {
            let hook = self.before_list.lock().take();
            if let Some(mut run) = hook {
                run();
            }
        }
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
const COPY: &str = "app/copy";

/// Default settings, except for the automatic compaction: Ruby and Laravel turn it on, every 16 commits.
fn open(b: &Arc<Bucket>, prefix: &str, compact_every: u64) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.disk_cache_bytes = 0;
    o.compact_every_txids = compact_every;
    S3SqliteDb::open_with_store(b.clone(), o).unwrap()
}

/// Count and total length of the rows, if the database is sound.
fn rows(db: &S3SqliteDb) -> Result<String, String> {
    let one = |q: &str| db.conn().query_row(q, [], |r| r.get::<_, String>(0)).map_err(|e| e.to_string());
    let found = one("SELECT count(*) || ' rows, ' || sum(n) || ', ' || sum(length(v)) FROM t")?;
    match one("PRAGMA integrity_check")? {
        ok if ok == "ok" => Ok(found),
        bad => Err(bad),
    }
}

/// Branches while `parent_does` runs in the window, once per attempt. Afterwards the copy must be sound
/// and hold what the parent held at one moment, or `branch` must have failed and left nothing behind.
fn branch_while(b: &Arc<Bucket>, main: S3SqliteDb, parent_does: impl Fn(&S3SqliteDb) + Send + 'static) -> Result<(), String> {
    let held = Arc::new(Mutex::new(vec![rows(&main).unwrap()]));
    let holds = held.clone();
    *b.before_marker.lock() = Some(Box::new(move || {
        parent_does(&main);
        holds.lock().push(rows(&main).unwrap());
    }));
    let report = branch_sqlite_prefix_with_store_ttl(b.clone(), MAIN, COPY, None, false, None, None, true, None);
    *b.before_marker.lock() = None;
    if let Err(e) = report {
        let left: Vec<_> = b.objects.lock().keys().filter(|k| k.contains("/branches/") || k.starts_with(COPY)).cloned().collect();
        assert_eq!(left, Vec::<String>::new());
        return Err(e.to_string());
    }
    let copy = rows(&open(b, COPY, 0));
    let held = held.lock();
    assert!(copy.as_ref().is_ok_and(|c| held.contains(c)), "{copy:?}, but the parent held {held:?}");
    Ok(())
}

/// Writes until a cleanup has deleted this file. A cleanup keeps what the snapshots before it need, so one isn't enough,
/// and without a deleted file the test would check nothing. `by_hand`: nothing compacts by itself.
fn go_on_until_deleted(b: &Arc<Bucket>, main: &S3SqliteDb, sql: &str, by_hand: bool, key: &str) {
    assert!(b.objects.lock().contains_key(key), "{key}");
    for i in 0..200 {
        main.conn().execute(sql, []).unwrap();
        if by_hand && i % 10 == 9 {
            main.compact_and_gc().unwrap();
        }
        if !b.objects.lock().contains_key(key) {
            return;
        }
    }
    panic!("no cleanup deletes {key}");
}

fn manifest(b: &Arc<Bucket>) -> SnapshotManifest {
    serde_json::from_slice(&b.objects.lock()[&format!("{MAIN}/manifest.json")].0).unwrap()
}

/// A small database that is compacted by hand (`litebucket compact`), as with Python, Node and Rust.
fn small(b: &Arc<Bucket>) -> S3SqliteDb {
    let main = open(b, MAIN, 0);
    main.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, n INT, v BLOB); INSERT INTO t VALUES (1, 0, randomblob(9000));").unwrap();
    main.compact_and_gc().unwrap();
    for _ in 0..40 {
        main.conn().execute("UPDATE t SET n = n + 1", []).unwrap();
    }
    main
}

#[test]
fn a_compaction_by_hand_while_branching() {
    let b = Arc::new(Bucket::default());
    let main = small(&b);
    let (bucket, first) = (b.clone(), AtomicBool::new(true));
    branch_while(&b, main, move |main| {
        if first.swap(false, SeqCst) {
            go_on_until_deleted(&bucket, main, "UPDATE t SET n = n + 1", true, &manifest(&bucket).chunks[0].key);
        }
    })
    .unwrap();
}

/// Ruby's and Laravel's defaults, and nobody compacts by hand: the 16th commit does. The part of the
/// database that has not changed for a while is what gets lost.
#[test]
fn an_automatic_compaction_while_branching() {
    let b = Arc::new(Bucket::default());
    let main = open(&b, MAIN, 16);
    main.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, n INT, v BLOB)").unwrap();
    for _ in 0..5 {
        // 20 MB in all, so two chunks.
        let fill = "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 1000) INSERT INTO t (n, v) SELECT 0, randomblob(4000) FROM c";
        main.conn().execute(fill, []).unwrap();
    }
    while main.current_txid() < 79 {
        main.conn().execute("UPDATE t SET n = n + 1 WHERE id = 1", []).unwrap();
    }
    let (bucket, first) = (b.clone(), AtomicBool::new(true));
    branch_while(&b, main, move |main| {
        if first.swap(false, SeqCst) {
            // Ordinary commits, to a row in the second chunk.
            let second = &manifest(&bucket).chunks[1].key;
            go_on_until_deleted(&bucket, main, "UPDATE t SET n = n + 1 WHERE id = 5000", false, second);
        }
    })
    .unwrap();
}

#[test]
fn a_parent_that_is_compacted_all_the_time() {
    let b = Arc::new(Bucket::default());
    let main = small(&b);
    let failed = branch_while(&b, main, |main| {
        main.conn().execute("UPDATE t SET n = n + 1", []).unwrap();
        main.compact_and_gc().unwrap();
    });
    assert!(failed.unwrap_err().contains("try again"));
}

fn clone(b: &Arc<Bucket>) -> Result<litebucket_vfs::CloneReport, String> {
    clone_sqlite_prefix_with_store(b.clone(), MAIN, COPY, None, None, false, None).map_err(|e| e.to_string())
}

/// Without days of retention, a cleanup keeps the last 32 commits. The copy got the manifest from before it,
/// the commits from after it, and none of those in between. `clone` said "ok", and nobody could open the copy.
#[test]
fn a_compaction_while_cloning() {
    let b = Arc::new(Bucket::default());
    let main = small(&b);
    let held = Arc::new(Mutex::new(String::new()));
    let (holds, bucket) = (held.clone(), b.clone());
    *b.before_list.lock() = Some(Box::new(move || {
        let next = manifest(&bucket).snapshot_txid + 1;
        go_on_until_deleted(&bucket, &main, "UPDATE t SET n = n + 1", true, &format!("{MAIN}/ltx/{next:016x}.ltx"));
        *holds.lock() = rows(&main).unwrap();
    }));
    clone(&b).unwrap();
    assert!(b.before_list.lock().is_none(), "no compaction ran while cloning");
    assert_eq!(rows(&open(&b, COPY, 0)), Ok(held.lock().clone()));
}

/// The same gap for good: one of the source's uploads is gone. A copy of that is no backup.
#[test]
fn a_clone_of_a_database_with_a_missing_commit() {
    let b = Arc::new(Bucket::default());
    let main = small(&b);
    let gone = format!("{MAIN}/ltx/{:016x}.ltx", main.current_txid() - 5);
    assert!(b.objects.lock().remove(&gone).is_some(), "{gone}");
    let error = clone(&b).unwrap_err();
    assert!(error.contains("no commits for txid"), "{error}");
    let left: Vec<_> = b.objects.lock().keys().filter(|k| k.starts_with(COPY)).cloned().collect();
    assert_eq!(left, Vec::<String>::new());
}

/// Nothing happens in between: the bucket copies the files itself, as before.
#[test]
fn an_ordinary_clone_downloads_nothing() {
    let b = Arc::new(Bucket::default());
    let main = small(&b);
    assert!(clone(&b).unwrap().zero_copy);
    assert_eq!(rows(&open(&b, COPY, 0)), rows(&main));
}
