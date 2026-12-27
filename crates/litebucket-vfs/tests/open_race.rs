//! An open reads the manifest and lists the commits in two requests. Another node's compaction can land
//! in between and delete commits the open still needs. It must start over, never skip them.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, VfsError, list_ltx_history_with_store};
use parking_lot::Mutex;

type Hook = Box<dyn FnOnce() + Send>;

/// Runs a hook just before the n-th LIST of `ltx/` answers, once the manifest has been read, or just
/// before the first commit is fetched.
#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    serial: bool,
    manifest_reads: AtomicUsize,
    lists: AtomicUsize,
    list_hook: Mutex<Option<(usize, Hook)>>,
    frame_hook: Mutex<Option<Hook>>,
}

impl Bucket {
    fn on_list(&self, n: usize, hook: impl FnOnce() + Send + 'static) {
        self.lists.store(0, SeqCst);
        self.manifest_reads.store(0, SeqCst);
        *self.list_hook.lock() = Some((n, Box::new(hook)));
    }
    fn on_frame(&self, hook: impl FnOnce() + Send + 'static) {
        *self.frame_hook.lock() = Some(Box::new(hook));
    }
    fn hooks_ran(&self) -> bool {
        self.list_hook.lock().is_none() && self.frame_hook.lock().is_none()
    }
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
        if key.ends_with("/manifest.json") {
            self.manifest_reads.fetch_add(1, SeqCst);
        }
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        if key.contains("/ltx/") {
            let hook = self.frame_hook.lock().take();
            if let Some(run) = hook {
                run();
            }
        }
        let (body, _) = self.objects.lock().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))?;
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
        if prefix.ends_with("/ltx/") {
            let n = self.lists.fetch_add(1, SeqCst) + 1;
            let mut hook = self.list_hook.lock();
            if hook.as_ref().is_some_and(|(at, _)| *at == n) {
                let (_, run) = hook.take().unwrap();
                drop(hook);
                while self.manifest_reads.load(SeqCst) == 0 {
                    std::thread::yield_now();
                }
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
        !self.serial
    }
}

fn open(bucket: &Arc<Bucket>, change: impl FnOnce(&mut S3VfsOptions)) -> Result<S3SqliteDb, VfsError> {
    let mut opts = S3VfsOptions::new("db");
    change(&mut opts);
    S3SqliteDb::open_with_store(Arc::clone(bucket) as Arc<dyn BlockingObjectStore>, opts)
}

/// A writer that never cleans up, with the table there: txid 1.
fn writer(bucket: &Arc<Bucket>) -> S3SqliteDb {
    let db = open(bucket, |o| o.retain_txids = 1_000).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    assert_eq!(db.current_txid(), 1);
    db
}

/// One row per commit, so a missing commit is a missing row.
fn commit(db: &S3SqliteDb, n: u64) {
    for _ in 0..n {
        let id = db.current_txid() as i64;
        db.conn().execute("INSERT INTO t VALUES (?1, hex(randomblob(700)))", [id]).unwrap();
    }
}

/// How many rows there are, if they are the first n and the database is sound.
fn whole(db: &S3SqliteDb) -> Result<i64, String> {
    let row = |sql: &str| db.conn().query_row(sql, [], |r| r.get::<_, String>(0)).map_err(|e| e.to_string());
    let check = row("PRAGMA integrity_check")?;
    let rows = row("SELECT count(*) || ' of ' || max(id) FROM t")?;
    match rows.split_once(" of ") {
        Some((n, max)) if n == max && check == "ok" => Ok(n.parse().unwrap()),
        _ => Err(format!("rows {rows}, integrity_check {check}")),
    }
}

/// Another node compacts, keeps `retain` commits, and adds one more.
fn compact_and_commit(bucket: &Arc<Bucket>, retain: u64) -> impl FnOnce() + Send + 'static {
    let peer = open(bucket, |o| o.retain_txids = retain).unwrap();
    move || {
        peer.compact().unwrap(); // Cleanup deletes up to an older snapshot.
        commit(&peer, retain);
        peer.compact_and_gc().unwrap();
        commit(&peer, 1);
    }
}

/// (commits another node's cleanup keeps, commits since the last compaction). 32 is the default.
const KEPT_AND_TAIL: [(u64, u64); 2] = [(32, 40), (1, 9)];

#[test]
fn a_compaction_between_the_manifest_and_the_listing_leaves_no_hole() {
    let mut wrong = vec![];
    for (kept, tail) in KEPT_AND_TAIL {
        for serial in [false, true] {
            for compacted_before in [true, false] {
                let bucket = Arc::new(Bucket { serial, ..Default::default() });
                let db = writer(&bucket);
                commit(&db, 9);
                if compacted_before {
                    db.compact_and_gc().unwrap();
                }
                commit(&db, tail);
                bucket.on_list(1, compact_and_commit(&bucket, kept));
                let cold = open(&bucket, |_| {}).map_err(|e| e.to_string()).and_then(|db| whole(&db));
                assert!(bucket.hooks_ran());
                if cold != Ok((tail + 10 + kept) as i64) {
                    wrong.push(format!("kept={kept} serial={serial} compacted_before={compacted_before}: {cold:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_compaction_between_the_listing_and_the_commits_does_not_fail_the_open() {
    for (kept, tail) in KEPT_AND_TAIL {
        let bucket = Arc::new(Bucket::default());
        let db = writer(&bucket);
        commit(&db, 9);
        db.compact_and_gc().unwrap();
        commit(&db, tail);
        bucket.on_frame(compact_and_commit(&bucket, kept));
        let cold = open(&bucket, |_| {}).unwrap();
        assert!(bucket.hooks_ran());
        assert_eq!(whole(&cold), Ok((tail + 10 + kept) as i64), "kept={kept}");
    }
}

/// It refused the gap before, but gave up at once.
#[test]
fn a_point_in_time_open_starts_over_too() {
    let bucket = Arc::new(Bucket::default());
    let db = writer(&bucket);
    commit(&db, 9);
    db.compact_and_gc().unwrap();
    commit(&db, 9);
    bucket.on_list(1, compact_and_commit(&bucket, 1));
    let then = open(&bucket, |o| o.pin_txid = Some(19)).unwrap();
    assert!(bucket.hooks_ran());
    assert_eq!((then.current_txid(), whole(&then)), (19, Ok(18)));
}

/// A node that fell behind lists, finds a gap, and loads everything again: the 2nd listing.
#[test]
fn a_compaction_during_a_reload_leaves_no_hole() {
    for background in [false, true] {
        let bucket = Arc::new(Bucket::default());
        let db = writer(&bucket);
        commit(&db, 9);
        let mut behind = open(&bucket, |o| {
            o.auto_refresh_on_lock = background;
            o.refresh_interval_ms = 20;
        })
        .unwrap();
        commit(&db, 8);
        db.compact().unwrap(); // Cleanup deletes up to an older snapshot.
        commit(&db, 1);
        open(&bucket, |o| o.retain_txids = 1).unwrap().compact_and_gc().unwrap();
        commit(&db, 9);
        bucket.on_list(2, compact_and_commit(&bucket, 1));
        if background {
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                match whole(&behind) {
                    Ok(29) => break,
                    Ok(9) => {}
                    // The commits its old version was made of are gone.
                    Err(e) if e.contains("disk I/O error") || e.contains("locked") => {}
                    other => panic!("background: {other:?}"),
                }
                assert!(Instant::now() < deadline, "never caught up");
                std::thread::sleep(Duration::from_millis(10));
            }
        } else {
            behind.catch_up().unwrap();
            assert_eq!(whole(&behind), Ok(29));
        }
        assert!(bucket.hooks_ran());
    }
}

#[test]
fn commits_that_are_really_gone_fail_the_open_after_one_more_try() {
    let bucket = Arc::new(Bucket::default());
    let db = writer(&bucket);
    commit(&db, 3);
    db.compact_and_gc().unwrap();
    commit(&db, 9);
    for txid in [7, 8] {
        bucket.delete_object(&format!("db/ltx/{txid:016x}.ltx")).unwrap();
    }
    bucket.lists.store(0, SeqCst);
    let err = open(&bucket, |_| {}).err().expect("it must not skip txid 7 and 8").to_string();
    assert!(err.contains("no commits for txid 7..=8"), "{err}");
    assert_eq!(bucket.lists.load(SeqCst), 2);
    // Everything before the hole can still be read.
    assert_eq!(whole(&open(&bucket, |o| o.pin_txid = Some(6)).unwrap()), Ok(5));
}

/// `litebucket history` and `--at` first list the commits, and then read each one's time.
#[test]
fn a_cleanup_does_not_fail_the_history() {
    let bucket = Arc::new(Bucket::default());
    let db = writer(&bucket);
    commit(&db, 9);
    db.compact_and_gc().unwrap();
    commit(&db, 9);
    let list = || list_ltx_history_with_store(Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>, "db");
    assert_eq!(list().unwrap().last().unwrap().txid, 19);
    bucket.on_frame(compact_and_commit(&bucket, 1));
    let history = list().unwrap();
    assert!(bucket.hooks_ran());
    assert_eq!(history.last().unwrap().txid, 21);
}
