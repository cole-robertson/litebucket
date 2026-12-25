//! `promote`, `merge` and `rekey` check a version and then publish it. Another process can commit in
//! between. What gets published must be the version that was checked, and with `merge` the one that was
//! planned and approved, or nothing.
//!
//! The other process strikes before every single request the command makes, one run for each.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    EncryptionKey, LogicalMergeOptions, S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_ttl,
    merge_branch_with_store_opts, promote_branch_with_store, rekey_prefix_with_store,
};
use parking_lot::{Mutex, RwLock};

type Rival = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Bucket {
    objects: RwLock<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicU64,
    requests: AtomicU64,
    rival: Mutex<Option<(u64, Rival)>>,
}

impl Bucket {
    /// Counts a request, and lets the rival go first when its turn has come.
    fn request(&self) {
        let n = self.requests.fetch_add(1, SeqCst);
        let due = self.rival.lock().take_if(|(at, _)| *at == n);
        if let Some((_, strike)) = due {
            strike();
        }
    }
    fn insert(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        self.objects.write().insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
    fn find(&self, key: &str) -> Result<(Bytes, String), S3Error> {
        self.objects.read().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.request();
        let (body, etag) = self.find(key)?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.request();
        let body = self.find(key)?.0;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.request();
        self.insert(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.request();
        match self.find(key) {
            Ok(_) => Err(S3Error::PreconditionFailed(key.into())),
            Err(_) => self.insert(key, body),
        }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.request();
        match self.find(key) {
            Ok((_, current)) if current == etag => self.insert(key, body),
            _ => Err(S3Error::PreconditionFailed(key.into())),
        }
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.request();
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.request();
        let g = self.objects.read();
        let listed = g.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(listed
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
        false // one request after the other, so that every run counts them the same way
    }
}

const KEY: [u8; 32] = [7; 32];

fn dy(b: &Arc<Bucket>) -> Arc<dyn BlockingObjectStore> {
    Arc::clone(b) as _
}

fn try_open(b: &Arc<Bucket>, prefix: &str, retain_txids: u64) -> Option<S3SqliteDb> {
    let mut o = S3VfsOptions::new(prefix);
    o.snapshot_chunk_pages = 8;
    o.retain_txids = retain_txids;
    o.cache_pages = 16;
    S3SqliteDb::open_with_store(dy(b), o).ok()
}

fn open(b: &Arc<Bucket>, prefix: &str) -> S3SqliteDb {
    try_open(b, prefix, 32).unwrap()
}

/// `main` with a compacted snapshot, and `br` one commit ahead of it, compacted or not.
fn world(compact_branch: bool) -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    let db = open(&b, "main");
    db.conn()
        .execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, pad TEXT);
             CREATE INDEX t_a ON t(a);
             CREATE INDEX t_b ON t(b);
             WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<1500)
                 INSERT INTO t SELECT n, n*7%1500, n*11%1500, hex(randomblob(40)) FROM i;",
        )
        .unwrap();
    db.compact_and_gc().unwrap();
    drop(db);
    branch_sqlite_prefix_with_store_ttl(dy(&b), "main", "br", None, false, None, None, true, None).unwrap();
    let db = open(&b, "br");
    db.conn().execute("UPDATE t SET pad='approved' WHERE id=1", []).unwrap();
    if compact_branch {
        db.compact_and_gc().unwrap();
    }
    b
}

/// Swaps the roots of two indexes, which `integrity_check` notices.
const DAMAGE: &str = "PRAGMA writable_schema=ON;
    UPDATE sqlite_schema SET rootpage = (SELECT sum(rootpage) FROM sqlite_schema WHERE name IN ('t_a','t_b')) - rootpage
        WHERE name IN ('t_a','t_b');";
const EXTRA_ROW: &str = "INSERT INTO t VALUES (9999, 0, 0, 'not approved')";

#[derive(Clone, Copy, Debug)]
enum Then {
    Nothing,
    Compact,
    /// Also cleans up everything the version before is made of.
    CompactAndForget,
}

/// Commits `sql` to `prefix` before request number `at`. Whether that worked does not matter.
fn strike(b: &Arc<Bucket>, prefix: &'static str, sql: &'static str, then: Then, at: u64) {
    let weak = Arc::downgrade(b);
    let rival = move || {
        let Some(b) = weak.upgrade() else { return };
        let retain = if matches!(then, Then::CompactAndForget) { 1 } else { 32 };
        let Some(db) = try_open(&b, prefix, retain) else { return };
        if db.conn().execute_batch(sql).is_ok() && !matches!(then, Then::Nothing) {
            let _ = db.compact_and_gc();
        }
    };
    b.requests.store(0, SeqCst);
    *b.rival.lock() = Some((at, Box::new(rival)));
}

fn integrity(db: &S3SqliteDb) -> String {
    db.conn()
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap_or_else(|e| e.to_string())
}

fn has_extra_row(db: &S3SqliteDb) -> bool {
    db.conn().query_row("SELECT count(*) FROM t WHERE id=9999", [], |r| r.get::<_, i64>(0)).unwrap() == 1
}

/// Runs `case` with the rival before request 0, 1, 2, ... until the command ends before its turn.
/// `case` returns what went wrong, if anything, and leaves the rival in place when it never struck.
fn before_every_request(what: &str, case: impl Fn(u64) -> (Arc<Bucket>, Option<String>)) {
    let mut wrong = Vec::new();
    let mut at = 0;
    loop {
        let (bucket, problem) = case(at);
        let struck = bucket.rival.lock().take().is_none();
        wrong.extend(problem.map(|p| format!("before request {at}: {p}")));
        if !struck {
            break;
        }
        at += 1;
    }
    assert!(at > 10, "{what}: only {at} requests, the rival can't have got in between");
    assert!(wrong.is_empty(), "{what}: {} of {at} runs went wrong: {wrong:#?}", wrong.len());
}

#[test]
fn promote_never_publishes_a_version_it_did_not_check() {
    for compacted in [true, false] {
        for then in [Then::Nothing, Then::Compact, Then::CompactAndForget] {
            before_every_request(&format!("promote, compacted: {compacted}, then {then:?}"), |at| {
                let b = world(compacted);
                strike(&b, "br", DAMAGE, then, at);
                let res = promote_branch_with_store(dy(&b), "br", "main", None, false, None, None);
                let verdict = integrity(&open(&b, "main"));
                let problem = (verdict != "ok").then(|| format!("{:?}, main is now: {verdict}", res.is_ok()));
                (b, problem)
            });
        }
    }
}

#[test]
fn a_fast_forward_merge_never_publishes_a_commit_that_was_not_in_the_plan() {
    for compacted in [true, false] {
        for then in [Then::Nothing, Then::Compact] {
            before_every_request(&format!("merge, compacted: {compacted}, then {then:?}"), |at| {
                let b = world(compacted);
                let approved = open(&b, "br").current_txid();
                strike(&b, "br", EXTRA_ROW, then, at);
                let opts = LogicalMergeOptions::default();
                let res = merge_branch_with_store_opts(
                    dy(&b), "br", "main", None, Some(approved), &opts, None, None,
                );
                let main = open(&b, "main");
                let problem = has_extra_row(&main)
                    .then(|| format!("{:?}, main has the row nobody approved", res.map(|r| r.mode)));
                drop(main);
                (b, problem)
            });
        }
    }
}

#[test]
fn rekey_never_publishes_a_version_it_did_not_check() {
    for then in [Then::Nothing, Then::Compact, Then::CompactAndForget] {
        before_every_request(&format!("rekey, then {then:?}"), |at| {
            let b = world(true);
            strike(&b, "main", DAMAGE, then, at);
            let res = rekey_prefix_with_store(dy(&b), "main", EncryptionKey::from_bytes(KEY), None);
            let problem = res.ok().and_then(|_| {
                let mut o = S3VfsOptions::new("main");
                o.encryption_key = Some(EncryptionKey::from_bytes(KEY));
                let verdict = match S3SqliteDb::open_with_store(dy(&b), o) {
                    Ok(db) => integrity(&db),
                    Err(e) => e.to_string(),
                };
                (verdict != "ok").then(|| format!("rekey said OK, the database is now: {verdict}"))
            });
            (b, problem)
        });
    }
}

/// Without a rival, all three still work.
#[test]
fn undisturbed_they_publish() {
    for compacted in [true, false] {
        let b = world(compacted);
        promote_branch_with_store(dy(&b), "br", "main", None, false, None, None).unwrap();
        let pad: String =
            open(&b, "main").conn().query_row("SELECT pad FROM t WHERE id=1", [], |r| r.get(0)).unwrap();
        assert_eq!(pad, "approved");

        let b = world(compacted);
        let approved = open(&b, "br").current_txid();
        let opts = LogicalMergeOptions::default();
        let r = merge_branch_with_store_opts(dy(&b), "br", "main", None, Some(approved), &opts, None, None);
        assert_eq!(r.unwrap().mode, "fast_forward");
        rekey_prefix_with_store(dy(&b), "main", EncryptionKey::from_bytes(KEY), None).unwrap();
    }
}
