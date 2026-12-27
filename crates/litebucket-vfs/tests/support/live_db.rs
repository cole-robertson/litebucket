//! A live database, an app in another process, and a bucket, for the replication tests.
#![allow(dead_code)] // Each test binary uses a part of it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use parking_lot::Mutex;
use rusqlite::Connection;

pub type Hook = Box<dyn FnMut(usize) + Send>;

/// In-memory bucket that calls `hook(n)` while the `n`-th snapshot chunk is being uploaded.
#[derive(Default)]
pub struct HookStore {
    /// Answer every request with a 503.
    pub down: AtomicBool,
    /// Refuse every upload of a commit.
    pub no_commits: AtomicBool,
    pub bytes_up: AtomicUsize,
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    puts: AtomicUsize,
    chunk_puts: AtomicUsize,
    hook: Mutex<Option<Hook>>,
    commit_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl HookStore {
    pub fn set_hook(&self, hook: impl FnMut(usize) + Send + 'static) {
        self.chunk_puts.store(0, Ordering::SeqCst);
        *self.hook.lock() = Some(Box::new(hook));
    }

    /// Runs once, when the next commit is uploaded. By then, a full upload has read the last page of the database.
    pub fn at_the_next_commit(&self, hook: impl FnOnce() + Send + 'static) {
        *self.commit_hook.lock() = Some(Box::new(hook));
    }

    pub fn clear_hook(&self) {
        *self.hook.lock() = None;
    }

    pub fn committed_frames(&self) -> usize {
        self.objects.lock().keys().filter(|k| k.contains("/ltx/")).count()
    }

    fn check_up(&self, key: &str) -> Result<(), S3Error> {
        if self.down.load(Ordering::SeqCst) {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "outage".into() });
        }
        Ok(())
    }
}

impl BlockingObjectStore for HookStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.check_up(key)?;
        let objects = self.objects.lock();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: Bytes::from(body.clone()), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.check_up(key)?;
        if key.contains("/snapshots/c") {
            let n = self.chunk_puts.fetch_add(1, Ordering::SeqCst);
            if let Some(hook) = self.hook.lock().as_mut() {
                hook(n);
            }
        }
        if key.contains("/ltx/") {
            if self.no_commits.load(Ordering::SeqCst) {
                return Err(S3Error::Status { status: 403, key: key.into(), body: "AccessDenied".into() });
            }
            let hook = self.commit_hook.lock().take();
            hook.into_iter().for_each(|hook| hook());
        }
        self.bytes_up.fetch_add(body.len(), Ordering::SeqCst);
        let etag = format!("\"{}\"", self.puts.fetch_add(1, Ordering::SeqCst));
        self.objects.lock().insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        self.put_object(key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.get_object(key)?.etag != etag {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        self.put_object(key, body)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.check_up(prefix)?;
        let objects = self.objects.lock();
        Ok(objects
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, (body, etag))| ListedObject {
                key: k.clone(),
                size: body.len() as u64,
                etag: etag.clone(),
            })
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
    // One chunk at a time, so that chunk `n + 1` is read after `hook(n)`.
    fn supports_parallel_io(&self) -> bool {
        false
    }
}

pub struct Scratch(pub PathBuf);

impl Scratch {
    pub fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("lb-{name}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    pub fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// About 64 MB, which is four snapshot chunks.
pub fn make_db(path: &Path, journal_mode: &str) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(&format!(
        "PRAGMA page_size = 4096; PRAGMA journal_mode = {journal_mode}; PRAGMA synchronous = OFF;
         CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, pad BLOB NOT NULL);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 16000)
         INSERT INTO t SELECT i, 0, randomblob(3600) FROM n;"
    ))
    .unwrap();
}

pub const WRITE: &str = "UPDATE t SET k = k + 1 WHERE id % 100 = 0;";

/// Run `sql` on `db` as another process would. Returns SQLite's message when it was refused.
pub fn other_process(db: &Path, sql: &str) -> Result<(), String> {
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "live_db::other_process_entrypoint", "--nocapture"])
        .env("LB_LIVE_DB", db)
        .env("LB_LIVE_SQL", sql)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    if stdout.contains("SQL-OK") {
        return Ok(());
    }
    match stdout.split_once("SQL-ERR:") {
        Some((_, msg)) => Err(msg.lines().next().unwrap_or_default().to_string()),
        None => panic!("child died: {stdout}\n{}", String::from_utf8_lossy(&out.stderr)),
    }
}

#[test]
fn other_process_entrypoint() {
    let (Ok(db), Ok(sql)) = (std::env::var("LB_LIVE_DB"), std::env::var("LB_LIVE_SQL")) else {
        return;
    };
    let conn = Connection::open(db).unwrap();
    conn.busy_timeout(std::time::Duration::from_millis(200)).unwrap();
    match conn.execute_batch(&sql) {
        Ok(()) => println!("SQL-OK"),
        Err(e) => println!("SQL-ERR:{e}"),
    }
}

pub fn hook_store() -> (Arc<HookStore>, Arc<dyn BlockingObjectStore>) {
    let store = Arc::new(HookStore::default());
    (Arc::clone(&store), store)
}
