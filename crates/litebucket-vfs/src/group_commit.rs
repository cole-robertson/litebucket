use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rusqlite::Connection;
use tokio::sync::{mpsc, oneshot};

use crate::vfs::{S3SqliteDb, VfsError};

type WriteFn = Box<dyn Fn(&Connection) -> Result<serde_json::Value, rusqlite::Error> + Send + Sync>;

struct PendingWrite {
    op: WriteFn,
    reply: oneshot::Sender<Result<serde_json::Value, VfsError>>,
}

#[derive(Debug, Clone, Copy)]
pub struct GroupCommitConfig {
    /// Maximum time to wait for additional concurrent writers before flushing the batch to S3.
    pub flush_window: Duration,
    /// Maximum number of concurrent writers packed into one SQLite transaction / one S3 PUT.
    pub max_batch_size: usize,
    /// Retries on S3 412 Precondition Failed (fenced by another container).
    pub max_412_retries: usize,
}

impl Default for GroupCommitConfig {
    fn default() -> Self {
        Self {
            flush_window: Duration::from_millis(8),
            max_batch_size: 64,
            max_412_retries: 8,
        }
    }
}

#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct GroupCommitMetrics {
    pub batches_committed: u64,
    pub requests_committed: u64,
    pub requests_rolled_back_savepoint: u64,
    pub batch_412_retries: u64,
}

struct MetricsInner {
    batches_committed: AtomicU64,
    requests_committed: AtomicU64,
    requests_rolled_back_savepoint: AtomicU64,
    batch_412_retries: AtomicU64,
}

/// Async group-commit coordinator over `S3SqliteDb`:
/// - Collects concurrent async writers arriving within `flush_window` into ONE SQLite transaction
///   -> ONE synchronous `PUT If-None-Match: *` to S3/R2 (RPO = 0 at 10x–100x throughput!).
/// - Wraps EACH writer inside its own SQLite `SAVEPOINT` so a constraint error in request #3
///   rolls back ONLY request #3 without aborting the rest of the batch.
/// - Automatically catches up and replays the batch if another container causes an S3 `412` fence.
#[derive(Clone)]
pub struct GroupCommitPool {
    tx: mpsc::Sender<PendingWrite>,
    metrics: Arc<MetricsInner>,
}

impl GroupCommitPool {
    pub fn spawn(mut db: S3SqliteDb, cfg: GroupCommitConfig) -> Self {
        let (tx, mut rx) = mpsc::channel::<PendingWrite>(512);
        let metrics = Arc::new(MetricsInner {
            batches_committed: AtomicU64::new(0),
            requests_committed: AtomicU64::new(0),
            requests_rolled_back_savepoint: AtomicU64::new(0),
            batch_412_retries: AtomicU64::new(0),
        });
        let m = Arc::clone(&metrics);

        std::thread::Builder::new()
            .name("s3ltx-group-commit".into())
            .spawn(move || {
                while let Some(first) = rx.blocking_recv() {
                    let mut batch = Vec::with_capacity(cfg.max_batch_size);
                    batch.push(first);
                    let deadline = Instant::now() + cfg.flush_window;

                    while batch.len() < cfg.max_batch_size {
                        match rx.try_recv() {
                            Ok(item) => batch.push(item),
                            Err(mpsc::error::TryRecvError::Empty) => {
                                if Instant::now() >= deadline {
                                    break;
                                }
                                std::thread::sleep(Duration::from_millis(1));
                            }
                            Err(mpsc::error::TryRecvError::Disconnected) => break,
                        }
                    }

                    execute_batch(&mut db, &cfg, &m, batch);
                }
            })
            .expect("spawn group-commit thread");

        Self { tx, metrics }
    }

    /// Submit a write closure to the group-commit batch.
    /// Closure must be replay-safe (`Fn`, not `FnOnce`) in case of a `412` catch-up retry.
    pub async fn write<F>(&self, f: F) -> Result<serde_json::Value, VfsError>
    where
        F: Fn(&Connection) -> Result<serde_json::Value, rusqlite::Error> + Send + Sync + 'static,
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(PendingWrite {
                op: Box::new(f),
                reply: reply_tx,
            })
            .await
            .map_err(|_| VfsError::Fenced)?;
        reply_rx.await.map_err(|_| VfsError::Fenced)?
    }

    pub fn metrics(&self) -> GroupCommitMetrics {
        GroupCommitMetrics {
            batches_committed: self.metrics.batches_committed.load(Ordering::Relaxed),
            requests_committed: self.metrics.requests_committed.load(Ordering::Relaxed),
            requests_rolled_back_savepoint: self
                .metrics
                .requests_rolled_back_savepoint
                .load(Ordering::Relaxed),
            batch_412_retries: self.metrics.batch_412_retries.load(Ordering::Relaxed),
        }
    }
}

fn execute_batch(
    db: &mut S3SqliteDb,
    cfg: &GroupCommitConfig,
    metrics: &MetricsInner,
    batch: Vec<PendingWrite>,
) {
    let mut final_results: Option<Vec<Result<serde_json::Value, VfsError>>> = None;

    for attempt in 0..=cfg.max_412_retries {
        if let Err(e) = db.catch_up() {
            if attempt == cfg.max_412_retries {
                let err_msg = e.to_string();
                for req in batch {
                    let _ = req.reply.send(Err(VfsError::S3(litebucket_cas::S3Error::Config(
                        err_msg.clone(),
                    ))));
                }
                return;
            }
            continue;
        }

        if let Err(e) = db.conn().execute_batch("BEGIN IMMEDIATE") {
            let err_msg = e.to_string();
            for req in batch {
                let _ = req.reply.send(Err(VfsError::S3(litebucket_cas::S3Error::Config(
                    err_msg.clone(),
                ))));
            }
            return;
        }

        let mut per_req: Vec<Result<serde_json::Value, VfsError>> = Vec::with_capacity(batch.len());
        let mut rolled_back_here = 0u64;

        let mut batch_aborted = false;
        for (i, req) in batch.iter().enumerate() {
            let sp = format!("gc_req_{i}");
            if let Err(e) = db.conn().execute_batch(&format!("SAVEPOINT {sp};")) {
                per_req.push(Err(VfsError::Sqlite(e)));
                batch_aborted = true;
                break;
            }
            match (req.op)(db.conn()) {
                Ok(val) => {
                    if let Err(e) = db.conn().execute_batch(&format!("RELEASE SAVEPOINT {sp};")) {
                        if db
                            .conn()
                            .execute_batch(&format!("ROLLBACK TO SAVEPOINT {sp}; RELEASE SAVEPOINT {sp};"))
                            .is_err()
                        {
                            batch_aborted = true;
                        }
                        rolled_back_here += 1;
                        per_req.push(Err(VfsError::Sqlite(e)));
                        if batch_aborted {
                            break;
                        }
                    } else {
                        per_req.push(Ok(val));
                    }
                }
                Err(e) => {
                    if db
                        .conn()
                        .execute_batch(&format!("ROLLBACK TO SAVEPOINT {sp}; RELEASE SAVEPOINT {sp};"))
                        .is_err()
                    {
                        batch_aborted = true;
                    }
                    rolled_back_here += 1;
                    per_req.push(Err(VfsError::Sqlite(e)));
                    if batch_aborted {
                        break;
                    }
                }
            }
        }
        if batch_aborted {
            let _ = db.conn().execute_batch("ROLLBACK");
            let _ = db.recover_conn();
            let err_msg = "group-commit savepoint failure; batch rolled back".to_string();
            for req in batch {
                let _ = req.reply.send(Err(VfsError::S3(litebucket_cas::S3Error::Config(
                    err_msg.clone(),
                ))));
            }
            return;
        }

        match db.conn().execute_batch("COMMIT") {
            Ok(()) => {
                let ok_count = per_req.iter().filter(|r| r.is_ok()).count() as u64;
                metrics.batches_committed.fetch_add(1, Ordering::Relaxed);
                metrics
                    .requests_committed
                    .fetch_add(ok_count, Ordering::Relaxed);
                metrics
                    .requests_rolled_back_savepoint
                    .fetch_add(rolled_back_here, Ordering::Relaxed);
                final_results = Some(per_req);
                break;
            }
            Err(e) => {
                let _ = db.conn().execute_batch("ROLLBACK");
                let fenced = db.was_fenced();
                if fenced && attempt < cfg.max_412_retries {
                    metrics.batch_412_retries.fetch_add(1, Ordering::Relaxed);
                    let _ = db.catch_up();
                    let _ = db.recover_conn();
                    continue;
                }
                let _ = db.recover_conn();
                let err_msg = e.to_string();
                for req in batch {
                    let _ = req.reply.send(Err(if fenced {
                        VfsError::Fenced
                    } else {
                        VfsError::S3(litebucket_cas::S3Error::Config(err_msg.clone()))
                    }));
                }
                return;
            }
        }
    }

    if let Some(results) = final_results {
        for (req, res) in batch.into_iter().zip(results) {
            let _ = req.reply.send(res);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use bytes::Bytes;
    use parking_lot::Mutex;
    use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};

    use crate::vfs::S3VfsOptions;

    #[derive(Default)]
    struct MemStore {
        objs: Mutex<BTreeMap<String, Vec<u8>>>,
        puts: AtomicU64,
    }

    impl BlockingObjectStore for MemStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> { Ok(()) }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.objs.lock().get(key).map(|b| ObjectData { body: Bytes::copy_from_slice(b), etag: "\"e\"".into() }).ok_or_else(|| S3Error::NotFound(key.into()))
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
            let g = self.objs.lock();
            let b = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            let s = (start as usize).min(b.len());
            let e = ((end_inclusive as usize) + 1).min(b.len());
            Ok(Bytes::copy_from_slice(&b[s..e]))
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.puts.fetch_add(1, Ordering::Relaxed);
            self.objs.lock().insert(key.into(), body);
            Ok("\"e\"".into())
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            let mut g = self.objs.lock();
            if g.contains_key(key) { return Err(S3Error::PreconditionFailed(key.into())); }
            self.puts.fetch_add(1, Ordering::Relaxed);
            g.insert(key.into(), body);
            Ok("\"e\"".into())
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, _: &str) -> Result<String, S3Error> {
            self.put_object(key, body)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.objs.lock().remove(key);
            Ok(())
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            Ok(self.objs.lock().range(prefix.to_string()..).take_while(|(k, _)| k.starts_with(prefix)).map(|(k, v)| ListedObject { key: k.clone(), size: v.len() as u64, etag: "\"e\"".into() }).collect())
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            S3MetricsSnapshot { bytes_downloaded: 0, bytes_uploaded: 0, get_requests: 0, range_requests: 0, put_requests: self.puts.load(Ordering::Relaxed), delete_requests: 0, retries: 0, precondition_failures: 0 }
        }
        fn reset_metrics(&self) {}
    }

    #[tokio::test]
    async fn group_commit_batches_concurrent_writes_and_isolates_constraint_failures() {
        let store = Arc::new(MemStore::default());
        let db = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("gc-test")).unwrap();
        db.conn().execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE NOT NULL CHECK(length(code) > 0));").unwrap();
        let puts_before = store.puts.load(Ordering::Relaxed);

        let pool = GroupCommitPool::spawn(
            db,
            GroupCommitConfig {
                flush_window: Duration::from_millis(20),
                max_batch_size: 32,
                max_412_retries: 4,
            },
        );

        // Fire 10 valid writes + 2 invalid writes (empty code violates CHECK) simultaneously!
        let mut tasks = Vec::new();
        for i in 0..10 {
            let p = pool.clone();
            tasks.push(tokio::spawn(async move {
                p.write(move |c| {
                    c.execute("INSERT INTO items (code) VALUES (?1)", [format!("ok-{i}")])?;
                    Ok(serde_json::json!(i))
                })
                .await
            }));
        }
        for _ in 0..2 {
            let p = pool.clone();
            tasks.push(tokio::spawn(async move {
                p.write(|c| {
                    c.execute("INSERT INTO items (code) VALUES ('')", [])?;
                    Ok(serde_json::json!("bad"))
                })
                .await
            }));
        }

        let mut oks = 0;
        let mut errs = 0;
        for t in tasks {
            match t.await.unwrap() {
                Ok(_) => oks += 1,
                Err(_) => errs += 1,
            }
        }
        assert_eq!(oks, 10);
        assert_eq!(errs, 2);

        let puts_used = store.puts.load(Ordering::Relaxed) - puts_before;
        assert!(puts_used <= 2, "expected concurrent writes to batch into 1-2 S3 PUTs, used {puts_used}");
        let m = pool.metrics();
        assert_eq!(m.requests_committed, 10);
        assert_eq!(m.requests_rolled_back_savepoint, 2);

        // Cold-boot verify integrity + all 10 valid rows present!
        let verify = S3SqliteDb::open_with_store(store, S3VfsOptions::new("gc-test")).unwrap();
        let cnt: i64 = verify.conn().query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
        let check: String = verify.conn().query_row("PRAGMA integrity_check;", [], |r| r.get(0)).unwrap();
        assert_eq!(cnt, 10);
        assert_eq!(check, "ok");
    }
}
