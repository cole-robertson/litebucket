//! Repeatable WAN (40ms simulated R2 RTT) & Multi-Core Concurrency Benchmark Suite for LiteBucket.
//!
//! Run with:
//!   cargo run --release -p litebucket-vfs --example wan_bench
//!
//! Measures:
//! 1. Cold boot (40ms WAN RTT): 160 KB inline LZ4 DB & 10 MB chunked DB (open + first point query)
//! 2. Multi-core warm L1 read scaling (1 / 4 / 8 / 16 threads hitting VFS `main_read` L1 RAM)
//! 3. Cold sequential scan throughput (40ms WAN RTT, 4 MB DB, adaptive readahead + pipelining)
//! 4. Concurrent writes under 40ms WAN RTT: `Strict` (1t & 8t) vs `GroupCommitPool` (8t) vs `Batched` (8t)
//! 5. OLTP delta upload payload size (100 session updates)

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    GroupCommitConfig, GroupCommitPool, S3SqliteDb, S3VfsOptions, SharedRamCache, SyncMode,
    WarmupMode,
};
use parking_lot::RwLock;
use sha2::{Digest, Sha256};

struct WanSimStore {
    objects: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
    rtt: Duration,
    gets: AtomicU64,
    ranges: AtomicU64,
    puts: AtomicU64,
    bytes_down: AtomicU64,
    bytes_up: AtomicU64,
}

impl WanSimStore {
    fn new(rtt_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            objects: RwLock::new(BTreeMap::new()),
            rtt: Duration::from_millis(rtt_ms),
            gets: AtomicU64::new(0),
            ranges: AtomicU64::new(0),
            puts: AtomicU64::new(0),
            bytes_down: AtomicU64::new(0),
            bytes_up: AtomicU64::new(0),
        })
    }

    fn sleep_rtt(&self) {
        if !self.rtt.is_zero() {
            std::thread::sleep(self.rtt);
        }
    }

    fn etag(body: &[u8]) -> String {
        let h = Sha256::digest(body);
        format!("\"{}\"", hex::encode(&h[..16]))
    }

    fn clone_with_rtt(&self, rtt_ms: u64) -> Arc<Self> {
        let map = self.objects.read().clone();
        Arc::new(Self {
            objects: RwLock::new(map),
            rtt: Duration::from_millis(rtt_ms),
            gets: AtomicU64::new(0),
            ranges: AtomicU64::new(0),
            puts: AtomicU64::new(0),
            bytes_down: AtomicU64::new(0),
            bytes_up: AtomicU64::new(0),
        })
    }
}

impl BlockingObjectStore for WanSimStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.sleep_rtt();
        self.gets.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        match g.get(key) {
            Some((b, e)) => {
                self.bytes_down.fetch_add(b.len() as u64, Ordering::Relaxed);
                Ok(ObjectData {
                    body: Bytes::copy_from_slice(b),
                    etag: e.clone(),
                })
            }
            None => Err(S3Error::NotFound(key.to_string())),
        }
    }

    fn get_object_if_none_match(&self, key: &str, etag: &str) -> Result<Option<ObjectData>, S3Error> {
        self.sleep_rtt();
        self.gets.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        match g.get(key) {
            Some((_, cur)) if cur == etag => Ok(None),
            Some((b, e)) => {
                self.bytes_down.fetch_add(b.len() as u64, Ordering::Relaxed);
                Ok(Some(ObjectData {
                    body: Bytes::copy_from_slice(b),
                    etag: e.clone(),
                }))
            }
            None => Err(S3Error::NotFound(key.to_string())),
        }
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.sleep_rtt();
        self.ranges.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        match g.get(key) {
            Some((b, _)) => {
                let s = (start as usize).min(b.len());
                let e = (end_inclusive as usize + 1).min(b.len());
                let slice = if s <= e { &b[s..e] } else { &[] };
                self.bytes_down.fetch_add(slice.len() as u64, Ordering::Relaxed);
                Ok(Bytes::copy_from_slice(slice))
            }
            None => Err(S3Error::NotFound(key.to_string())),
        }
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.sleep_rtt();
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.bytes_up.fetch_add(body.len() as u64, Ordering::Relaxed);
        let etag = Self::etag(&body);
        self.objects.write().insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.sleep_rtt();
        self.puts.fetch_add(1, Ordering::Relaxed);
        let mut g = self.objects.write();
        if g.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        self.bytes_up.fetch_add(body.len() as u64, Ordering::Relaxed);
        let etag = Self::etag(&body);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, expected_etag: &str) -> Result<String, S3Error> {
        self.sleep_rtt();
        self.puts.fetch_add(1, Ordering::Relaxed);
        let mut g = self.objects.write();
        match g.get(key) {
            Some((_, cur)) if cur == expected_etag => {
                self.bytes_up.fetch_add(body.len() as u64, Ordering::Relaxed);
                let etag = Self::etag(&body);
                g.insert(key.to_string(), (body, etag.clone()));
                Ok(etag)
            }
            _ => Err(S3Error::PreconditionFailed(key.to_string())),
        }
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.sleep_rtt();
        self.objects.write().remove(key);
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.sleep_rtt();
        let g = self.objects.read();
        Ok(g.range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, (b, e))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: e.clone(),
            })
            .collect())
    }

    fn supports_parallel_io(&self) -> bool {
        true
    }

    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: self.bytes_down.load(Ordering::Relaxed),
            bytes_uploaded: self.bytes_up.load(Ordering::Relaxed),
            get_requests: self.gets.load(Ordering::Relaxed),
            range_requests: self.ranges.load(Ordering::Relaxed),
            put_requests: self.puts.load(Ordering::Relaxed),
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
        }
    }

    fn reset_metrics(&self) {
        self.gets.store(0, Ordering::Relaxed);
        self.ranges.store(0, Ordering::Relaxed);
        self.puts.store(0, Ordering::Relaxed);
        self.bytes_down.store(0, Ordering::Relaxed);
        self.bytes_up.store(0, Ordering::Relaxed);
    }
}

fn dyn_store(s: &Arc<WanSimStore>) -> Arc<dyn BlockingObjectStore> {
    Arc::clone(s) as Arc<dyn BlockingObjectStore>
}

fn bench_cold_boot_small(rtt_ms: u64) -> serde_json::Value {
    let seed_store = WanSimStore::new(0);
    let prefix = "bench/small-160k";
    {
        let db = S3SqliteDb::open_with_store(dyn_store(&seed_store), S3VfsOptions::new(prefix)).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE sessions (id TEXT PRIMARY KEY, user_id INTEGER, payload TEXT, last_activity INTEGER);
                 CREATE INDEX sessions_last_activity_idx ON sessions(last_activity);
                 BEGIN;",
            )
            .unwrap();
        let payload = "x".repeat(500);
        for i in 0..220i64 {
            db.conn()
                .execute(
                    "INSERT INTO sessions VALUES (?1, ?2, ?3, ?4)",
                    rusqlite::params![format!("sess-{i:04}"), i % 10, &payload, 1000 + i],
                )
                .unwrap();
        }
        db.conn().execute_batch("COMMIT;").unwrap();
        db.compact_and_gc().unwrap();
    }

    let wan = seed_store.clone_with_rtt(rtt_ms);
    let t0 = Instant::now();
    let mut opts = S3VfsOptions::new(prefix);
    opts.warmup_mode = WarmupMode::Auto;
    opts.auto_refresh_on_lock = false;
    let db = S3SqliteDb::open_with_store(dyn_store(&wan), opts).unwrap();
    let cnt: i64 = db
        .conn()
        .query_row("SELECT COUNT(*) FROM sessions WHERE user_id = 3", [], |r| r.get(0))
        .unwrap();
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let m = wan.metrics_snapshot();
    serde_json::json!({
        "name": "cold_boot_160kb_inline_lz4",
        "rtt_ms": rtt_ms,
        "elapsed_ms": (elapsed_ms * 10.0).round() / 10.0,
        "logical_kb": db.stats().db_logical_bytes / 1024,
        "s3_gets": m.get_requests,
        "s3_ranges": m.range_requests,
        "bytes_down": m.bytes_downloaded,
        "rows_matched": cnt,
    })
}

fn bench_cold_boot_10mb(rtt_ms: u64) -> serde_json::Value {
    let seed_store = WanSimStore::new(0);
    let prefix = "bench/medium-10mb";
    {
        let mut opts = S3VfsOptions::new(prefix);
        opts.cache_pages = 4096;
        let db = S3SqliteDb::open_with_store(dyn_store(&seed_store), opts).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, category INTEGER, payload TEXT);
                 CREATE INDEX items_cat_idx ON items(category);
                 BEGIN;",
            )
            .unwrap();
        let payload = "a".repeat(2000);
        for i in 0..4500i64 {
            db.conn()
                .execute(
                    "INSERT INTO items VALUES (?1, ?2, ?3)",
                    rusqlite::params![i, i % 50, &payload],
                )
                .unwrap();
        }
        db.conn().execute_batch("COMMIT;").unwrap();
        // Warm key pages so manifest hot_page_ranges captures B-tree interior + hot pages
        let _: i64 = db
            .conn()
            .query_row("SELECT COUNT(*) FROM items WHERE id = 2250", [], |r| r.get(0))
            .unwrap();
        db.compact_and_gc().unwrap();
    }

    let wan = seed_store.clone_with_rtt(rtt_ms);
    let t0 = Instant::now();
    let mut opts = S3VfsOptions::new(prefix);
    opts.warmup_mode = WarmupMode::Hotlist;
    opts.auto_refresh_on_lock = false;
    opts.shared_ram_cache = Some(SharedRamCache::new(64 * 1024 * 1024));
    let db = S3SqliteDb::open_with_store(dyn_store(&wan), opts).unwrap();
    let len: i64 = db
        .conn()
        .query_row("SELECT length(payload) FROM items WHERE id = 2250", [], |r| r.get(0))
        .unwrap();
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let m = wan.metrics_snapshot();
    serde_json::json!({
        "name": "cold_boot_10mb_chunked_hotlist",
        "rtt_ms": rtt_ms,
        "elapsed_ms": (elapsed_ms * 10.0).round() / 10.0,
        "logical_kb": db.stats().db_logical_bytes / 1024,
        "s3_gets": m.get_requests,
        "s3_ranges": m.range_requests,
        "bytes_down": m.bytes_downloaded,
        "payload_len": len,
    })
}

fn bench_multicore_warm_reads() -> serde_json::Value {
    let store = WanSimStore::new(0);
    let prefix = "bench/warm-reads";
    let ram = SharedRamCache::new(64 * 1024 * 1024);
    let mut opts = S3VfsOptions::new(prefix);
    opts.shared_ram_cache = Some(ram);
    opts.auto_refresh_on_lock = false;
    let db = S3SqliteDb::open_with_store(dyn_store(&store), opts).unwrap();
    db.conn()
        .execute_batch(
            "CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL);
             BEGIN;",
        )
        .unwrap();
    let val = "v".repeat(1800);
    let n_rows = 2_000i64;
    for i in 1..=n_rows {
        db.conn()
            .execute("INSERT INTO kv VALUES (?1, ?2)", rusqlite::params![i, &val])
            .unwrap();
    }
    db.conn().execute_batch("COMMIT;").unwrap();
    db.compact_and_gc().unwrap();
    // Warm ALL pages into SharedRamCache L1
    let _: i64 = db
        .conn()
        .query_row("SELECT SUM(length(val)) FROM kv", [], |r| r.get(0))
        .unwrap();
    store.reset_metrics();

    let mut results = Vec::new();
    let queries_per_thread = 4_000usize;
    for &threads in &[1usize, 4, 8, 16] {
        let mut conns = Vec::with_capacity(threads);
        for _ in 0..threads {
            let c = db.open_pooled_conn().unwrap();
            // Force tiny SQLite per-connection PCache so every point lookup genuinely traverses
            // LiteBucket's VFS `main_read` into SharedRamCache L1!
            c.execute_batch("PRAGMA cache_size = 2;").unwrap();
            conns.push(c);
        }
        let barrier = Arc::new(std::sync::Barrier::new(threads));
        let t0 = Instant::now();
        std::thread::scope(|s| {
            for (tid, conn) in conns.into_iter().enumerate() {
                let bar = Arc::clone(&barrier);
                s.spawn(move || {
                    let mut stmt = conn.prepare("SELECT length(val) FROM kv WHERE id = ?1").unwrap();
                    bar.wait();
                    let mut x = (tid as u64).wrapping_mul(6364136223846793005).wrapping_add(1);
                    let mut acc = 0i64;
                    for _ in 0..queries_per_thread {
                        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                        let id = ((x >> 16) % (n_rows as u64)) as i64 + 1;
                        let l: i64 = stmt.query_row([id], |r| r.get(0)).unwrap();
                        acc += l;
                    }
                    assert!(acc > 0);
                });
            }
        });
        let secs = t0.elapsed().as_secs_f64();
        let total_q = (threads * queries_per_thread) as f64;
        let qps = (total_q / secs).round() as u64;
        results.push(serde_json::json!({
            "threads": threads,
            "total_queries": threads * queries_per_thread,
            "elapsed_ms": (secs * 1000.0 * 10.0).round() / 10.0,
            "qps": qps,
            "s3_misses": store.metrics_snapshot().range_requests,
        }));
    }
    let mut txn_results = Vec::new();
    for &threads in &[1usize, 4, 8, 16] {
        let mut conns = Vec::with_capacity(threads);
        for _ in 0..threads {
            let c = db.open_pooled_conn().unwrap();
            c.execute_batch("PRAGMA cache_size = 2;").unwrap();
            conns.push(c);
        }
        let barrier = Arc::new(std::sync::Barrier::new(threads));
        let t0 = Instant::now();
        std::thread::scope(|s| {
            for (tid, conn) in conns.into_iter().enumerate() {
                let bar = Arc::clone(&barrier);
                s.spawn(move || {
                    conn.execute_batch("BEGIN;").unwrap();
                    let mut stmt = conn.prepare("SELECT length(val) FROM kv WHERE id = ?1").unwrap();
                    bar.wait();
                    let mut x = (tid as u64).wrapping_mul(6364136223846793005).wrapping_add(7);
                    let mut acc = 0i64;
                    for _ in 0..queries_per_thread {
                        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                        let id = ((x >> 16) % (n_rows as u64)) as i64 + 1;
                        let l: i64 = stmt.query_row([id], |r| r.get(0)).unwrap();
                        acc += l;
                    }
                    drop(stmt);
                    conn.execute_batch("COMMIT;").unwrap();
                    assert!(acc > 0);
                });
            }
        });
        let secs = t0.elapsed().as_secs_f64();
        let total_q = (threads * queries_per_thread) as f64;
        let qps = (total_q / secs).round() as u64;
        txn_results.push(serde_json::json!({
            "threads": threads,
            "total_queries": threads * queries_per_thread,
            "elapsed_ms": (secs * 1000.0 * 10.0).round() / 10.0,
            "qps": qps,
            "s3_misses": store.metrics_snapshot().range_requests,
        }));
    }
    serde_json::json!({
        "name": "multicore_warm_l1_reads",
        "db_kb": db.stats().db_logical_bytes / 1024,
        "autocommit_runs": results,
        "txn_runs": txn_results,
    })
}

fn bench_cold_scan_4mb(rtt_ms: u64) -> serde_json::Value {
    let seed_store = WanSimStore::new(0);
    let prefix = "bench/cold-scan-4mb";
    {
        let mut opts = S3VfsOptions::new(prefix);
        opts.cache_pages = 2048;
        let db = S3SqliteDb::open_with_store(dyn_store(&seed_store), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE logs (id INTEGER PRIMARY KEY, msg TEXT); BEGIN;")
            .unwrap();
        let msg = "m".repeat(1800);
        for i in 1..=2000i64 {
            db.conn()
                .execute("INSERT INTO logs VALUES (?1, ?2)", rusqlite::params![i, &msg])
                .unwrap();
        }
        db.conn().execute_batch("COMMIT;").unwrap();
        db.compact_and_gc().unwrap();
    }

    let wan = seed_store.clone_with_rtt(rtt_ms);
    let mut opts = S3VfsOptions::new(prefix);
    opts.warmup_mode = WarmupMode::Off;
    opts.auto_refresh_on_lock = false;
    opts.cache_pages = 2048;
    let db = S3SqliteDb::open_with_store(dyn_store(&wan), opts).unwrap();
    wan.reset_metrics();
    let t0 = Instant::now();
    let sum: i64 = db
        .conn()
        .query_row("SELECT SUM(length(msg)) FROM logs", [], |r| r.get(0))
        .unwrap();
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let m = wan.metrics_snapshot();
    serde_json::json!({
        "name": "cold_seq_scan_4mb",
        "rtt_ms": rtt_ms,
        "elapsed_ms": (elapsed_ms * 10.0).round() / 10.0,
        "logical_kb": db.stats().db_logical_bytes / 1024,
        "s3_ranges": m.range_requests,
        "bytes_down_kb": m.bytes_downloaded / 1024,
        "sum": sum,
    })
}

fn bench_concurrent_writes(rtt_ms: u64) -> serde_json::Value {
    // A. SyncMode::Strict sequential (10 commits over 40ms WAN RTT)
    let strict_1t = {
        let store = WanSimStore::new(rtt_ms);
        let prefix = "bench/write-strict-1t";
        let mut opts = S3VfsOptions::new(prefix);
        opts.sync_mode = SyncMode::Strict;
        opts.auto_refresh_on_lock = false;
        let db = S3SqliteDb::open_with_store(dyn_store(&store), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE ev (id INTEGER PRIMARY KEY, body TEXT);")
            .unwrap();
        store.reset_metrics();
        let t0 = Instant::now();
        for i in 1..=10i64 {
            db.conn()
                .execute(
                    "INSERT INTO ev VALUES (?1, ?2)",
                    rusqlite::params![i, format!("strict-event-{i}-{}", "s".repeat(120))],
                )
                .unwrap();
        }
        let secs = t0.elapsed().as_secs_f64();
        let m = store.metrics_snapshot();
        serde_json::json!({
            "mode": "strict_1t",
            "commits": 10,
            "elapsed_ms": (secs * 1000.0 * 10.0).round() / 10.0,
            "tps": (10.0 / secs * 10.0).round() / 10.0,
            "s3_puts": m.put_requests,
            "bytes_up": m.bytes_uploaded,
        })
    };

    // A2. SyncMode::Strict with write_lease=true (1-RTT commits over 40ms WAN!)
    let strict_1t_leased = {
        let store = WanSimStore::new(rtt_ms);
        let prefix = "bench/write-strict-1t-leased";
        let mut opts = S3VfsOptions::new(prefix);
        opts.sync_mode = SyncMode::Strict;
        opts.write_lease = true;
        opts.write_lease_ttl_ms = 10_000;
        opts.auto_refresh_on_lock = false;
        let db = S3SqliteDb::open_with_store(dyn_store(&store), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE ev (id INTEGER PRIMARY KEY, body TEXT);")
            .unwrap();
        store.reset_metrics();
        let t0 = Instant::now();
        for i in 1..=10i64 {
            db.conn()
                .execute(
                    "INSERT INTO ev VALUES (?1, ?2)",
                    rusqlite::params![i, format!("strict-leased-{i}-{}", "s".repeat(120))],
                )
                .unwrap();
        }
        let secs = t0.elapsed().as_secs_f64();
        let m = store.metrics_snapshot();
        serde_json::json!({
            "mode": "strict_1t_leased",
            "commits": 10,
            "elapsed_ms": (secs * 1000.0 * 10.0).round() / 10.0,
            "tps": (10.0 / secs * 10.0).round() / 10.0,
            "s3_puts": m.put_requests,
            "s3_gets": m.get_requests,
            "bytes_up": m.bytes_uploaded,
        })
    };

    // B. SyncMode::Strict + GroupCommitPool (8 concurrent tasks, 40 total commits over 40ms WAN RTT)
    let strict_group_8t = {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let store = WanSimStore::new(rtt_ms);
        let prefix = "bench/write-group-8t";
        let mut opts = S3VfsOptions::new(prefix);
        opts.sync_mode = SyncMode::Strict;
        opts.auto_refresh_on_lock = false;
        let db = S3SqliteDb::open_with_store(dyn_store(&store), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE ev (id INTEGER PRIMARY KEY, body TEXT);")
            .unwrap();
        store.reset_metrics();
        let pool = Arc::new(GroupCommitPool::spawn(
            db,
            GroupCommitConfig {
                max_batch_size: 32,
                flush_window: Duration::from_millis(5),
                ..Default::default()
            },
        ));
        let t0 = Instant::now();
        rt.block_on(async {
            let mut tasks = Vec::new();
            for w in 0..8usize {
                let p = Arc::clone(&pool);
                tasks.push(tokio::spawn(async move {
                    for k in 0..5usize {
                        let id = (w * 100 + k) as i64;
                        p.write(move |conn| {
                            conn.execute(
                                "INSERT INTO ev VALUES (?1, ?2)",
                                rusqlite::params![id, format!("gc-event-{id}-{}", "g".repeat(120))],
                            )?;
                            Ok(serde_json::Value::Null)
                        })
                        .await
                        .unwrap();
                    }
                }));
            }
            for t in tasks {
                t.await.unwrap();
            }
        });
        let secs = t0.elapsed().as_secs_f64();
        let m = store.metrics_snapshot();
        serde_json::json!({
            "mode": "strict_group_commit_8t",
            "commits": 40,
            "elapsed_ms": (secs * 1000.0 * 10.0).round() / 10.0,
            "tps": (40.0 / secs * 10.0).round() / 10.0,
            "s3_puts": m.put_requests,
            "bytes_up": m.bytes_uploaded,
        })
    };

    // C. SyncMode::Batched (8 concurrent threads, 200 commits + final flush over 40ms WAN RTT)
    let batched_8t = {
        let store = WanSimStore::new(rtt_ms);
        let prefix = "bench/write-batched-8t";
        let mut opts = S3VfsOptions::new(prefix);
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 50;
        opts.flush_max_pages = 256;
        opts.auto_refresh_on_lock = false;
        let db = S3SqliteDb::open_with_store(dyn_store(&store), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE ev (id INTEGER PRIMARY KEY, body TEXT);")
            .unwrap();
        db.flush().unwrap();
        store.reset_metrics();
        let mut conns = Vec::new();
        for _ in 0..8 {
            let c = db.open_pooled_conn().unwrap();
            c.execute_batch("PRAGMA busy_timeout = 10000;").unwrap();
            conns.push(c);
        }
        let t0 = Instant::now();
        std::thread::scope(|s| {
            for (w, conn) in conns.into_iter().enumerate() {
                s.spawn(move || {
                    for k in 0..25usize {
                        let id = (w * 100 + k) as i64;
                        conn.execute(
                            "INSERT INTO ev VALUES (?1, ?2)",
                            rusqlite::params![id, format!("batched-event-{id}-{}", "b".repeat(120))],
                        )
                        .unwrap();
                    }
                });
            }
        });
        db.flush().unwrap();
        let secs = t0.elapsed().as_secs_f64();
        let m = store.metrics_snapshot();
        serde_json::json!({
            "mode": "batched_8t_plus_flush",
            "commits": 200,
            "elapsed_ms": (secs * 1000.0 * 10.0).round() / 10.0,
            "tps": (200.0 / secs * 10.0).round() / 10.0,
            "s3_puts": m.put_requests,
            "bytes_up": m.bytes_uploaded,
        })
    };

    serde_json::json!({
        "name": "concurrent_writes_40ms_wan",
        "rtt_ms": rtt_ms,
        "strict_1t": strict_1t,
        "strict_1t_leased": strict_1t_leased,
        "strict_group_commit_8t": strict_group_8t,
        "batched_8t": batched_8t,
    })
}

fn bench_oltp_delta_bandwidth() -> serde_json::Value {
    let store = WanSimStore::new(0);
    let prefix = "bench/delta-bw";
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Strict;
    opts.auto_refresh_on_lock = false;
    let db = S3SqliteDb::open_with_store(dyn_store(&store), opts).unwrap();
    db.conn()
        .execute_batch(
            "CREATE TABLE sessions (id TEXT PRIMARY KEY, user_id INTEGER, payload TEXT, last_activity INTEGER);
             CREATE INDEX sessions_last_activity_idx ON sessions(last_activity);
             INSERT INTO sessions VALUES ('s1', 1, 'initial-json-payload-with-typical-laravel-session-keys', 100);",
        )
        .unwrap();
    store.reset_metrics();
    for i in 1..=100i64 {
        db.conn()
            .execute(
                "UPDATE sessions SET payload = ?1, last_activity = ?2 WHERE id = 's1'",
                rusqlite::params![
                    format!("{{\"_token\":\"csrf-token-value\",\"user\":1,\"step\":{i},\"flash\":[]}}"),
                    100 + i
                ],
            )
            .unwrap();
    }
    let m = store.metrics_snapshot();
    serde_json::json!({
        "name": "oltp_100_delta_uploads",
        "commits": 100,
        "s3_puts": m.put_requests,
        "total_bytes_up": m.bytes_uploaded,
        "avg_bytes_per_commit": m.bytes_uploaded / m.put_requests.max(1),
    })
}

fn main() {
    let rtt_ms: u64 = std::env::var("WAN_RTT_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(40);
    let report = serde_json::json!({
        "wan_rtt_ms": rtt_ms,
        "cold_boot_small": bench_cold_boot_small(rtt_ms),
        "cold_boot_10mb": bench_cold_boot_10mb(rtt_ms),
        "multicore_warm_reads": bench_multicore_warm_reads(),
        "cold_scan_4mb": bench_cold_scan_4mb(rtt_ms),
        "concurrent_writes": bench_concurrent_writes(rtt_ms),
        "oltp_delta_bandwidth": bench_oltp_delta_bandwidth(),
    });
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
