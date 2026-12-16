//! Before-vs-After benchmark for Gear 1 `WalReplicator` improvements:
//! 1. Rolling deploy / replicator restart (`persist_position = false` vs `true`) on a ~16 MB DB
//! 2. Post-DR restore first writes (unseeded vs `prepare_restored_db_for_incremental_sync`)
//! 3. Continuous 4-thread writers across controlled checkpoints (unlocked vs `BEGIN IMMEDIATE` + `PASSIVE`)
//!
//! Run with:
//!   cargo run --release -p litebucket-vfs --example wal_bench

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::rusqlite;
use litebucket_vfs::{
    WalReplicator, WalReplicatorConfig, WalReplicatorMutantHooks,
    prepare_restored_db_for_incremental_sync, pull_sqlite_file_with_store_opts,
};
use parking_lot::Mutex;

#[derive(Default)]
struct CountingStore {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    puts: AtomicU64,
    put_bytes: AtomicU64,
    gets: AtomicU64,
    put_delay_ms: u64,
}

impl CountingStore {
    fn new(put_delay_ms: u64) -> Self {
        Self {
            put_delay_ms,
            ..Default::default()
        }
    }

    fn reset_counters(&self) {
        self.puts.store(0, Ordering::SeqCst);
        self.put_bytes.store(0, Ordering::SeqCst);
        self.gets.store(0, Ordering::SeqCst);
    }

    fn snapshot(&self) -> (u64, u64, u64) {
        (
            self.puts.load(Ordering::SeqCst),
            self.put_bytes.load(Ordering::SeqCst),
            self.gets.load(Ordering::SeqCst),
        )
    }
}

impl BlockingObjectStore for CountingStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.lock();
        let (body, etag) = g
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        Ok(ObjectData {
            body: Bytes::from(body.clone()),
            etag: etag.clone(),
        })
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.lock();
        let (body, _) = g
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        let s = start as usize;
        let e = (end_inclusive as usize + 1).min(body.len());
        if s >= body.len() {
            return Ok(Bytes::new());
        }
        Ok(Bytes::copy_from_slice(&body[s..e]))
    }

    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.put_delay_ms > 0 {
            std::thread::sleep(Duration::from_millis(self.put_delay_ms));
        }
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.put_bytes.fetch_add(body.len() as u64, Ordering::Relaxed);
        let mut g = self.objects.lock();
        if g.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = format!("etag-{}", g.len() + 1);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.put_delay_ms > 0 {
            std::thread::sleep(Duration::from_millis(self.put_delay_ms));
        }
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.put_bytes.fetch_add(body.len() as u64, Ordering::Relaxed);
        let mut g = self.objects.lock();
        match g.get(key) {
            Some((_, cur)) if cur == etag => {
                let new_etag = format!("etag-{}-u", g.len() + 1);
                g.insert(key.to_string(), (body, new_etag.clone()));
                Ok(new_etag)
            }
            _ => Err(S3Error::PreconditionFailed(key.to_string())),
        }
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.put_delay_ms > 0 {
            std::thread::sleep(Duration::from_millis(self.put_delay_ms));
        }
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.put_bytes.fetch_add(body.len() as u64, Ordering::Relaxed);
        let mut g = self.objects.lock();
        let etag = format!("etag-{}", g.len() + 1);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.objects.lock();
        Ok(g.iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, (b, e))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: e.clone(),
            })
            .collect())
    }

    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: 0,
            bytes_uploaded: self.put_bytes.load(Ordering::Relaxed),
            get_requests: self.gets.load(Ordering::Relaxed),
            range_requests: 0,
            put_requests: self.puts.load(Ordering::Relaxed),
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
        }
    }

    fn reset_metrics(&self) {}
}

fn create_populated_db(path: &std::path::Path, rows: usize) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA wal_autocheckpoint = 0;
         CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
    )
    .unwrap();
    let pad = "X".repeat(1800);
    conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
    for i in 1..=rows {
        conn.execute(
            "INSERT INTO docs VALUES (?1, ?2)",
            rusqlite::params![i as i64, format!("doc-{i:06}-{pad}")],
        )
        .unwrap();
    }
    conn.execute_batch("COMMIT;").unwrap();
    conn
}

fn bench_restart(persist_position: bool, rows: usize) -> (Duration, u64, u64, u64) {
    let dir = std::env::temp_dir().join(format!("lb-wal-bench-r-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("app.sqlite3");
    let conn = create_populated_db(&db_path, rows);

    let store = Arc::new(CountingStore::new(5));
    let cfg = WalReplicatorConfig {
        checkpoint_threshold_pages: 100_000,
        persist_position,
        ..Default::default()
    };
    let mut rep1 = WalReplicator::with_config(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        &db_path,
        "bench/restart",
        None,
        cfg.clone(),
    );
    rep1.sync_once().unwrap();
    drop(rep1);

    // 5 small writes during a simulated rolling deploy restart
    for i in 1..=5 {
        conn.execute(
            "INSERT INTO docs VALUES (?1, ?2)",
            rusqlite::params![(rows + i) as i64, format!("deploy-delta-{i}")],
        )
        .unwrap();
    }

    store.reset_counters();
    let t0 = Instant::now();
    let mut rep2 = WalReplicator::with_config(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        &db_path,
        "bench/restart",
        None,
        cfg,
    );
    rep2.sync_once().unwrap();
    let elapsed = t0.elapsed();
    let (puts, put_bytes, _) = store.snapshot();
    let full_syncs = rep2.full_sync_count();

    drop(rep2);
    drop(conn);
    let _ = std::fs::remove_dir_all(&dir);
    (elapsed, puts, put_bytes, full_syncs)
}

fn bench_post_restore(seed_wal: bool, rows: usize) -> (Duration, u64, u64, u64) {
    let dir = std::env::temp_dir().join(format!("lb-wal-bench-dr-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let src_path = dir.join("src.sqlite3");
    let dr_path = dir.join("dr.sqlite3");
    let conn = create_populated_db(&src_path, rows);
    drop(conn);

    let store = Arc::new(CountingStore::new(5));
    let mut src_rep = WalReplicator::new(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        &src_path,
        "bench/dr",
        None,
    );
    src_rep.sync_once().unwrap();
    drop(src_rep);

    let pull_rep = pull_sqlite_file_with_store_opts(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        "bench/dr",
        &dr_path,
        None,
        None,
    )
    .unwrap();
    if seed_wal {
        prepare_restored_db_for_incremental_sync(
            &dr_path,
            "bench/dr",
            pull_rep.txid,
            pull_rep.commit_pages,
        )
        .unwrap();
    }

    let app = rusqlite::Connection::open(&dr_path).unwrap();
    let _: String = app
        .query_row("PRAGMA journal_mode = WAL;", [], |r| r.get(0))
        .unwrap();
    for i in 1..=3 {
        app.execute(
            "INSERT INTO docs VALUES (?1, ?2)",
            rusqlite::params![(rows + i) as i64, format!("post-dr-{i}")],
        )
        .unwrap();
    }

    store.reset_counters();
    let t0 = Instant::now();
    let mut dr_rep = WalReplicator::new(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        &dr_path,
        "bench/dr",
        None,
    );
    dr_rep.sync_once().unwrap();
    let elapsed = t0.elapsed();
    let (puts, put_bytes, _) = store.snapshot();
    let full_syncs = dr_rep.full_sync_count();

    drop(dr_rep);
    drop(app);
    let _ = std::fs::remove_dir_all(&dir);
    (elapsed, puts, put_bytes, full_syncs)
}

fn bench_concurrent_checkpoints(use_write_lock: bool) -> (u64, u64, u64, usize) {
    let dir = std::env::temp_dir().join(format!("lb-wal-bench-cc-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("cc.sqlite3");
    let conn = create_populated_db(&db_path, 400);
    drop(conn);

    let store = Arc::new(CountingStore::new(2));
    let cfg = WalReplicatorConfig {
        checkpoint_threshold_pages: 10,
        ..Default::default()
    };
    let mutants = WalReplicatorMutantHooks {
        skip_checkpoint_write_lock: !use_write_lock,
        ..Default::default()
    };
    let mut rep = WalReplicator::with_config(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        &db_path,
        "bench/cc",
        None,
        cfg,
    )
    .with_mutants(mutants);
    rep.sync_once().unwrap();
    store.reset_counters();

    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for w in 0..4usize {
        let p = db_path.clone();
        let stop = Arc::clone(&stop);
        let committed = Arc::clone(&committed);
        handles.push(std::thread::spawn(move || {
            let c = rusqlite::Connection::open(&p).unwrap();
            let _ = c.busy_timeout(Duration::from_millis(250));
            let _ = c.execute_batch("PRAGMA wal_autocheckpoint = 0;");
            let pad = "M".repeat(1400);
            let mut seq = 0i64;
            while !stop.load(Ordering::Relaxed) {
                seq += 1;
                if c.execute(
                    "INSERT INTO docs (body) VALUES (?1)",
                    [format!("w{w}-{seq}-{pad}")],
                )
                .is_ok()
                {
                    committed.fetch_add(1, Ordering::Relaxed);
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }));
    }

    for _ in 0..50 {
        let _ = rep.sync_once().unwrap();
        std::thread::sleep(Duration::from_millis(4));
    }
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }
    let _ = rep.sync_once().unwrap();

    let (_, put_bytes, _) = store.snapshot();
    let ckpts = rep.checkpoint_count();
    let extra_full_syncs = rep.full_sync_count().saturating_sub(1);
    let total_rows = committed.load(Ordering::Relaxed);
    let _ = std::fs::remove_dir_all(&dir);
    (ckpts, extra_full_syncs, put_bytes, total_rows)
}

fn main() {
    let rows = 4000; // ~8 MB SQLite DB
    println!("=== LiteBucket Gear 1 WAL Replicator Before-vs-After Benchmark (~8 MB DB, 5ms PUT latency) ===\n");

    let (old_t, old_puts, old_bytes, old_full) = bench_restart(false, rows);
    let (new_t, new_puts, new_bytes, new_full) = bench_restart(true, rows);
    println!("1. Rolling Deploy Restart (5 delta writes while replicator restarted):");
    println!(
        "   BEFORE (no pos persistence): {:>7.1} ms | {:>2} PUTs | {:>10} bytes | full_syncs={}",
        old_t.as_secs_f64() * 1000.0,
        old_puts,
        old_bytes,
        old_full
    );
    println!(
        "   AFTER  (persisted pos):      {:>7.1} ms | {:>2} PUTs | {:>10} bytes | full_syncs={}",
        new_t.as_secs_f64() * 1000.0,
        new_puts,
        new_bytes,
        new_full
    );
    println!(
        "   SPEEDUP: {:.1}x faster, {:.1}x fewer bytes uploaded\n",
        old_t.as_secs_f64() / new_t.as_secs_f64().max(1e-6),
        old_bytes as f64 / new_bytes.max(1) as f64
    );

    let (dr_old_t, dr_old_puts, dr_old_bytes, dr_old_full) = bench_post_restore(false, rows);
    let (dr_new_t, dr_new_puts, dr_new_bytes, dr_new_full) = bench_post_restore(true, rows);
    println!("2. Post-DR Restore First Writes (3 delta writes after pull):");
    println!(
        "   BEFORE (unseeded restore):   {:>7.1} ms | {:>2} PUTs | {:>10} bytes | full_syncs={}",
        dr_old_t.as_secs_f64() * 1000.0,
        dr_old_puts,
        dr_old_bytes,
        dr_old_full
    );
    println!(
        "   AFTER  (WAL-seeded restore): {:>7.1} ms | {:>2} PUTs | {:>10} bytes | full_syncs={}",
        dr_new_t.as_secs_f64() * 1000.0,
        dr_new_puts,
        dr_new_bytes,
        dr_new_full
    );
    println!(
        "   SPEEDUP: {:.1}x faster, {:.1}x fewer bytes uploaded\n",
        dr_old_t.as_secs_f64() / dr_new_t.as_secs_f64().max(1e-6),
        dr_old_bytes as f64 / dr_new_bytes.max(1) as f64
    );

    let (cc_old_ckpts, cc_old_full, cc_old_bytes, cc_old_rows) = bench_concurrent_checkpoints(false);
    let (cc_new_ckpts, cc_new_full, cc_new_bytes, cc_new_rows) = bench_concurrent_checkpoints(true);
    println!("3. Continuous 4-Thread Writers Across Controlled Checkpoints:");
    println!(
        "   BEFORE (unlocked checkpoint):      ckpts={:>2} | spurious_full_syncs={:>2} | {:>10} bytes | rows={}",
        cc_old_ckpts, cc_old_full, cc_old_bytes, cc_old_rows
    );
    println!(
        "   AFTER  (BEGIN IMMEDIATE+PASSIVE):  ckpts={:>2} | spurious_full_syncs={:>2} | {:>10} bytes | rows={}",
        cc_new_ckpts, cc_new_full, cc_new_bytes, cc_new_rows
    );
}
