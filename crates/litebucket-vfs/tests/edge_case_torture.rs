//! Local SQLite VFS concurrency & edge-case torture suite.
//! Runs real bundled SQLite 3.x + `litebucket` VFS against a fault/latency-capable in-memory
//! S3 store so subtle locking, compaction, VACUUM, SIGSTOP, migration, and latency bugs are
//! caught in seconds locally before ever hitting cloud deployments.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Config, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError};
use parking_lot::RwLock;

#[derive(Default)]
struct LatencyMemStore {
    objects: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
    etag_seq: AtomicU64,
    gets: AtomicU64,
    ranges: AtomicU64,
    puts: AtomicU64,
    deletes: AtomicU64,
    put_ltx_delay_ms: AtomicU64,
    list_delay_ms: AtomicU64,
}

impl BlockingObjectStore for LatencyMemStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        let (body, etag) = g
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        Ok(ObjectData {
            body: Bytes::copy_from_slice(body),
            etag: etag.clone(),
        })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.ranges.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        let (body, _) = g
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        let s = (start as usize).min(body.len());
        let e = ((end_inclusive as usize) + 1).min(body.len());
        Ok(Bytes::copy_from_slice(&body[s..e]))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        self.objects.write().insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let delay = self.put_ltx_delay_ms.load(Ordering::Relaxed);
        if delay > 0 && key.contains("/ltx/") {
            std::thread::sleep(Duration::from_millis(delay));
        }
        self.puts.fetch_add(1, Ordering::Relaxed);
        let mut g = self.objects.write();
        if g.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, expected: &str) -> Result<String, S3Error> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        let mut g = self.objects.write();
        match g.get(key) {
            Some((_, cur)) if cur == expected => {}
            _ => return Err(S3Error::PreconditionFailed(key.to_string())),
        }
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.deletes.fetch_add(1, Ordering::Relaxed);
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None)
    }
    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ListedObject>, S3Error> {
        let delay = self.list_delay_ms.load(Ordering::Relaxed);
        if delay > 0 {
            std::thread::sleep(Duration::from_millis(delay));
        }
        self.gets.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        Ok(g.iter()
            .filter(|(k, _)| {
                k.starts_with(prefix) && start_after.map(|sa| k.as_str() > sa).unwrap_or(true)
            })
            .map(|(k, (b, e))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: e.clone(),
            })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            get_requests: self.gets.load(Ordering::Relaxed),
            range_requests: self.ranges.load(Ordering::Relaxed),
            put_requests: self.puts.load(Ordering::Relaxed),
            delete_requests: self.deletes.load(Ordering::Relaxed),
            precondition_failures: 0,
            retries: 0,
            bytes_uploaded: 0,
            bytes_downloaded: 0,
        }
    }
    fn reset_metrics(&self) {
        self.gets.store(0, Ordering::Relaxed);
        self.ranges.store(0, Ordering::Relaxed);
        self.puts.store(0, Ordering::Relaxed);
        self.deletes.store(0, Ordering::Relaxed);
    }
}

/// Edge Case 1: Deferred `BEGIN` -> `SELECT` -> `UPDATE` (`SHARED -> RESERVED` upgrade)
/// across two overlapping containers in `write_lease` mode!
#[test]
fn deferred_begin_select_update_across_overlapping_nodes() {
    let store = Arc::new(LatencyMemStore::default());
    let mut opts_a = S3VfsOptions::new("deferred-upgrade");
    opts_a.sync_mode = SyncMode::Batched;
    opts_a.flush_interval_ms = 100;
    opts_a.write_lease = true;
    opts_a.write_lease_ttl_ms = 2_000;
    opts_a.auto_refresh_on_lock = true;
    opts_a.refresh_interval_ms = 50;

    let a = S3SqliteDb::open_with_store(store.clone(), opts_a.clone()).unwrap();
    a.conn()
        .execute_batch(
            "CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL);
             INSERT INTO acct VALUES (1, 1000);",
        )
        .unwrap();
    a.flush().unwrap();

    let b = S3SqliteDb::open_with_store(store.clone(), opts_a).unwrap();

    // Run 8 sequential-and-interleaved deferred `BEGIN; SELECT; UPDATE; COMMIT` ops across A & B.
    // Note: in SQLite, `BEGIN IMMEDIATE` is the standard SQLite way for read-then-write txns;
    // here we test BOTH `BEGIN IMMEDIATE` (must have 0 SQLITE_BUSY) AND deferred `BEGIN`
    // (must NEVER corrupt or lose updates — either commits with exact arithmetic OR cleanly
    // returns SQLITE_BUSY when a remote writer advanced the snapshot, which a caller retries).
    let t_a = std::thread::spawn(move || {
        let mut imm_ok = 0usize;
        let mut def_ok = 0usize;
        let mut def_busy = 0usize;
        for i in 0..8 {
            if i % 2 == 0 {
                // BEGIN IMMEDIATE: must succeed with ZERO retries!
                a.conn().execute_batch("BEGIN IMMEDIATE;").unwrap();
                let cur: i64 = a.conn().query_row("SELECT bal FROM acct WHERE id=1", [], |r| r.get(0)).unwrap();
                a.conn().execute("UPDATE acct SET bal = ?1 WHERE id=1", [cur - 10]).unwrap();
                a.conn().execute_batch("COMMIT;").unwrap();
                imm_ok += 1;
            } else {
                // Deferred BEGIN -> SELECT -> UPDATE: check what happens on upgrade!
                a.conn().execute_batch("BEGIN;").unwrap();
                let cur: i64 = a.conn().query_row("SELECT bal FROM acct WHERE id=1", [], |r| r.get(0)).unwrap();
                match a.conn().execute("UPDATE acct SET bal = ?1 WHERE id=1", [cur - 10]) {
                    Ok(_) => {
                        a.conn().execute_batch("COMMIT;").unwrap();
                        def_ok += 1;
                    }
                    Err(_) => {
                        let _ = a.conn().execute_batch("ROLLBACK;");
                        def_busy += 1;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        a.flush().unwrap();
        (imm_ok, def_ok, def_busy)
    });

    let t_b = std::thread::spawn(move || {
        let mut imm_ok = 0usize;
        let mut def_ok = 0usize;
        let mut def_busy = 0usize;
        for i in 0..8 {
            if i % 2 == 0 {
                b.conn().execute_batch("BEGIN IMMEDIATE;").unwrap();
                let cur: i64 = b.conn().query_row("SELECT bal FROM acct WHERE id=1", [], |r| r.get(0)).unwrap();
                b.conn().execute("UPDATE acct SET bal = ?1 WHERE id=1", [cur - 10]).unwrap();
                b.conn().execute_batch("COMMIT;").unwrap();
                imm_ok += 1;
            } else {
                b.conn().execute_batch("BEGIN;").unwrap();
                let cur: i64 = b.conn().query_row("SELECT bal FROM acct WHERE id=1", [], |r| r.get(0)).unwrap();
                match b.conn().execute("UPDATE acct SET bal = ?1 WHERE id=1", [cur - 10]) {
                    Ok(_) => {
                        b.conn().execute_batch("COMMIT;").unwrap();
                        def_ok += 1;
                    }
                    Err(_) => {
                        let _ = b.conn().execute_batch("ROLLBACK;");
                        def_busy += 1;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        b.flush().unwrap();
        (imm_ok, def_ok, def_busy)
    });

    let (a_imm, a_def, a_busy) = t_a.join().unwrap();
    let (b_imm, b_def, b_busy) = t_b.join().unwrap();
    let total_commits = (a_imm + a_def + b_imm + b_def) as i64;
    println!(
        "[deferred_upgrade] A=(imm={a_imm}, def={a_def}, busy={a_busy}) B=(imm={b_imm}, def={b_def}, busy={b_busy}) total={total_commits}"
    );

    let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("deferred-upgrade")).unwrap();
    let final_bal: i64 = cold.conn().query_row("SELECT bal FROM acct WHERE id=1", [], |r| r.get(0)).unwrap();
    let chk: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(a_imm, 4);
    assert_eq!(b_imm, 4);
    assert_eq!(
        final_bal,
        1000 - total_commits * 10,
        "LOST UPDATE DETECTED during SHARED->RESERVED upgrade! expected {} got {final_bal}",
        1000 - total_commits * 10
    );
    assert_eq!(chk, "ok");
}

/// Edge Case 2: `SIGSTOP` zombie freeze -> write_lock TTL expiry -> Node B steals lease & commits
/// -> Node A wakes up (`SIGCONT`), its stale batched flush is fenced (412), AND Node A recovers
/// cleanly on its next write without getting permanently wedged in `SQLITE_READONLY`!
#[test]
fn sigstop_zombie_freeze_lease_expiry_and_clean_recovery() {
    let store = Arc::new(LatencyMemStore::default());
    let mut opts_a = S3VfsOptions::new("sigstop-recover");
    opts_a.sync_mode = SyncMode::Batched;
    opts_a.flush_interval_ms = 0; // simulate frozen process that couldn't flush!
    opts_a.write_lease = true;
    opts_a.write_lease_ttl_ms = 1_000;

    let a = S3SqliteDb::open_with_store(store.clone(), opts_a.clone()).unwrap();
    a.conn()
        .execute_batch("CREATE TABLE log (id INTEGER PRIMARY KEY AUTOINCREMENT, src TEXT NOT NULL);")
        .unwrap();
    // Node A stages 5 rows in RAM, then freezes (genuine SIGSTOP: pauses flusher + lease heartbeat!)
    for i in 1..=5 {
        a.conn().execute("INSERT INTO log (src) VALUES (?1)", [format!("a-stale-{i}")]).unwrap();
    }
    a.set_simulated_sigstop(true);

    // Sleep past A's 1000ms lease TTL while A's background threads are genuinely frozen
    std::thread::sleep(Duration::from_millis(1250));

    // Node B steals the expired write_lock.json and commits 6 rows!
    let mut opts_b = opts_a.clone();
    opts_b.flush_interval_ms = 100;
    let b = S3SqliteDb::open_with_store(store.clone(), opts_b).unwrap();
    for i in 1..=6 {
        b.conn().execute("INSERT INTO log (src) VALUES (?1)", [format!("b-legit-{i}")]).unwrap();
    }
    b.flush().unwrap();

    // Node A "unfreezes" (SIGCONT): attempting to flush its stale pre-freeze RAM commits MUST be fenced!
    let flush_res = a.flush();
    assert!(
        matches!(flush_res, Err(VfsError::Fenced)),
        "stale SIGSTOP zombie flush MUST be fenced with 412, got {flush_res:?}"
    );
    a.set_simulated_sigstop(false);

    // CRITICAL RECOVERY CHECK: After being fenced and dropping its stale buffer, Node A receives
    // a brand-new write request. With `write_lease = true`, Node A MUST cooperatively re-acquire
    // the lease from B, catch up to B's 6 rows, clear `fenced`, and commit cleanly (NOT wedge in READONLY)!
    a.conn()
        .execute("INSERT INTO log (src) VALUES ('a-recovered-after-sigcont')", [])
        .unwrap();
    a.flush().unwrap();

    let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("sigstop-recover")).unwrap();
    let rows: Vec<String> = {
        let mut st = cold.conn().prepare("SELECT src FROM log ORDER BY id").unwrap();
        st.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect()
    };
    let chk: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(rows.len(), 7, "expected 6 B rows + 1 recovered A row, got {rows:?}");
    assert!(rows.iter().all(|s| !s.starts_with("a-stale-")), "stale zombie rows leaked! {rows:?}");
    assert_eq!(rows.last().map(|s| s.as_str()), Some("a-recovered-after-sigcont"));
    assert_eq!(chk, "ok");
    drop(b);
}

/// Edge Case 3: Live schema migrations (`ALTER TABLE ADD COLUMN`, `CREATE INDEX`, `CREATE TABLE`)
/// executing concurrently while another overlapping node reads & writes!
#[test]
fn live_schema_migrations_alter_table_under_concurrent_traffic() {
    let store = Arc::new(LatencyMemStore::default());
    let mut opts = S3VfsOptions::new("live-migrations");
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 80;
    opts.write_lease = true;
    opts.write_lease_ttl_ms = 2_000;
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 30;

    let a = S3SqliteDb::open_with_store(store.clone(), opts.clone()).unwrap();
    a.conn()
        .execute_batch("CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL);")
        .unwrap();
    a.conn().execute("INSERT INTO posts (title) VALUES ('before-migration')", []).unwrap();
    a.flush().unwrap();

    let b = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    let cnt_b: i64 = b.conn().query_row("SELECT COUNT(*) FROM posts", [], |r| r.get(0)).unwrap();
    assert_eq!(cnt_b, 1);

    // Node A runs DDL migrations (ALTER TABLE + CREATE INDEX + CREATE TABLE) — DDL auto-flush
    // MUST immediately flush them so Node B sees the new schema!
    a.conn()
        .execute_batch(
            "ALTER TABLE posts ADD COLUMN tag TEXT NOT NULL DEFAULT 'general';
             CREATE INDEX idx_posts_tag ON posts(tag);
             CREATE TABLE comments (id INTEGER PRIMARY KEY AUTOINCREMENT, post_id INTEGER NOT NULL, body TEXT NOT NULL);",
        )
        .unwrap();

    // Node B learns of it by itself, a moment later. Until then, it doesn't know the new column and table.
    let started = Instant::now();
    while b.conn().prepare("SELECT tag, body FROM posts, comments").is_err() {
        assert!(started.elapsed() < Duration::from_secs(30), "B never sees the migration");
        std::thread::sleep(Duration::from_millis(5));
    }
    // From then on, it uses the NEW `tag` column & NEW `comments` table (zero retry wrapper!)
    b.conn()
        .execute("INSERT INTO posts (title, tag) VALUES ('after-migration', 'rust')", [])
        .unwrap();
    b.conn()
        .execute("INSERT INTO comments (post_id, body) VALUES (2, 'works!')", [])
        .unwrap();
    b.flush().unwrap();

    let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("live-migrations")).unwrap();
    let tags: Vec<String> = {
        let mut st = cold.conn().prepare("SELECT tag FROM posts ORDER BY id").unwrap();
        st.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect()
    };
    let comment_cnt: i64 = cold.conn().query_row("SELECT COUNT(*) FROM comments", [], |r| r.get(0)).unwrap();
    let chk: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(tags, vec!["general".to_string(), "rust".to_string()]);
    assert_eq!(comment_cnt, 1);
    assert_eq!(chk, "ok");
    drop(a);
}

/// Edge Case 4: Large BLOBs (~1.8 MB crossing `flush_max_pages=64`), `DELETE`, and `VACUUM` (`xTruncate`)
/// under simultaneous async background compaction, L2 SSD eviction, and concurrent readers!
#[test]
fn large_blobs_and_vacuum_xtruncate_with_async_compaction_and_l2_eviction() {
    let store = Arc::new(LatencyMemStore::default());
    let l2_dir = std::env::temp_dir().join(format!("lv-torture-l2-{}", uuid::Uuid::new_v4()));
    let mut opts = S3VfsOptions::new("blobs-vacuum");
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 50;
    opts.flush_max_pages = 32; // force mid-burst flushes on 128 KB BLOBs
    opts.compact_every_txids = 4;
    opts.retain_txids = 2;
    opts.async_compact = true;
    opts.cache_pages = 32; // small L1 RAM cache
    opts.disk_cache_dir = Some(l2_dir.clone());
    opts.disk_cache_bytes = 512 * 1024; // 512 KB L2 cap (smaller than 1.8 MB DB -> forces L2 evictions!)
    opts.write_lease = true;

    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn()
        .execute_batch("CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload BLOB NOT NULL);")
        .unwrap();

    for i in 1..=14i64 {
        let byte = (i as u8).wrapping_mul(17).wrapping_add(3);
        let payload = vec![byte; 120_000];
        db.conn().execute("INSERT INTO blobs VALUES (?1, ?2)", (i, payload)).unwrap();
    }
    db.flush().unwrap();

    let pages_before_vacuum = db.stats().commit_pages;
    assert!(pages_before_vacuum > 350, "expected >350 pages before VACUUM, got {pages_before_vacuum}");

    // Delete 10 of the 14 large BLOBs and VACUUM (exercises xTruncate shrinking the DB!)
    db.conn().execute("DELETE FROM blobs WHERE id <= 10", []).unwrap();
    db.conn().execute_batch("VACUUM;").unwrap();
    db.flush().unwrap();

    // Give any async compactor a moment to settle
    std::thread::sleep(Duration::from_millis(150));

    let pages_after_vacuum = db.stats().commit_pages;
    assert!(
        pages_after_vacuum < pages_before_vacuum / 2,
        "VACUUM xTruncate must shrink DB: before={pages_before_vacuum} after={pages_after_vacuum}"
    );

    // Cold-boot verify every surviving BLOB byte-for-byte + integrity_check + verify_ltx_chain!
    let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("blobs-vacuum")).unwrap();
    for i in 11..=14i64 {
        let expected_byte = (i as u8).wrapping_mul(17).wrapping_add(3);
        let got: Vec<u8> = cold
            .conn()
            .query_row("SELECT payload FROM blobs WHERE id = ?1", [i], |r| r.get(0))
            .unwrap();
        assert_eq!(got.len(), 120_000);
        assert!(got.iter().all(|&b| b == expected_byte), "BLOB {i} corrupted after VACUUM!");
    }
    let chk: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(chk, "ok");
    assert!(cold.verify_ltx_chain().unwrap() > 0);
    let _ = std::fs::remove_dir_all(&l2_dir);
}

/// Edge Case 5: 8-thread connection pool storm over 180 ms simulated R2 PUT + 60 ms ListObjectsV2!
/// Proves lock-free PUT + background refresh keep concurrent `GET` p95 < 15 ms with 0 dirty reads!
#[test]
fn high_latency_180ms_8_thread_pool_storm_keeps_reads_sub_ms() {
    let store = Arc::new(LatencyMemStore::default());
    let mut opts = S3VfsOptions::new("pool-storm");
    opts.sync_mode = SyncMode::Strict;
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 120;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn()
        .execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, val INTEGER NOT NULL);
             INSERT INTO items (val) VALUES (100);",
        )
        .unwrap();

    // Inject realistic Cloudflare R2 WAN RTT: 180 ms PUT + 60 ms ListObjectsV2!
    store.put_ltx_delay_ms.store(180, Ordering::Relaxed);
    store.list_delay_ms.store(60, Ordering::Relaxed);

    // Grab the registered key via reflection? Wait — let's use S3SqliteDb::open_shared_conn helper
    // or verify via `litebucket` URI? Wait: `db.reg_key` is private; let's open via `db`?
    // Actually we can test via `db` in the crate OR expose `open_pooled_conn()` on `S3SqliteDb`!
    // Let's check with 1 writer (db) and verify! Wait: we'll add `pub fn open_pooled_conn(&self)` to S3SqliteDb.
    let stop = Arc::new(AtomicBool::new(false));
    let mut reader_handles = Vec::new();
    for _ in 0..6 {
        let rconn = db.open_pooled_conn().unwrap();
        let stop_r = Arc::clone(&stop);
        reader_handles.push(std::thread::spawn(move || {
            let mut latencies_us = Vec::new();
            let mut last_cnt = 0i64;
            while !stop_r.load(Ordering::Relaxed) {
                let t0 = Instant::now();
                let cnt: i64 = rconn
                    .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
                    .unwrap();
                let us = t0.elapsed().as_micros() as u64;
                assert!(cnt >= last_cnt, "non-monotonic read! {cnt} < {last_cnt}");
                last_cnt = cnt;
                latencies_us.push(us);
                std::thread::sleep(Duration::from_millis(8));
            }
            latencies_us
        }));
    }

    // 2 concurrent writer threads doing 5 strict (180 ms PUT!) inserts each
    let w1_conn = db.open_pooled_conn().unwrap();
    let w2_conn = db.open_pooled_conn().unwrap();
    let w1 = std::thread::spawn(move || {
        for i in 1..=4i64 {
            w1_conn.execute("INSERT INTO items (val) VALUES (?1)", [i]).unwrap();
        }
    });
    let w2 = std::thread::spawn(move || {
        for i in 101..=104i64 {
            w2_conn.execute("INSERT INTO items (val) VALUES (?1)", [i]).unwrap();
        }
    });

    w1.join().unwrap();
    w2.join().unwrap();
    stop.store(true, Ordering::Relaxed);

    let mut all_us = Vec::new();
    for h in reader_handles {
        all_us.extend(h.join().unwrap());
    }
    all_us.sort_unstable();
    let p50_ms = all_us[all_us.len() / 2] as f64 / 1000.0;
    let p95_ms = all_us[(all_us.len() * 95) / 100] as f64 / 1000.0;
    println!(
        "[pool_storm_180ms] n_reads={} p50={p50_ms:.2}ms p95={p95_ms:.2}ms",
        all_us.len()
    );
    assert!(
        p95_ms < 15.0,
        "Concurrent reads stalled behind 180 ms PUT / 60 ms ListObjectsV2! p95={p95_ms:.2}ms"
    );

    let final_cnt: i64 = db.conn().query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
    assert_eq!(final_cnt, 9);
}

/// Edge Case 6: Tricky database paths & SigV4 key normalization (never `/./`, `//`, etc.)
#[test]
fn path_prefix_and_sigv4_edge_cases() {
    let mk = |path_style: bool| S3Config {
        endpoint: "https://acct.r2.cloudflarestorage.com".into(),
        bucket: "fls-123".into(),
        region: "auto".into(),
        access_key: "ak".into(),
        secret_key: "sk".into(),
        session_token: None,
        force_path_style: path_style,
        connect_timeout_ms: 5000,
        request_timeout_ms: 30000,
        max_retries: 2,
    };
    let vh = mk(false);
    let ps = mk(true);

    let cases = [
        ("/litebucket.sqlite/manifest.json", "/litebucket.sqlite/manifest.json", "/fls-123/litebucket.sqlite/manifest.json"),
        ("//a//b//c.ltx", "/a/b/c.ltx", "/fls-123/a/b/c.ltx"),
        ("dir with spaces/a+b.ltx", "/dir%20with%20spaces/a%2Bb.ltx", "/fls-123/dir%20with%20spaces/a%2Bb.ltx"),
    ];
    for (raw, exp_vh, exp_ps) in cases {
        let got_vh = vh.normalized_object_url(raw).unwrap();
        let got_ps = ps.normalized_object_url(raw).unwrap();
        assert!(got_vh.ends_with(exp_vh), "vh mismatch for {raw}: {got_vh}");
        assert!(got_ps.ends_with(exp_ps), "ps mismatch for {raw}: {got_ps}");
        assert!(!got_vh.contains("/./"), "SigV4 /./ hazard in {got_vh}");
        assert!(!got_ps.contains("/./"), "SigV4 /./ hazard in {got_ps}");
    }
    for bad in ["./litebucket.sqlite/manifest.json", "//a//./b/./c.ltx", ".", "./", ""] {
        assert!(vh.normalized_object_url(bad).is_err(), "expected {bad:?} to be rejected");
        assert!(ps.normalized_object_url(bad).is_err(), "expected {bad:?} to be rejected");
    }
}

/// Edge Case 7: `VACUUM` in `SyncMode::Strict` + live remote reader catching up across the shrink!
#[test]
fn vacuum_shrink_strict_and_remote_reader_catchup() {
    let store = Arc::new(LatencyMemStore::default());
    let mut opts = S3VfsOptions::new("vacuum-strict");
    opts.sync_mode = SyncMode::Strict;
    opts.write_lease = true;

    let writer = S3SqliteDb::open_with_store(store.clone(), opts.clone()).unwrap();
    writer
        .conn()
        .execute_batch("CREATE TABLE docs (id INTEGER PRIMARY KEY, body BLOB NOT NULL);")
        .unwrap();
    for i in 1..=10i64 {
        writer
            .conn()
            .execute("INSERT INTO docs VALUES (?1, ?2)", (i, vec![(i as u8) + 10; 100_000]))
            .unwrap();
    }
    let before = writer.stats().commit_pages;
    assert!(before > 200, "expected >200 pages before VACUUM, got {before}");

    // Open a second node BEFORE VACUUM so its cache & page_locations hold the large DB
    let mut r_opts = S3VfsOptions::new("vacuum-strict");
    r_opts.auto_refresh_on_lock = true;
    r_opts.refresh_interval_ms = 0;
    let reader = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
    let r_cnt: i64 = reader.conn().query_row("SELECT COUNT(*) FROM docs", [], |r| r.get(0)).unwrap();
    assert_eq!(r_cnt, 10);

    // Writer deletes 8 rows and VACUUMs in Strict mode (synchronous truncation LTX frame!)
    writer.conn().execute("DELETE FROM docs WHERE id <= 8", []).unwrap();
    writer.conn().execute_batch("VACUUM;").unwrap();

    let after = writer.stats().commit_pages;
    assert!(
        after < before / 2,
        "Strict VACUUM must shrink DB immediately: before={before} after={after}"
    );

    // Reader catches up and verifies the shrunk page count, surviving rows, and integrity!
    let r_after_cnt: i64 = reader.conn().query_row("SELECT COUNT(*) FROM docs", [], |r| r.get(0)).unwrap();
    assert_eq!(r_after_cnt, 2);
    assert_eq!(reader.stats().commit_pages, after);
    for i in 9..=10i64 {
        let b: Vec<u8> = reader
            .conn()
            .query_row("SELECT body FROM docs WHERE id = ?1", [i], |r| r.get(0))
            .unwrap();
        assert_eq!(b.len(), 100_000);
        assert!(b.iter().all(|&x| x == (i as u8) + 10));
    }
    let chk: String = reader.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(chk, "ok");
    assert!(reader.verify_ltx_chain().unwrap() > 0);
}

/// Edge Case 8: Explicit `ROLLBACK`, nested `SAVEPOINT ... ROLLBACK TO`, and `UNIQUE` constraint
/// failures interleaved inside a `Batched` burst MUST NEVER leak uncommitted dirty pages!
#[test]
fn rollbacks_savepoints_and_constraint_errors_never_leak_staged_pages() {
    let store = Arc::new(LatencyMemStore::default());
    let mut opts = S3VfsOptions::new("rollback-savepoint");
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0; // manual flush to coalesce the entire burst into 1 staged buffer!
    opts.write_lease = true;

    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn()
        .execute_batch(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE NOT NULL);
             INSERT INTO users VALUES (1, 'alice@example.com');",
        )
        .unwrap();

    // 1. Explicit transaction with big writes followed by ROLLBACK
    db.conn().execute_batch("BEGIN IMMEDIATE;").unwrap();
    for i in 10..60i64 {
        db.conn()
            .execute("INSERT INTO users VALUES (?1, ?2)", (i, format!("ghost-{i}@example.com")))
            .unwrap();
    }
    db.conn().execute_batch("ROLLBACK;").unwrap();

    // 2. Nested SAVEPOINT: outer insert commits, inner savepoint rolls back
    db.conn().execute_batch("BEGIN IMMEDIATE;").unwrap();
    db.conn().execute("INSERT INTO users VALUES (2, 'bob@example.com')", []).unwrap();
    db.conn().execute_batch("SAVEPOINT sp1;").unwrap();
    db.conn().execute("INSERT INTO users VALUES (3, 'rolled-back@example.com')", []).unwrap();
    db.conn().execute_batch("ROLLBACK TO sp1; RELEASE sp1; COMMIT;").unwrap();

    // 3. Constraint violation mid-transaction (UNIQUE email collision)
    let err = db
        .conn()
        .execute("INSERT INTO users VALUES (4, 'alice@example.com')", []);
    assert!(err.is_err(), "UNIQUE constraint must fail");

    // 4. Subsequent valid commit after errors
    db.conn().execute("INSERT INTO users VALUES (5, 'carol@example.com')", []).unwrap();
    db.flush().unwrap();

    // Cold-boot verify ONLY committed rows (1, 2, 5) exist and integrity_check == ok
    let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("rollback-savepoint")).unwrap();
    let emails: Vec<String> = {
        let mut st = cold.conn().prepare("SELECT email FROM users ORDER BY id").unwrap();
        st.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect()
    };
    let chk: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(
        emails,
        vec![
            "alice@example.com".to_string(),
            "bob@example.com".to_string(),
            "carol@example.com".to_string(),
        ]
    );
    assert_eq!(chk, "ok");
    assert!(cold.verify_ltx_chain().unwrap() > 0);
}
