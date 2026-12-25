//! End-to-end integration tests & head-to-head local-SQLite overhead benchmark for all
//! LiteBucket roadmap features:
//! 1. Timestamp-based PITR + pre-bad-migration recovery (`ALTER TABLE DROP COLUMN` / bad `DELETE`)
//! 2. Time-based LTX retention (`retain_duration_secs`) across compaction GC
//! 3. One-command `clone` ("Seed from Prod") with SQL redaction script
//! 4. Client-side AES-256-GCM per-page envelope encryption (zero plaintext in S3, cold boot,
//!    Range GET, compaction, wrong-key rejection, 1-bit tamper rejection)
//! 5. Passive Change-Data-Capture (`poll_cdc_events_with_store`) & Prometheus metrics exposition
//! 6. Head-to-head latency/throughput comparison: Local SQLite (WAL & DELETE on SSD) vs
//!    LiteBucket `batched` (plain & AES-256-GCM) vs LiteBucket `strict`

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, SyncMode, clone_sqlite_prefix_with_store,
    clone_sqlite_prefix_with_store_keys, format_prometheus_metrics, inspect_prefix_with_store,
    list_ltx_history_with_store, parse_pitr_timestamp, poll_cdc_events_with_store,
    rekey_prefix_with_store, repair_prefix_with_store, resolve_txid_at_timestamp_with_store,
    restore_in_place_with_store,
};
use parking_lot::RwLock;
use rusqlite::Connection;

#[derive(Default)]
struct TestMemStore {
    objects: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
    etag_seq: AtomicU64,
    gets: AtomicU64,
    ranges: AtomicU64,
    puts: AtomicU64,
    copies: AtomicU64,
    deletes: AtomicU64,
    bytes_up: AtomicU64,
    bytes_down: AtomicU64,
    rtt_ms: AtomicU64,
}

impl TestMemStore {
    fn with_rtt_ms(rtt_ms: u64) -> Self {
        Self {
            rtt_ms: AtomicU64::new(rtt_ms),
            ..Default::default()
        }
    }

    fn sleep_rtt(&self) {
        let ms = self.rtt_ms.load(Ordering::Relaxed);
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }
}

impl BlockingObjectStore for TestMemStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.sleep_rtt();
        self.gets.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        let (body, etag) = g
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        self.bytes_down
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        Ok(ObjectData {
            body: Bytes::copy_from_slice(body),
            etag: etag.clone(),
        })
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.sleep_rtt();
        self.ranges.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        let (body, _) = g
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        let s = (start as usize).min(body.len());
        let e = ((end_inclusive as usize) + 1).min(body.len());
        let slice = &body[s..e];
        self.bytes_down
            .fetch_add(slice.len() as u64, Ordering::Relaxed);
        Ok(Bytes::copy_from_slice(slice))
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.sleep_rtt();
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.bytes_up
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        self.objects
            .write()
            .insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.sleep_rtt();
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.bytes_up
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        let mut g = self.objects.write();
        if g.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, expected: &str) -> Result<String, S3Error> {
        self.sleep_rtt();
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.bytes_up
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        let mut g = self.objects.write();
        match g.get(key) {
            Some((_, cur)) if cur == expected => {}
            _ => return Err(S3Error::PreconditionFailed(key.to_string())),
        }
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn copy_object(&self, src_key: &str, dst_key: &str) -> Result<String, S3Error> {
        self.sleep_rtt();
        self.copies.fetch_add(1, Ordering::Relaxed);
        let mut g = self.objects.write();
        let (body, _) = g
            .get(src_key)
            .cloned()
            .ok_or_else(|| S3Error::NotFound(src_key.to_string()))?;
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        g.insert(dst_key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.sleep_rtt();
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
        self.sleep_rtt();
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
            retries: 0,
            precondition_failures: 0,
            bytes_uploaded: self.bytes_up.load(Ordering::Relaxed),
            bytes_downloaded: self.bytes_down.load(Ordering::Relaxed),
        }
    }

    fn reset_metrics(&self) {
        self.gets.store(0, Ordering::Relaxed);
        self.ranges.store(0, Ordering::Relaxed);
        self.puts.store(0, Ordering::Relaxed);
        self.deletes.store(0, Ordering::Relaxed);
        self.bytes_up.store(0, Ordering::Relaxed);
        self.bytes_down.store(0, Ordering::Relaxed);
    }
}

/// Test 1: Real-world "bad migration dropped a column / deleted rows at 4:00 PM -> go back to 3:59 PM"
#[test]
fn pitr_timestamp_and_pre_bad_migration_recovery() {
    let store = Arc::new(TestMemStore::default());
    let prefix = "prod/pitr-test";

    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Strict;
    let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, opts)
        .expect("open db");

    db.conn()
        .execute_batch(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, email TEXT NOT NULL, billing_tier TEXT NOT NULL);
             INSERT INTO customers (email, billing_tier) VALUES ('alice@acme.io', 'enterprise');
             INSERT INTO customers (email, billing_tier) VALUES ('bob@acme.io', 'pro');",
        )
        .expect("seed customers");
    let tx_before_migration = db.current_txid();
    // Record a wall-clock timestamp right after the good state (simulating 3:59 PM)
    std::thread::sleep(Duration::from_millis(35));
    let safe_timestamp_ms = chrono::Utc::now().timestamp_millis();
    std::thread::sleep(Duration::from_millis(35));

    // Simulate a catastrophic bad migration at 4:00 PM: drops the `billing_tier` column and deletes Alice!
    db.conn()
        .execute_batch(
            "ALTER TABLE customers DROP COLUMN billing_tier;
             DELETE FROM customers WHERE email = 'alice@acme.io';",
        )
        .expect("bad migration");
    let tx_after_bad_migration = db.current_txid();
    assert!(tx_after_bad_migration > tx_before_migration);

    // Confirm the current live DB really is broken (only 1 row, no billing_tier column)
    let broken_count: i64 = db
        .conn()
        .query_row("SELECT COUNT(*) FROM customers;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(broken_count, 1);
    assert!(
        db.conn()
            .prepare("SELECT billing_tier FROM customers;")
            .is_err(),
        "billing_tier should be dropped at head"
    );
    drop(db);

    // 1. Inspect history timeline (Litestream-style)
    let history = list_ltx_history_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        prefix,
    )
    .expect("list history");
    assert!(history.len() >= 2, "expected multiple historical frames");
    assert!(history.iter().all(|f| !f.timestamp_iso.is_empty()));

    // 2. Resolve the exact txid at `safe_timestamp_ms` (ISO-8601 format, just like `--at 2026-12-02T15:59:00Z`)
    let iso_spec = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(safe_timestamp_ms)
        .unwrap()
        .to_rfc3339();
    let parsed_ms = parse_pitr_timestamp(&iso_spec, chrono::Utc::now().timestamp_millis()).unwrap();
    let resolved = resolve_txid_at_timestamp_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        prefix,
        parsed_ms,
    )
    .expect("resolve ts")
    .expect("should find pre-migration frame");
    assert_eq!(resolved.txid, tx_before_migration);

    // 3. Perform non-destructive in-place restore to `resolved.txid` (appends monotonic txid = head + 1)
    let report = restore_in_place_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        prefix,
        resolved.txid,
        None,
    )
    .expect("restore in place");
    assert_eq!(report.source_txid, tx_before_migration);
    assert_eq!(report.dest_txid, tx_after_bad_migration + 1);
    assert_eq!(report.integrity_check, "ok");

    // 4. Open a brand-new connection at head — both Alice AND the dropped `billing_tier` column are back!
    let restored_db = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        S3VfsOptions::new(prefix),
    )
    .expect("reopen restored db");
    assert_eq!(restored_db.current_txid(), tx_after_bad_migration + 1);
    let rows: Vec<(String, String)> = {
        let mut stmt = restored_db
            .conn()
            .prepare("SELECT email, billing_tier FROM customers ORDER BY id;")
            .expect("billing_tier column must exist again");
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        rows,
        vec![
            ("alice@acme.io".to_string(), "enterprise".to_string()),
            ("bob@acme.io".to_string(), "pro".to_string()),
        ]
    );
    let check: String = restored_db
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
}

/// Test 2: Time-based retention (`retain_duration_secs`) keeps recent LTX frames across compaction GC
#[test]
fn time_based_retention_preserves_pitr_window_across_compaction() {
    let store = Arc::new(TestMemStore::default());
    let prefix = "prod/retention-test";

    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Strict;
    opts.retain_duration_secs = 3600; // Retain 1 full hour of PITR history
    let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, opts)
        .expect("open db");

    db.conn()
        .execute("CREATE TABLE log (id INTEGER PRIMARY KEY, msg TEXT);", [])
        .unwrap();
    for i in 1..=8 {
        db.conn()
            .execute("INSERT INTO log (msg) VALUES (?1);", [format!("step-{i}")])
            .unwrap();
    }

    // Run compaction + GC with 1-hour retention active
    let gc = db.compact_and_gc().expect("compact_and_gc");
    assert_eq!(
        gc.deleted_ltx_files, 0,
        "recent frames within 1h window must NOT be deleted"
    );
    assert!(gc.manifest.snapshot_txid >= 8);

    // Every single historical txid is still restorable!
    let history = list_ltx_history_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        prefix,
    )
    .unwrap();
    assert!(history.len() >= 8, "all 8+ frames must remain restorable");
}

/// Test 3: One-command `clone` ("Seed from Prod") with SQL redaction script
#[test]
fn clone_seed_from_prod_with_sql_redaction() {
    let store = Arc::new(TestMemStore::default());
    let prod_prefix = "prod/app";
    let staging_prefix = "staging/pr-42";

    let mut opts = S3VfsOptions::new(prod_prefix);
    opts.sync_mode = SyncMode::Strict;
    let prod = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, opts)
        .expect("open prod");
    prod.conn()
        .execute_batch(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL, ssn TEXT NOT NULL);
             INSERT INTO users (email, ssn) VALUES ('ceo@company.com', '123-45-6789');
             INSERT INTO users (email, ssn) VALUES ('cto@company.com', '987-65-4321');",
        )
        .unwrap();
    drop(prod);

    // Clone prod -> staging with PII redaction script
    let redact_sql =
        "UPDATE users SET email = 'user-' || id || '@staging.local', ssn = 'REDACTED';";
    let report = clone_sqlite_prefix_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        prod_prefix,
        staging_prefix,
        None,
        Some(redact_sql),
        false,
        None,
    )
    .expect("clone with redaction");
    assert!(report.redacted);
    assert_eq!(report.dest_txid, 1);
    assert_eq!(report.integrity_check, "ok");

    // Verify staging has redacted PII & passes integrity_check
    let staging = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        S3VfsOptions::new(staging_prefix),
    )
    .expect("open staging");
    let staging_rows: Vec<(String, String)> = {
        let mut s = staging
            .conn()
            .prepare("SELECT email, ssn FROM users ORDER BY id;")
            .unwrap();
        s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        staging_rows,
        vec![
            ("user-1@staging.local".into(), "REDACTED".into()),
            ("user-2@staging.local".into(), "REDACTED".into()),
        ]
    );

    // Verify prod is 100% untouched!
    let prod2 = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        S3VfsOptions::new(prod_prefix),
    )
    .expect("reopen prod");
    let ceo_ssn: String = prod2
        .conn()
        .query_row("SELECT ssn FROM users WHERE id = 1;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ceo_ssn, "123-45-6789");
}

/// Test 4: Client-side AES-256-GCM envelope encryption (zero plaintext in S3, Range GETs,
/// compaction, wrong-key rejection, and single-bit ciphertext tamper rejection)
#[test]
fn client_side_aes256_gcm_encryption_end_to_end() {
    let store = Arc::new(TestMemStore::default());
    let prefix = "prod/encrypted-vault";
    let key = EncryptionKey::parse("pass:top-secret-production-master-key").unwrap();
    let wrong_key = EncryptionKey::parse("pass:wrong-attacker-key").unwrap();

    // 1. Write sensitive PII with encryption enabled
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Strict;
    opts.encryption_key = Some(key.clone());
    let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, opts)
        .expect("open encrypted db");
    db.conn()
        .execute_batch(
            "CREATE TABLE secrets (id INTEGER PRIMARY KEY, secret TEXT NOT NULL);
             INSERT INTO secrets (secret) VALUES ('SUPER-SECRET-SSN-999-88-7777');
             INSERT INTO secrets (secret) VALUES ('API-KEY-LIVE-ABCDEF123456');",
        )
        .unwrap();

    // Compact while encrypted too!
    let gc = db.compact_and_gc().expect("encrypted compact");
    assert!(gc.manifest.snapshot_txid >= 2);
    // Write one more incremental encrypted commit after compaction
    db.conn()
        .execute(
            "INSERT INTO secrets (secret) VALUES ('POST-COMPACT-SECRET-XYZ');",
            [],
        )
        .unwrap();
    drop(db);

    // 2. Inspect EVERY raw byte stored in S3: zero plaintext secrets AND zero "SQLite format 3" header!
    let all_objs = store.list_prefix(prefix).unwrap();
    assert!(!all_objs.is_empty());
    let mut ltx_keys = Vec::new();
    for meta in &all_objs {
        let obj = store.get_object(&meta.key).unwrap();
        let needle1 = b"SUPER-SECRET-SSN";
        let needle2 = b"SQLite format 3";
        let needle3 = b"POST-COMPACT-SECRET";
        assert!(
            !obj.body.windows(needle1.len()).any(|w| w == needle1),
            "plaintext secret leaked in S3 object {}",
            meta.key
        );
        assert!(
            !obj.body.windows(needle2.len()).any(|w| w == needle2),
            "plaintext SQLite header leaked in S3 object {}",
            meta.key
        );
        assert!(
            !obj.body.windows(needle3.len()).any(|w| w == needle3),
            "post-compact plaintext leaked in S3 object {}",
            meta.key
        );
        if meta.key.contains("/ltx/") && meta.key.ends_with(".ltx") {
            ltx_keys.push(meta.key.clone());
        }
    }

    // 3. Cold boot a brand-new instance with the correct key (lazy Range GETs + decryption!)
    let mut cold_opts = S3VfsOptions::new(prefix);
    cold_opts.encryption_key = Some(key.clone());
    let cold_db = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        cold_opts,
    )
    .expect("cold boot encrypted db");
    let count: i64 = cold_db
        .conn()
        .query_row("SELECT COUNT(*) FROM secrets;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
    let check: String = cold_db
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
    drop(cold_db);

    // 4. Attempting to open without a key or with the wrong key MUST fail cleanly!
    let no_key_res = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        S3VfsOptions::new(prefix),
    );
    let no_key_failed = match no_key_res {
        Err(_) => true,
        Ok(d) => d
            .conn()
            .query_row("SELECT COUNT(*) FROM secrets;", [], |r| r.get::<_, i64>(0))
            .is_err(),
    };
    assert!(no_key_failed, "opening encrypted DB without a key must fail");

    let mut wrong_opts = S3VfsOptions::new(prefix);
    wrong_opts.encryption_key = Some(wrong_key);
    let wrong_key_res = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        wrong_opts,
    );
    let wrong_key_failed = match wrong_key_res {
        Err(_) => true,
        Ok(d) => d
            .conn()
            .query_row("SELECT COUNT(*) FROM secrets;", [], |r| r.get::<_, i64>(0))
            .is_err(),
    };
    assert!(wrong_key_failed, "opening encrypted DB with wrong key must fail");

    // 5. Flip ONE single bit in the last ciphertext byte of the latest LTX file -> AES-GCM MUST reject it!
    let victim_key = ltx_keys.last().unwrap();
    let mut tampered = store.get_object(victim_key).unwrap().body.to_vec();
    let last_idx = tampered.len() - 1;
    tampered[last_idx] ^= 0x01;
    store.put_object(victim_key, tampered).unwrap();

    let mut tamper_opts = S3VfsOptions::new(prefix);
    tamper_opts.encryption_key = Some(key);
    let tamper_res = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        tamper_opts,
    );
    let tamper_detected = match tamper_res {
        Err(_) => true,
        Ok(d) => d
            .conn()
            .query_row("SELECT secret FROM secrets WHERE id = 3;", [], |r| {
                r.get::<_, String>(0)
            })
            .is_err(),
    };
    assert!(tamper_detected, "1-bit ciphertext tamper MUST fail AES-GCM auth");
}

/// Test 5: Passive CDC (`poll_cdc_events_with_store`) & Prometheus metrics exposition
#[test]
fn passive_cdc_and_prometheus_metrics() {
    let store = Arc::new(TestMemStore::default());
    let prefix = "prod/cdc-metrics";

    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Strict;
    let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, opts)
        .expect("open db");

    db.conn()
        .execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, cents INT);", [])
        .unwrap();
    let e1 = poll_cdc_events_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        prefix,
        0,
    )
    .unwrap();
    assert_eq!(e1.len(), 1);
    assert_eq!(e1[0].txid, 1);
    assert!(!e1[0].modified_pages.is_empty());

    // Two more writes -> polling after txid=1 yields ONLY txid=2 and txid=3
    db.conn()
        .execute("INSERT INTO orders (cents) VALUES (1500);", [])
        .unwrap();
    db.conn()
        .execute("INSERT INTO orders (cents) VALUES (2900);", [])
        .unwrap();
    let e2 = poll_cdc_events_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        prefix,
        e1[0].txid,
    )
    .unwrap();
    assert_eq!(e2.len(), 2);
    assert_eq!(e2[0].txid, 2);
    assert_eq!(e2[1].txid, 3);

    // Verify Prometheus metrics format
    let prom = format_prometheus_metrics(&[db.stats()]);
    assert!(prom.contains("litebucket_current_txid{prefix=\"prod/cdc-metrics\"} 3"));
    assert!(prom.contains("litebucket_commits_total{prefix=\"prod/cdc-metrics\"} 3"));
    assert!(prom.contains("litebucket_s3_requests_total{prefix=\"prod/cdc-metrics\",op=\"put\"}"));
    assert!(prom.contains("# TYPE litebucket_cache_hits_total counter"));
    assert!(prom.contains("litebucket_stale_pcache_blocks_total{prefix=\"prod/cdc-metrics\"} 0"));
    assert!(prom.contains("litebucket_lease_handoffs_total{prefix=\"prod/cdc-metrics\"} 0"));
    assert!(prom.contains("litebucket_batched_fences_total{prefix=\"prod/cdc-metrics\"} 0"));
}

#[test]
fn repair_prefix_handles_healthy_and_corrupt_secondary_index() {
    let store = Arc::new(TestMemStore::default());
    let prefix = "prod/repair-test";
    {
        let db = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            S3VfsOptions::new(prefix),
        )
        .unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE sessions (id TEXT PRIMARY KEY, last_activity INTEGER NOT NULL);
                 CREATE INDEX sessions_last_activity_idx ON sessions(last_activity);
                 INSERT INTO sessions VALUES ('s1', 100), ('s2', 200), ('s3', 300);",
            )
            .unwrap();
    }

    // 1. Healthy DB is a clean no-op
    let rep_clean = repair_prefix_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        prefix,
    )
    .unwrap();
    assert!(rep_clean.ok);
    assert!(!rep_clean.repaired);
    assert_eq!(rep_clean.action, "none");
    assert!(rep_clean.before_errors.is_empty());

    // 2. Deliberately construct an LTX snapshot with a stale secondary index rootpage (from before
    //    the 3 rows were inserted -> exact `wrong # of entries in index sessions_last_activity_idx`),
    //    put it directly into S3, and prove `repair_prefix_with_store` heals it via `REINDEX;`!
    let bad_prefix = "prod/repair-corrupt-idx";
    let tmp = std::env::temp_dir().join(format!("repair-corrupt-{}.sqlite3", uuid::Uuid::new_v4()));
    let bad_pages = {
        let conn = Connection::open(&tmp).unwrap();
        conn.execute_batch(
            "PRAGMA page_size = 4096;
             CREATE TABLE sessions (id TEXT PRIMARY KEY, last_activity INTEGER NOT NULL);
             CREATE INDEX sessions_last_activity_idx ON sessions(last_activity);",
        )
        .unwrap();
        let idx_root: u32 = conn
            .query_row(
                "SELECT rootpage FROM sqlite_master WHERE name = 'sessions_last_activity_idx'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        drop(conn);
        let empty_bytes = std::fs::read(&tmp).unwrap();
        let idx_off = ((idx_root as usize) - 1) * 4096;
        let stale_idx_page = empty_bytes[idx_off..idx_off + 4096].to_vec();

        let conn = Connection::open(&tmp).unwrap();
        conn.execute_batch(
            "INSERT INTO sessions VALUES ('s1', 100), ('s2', 200), ('s3', 300);",
        )
        .unwrap();
        drop(conn);
        let full_bytes = std::fs::read(&tmp).unwrap();
        let total_pages = (full_bytes.len() / 4096) as u32;
        let mut map = BTreeMap::new();
        for pg in 1..=total_pages {
            let off = ((pg as usize) - 1) * 4096;
            if pg == idx_root {
                map.insert(pg, stale_idx_page.clone());
            } else {
                map.insert(pg, full_bytes[off..off + 4096].to_vec());
            }
        }
        (total_pages, map)
    };
    let _ = std::fs::remove_file(&tmp);
    let ltx = litebucket_vfs::ltx::encode_ltx(
        litebucket_vfs::ltx::LTX_FLAG_SNAPSHOT,
        4096,
        bad_pages.0,
        1,
        1,
        1_700_000_000_000,
        &bad_pages.1,
    )
    .unwrap();
    store
        .put_object(&format!("{bad_prefix}/ltx/{:016x}.ltx", 1u64), ltx)
        .unwrap();

    let rep = repair_prefix_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        bad_prefix,
    )
    .unwrap();
    assert!(rep.ok, "repair should heal corrupt secondary index: {rep:?}");
    assert!(rep.repaired);
    assert_eq!(rep.action, "reindex");
    assert!(
        rep.before_errors
            .iter()
            .any(|e| e.contains("sessions_last_activity_idx")),
        "expected sessions_last_activity_idx error before repair, got {:?}",
        rep.before_errors
    );
    assert!(rep.after_errors.is_empty());

    // Verify cold boot sees 3 rows across BOTH table scan and repaired index!
    let cold = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        S3VfsOptions::new(bad_prefix),
    )
    .unwrap();
    let idx_cnt: i64 = cold
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM sessions INDEXED BY sessions_last_activity_idx",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(idx_cnt, 3);
}

/// Test 6: Real head-to-head overhead benchmark comparing plain local SQLite (WAL & DELETE on SSD)
/// vs LiteBucket `batched` (plain & AES-256-GCM) vs LiteBucket `strict` (with 20ms simulated S3 RTT).
#[test]
fn bench_local_sqlite_vs_litebucket_overhead() {
    fn percentile_ms(samples: &mut [u128], pct: f64) -> f64 {
        samples.sort_unstable();
        let idx = ((samples.len() as f64 * pct).ceil() as usize)
            .saturating_sub(1)
            .min(samples.len().saturating_sub(1));
        samples[idx] as f64 / 1000.0
    }

    let n_writes = 200usize;
    let n_reads = 2000usize;

    // 1. Plain local SQLite (WAL + synchronous=NORMAL) on real local NVMe SSD
    let tmp_wal = std::env::temp_dir().join(format!("bench-wal-{}.db", uuid::Uuid::new_v4()));
    let conn_wal = Connection::open(&tmp_wal).unwrap();
    conn_wal
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
             CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT);",
        )
        .unwrap();
    let mut wal_w = Vec::with_capacity(n_writes);
    for i in 0..n_writes {
        let t = Instant::now();
        conn_wal
            .execute("INSERT INTO kv (val) VALUES (?1);", [format!("val-{i}")])
            .unwrap();
        wal_w.push(t.elapsed().as_micros());
    }
    let mut wal_r = Vec::with_capacity(n_reads);
    for i in 0..n_reads {
        let id = (i % n_writes) as i64 + 1;
        let t = Instant::now();
        let _: String = conn_wal
            .query_row("SELECT val FROM kv WHERE id = ?1;", [id], |r| r.get(0))
            .unwrap();
        wal_r.push(t.elapsed().as_micros());
    }
    drop(conn_wal);
    let _ = std::fs::remove_file(&tmp_wal);
    let _ = std::fs::remove_file(format!("{}-wal", tmp_wal.display()));
    let _ = std::fs::remove_file(format!("{}-shm", tmp_wal.display()));

    // 2. Plain local SQLite (DELETE + synchronous=FULL) on real local NVMe SSD
    let tmp_del = std::env::temp_dir().join(format!("bench-del-{}.db", uuid::Uuid::new_v4()));
    let conn_del = Connection::open(&tmp_del).unwrap();
    conn_del
        .execute_batch(
            "PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
             CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT);",
        )
        .unwrap();
    let mut del_w = Vec::with_capacity(50);
    for i in 0..50 {
        let t = Instant::now();
        conn_del
            .execute("INSERT INTO kv (val) VALUES (?1);", [format!("val-{i}")])
            .unwrap();
        del_w.push(t.elapsed().as_micros());
    }
    let mut del_r = Vec::with_capacity(n_reads);
    for i in 0..n_reads {
        let id = (i % 50) as i64 + 1;
        let t = Instant::now();
        let _: String = conn_del
            .query_row("SELECT val FROM kv WHERE id = ?1;", [id], |r| r.get(0))
            .unwrap();
        del_r.push(t.elapsed().as_micros());
    }
    drop(conn_del);
    let _ = std::fs::remove_file(&tmp_del);

    // 3. LiteBucket `batched` (plain) over simulated 20 ms RTT S3/R2
    let s3_20ms: Arc<dyn BlockingObjectStore> = Arc::new(TestMemStore::with_rtt_ms(20));
    let mut opts_b = S3VfsOptions::new("bench/batched");
    opts_b.sync_mode = SyncMode::Batched;
    opts_b.flush_interval_ms = 500;
    let db_b = S3SqliteDb::open_with_store(Arc::clone(&s3_20ms), opts_b).unwrap();
    db_b.conn()
        .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT);", [])
        .unwrap();
    let mut lv_b_w = Vec::with_capacity(n_writes);
    for i in 0..n_writes {
        let t = Instant::now();
        db_b.conn()
            .execute("INSERT INTO kv (val) VALUES (?1);", [format!("val-{i}")])
            .unwrap();
        lv_b_w.push(t.elapsed().as_micros());
    }
    let mut lv_b_r = Vec::with_capacity(n_reads);
    for i in 0..n_reads {
        let id = (i % n_writes) as i64 + 1;
        let t = Instant::now();
        let _: String = db_b
            .conn()
            .query_row("SELECT val FROM kv WHERE id = ?1;", [id], |r| r.get(0))
            .unwrap();
        lv_b_r.push(t.elapsed().as_micros());
    }
    db_b.flush().unwrap();

    // 4. LiteBucket `batched` + AES-256-GCM encryption over simulated 20 ms RTT S3/R2
    let s3_enc: Arc<dyn BlockingObjectStore> = Arc::new(TestMemStore::with_rtt_ms(20));
    let mut opts_enc = S3VfsOptions::new("bench/batched-aes");
    opts_enc.sync_mode = SyncMode::Batched;
    opts_enc.flush_interval_ms = 500;
    opts_enc.encryption_key =
        Some(EncryptionKey::parse("pass:benchmark-encryption-key").unwrap());
    let db_enc = S3SqliteDb::open_with_store(Arc::clone(&s3_enc), opts_enc).unwrap();
    db_enc
        .conn()
        .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT);", [])
        .unwrap();
    let mut lv_enc_w = Vec::with_capacity(n_writes);
    for i in 0..n_writes {
        let t = Instant::now();
        db_enc
            .conn()
            .execute("INSERT INTO kv (val) VALUES (?1);", [format!("val-{i}")])
            .unwrap();
        lv_enc_w.push(t.elapsed().as_micros());
    }
    let mut lv_enc_r = Vec::with_capacity(n_reads);
    for i in 0..n_reads {
        let id = (i % n_writes) as i64 + 1;
        let t = Instant::now();
        let _: String = db_enc
            .conn()
            .query_row("SELECT val FROM kv WHERE id = ?1;", [id], |r| r.get(0))
            .unwrap();
        lv_enc_r.push(t.elapsed().as_micros());
    }
    db_enc.flush().unwrap();

    // 5. LiteBucket `strict` (every commit awaits S3 PUT) over simulated 20 ms RTT S3/R2
    let s3_strict: Arc<dyn BlockingObjectStore> = Arc::new(TestMemStore::with_rtt_ms(20));
    let mut opts_s = S3VfsOptions::new("bench/strict");
    opts_s.sync_mode = SyncMode::Strict;
    let db_s = S3SqliteDb::open_with_store(Arc::clone(&s3_strict), opts_s).unwrap();
    db_s.conn()
        .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT);", [])
        .unwrap();
    let mut lv_s_w = Vec::with_capacity(15);
    for i in 0..15 {
        let t = Instant::now();
        db_s.conn()
            .execute("INSERT INTO kv (val) VALUES (?1);", [format!("val-{i}")])
            .unwrap();
        lv_s_w.push(t.elapsed().as_micros());
    }
    let mut lv_s_r = Vec::with_capacity(n_reads);
    for i in 0..n_reads {
        let id = (i % 15) as i64 + 1;
        let t = Instant::now();
        let _: String = db_s
            .conn()
            .query_row("SELECT val FROM kv WHERE id = ?1;", [id], |r| r.get(0))
            .unwrap();
        lv_s_r.push(t.elapsed().as_micros());
    }

    println!("\n=== HEAD-TO-HEAD BENCHMARK: LOCAL SQLITE vs LITEBUCKET (20ms S3 RTT) ===");
    println!(
        "Local SQLite (WAL+NORMAL)    | Write p50={:.3}ms p95={:.3}ms | Read p50={:.4}ms p95={:.4}ms",
        percentile_ms(&mut wal_w, 0.50),
        percentile_ms(&mut wal_w, 0.95),
        percentile_ms(&mut wal_r, 0.50),
        percentile_ms(&mut wal_r, 0.95),
    );
    println!(
        "Local SQLite (DELETE+FULL)   | Write p50={:.3}ms p95={:.3}ms | Read p50={:.4}ms p95={:.4}ms",
        percentile_ms(&mut del_w, 0.50),
        percentile_ms(&mut del_w, 0.95),
        percentile_ms(&mut del_r, 0.50),
        percentile_ms(&mut del_r, 0.95),
    );
    println!(
        "LiteBucket batched (plain)    | Write p50={:.3}ms p95={:.3}ms | Read p50={:.4}ms p95={:.4}ms",
        percentile_ms(&mut lv_b_w, 0.50),
        percentile_ms(&mut lv_b_w, 0.95),
        percentile_ms(&mut lv_b_r, 0.50),
        percentile_ms(&mut lv_b_r, 0.95),
    );
    println!(
        "LiteBucket batched (AES-GCM)  | Write p50={:.3}ms p95={:.3}ms | Read p50={:.4}ms p95={:.4}ms",
        percentile_ms(&mut lv_enc_w, 0.50),
        percentile_ms(&mut lv_enc_w, 0.95),
        percentile_ms(&mut lv_enc_r, 0.50),
        percentile_ms(&mut lv_enc_r, 0.95),
    );
    println!(
        "LiteBucket strict (20ms RTT)  | Write p50={:.3}ms p95={:.3}ms | Read p50={:.4}ms p95={:.4}ms",
        percentile_ms(&mut lv_s_w, 0.50),
        percentile_ms(&mut lv_s_w, 0.95),
        percentile_ms(&mut lv_s_r, 0.50),
        percentile_ms(&mut lv_s_r, 0.95),
    );
}

/// Test 7: Zero-download server-side S3 CopyObject clone (multi-chunk + encrypted!) + `inspect_prefix_with_store`
#[test]
fn zero_download_copy_object_clone_and_inspect() {
    let store = Arc::new(TestMemStore::default());
    let key = EncryptionKey::parse("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
        .unwrap();

    // Seed a multi-chunk encrypted DB in prod/big
    let mut opts = S3VfsOptions::new("prod/big");
    opts.sync_mode = SyncMode::Strict;
    opts.snapshot_chunk_pages = 8; // 32 KB chunks -> multiple chunks!
    opts.encryption_key = Some(key.clone());
    let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, opts)
        .expect("open prod/big");
    db.conn()
        .execute_batch(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
        )
        .unwrap();
    for i in 0..80 {
        let payload = format!("doc-{i}-{}", "X".repeat(1200));
        db.conn()
            .execute("INSERT INTO docs (body) VALUES (?1);", [&payload])
            .unwrap();
    }
    db.compact_and_gc().expect("compact multi-chunk");
    // One more uncompacted incremental commit after snapshot
    db.conn()
        .execute("INSERT INTO docs (body) VALUES ('tail-delta-row');", [])
        .unwrap();
    drop(db);

    // Inspect prod/big before cloning
    let info = inspect_prefix_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        "prod/big",
    )
    .expect("inspect prod/big");
    assert!(info.chunk_count >= 3, "expected >=3 chunks, got {}", info.chunk_count);
    assert!(info.encrypted);
    assert_eq!(info.uncompacted_ltx_count, 1);

    // Reset counters and run zero-download clone (no redaction, no pin_txid)
    let down_before = store.bytes_down.load(Ordering::Relaxed);
    let copies_before = store.copies.load(Ordering::Relaxed);
    let rep = clone_sqlite_prefix_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        "prod/big",
        "staging/big-clone",
        None,
        None,
        true,
        Some(key.clone()),
    )
    .expect("zero-copy clone");
    assert!(rep.zero_copy, "expected server-side CopyObject zero_copy=true");
    let copies_used = store.copies.load(Ordering::Relaxed) - copies_before;
    assert!(
        copies_used > info.chunk_count as u64,
        "expected CopyObject for all chunks + tail LTX, got {copies_used}"
    );
    let bytes_downloaded = store.bytes_down.load(Ordering::Relaxed) - down_before;
    assert!(
        bytes_downloaded < 4096,
        "zero-copy clone should only read tiny manifest.json, downloaded {bytes_downloaded} bytes"
    );

    // Open staging/big-clone cold and verify all 81 rows + integrity_check!
    let mut dst_opts = S3VfsOptions::new("staging/big-clone");
    dst_opts.encryption_key = Some(key);
    let dst = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        dst_opts,
    )
    .expect("open cloned DB");
    let cnt: i64 = dst
        .conn()
        .query_row("SELECT COUNT(*) FROM docs;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 81);
    let check: String = dst
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
}

/// Test 8: Zero-downtime AES-256-GCM key rotation (`key_v1` -> `key_v2.with_previous(key_v1)` -> `rekey` -> retire `key_v1`)
#[test]
fn zero_downtime_aes_gcm_key_rotation_and_retire() {
    let store = Arc::new(TestMemStore::default());
    let key_v1 = EncryptionKey::parse("1111111111111111111111111111111111111111111111111111111111111111")
        .unwrap();
    let key_v2 = EncryptionKey::parse("2222222222222222222222222222222222222222222222222222222222222222")
        .unwrap();
    let prefix = "prod/rekey";

    // 1. Write & compact multi-chunk DB encrypted with key_v1
    let mut opts_v1 = S3VfsOptions::new(prefix);
    opts_v1.sync_mode = SyncMode::Strict;
    opts_v1.snapshot_chunk_pages = 8;
    opts_v1.encryption_key = Some(key_v1.clone());
    let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, opts_v1)
        .expect("open with v1");
    db.conn()
        .execute("CREATE TABLE vault (id INTEGER PRIMARY KEY, secret TEXT);", [])
        .unwrap();
    for i in 0..50 {
        db.conn()
            .execute(
                "INSERT INTO vault (secret) VALUES (?1);",
                [format!("secret-v1-{i}-{}", "S".repeat(800))],
            )
            .unwrap();
    }
    db.compact_and_gc().expect("compact v1");
    drop(db);

    // 2. Rolling deploy phase: app starts with key_v2 + previous=key_v1 (reads old v1 chunks & writes new v2 LTX!)
    let dual_key = key_v2.clone().with_previous(key_v1.clone());
    let mut opts_dual = S3VfsOptions::new(prefix);
    opts_dual.sync_mode = SyncMode::Strict;
    opts_dual.snapshot_chunk_pages = 8;
    opts_dual.encryption_key = Some(dual_key.clone());
    let db_dual = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        opts_dual,
    )
    .expect("open dual-key");
    db_dual
        .conn()
        .execute("INSERT INTO vault (secret) VALUES ('written-with-v2-during-rollout');", [])
        .unwrap();
    let cnt: i64 = db_dual
        .conn()
        .query_row("SELECT COUNT(*) FROM vault;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 51);
    drop(db_dual);

    // 3. Re-encrypt every snapshot chunk & purge legacy v1 LTX frames
    let rep = rekey_prefix_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        prefix,
        key_v2.clone(),
        Some(key_v1.clone()),
    )
    .expect("rekey prefix");
    assert!(rep.chunks_reencrypted >= 2);
    assert_eq!(rep.integrity_check, "ok");

    // 4. Retire key_v1 completely! Cold boot with ONLY key_v2 MUST succeed for every row.
    let mut opts_v2 = S3VfsOptions::new(prefix);
    opts_v2.encryption_key = Some(key_v2);
    let db_v2 = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        opts_v2,
    )
    .expect("cold boot v2-only");
    let cnt_v2: i64 = db_v2
        .conn()
        .query_row("SELECT COUNT(*) FROM vault;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt_v2, 51);
    let check: String = db_v2
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
    drop(db_v2);

    // 5. Old key_v1 alone MUST now be rejected!
    let mut opts_old = S3VfsOptions::new(prefix);
    opts_old.encryption_key = Some(key_v1);
    let old_res = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        opts_old,
    );
    let old_failed = match old_res {
        Err(_) => true,
        Ok(d) => d
            .conn()
            .query_row("SELECT COUNT(*) FROM vault;", [], |r| r.get::<_, i64>(0))
            .is_err(),
    };
    assert!(old_failed, "retired key_v1 must no longer decrypt rekeyed database");
}

/// Test 9: Fail-closed PITR rejection when requested `pin_txid` has been garbage-collected
#[test]
fn pitr_fails_closed_for_gced_txid() {
    let store = Arc::new(TestMemStore::default());
    let prefix = "prod/pitr-gc";

    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Strict;
    opts.retain_txids = 1;
    let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, opts)
        .expect("open db");
    db.conn()
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY);", [])
        .unwrap();
    for i in 0..8 {
        db.conn().execute("INSERT INTO t DEFAULT VALUES;", []).unwrap();
        if i == 4 {
            db.compact().unwrap(); // Cleanup deletes up to an older snapshot.
        }
    }
    db.compact_and_gc().expect("compact + gc");
    drop(db);

    // txid=2 was purged by compact_and_gc(retain_txids=1) -> opening at pin_txid=2 MUST fail closed!
    let mut pin_opts = S3VfsOptions::new(prefix);
    pin_opts.pin_txid = Some(2);
    let res = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        pin_opts,
    );
    assert!(
        res.is_err(),
        "opening GC'd pin_txid must fail closed instead of returning an empty 0-page DB"
    );
    // The error names the oldest point that is left, and that one really opens.
    let error = res.map(drop).unwrap_err().to_string();
    let oldest = error.split("The oldest point that can be restored is txid ").nth(1).unwrap_or_else(|| panic!("{error}"));
    let mut oldest_opts = S3VfsOptions::new(prefix);
    oldest_opts.pin_txid = Some(oldest.parse().unwrap());
    let then = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, oldest_opts).unwrap();
    let rows: i64 = then.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    // One commit made the table, each of the others added a row.
    assert_eq!(rows + 1, oldest.parse::<i64>().unwrap());
    let sound: String = then.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(sound, "ok");
    drop(then);

    // restore_in_place_with_store must also fail closed without wiping live data!
    let restore_res = restore_in_place_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        prefix,
        2,
        None,
    );
    assert!(restore_res.is_err());

    // Verify live data is completely untouched!
    let live = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        S3VfsOptions::new(prefix),
    )
    .expect("reopen live");
    let cnt: i64 = live
        .conn()
        .query_row("SELECT COUNT(*) FROM t;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 8);
}

#[test]
fn cross_tenant_hkdf_clone_reencrypts_under_destination_tenant_key() {
    let store = Arc::new(TestMemStore::default());
    let master = EncryptionKey::parse(
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    )
    .unwrap();
    let key_a = master.derive_for_tenant("tenant-a").unwrap();
    let key_b = master.derive_for_tenant("tenant-b").unwrap();

    let mut src_opts = S3VfsOptions::new("tenants/tenant-a/main");
    src_opts.encryption_key = Some(key_a.clone());
    src_opts.compact_every_txids = 1;
    let src = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        src_opts,
    )
    .expect("open tenant-a");
    src.conn()
        .execute_batch(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT); \
             INSERT INTO items(name) VALUES ('corn'), ('soy');",
        )
        .unwrap();
    drop(src);

    // Cross-tenant clone (`same_key = false`) MUST bypass zero-copy CopyObject and re-encrypt
    // with tenant-b's HKDF key!
    let rep = clone_sqlite_prefix_with_store_keys(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        "tenants/tenant-a/main",
        "tenants/tenant-b/main",
        None,
        None,
        true,
        Some(key_a.clone()),
        Some(key_b.clone()),
        false,
    )
    .expect("cross-tenant HKDF clone");
    assert!(!rep.zero_copy);
    assert_eq!(rep.integrity_check, "ok");

    // Tenant B decrypts cleanly with key_b.
    let mut dst_opts = S3VfsOptions::new("tenants/tenant-b/main");
    dst_opts.encryption_key = Some(key_b);
    let dst = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        dst_opts,
    )
    .expect("open tenant-b with key_b");
    let cnt: i64 = dst
        .conn()
        .query_row("SELECT COUNT(*) FROM items;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 2);
    drop(dst);

    // Tenant A's key MUST fail to decrypt Tenant B's clone!
    let mut wrong_opts = S3VfsOptions::new("tenants/tenant-b/main");
    wrong_opts.encryption_key = Some(key_a);
    let wrong_open = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        wrong_opts,
    );
    let wrong_failed = match wrong_open {
        Err(_) => true,
        Ok(db) => db
            .conn()
            .query_row("SELECT COUNT(*) FROM items;", [], |r| r.get::<_, i64>(0))
            .is_err(),
    };
    assert!(wrong_failed, "tenant-a key must not decrypt tenant-b clone");
}
