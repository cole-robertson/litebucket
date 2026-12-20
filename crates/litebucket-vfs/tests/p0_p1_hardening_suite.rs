//! Comprehensive P0 & P1 Hardening & Correctness Proof Suite:
//! - P0-01: Outbox atomic claims, concurrent dispatchers, lease expiry redelivery (at-least-once),
//!   exponential backoff, dead-lettering, and unauthorized branch denial.
//! - P0-02: Overflow-page soundness across BOTH Local Native and Cloud VFS:
//!   in-place `sqlite3_blob_write` (overflow page modified while `0x0D` leaf stays identical),
//!   large JSON/BLOB updates, freelist LIFO reuse, `auto_vacuum = FULL` & `INCREMENTAL`,
//!   pointer maps, multiple page sizes (`512..16384`), and leaf splits/merges.
//! - P0-03: Exact immutable changeset approval binding (tampering rejection, policy/granularity/
//!   validator/override weakening rejection, `allowed_tables` scope, `Exact` target drift
//!   fencing vs `Reconcile`).
//! - P0-04: Production restore fencing & linearization (concurrent writer blocked across pre-restore
//!   checkpoint -> backup -> post-restore checkpoint, zero lost writes, CAS `expected_head_rev_id`,
//!   and concurrent restore serialization).
//! - P1-06: Incremental `PageMerkleIndex` exact parity with full scan + unchanged page reuse.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::rusqlite::{Connection, MAIN_DB};
use litebucket_vfs::{
    ChangesetApplyMode, LocalBranchRepo, LogicalMergeOptions, MergeBarrierHooks,
    MergeConflictPolicy, MergeGranularity, OutboxDispatchOptions, PageMerkleIndex,
    RestoreBarrierHooks, RestoreOptions, S3SqliteDb, S3VfsOptions,
    branch_sqlite_prefix_with_store_ttl, compute_dirty_scope_from_modified_pages, diff_connections,
    diff_prefixes_with_store_opts, diff_sqlite_file_pages, record_deferred_side_effect_with_key,
};

type StoreMap = BTreeMap<String, (Vec<u8>, String)>;

#[derive(Default)]
struct TestMemStore {
    inner: Mutex<(StoreMap, u64)>,
}

impl BlockingObjectStore for TestMemStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let g = self.inner.lock().unwrap();
        let (b, e) = g
            .0
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        Ok(ObjectData {
            body: Bytes::from(b.clone()),
            etag: e.clone(),
        })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let g = self.inner.lock().unwrap();
        let (b, _) = g
            .0
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        let s = start as usize;
        if s >= b.len() {
            return Ok(Bytes::new());
        }
        let e = (end_inclusive as usize + 1).min(b.len());
        Ok(Bytes::from(b[s..e].to_vec()))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut g = self.inner.lock().unwrap();
        g.1 += 1;
        let etag = format!("\"e-{}\"", g.1);
        g.0.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut g = self.inner.lock().unwrap();
        if g.0.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        g.1 += 1;
        let etag = format!("\"e-{}\"", g.1);
        g.0.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let mut g = self.inner.lock().unwrap();
        match g.0.get(key) {
            Some((_, cur)) if cur == etag => {
                g.1 += 1;
                let next = format!("\"e-{}\"", g.1);
                g.0.insert(key.to_string(), (body, next.clone()));
                Ok(next)
            }
            _ => Err(S3Error::PreconditionFailed(key.to_string())),
        }
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.inner.lock().unwrap().0.remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.inner.lock().unwrap();
        Ok(g.0
            .iter()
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
}

fn tmp_dir(tag: &str) -> std::path::PathBuf {
    let p = std::env::temp_dir().join(format!(
        "litebucket-p0p1-{tag}-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&p).unwrap();
    p
}

// ===========================================================================
// P0-01 — Outbox atomic claims, expiring leases, backoff, dead-letter & auth
// ===========================================================================

#[test]
fn p0_01_outbox_concurrent_dispatchers_atomic_claim_and_no_double_claim() {
    let dir = tmp_dir("p0-01-concurrent");
    let db = dir.join("app.sqlite3");
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    {
        let conn = repo.open_branch_conn("main").unwrap();
        for i in 1..=12 {
            record_deferred_side_effect_with_key(
                &conn,
                "main",
                "webhook.invoice_posted",
                &format!(r#"{{"invoice_id":{i}}}"#),
                &format!("inv-key-{i}"),
            )
            .unwrap();
        }
    }

    // Deny dispatching from an unauthorized speculative branch!
    repo.branch("main", "speculative", None, Some(3600), false)
        .unwrap();
    let denied = repo
        .dispatch_outbox("speculative", |_| Ok(()))
        .unwrap_err();
    assert!(
        denied.to_string().contains("not in authorized_branches"),
        "speculative branch dispatch must be denied: {denied}"
    );

    // 4 concurrent workers race to dispatch the 12 pending effects -> each claimed ONCE!
    let start_barrier = Arc::new(Barrier::new(4));
    let seen_keys: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let mut handles = Vec::new();
    for w in 0..4 {
        let r = repo.clone();
        let b = Arc::clone(&start_barrier);
        let seen = Arc::clone(&seen_keys);
        handles.push(std::thread::spawn(move || {
            let opts = OutboxDispatchOptions {
                worker_id: format!("worker-{w}"),
                lease_ms: 30_000,
                batch_size: 4,
                ..Default::default()
            };
            b.wait();
            let mut local_dispatched = 0usize;
            for _ in 0..6 {
                let rep = r
                    .dispatch_outbox_with_options("main", &opts, |eff| {
                        std::thread::sleep(Duration::from_millis(5));
                        seen.lock().unwrap().push(eff.idempotency_key.clone());
                        Ok(())
                    })
                    .unwrap();
                local_dispatched += rep.dispatched;
            }
            local_dispatched
        }));
    }

    let total: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
    let delivered = seen_keys.lock().unwrap();
    let unique: BTreeSet<String> = delivered.iter().cloned().collect();
    assert_eq!(total, 12, "all 12 effects must be dispatched");
    assert_eq!(
        delivered.len(),
        12,
        "atomic BEGIN IMMEDIATE claims must prevent concurrent double-delivery"
    );
    assert_eq!(unique.len(), 12);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn p0_01_outbox_crash_recovery_lease_expiry_redelivery_backoff_and_dead_letter() {
    let dir = tmp_dir("p0-01-crash-lease");
    let db = dir.join("app.sqlite3");
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    {
        let conn = repo.open_branch_conn("main").unwrap();
        record_deferred_side_effect_with_key(
            &conn,
            "main",
            "stripe.charge",
            r#"{"amount":500}"#,
            "charge-1",
        )
        .unwrap();
        record_deferred_side_effect_with_key(
            &conn,
            "main",
            "email.send",
            r#"{"to":"ops@example.com"}"#,
            "email-poison",
        )
        .unwrap();
    }

    // 1. Simulate a worker crash AFTER external handler executed 'charge-1' (before local ack):
    //    manually leave 'charge-1' in 'claimed' with an active lease expiring at t=110_000.
    let receiver_dedup = Arc::new(Mutex::new(BTreeSet::new()));
    let external_attempts = Arc::new(AtomicUsize::new(0));
    {
        let conn = repo.open_branch_conn("main").unwrap();
        conn.execute(
            "UPDATE _litebucket_outbox
             SET status = 'claimed', claimed_by = 'crashed-worker', lease_until_ms = 110000, attempts = 1
             WHERE idempotency_key = 'charge-1'",
            [],
        )
        .unwrap();
        receiver_dedup.lock().unwrap().insert("charge-1".to_string());
    }

    // At t=105_000 (lease still valid), Worker 2 MUST NOT reclaim 'charge-1', and fails 'email-poison' with backoff!
    let opts_t1 = OutboxDispatchOptions {
        worker_id: "worker-2".into(),
        lease_ms: 10_000,
        max_attempts: 2,
        base_backoff_ms: 5_000,
        max_backoff_ms: 60_000,
        now_ms_override: Some(105_000),
        ..Default::default()
    };
    let r1 = repo
        .dispatch_outbox_with_options("main", &opts_t1, |eff| {
            assert_eq!(eff.idempotency_key, "email-poison");
            Err("permanent 500".into())
        })
        .unwrap();
    assert_eq!(r1.reclaimed_expired, 0);
    assert_eq!(r1.failed, 1);
    assert_eq!(r1.dead_lettered, 0);

    // At t=107_000 (backoff still active until 110_000, lease still active until 110_000): 0 rows!
    let opts_t2 = OutboxDispatchOptions {
        now_ms_override: Some(107_000),
        ..opts_t1.clone()
    };
    let r2 = repo
        .dispatch_outbox_with_options("main", &opts_t2, |_| {
            panic!("neither leased nor backed-off rows should be dispatched at t=107_000");
        })
        .unwrap();
    assert_eq!(r2.dispatched + r2.failed, 0);

    // At t=111_000: lease expired -> 'charge-1' reclaimed & redelivered (at-least-once!),
    // receiver deduplicates via idempotency_key; 'email-poison' hits max_attempts=2 -> dead_letter!
    let opts_t3 = OutboxDispatchOptions {
        now_ms_override: Some(111_000),
        ..opts_t1
    };
    let dedup = Arc::clone(&receiver_dedup);
    let attempts = Arc::clone(&external_attempts);
    let r3 = repo
        .dispatch_outbox_with_options("main", &opts_t3, |eff| {
            if eff.idempotency_key == "charge-1" {
                attempts.fetch_add(1, Ordering::SeqCst);
                let _already_seen = !dedup.lock().unwrap().insert(eff.idempotency_key.clone());
                Ok(())
            } else {
                Err("permanent 500 again".into())
            }
        })
        .unwrap();
    assert_eq!(r3.reclaimed_expired, 1, "expired crashed lease must be reclaimed");
    assert_eq!(r3.dispatched, 1);
    assert_eq!(r3.dead_lettered, 1, "exhausted poison message must dead-letter");
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    let conn = repo.open_branch_conn("main").unwrap();
    let poison_status: String = conn
        .query_row(
            "SELECT status FROM _litebucket_outbox WHERE idempotency_key = 'email-poison'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(poison_status, "dead_letter");

    let _ = std::fs::remove_dir_all(&dir);
}

// ===========================================================================
// P0-02 — Overflow-page soundness (in-place blob write, auto_vacuum, page sizes)
// ===========================================================================

#[test]
fn p0_02_overflow_inplace_blob_write_and_large_json_local_and_cloud_oracle() {
    // 1. LOCAL NATIVE: In-place `sqlite3_blob_write` editing strictly an overflow page (offset 8000)
    //    while the `0x0D` leaf page stays 100% byte-for-byte identical!
    let dir = tmp_dir("p0-02-overflow-blob");
    let db = dir.join("blobs.sqlite3");
    {
        let c = Connection::open(&db).unwrap();
        c.execute_batch(
            "PRAGMA page_size = 4096; PRAGMA journal_mode = WAL;
             CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body BLOB);
             CREATE TABLE filler (id INTEGER PRIMARY KEY, val TEXT);",
        )
        .unwrap();
        let big_blob = vec![b'A'; 16_384];
        c.execute_batch("BEGIN;").unwrap();
        for i in 1..=200i64 {
            c.execute(
                "INSERT INTO docs VALUES (?1, ?2, ?3)",
                (i, format!("doc-{i}"), &big_blob),
            )
            .unwrap();
            c.execute("INSERT INTO filler VALUES (?1, ?2)", (i, "untouched"))
                .unwrap();
        }
        c.execute_batch("COMMIT; PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
    }

    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let br = repo.branch("main", "blob-edit", None, Some(3600), false).unwrap();

    // Mutate bytes strictly at offset 9000..9016 inside doc #100 via incremental BLOB I/O
    // (`sqlite3_blob_write`) — this modifies ONLY an overflow page, NOT the `0x0D` leaf page!
    {
        let c = Connection::open(&br.path).unwrap();
        {
            let mut blob = c.blob_open(MAIN_DB, "docs", "body", 100, false).unwrap();
            blob.write_at(b"OVERFLOW-MUTATED", 9000).unwrap();
        }
        c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
    }

    // Verify the modified_pages set is non-empty AND our analyzer safely detects the unaccounted
    // overflow page (falling back to None rather than falsely claiming 0 changes!).
    let base_rev = repo.get_revision(&br.fork_rev_id.unwrap()).unwrap();
    let base_path = std::path::Path::new(&base_rev.snapshot_path);
    let br_path = std::path::Path::new(&br.path);
    let mod_pages = diff_sqlite_file_pages(base_path, br_path).unwrap();
    assert!(!mod_pages.is_empty(), "overflow edit must dirty at least 1 page");

    let c_base = Connection::open(base_path).unwrap();
    let c_br = Connection::open(br_path).unwrap();
    let scope = compute_dirty_scope_from_modified_pages(
        &c_base,
        &c_br,
        &mod_pages,
        |pg| {
            use std::io::{Read, Seek};
            let mut f = std::fs::File::open(base_path).ok()?;
            f.seek(std::io::SeekFrom::Start((pg as u64 - 1) * 4096)).ok()?;
            let mut buf = vec![0u8; 4096];
            f.read_exact(&mut buf).ok()?;
            Some(buf)
        },
        |pg| {
            use std::io::{Read, Seek};
            let mut f = std::fs::File::open(br_path).ok()?;
            f.seek(std::io::SeekFrom::Start((pg as u64 - 1) * 4096)).ok()?;
            let mut buf = vec![0u8; 4096];
            f.read_exact(&mut buf).ok()?;
            Some(buf)
        },
    );
    assert!(
        scope.is_none(),
        "in-place overflow-only edit MUST trigger conservative fallback (None), never silent skip!"
    );

    // End-to-end local `diff` MUST match brute-force full diff 100% and catch doc #100!
    let opt_diff = repo.diff("main", "blob-edit", true, true, 50).unwrap();
    let full_diff = diff_connections(Some(&c_base), Some(&c_br), true, true, 50, None).unwrap();
    assert_eq!(opt_diff.changed_tables, full_diff.changed_tables);
    assert_eq!(opt_diff.row_diffs, full_diff.row_diffs);
    assert_eq!(opt_diff.row_diffs.len(), 1);
    assert_eq!(opt_diff.row_diffs[0].table, "docs");
    assert_eq!(opt_diff.row_diffs[0].modified, 1);

    // 2. CLOUD VFS: Same in-place `sqlite3_blob_write` overflow edit on a virtual S3 branch!
    let store: Arc<dyn BlockingObjectStore> = Arc::new(TestMemStore::default());
    {
        let main_db =
            S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("ov/main")).unwrap();
        main_db
            .conn()
            .execute_batch(
                "CREATE TABLE docs (id INTEGER PRIMARY KEY, body BLOB);
                 CREATE TABLE other (id INTEGER PRIMARY KEY, x TEXT);",
            )
            .unwrap();
        let big = vec![b'Z'; 12_288];
        main_db.conn().execute_batch("BEGIN;").unwrap();
        for i in 1..=40i64 {
            main_db
                .conn()
                .execute("INSERT INTO docs VALUES (?1, ?2)", (i, &big))
                .unwrap();
            main_db
                .conn()
                .execute("INSERT INTO other VALUES (?1, 'ok')", (i,))
                .unwrap();
        }
        main_db.conn().execute_batch("COMMIT;").unwrap();
        main_db.compact_and_gc().unwrap();
    }
    branch_sqlite_prefix_with_store_ttl(
        Arc::clone(&store),
        "ov/main",
        "ov/branch",
        None,
        false,
        None,
        None,
        true,
        Some(3600),
    )
    .unwrap();
    {
        let br_db =
            S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("ov/branch"))
                .unwrap();
        let mut blob = br_db
            .conn()
            .blob_open(MAIN_DB, "docs", "body", 20, false)
            .unwrap();
        blob.write_at(b"CLOUD-OVERFLOW!", 7500).unwrap();
    }
    let cloud_diff = diff_prefixes_with_store_opts(
        Arc::clone(&store),
        "ov/main",
        "ov/branch",
        None,
        None,
        true,
        true,
        50,
    )
    .unwrap();
    assert_eq!(cloud_diff.row_diffs.len(), 1, "Cloud VFS must catch in-place overflow edit");
    assert_eq!(cloud_diff.row_diffs[0].table, "docs");
    assert_eq!(cloud_diff.row_diffs[0].modified, 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn p0_02_overflow_matrix_auto_vacuum_freelist_and_page_sizes() {
    // Verify optimized diff == brute-force diff across multiple page sizes (512..16384),
    // auto_vacuum modes (NONE, FULL, INCREMENTAL), large JSON/BLOB updates, freelist reuse,
    // leaf splits, and leaf merges!
    let configs: &[(usize, &str)] = &[
        (512, "NONE"),
        (1024, "FULL"),
        (4096, "INCREMENTAL"),
        (8192, "FULL"),
        (16384, "NONE"),
    ];

    for &(page_size, auto_vac) in configs {
        let dir = tmp_dir(&format!("p0-02-ps{page_size}-{auto_vac}"));
        let db = dir.join("matrix.sqlite3");
        {
            let c = Connection::open(&db).unwrap();
            c.execute_batch(&format!(
                "PRAGMA page_size = {page_size};
                 PRAGMA auto_vacuum = {auto_vac};
                 PRAGMA journal_mode = WAL;
                 CREATE TABLE payloads (id INTEGER PRIMARY KEY, tag TEXT, json_doc TEXT, raw BLOB);
                 CREATE INDEX idx_payloads_tag ON payloads(tag);
                 CREATE TABLE small_single (id INTEGER PRIMARY KEY, note BLOB);"
            ))
            .unwrap();
            let doc = format!(r#"{{"body":"{}"}}"#, "X".repeat(page_size * 3));
            let raw = vec![0x5Au8; page_size * 2 + 17];
            c.execute_batch("BEGIN;").unwrap();
            for i in 1..=60i64 {
                c.execute(
                    "INSERT INTO payloads VALUES (?1, ?2, ?3, ?4)",
                    (i, format!("t-{}", i % 7), &doc, &raw),
                )
                .unwrap();
            }
            c.execute(
                "INSERT INTO small_single VALUES (1, ?1)",
                (&vec![b'S'; page_size * 2],),
            )
            .unwrap();
            c.execute_batch("COMMIT; PRAGMA wal_checkpoint(TRUNCATE);")
                .unwrap();
        }

        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let br = repo.branch("main", "mutate", None, Some(3600), false).unwrap();
        {
            let c = Connection::open(&br.path).unwrap();
            // 1. Delete several large rows (populates freelist / triggers auto_vacuum compaction)
            c.execute("DELETE FROM payloads WHERE id IN (5, 15, 25, 35, 45)", [])
                .unwrap();
            // 2. Insert new large rows (reuses freed pages + splits leaves)
            let new_doc = format!(r#"{{"body":"{}"}}"#, "Y".repeat(page_size * 4));
            for i in 61..=70i64 {
                c.execute(
                    "INSERT INTO payloads VALUES (?1, 'new', ?2, ?3)",
                    (i, &new_doc, &vec![0xABu8; page_size * 2]),
                )
                .unwrap();
            }
            // 3. In-place overflow edit on single-page table!
            {
                let mut blob = c
                    .blob_open(MAIN_DB, "small_single", "note", 1, false)
                    .unwrap();
                blob.write_at(b"SINGLE-OV", page_size + 100).unwrap();
            }
            // 4. Same-length UPDATE of large JSON doc (tests freelist LIFO pointer reuse!)
            let same_len_doc = format!(r#"{{"body":"{}"}}"#, "Z".repeat(page_size * 3));
            c.execute(
                "UPDATE payloads SET json_doc = ?1 WHERE id = 30",
                (&same_len_doc,),
            )
            .unwrap();
            if auto_vac == "INCREMENTAL" {
                let _ = c.execute_batch("PRAGMA incremental_vacuum;");
            }
            c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
        }

        let base_rev = repo.get_revision(&br.fork_rev_id.unwrap()).unwrap();
        let c_base = Connection::open(&base_rev.snapshot_path).unwrap();
        let c_br = Connection::open(&br.path).unwrap();

        let opt = repo.diff("main", "mutate", true, true, 500).unwrap();
        let full = diff_connections(Some(&c_base), Some(&c_br), true, true, 500, None).unwrap();
        assert_eq!(
            opt.changed_tables, full.changed_tables,
            "changed_tables mismatch for page_size={page_size} auto_vacuum={auto_vac}"
        );
        assert_eq!(
            opt.row_diffs, full.row_diffs,
            "row_diffs mismatch for page_size={page_size} auto_vacuum={auto_vac}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ===========================================================================
// P0-03 — Exact immutable changeset approval binding
// ===========================================================================

#[test]
fn p0_03_changeset_approval_binding_policy_validators_scope_and_exact_drift() {
    let dir = tmp_dir("p0-03-binding");
    let db = dir.join("ledger.sqlite3");
    {
        let c = Connection::open(&db).unwrap();
        c.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL);
             CREATE TABLE audit_notes (id INTEGER PRIMARY KEY, body TEXT);
             INSERT INTO accounts VALUES (1, 100), (2, 200);
             INSERT INTO audit_notes VALUES (1, 'init');",
        )
        .unwrap();
    }

    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    repo.branch("main", "out-of-scope", None, Some(3600), false)
        .unwrap();
    {
        let c = repo.open_branch_conn("out-of-scope").unwrap();
        c.execute("UPDATE audit_notes SET body = 'sneaky' WHERE id = 1", [])
            .unwrap();
    }
    // 1. Scope enforcement: allowed_tables = {"accounts"} rejects touching `audit_notes`!
    let mut allowed = BTreeSet::new();
    allowed.insert("accounts".to_string());
    let err_scope = repo
        .create_changeset_with_binding(
            "out-of-scope",
            "main",
            None,
            ChangesetApplyMode::Exact,
            &LogicalMergeOptions::default(),
            Some(allowed.clone()),
        )
        .unwrap_err();
    assert!(err_scope.to_string().contains("outside approved allowed_tables"));

    // 2. Create Exact-mode changeset bound to `Fail`, `Column`, `allowed_tables={accounts}`,
    //    and a strict non-negative balance validator!
    repo.branch("main", "exact-br", None, Some(3600), false).unwrap();
    {
        let c = repo.open_branch_conn("exact-br").unwrap();
        c.execute("UPDATE accounts SET balance = 150 WHERE id = 1", [])
            .unwrap();
    }
    let bound_opts = LogicalMergeOptions {
        policy: MergeConflictPolicy::Fail,
        granularity: MergeGranularity::Column,
        validate_sql: vec![
            "SELECT 'negative balance' FROM accounts WHERE balance < 0 LIMIT 1".into(),
        ],
        ..Default::default()
    };
    let cs = repo
        .create_changeset_with_binding(
            "exact-br",
            "main",
            None,
            ChangesetApplyMode::Exact,
            &bound_opts,
            Some(allowed),
        )
        .unwrap();

    // 3. Reject weakening policy (`Fail` -> `BranchWins`) at apply time!
    let weakened_policy = LogicalMergeOptions {
        policy: MergeConflictPolicy::BranchWins,
        ..bound_opts.clone()
    };
    let e1 = repo.apply_changeset(&cs.id, &weakened_policy).unwrap_err();
    assert!(e1.to_string().contains("diverges from approved changeset binding"));

    // 4. Reject dropping bound validator SQL at apply time!
    let dropped_validator = LogicalMergeOptions {
        validate_sql: Vec::new(),
        ..bound_opts.clone()
    };
    let e2 = repo.apply_changeset(&cs.id, &dropped_validator).unwrap_err();
    assert!(e2.to_string().contains("omitted bound validator SQL"));

    // 5. Reject unapproved conflict overrides at apply time!
    let mut bad_overrides = BTreeMap::new();
    bad_overrides.insert("accounts:{\"id\":1}".into(), MergeConflictPolicy::BranchWins);
    let unapproved_override = LogicalMergeOptions {
        conflict_overrides: bad_overrides,
        ..bound_opts.clone()
    };
    let e3 = repo
        .apply_changeset(&cs.id, &unapproved_override)
        .unwrap_err();
    assert!(e3.to_string().contains("unapproved conflict override"));

    // 6. Reject granularity change (`Column` -> `Row`)!
    let changed_gran = LogicalMergeOptions {
        granularity: MergeGranularity::Row,
        ..bound_opts.clone()
    };
    let e4 = repo.apply_changeset(&cs.id, &changed_gran).unwrap_err();
    assert!(e4.to_string().contains("diverges from approved changeset binding"));

    // 7. Advance target `main` on a totally disjoint row (id=2):
    //    - Under `Exact` mode, BOTH `validate_changeset` and `apply_changeset` MUST fail closed
    //      requiring renewed approval!
    {
        let c = repo.open_branch_conn("main").unwrap();
        c.execute("UPDATE accounts SET balance = 250 WHERE id = 2", [])
            .unwrap();
    }
    let val_drift = repo.validate_changeset(&cs.id, &bound_opts).unwrap();
    assert!(!val_drift.valid);
    assert!(
        val_drift
            .error
            .as_deref()
            .unwrap_or("")
            .contains("renewed approval required")
    );
    let e_drift = repo.apply_changeset_bound(&cs.id, false).unwrap_err();
    assert!(e_drift.to_string().contains("renewed approval required"));

    // 8. Under `Reconcile` mode on a fresh changeset, disjoint target drift merges cleanly
    //    while STILL enforcing the bound policy & validators!
    repo.branch("main", "reconcile-br", None, Some(3600), false)
        .unwrap();
    {
        let c = repo.open_branch_conn("reconcile-br").unwrap();
        c.execute("UPDATE accounts SET balance = 175 WHERE id = 1", [])
            .unwrap();
    }
    let cs_rec = repo
        .create_changeset_with_binding(
            "reconcile-br",
            "main",
            None,
            ChangesetApplyMode::Reconcile,
            &bound_opts,
            None,
        )
        .unwrap();
    // Target advances concurrently on disjoint row id=2 AFTER review!
    {
        let c = repo.open_branch_conn("main").unwrap();
        c.execute("UPDATE accounts SET balance = 300 WHERE id = 2", [])
            .unwrap();
    }
    let applied = repo.apply_changeset_bound(&cs_rec.id, false).unwrap();
    assert!(applied.applied);
    let c = repo.open_branch_conn("main").unwrap();
    let (b1, b2): (i64, i64) = (
        c.query_row("SELECT balance FROM accounts WHERE id = 1", [], |r| r.get(0))
            .unwrap(),
        c.query_row("SELECT balance FROM accounts WHERE id = 2", [], |r| r.get(0))
            .unwrap(),
    );
    assert_eq!((b1, b2), (175, 300));

    // 9. Exact-mode zero-TOCTOU test: concurrent write landing right between snap_target and
    //    BEGIN IMMEDIATE MUST ALSO fail closed!
    repo.branch("main", "exact-toctou", None, Some(3600), false)
        .unwrap();
    {
        let c = repo.open_branch_conn("exact-toctou").unwrap();
        c.execute("UPDATE accounts SET balance = 190 WHERE id = 1", [])
            .unwrap();
    }
    let cs_toctou = repo
        .create_changeset_with_binding(
            "exact-toctou",
            "main",
            None,
            ChangesetApplyMode::Exact,
            &bound_opts,
            None,
        )
        .unwrap();
    let repo_writer = repo.clone();
    let inject = move || {
        let c = repo_writer.open_branch_conn("main").unwrap();
        c.execute("UPDATE accounts SET balance = 305 WHERE id = 2", [])
            .unwrap();
    };
    let hooks = MergeBarrierHooks {
        on_after_target_snapshot_before_lock: Some(&inject),
        ..Default::default()
    };
    let e_toctou = repo
        .apply_changeset_with_hooks(&cs_toctou.id, &bound_opts, &hooks)
        .unwrap_err();
    assert!(e_toctou.to_string().contains("renewed approval required"));

    let _ = std::fs::remove_dir_all(&dir);
}

// ===========================================================================
// P0-04 — Production restore fencing & linearization
// ===========================================================================

#[test]
fn p0_04_restore_fencing_linearization_concurrent_writer_and_cas_fence() {
    let dir = tmp_dir("p0-04-restore-fence");
    let db = dir.join("prod.sqlite3");
    {
        let c = Connection::open(&db).unwrap();
        c.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE events (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
             INSERT INTO events VALUES (1, 'initial-good');",
        )
        .unwrap();
    }
    let (repo, init_rep) = LocalBranchRepo::init(&db).unwrap();
    let good_rev_id = init_rep.initial_rev_id.clone();

    // Advance main with a legitimate row (id=2) and an accidental corruption row (id=3)
    {
        let c = repo.open_branch_conn("main").unwrap();
        c.execute("INSERT INTO events VALUES (2, 'before-restore')", [])
            .unwrap();
    }
    let rev_after_2 = repo.checkpoint("main", Some("rev-2")).unwrap();

    // 1. Optimistic CAS fence: stale `expected_head_rev_id` fails closed without mutating main!
    let cas_err = repo
        .restore_revision_with_options(
            &good_rev_id,
            "main",
            &RestoreOptions {
                expected_head_rev_id: Some(good_rev_id.clone()),
            },
            &RestoreBarrierHooks::default(),
        )
        .unwrap_err();
    assert!(cas_err.to_string().contains("CAS fence failed"));

    // 2. Barrier-hook linearization proof: while restore holds EXCLUSIVE lock between
    //    `pre-restore` checkpoint and `Backup`, an external writer attempting an IMMEDIATE write
    //    MUST NOT sneak in (gets SQLITE_BUSY on short timeout, or waits until AFTER restore!).
    let saw_writer_blocked = Arc::new(AtomicBool::new(false));
    let saw_blocked_clone = Arc::clone(&saw_writer_blocked);
    let db_for_hook = db.clone();
    let probe_writer = move || {
        let c = Connection::open(&db_for_hook).unwrap();
        c.busy_timeout(Duration::from_millis(25)).unwrap();
        let res = c.execute("INSERT INTO events VALUES (999, 'sneaky-mid-restore')", []);
        assert!(
            res.is_err(),
            "external writer MUST be blocked by EXCLUSIVE restore lock between pre-checkpoint and backup!"
        );
        saw_blocked_clone.store(true, Ordering::SeqCst);
    };
    let hooks = RestoreBarrierHooks {
        on_after_pre_checkpoint: Some(&probe_writer),
        ..Default::default()
    };

    // Also launch a real concurrent writer with a normal busy_timeout (5s) that commits right as
    // restore runs — its write MUST NEVER be silently lost: it must appear EITHER in
    // `pre_restore_rev` OR in live `main` after restore!
    let writer_db = db.clone();
    let writer_handle = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(10));
        let c = Connection::open(&writer_db).unwrap();
        c.busy_timeout(Duration::from_secs(10)).unwrap();
        c.execute("INSERT INTO events VALUES (50, 'concurrent-writer')", [])
            .unwrap();
    });

    let report = repo
        .restore_revision_with_options(
            &good_rev_id,
            "main",
            &RestoreOptions {
                expected_head_rev_id: Some(rev_after_2.rev_id.clone()),
            },
            &hooks,
        )
        .unwrap();
    writer_handle.join().unwrap();

    assert!(saw_writer_blocked.load(Ordering::SeqCst));

    // Verify `pre_restore_rev` ALWAYS has row 2 (and NEVER lost row 50 if row 50 beat the lock!)
    let pre_conn = Connection::open(&report.pre_restore_rev.snapshot_path).unwrap();
    let has_2_in_pre: i64 = pre_conn
        .query_row("SELECT COUNT(*) FROM events WHERE id = 2", [], |r| r.get(0))
        .unwrap();
    assert_eq!(has_2_in_pre, 1);

    let has_50_in_pre: i64 = pre_conn
        .query_row("SELECT COUNT(*) FROM events WHERE id = 50", [], |r| r.get(0))
        .unwrap();
    let live_conn = repo.open_branch_conn("main").unwrap();
    let has_50_in_live: i64 = live_conn
        .query_row("SELECT COUNT(*) FROM events WHERE id = 50", [], |r| r.get(0))
        .unwrap();
    let has_2_in_live: i64 = live_conn
        .query_row("SELECT COUNT(*) FROM events WHERE id = 2", [], |r| r.get(0))
        .unwrap();
    assert_eq!(has_2_in_live, 0, "main must be restored back to good_rev_id");
    assert_eq!(
        has_50_in_pre + has_50_in_live,
        1,
        "linearization invariant: concurrent write #50 must be in EITHER pre_restore_rev OR live post-restore main (never silently lost!)"
    );
    drop(live_conn);
    drop(pre_conn);

    // 3. Concurrent restore serialization via `.litebucket/restore.lock`
    let b = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();
    for target_rev in [good_rev_id.clone(), report.pre_restore_rev.rev_id.clone()] {
        let r = repo.clone();
        let bar = Arc::clone(&b);
        handles.push(std::thread::spawn(move || {
            bar.wait();
            r.restore_revision(&target_rev, "main").unwrap()
        }));
    }
    for h in handles {
        let _ = h.join().unwrap();
    }
    let ver = repo.verify("main").unwrap();
    assert!(ver.ok, "concurrent restores must leave main 100% intact");

    let _ = std::fs::remove_dir_all(&dir);
}

// ===========================================================================
// P1-06 — Incremental PageMerkleIndex exact parity & unchanged-page reuse
// ===========================================================================

#[test]
fn p1_06_incremental_page_merkle_matches_full_and_reuses_unchanged_pages() {
    let dir = tmp_dir("p1-06-merkle");
    let db = dir.join("big.sqlite3");
    {
        let c = Connection::open(&db).unwrap();
        c.execute_batch(
            "PRAGMA page_size = 4096; PRAGMA journal_mode = WAL;
             CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT);",
        )
        .unwrap();
        let pad = "M".repeat(200);
        c.execute_batch("BEGIN;").unwrap();
        for i in 1..=5_000i64 {
            c.execute("INSERT INTO items VALUES (?1, ?2)", (i, &pad))
                .unwrap();
        }
        c.execute_batch("COMMIT; PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
    }

    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let (_r1, m1, s1) = repo.checkpoint_with_merkle("main", Some("base")).unwrap();
    assert!(!s1.incremental);
    assert!(m1.page_count > 200);

    // Modify 1 single row out of 5,000 -> incremental Merkle hashes ONLY the ~2 modified pages!
    {
        let c = repo.open_branch_conn("main").unwrap();
        c.execute("UPDATE items SET val = 'changed-once' WHERE id = 2500", [])
            .unwrap();
    }
    let (r2, m2, s2) = repo
        .checkpoint_with_merkle("main", Some("sparse-1"))
        .unwrap();
    assert!(s2.incremental);
    assert!(
        s2.pages_hashed <= 10,
        "expected <=10 hashed pages on 1-row edit, got {}",
        s2.pages_hashed
    );
    assert!(
        s2.pages_reused > 200,
        "expected >200 reused page hashes, got {}",
        s2.pages_reused
    );
    let (m2_full, _) = PageMerkleIndex::compute_full(std::path::Path::new(&r2.snapshot_path)).unwrap();
    assert_eq!(
        m2.root_sha256, m2_full.root_sha256,
        "incremental Merkle root MUST equal full scan root byte-for-byte"
    );

    // Append many rows (page growth) -> incremental still equals full scan byte-for-byte!
    {
        let c = repo.open_branch_conn("main").unwrap();
        c.execute_batch("BEGIN;").unwrap();
        for i in 5_001..=5_500i64 {
            c.execute("INSERT INTO items VALUES (?1, 'grown-row')", (i,))
                .unwrap();
        }
        c.execute_batch("COMMIT;").unwrap();
    }
    let (r3, m3, s3) = repo.checkpoint_with_merkle("main", Some("grown")).unwrap();
    assert!(s3.incremental);
    let (m3_full, _) = PageMerkleIndex::compute_full(std::path::Path::new(&r3.snapshot_path)).unwrap();
    assert_eq!(m3.root_sha256, m3_full.root_sha256);

    let _ = std::fs::remove_dir_all(&dir);
}
