//! Rebulk Production Proving Ground (P1-07 + P1-08 + P1-09):
//!
//! End-to-end validation of TWO flagship Rebulk enterprise workflows running on a stock native
//! per-tenant SQLite database (`acme-transload.sqlite3`) WITH a live `WalReplicator` continuously
//! streaming WAL frames to S3/R2:
//!
//! 1. **Billing-rule preview & audited promotion:**
//!    - Forks tenant DB -> modifies demurrage rate & recalculates invoices -> records deferred
//!      invoice emails in `_litebucket_outbox`.
//!    - Concurrently, live production continues receiving railcar weigh-ins (`railcars`).
//!    - Validates financial invariants (`validate_sql`), captures immutable `changeset`, applies
//!      the exact reviewed changeset to live `main`, dispatches outbox emails idempotently, and
//!      streams all merged frames through `WalReplicator` to S3 with ZERO split-brain!
//! 2. **10 AM accidental deletion -> Noon surgical historical recovery:**
//!    - Checkpoint `10am-clean` taken before incident.
//!    - Accidental bulk DELETE wipes 50 railcars AND 5 parent customers.
//!    - Legitimate operations continue until noon (25 brand-new railcars inserted, 5 existing
//!      railcars updated).
//!    - `recover_selective` verifies `10am-clean`, restores the 50 deleted railcars PLUS
//!      transitively restores the 5 missing parent customers (FK dependencies!), preserves ALL
//!      25 afternoon railcars and ALL 5 legitimate updates, validates FKs + invariants, and
//!      applies the immutable repair changeset into live production (and replicates to S3!).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{
    LocalBranchRepo, LogicalMergeOptions, RecoverSelectiveRequest, S3SqliteDb, S3VfsOptions,
    WalReplicator, WalReplicatorConfig, record_deferred_side_effect_with_key,
};

type StoreMap = BTreeMap<String, (Vec<u8>, String)>;

#[derive(Default)]
struct PilotMemStore {
    inner: Mutex<(StoreMap, u64)>,
}

impl BlockingObjectStore for PilotMemStore {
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

#[test]
fn rebulk_billing_preview_and_surgical_historical_recovery_with_live_wal_replication() {
    let dir = std::env::temp_dir().join(format!(
        "lb-rebulk-pilot-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("acme-transload.sqlite3");

    // 1. Seed realistic Rebulk tenant database with FK constraints.
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA foreign_keys = ON;
             CREATE TABLE customers (
                 id INTEGER PRIMARY KEY,
                 name TEXT NOT NULL
             );
             CREATE TABLE billing_rules (
                 id INTEGER PRIMARY KEY,
                 name TEXT NOT NULL,
                 demurrage_cents_per_day INTEGER NOT NULL
             );
             CREATE TABLE railcars (
                 id INTEGER PRIMARY KEY,
                 customer_id INTEGER NOT NULL REFERENCES customers(id),
                 car_number TEXT NOT NULL UNIQUE,
                 demurrage_days INTEGER NOT NULL,
                 weight_lbs INTEGER NOT NULL,
                 status TEXT NOT NULL
             );
             CREATE TABLE invoices (
                 id INTEGER PRIMARY KEY,
                 customer_id INTEGER NOT NULL REFERENCES customers(id),
                 amount_cents INTEGER NOT NULL,
                 status TEXT NOT NULL
             );
             INSERT INTO billing_rules VALUES (1, 'standard-demurrage', 5000);",
        )
        .unwrap();
        for cid in 1..=10i64 {
            conn.execute(
                "INSERT INTO customers VALUES (?1, ?2)",
                (cid, format!("Customer-{cid}")),
            )
            .unwrap();
        }
        for rid in 1..=100i64 {
            let cid = ((rid - 1) % 10) + 1;
            conn.execute(
                "INSERT INTO railcars VALUES (?1, ?2, ?3, ?4, ?5, 'spotted')",
                (
                    rid,
                    cid,
                    format!("BNSF-{rid:04}"),
                    (rid % 7) + 1,
                    180_000 + rid * 100,
                ),
            )
            .unwrap();
        }
    }

    // 2. Attach live WalReplicator streaming to S3 + LocalBranchRepo!
    let store: Arc<dyn BlockingObjectStore> = Arc::new(PilotMemStore::default());
    let s3_prefix = "tenants/acme-transload";
    let mut repl = WalReplicator::with_config(
        store.clone(),
        &db_path,
        s3_prefix,
        None,
        WalReplicatorConfig::default(),
    );
    let sync0 = repl.sync_once().unwrap();
    assert!(sync0.txid >= 1);

    let (repo, _init) = LocalBranchRepo::init(&db_path).unwrap();

    // =========================================================================
    // WORKFLOW 1: Isolated Billing-Rule Preview + Immutable Changeset + Outbox
    // =========================================================================
    repo.branch("main", "billing-preview-q4", None, Some(3600), false)
        .unwrap();
    {
        let bc = repo.open_branch_conn("billing-preview-q4").unwrap();
        bc.execute("PRAGMA foreign_keys = ON;", []).unwrap();
        bc.execute(
            "UPDATE billing_rules SET demurrage_cents_per_day = 7500 WHERE id = 1",
            [],
        )
        .unwrap();
        bc.execute_batch(
            "INSERT INTO invoices (id, customer_id, amount_cents, status)
             SELECT r.customer_id, r.customer_id, SUM(r.demurrage_days * 7500), 'draft'
             FROM railcars r GROUP BY r.customer_id;",
        )
        .unwrap();
        record_deferred_side_effect_with_key(
            &bc,
            "billing-preview-q4",
            "send_billing_summary",
            r#"{"tenant":"acme-transload","rate_cents":7500}"#,
            "billing-q4-summary-acme",
        )
        .unwrap();
    }

    // Concurrently, live production continues weighing & spotting new railcars!
    {
        let mc = repo.open_branch_conn("main").unwrap();
        mc.execute("PRAGMA foreign_keys = ON;", []).unwrap();
        mc.execute(
            "INSERT INTO railcars VALUES (101, 1, 'UP-0101', 2, 195000, 'weighed')",
            [],
        )
        .unwrap();
    }
    repl.sync_once().unwrap();

    // Capture immutable changeset, validate financial invariants, apply exact reviewed changeset!
    let billing_cs = repo
        .create_changeset("billing-preview-q4", "main", None)
        .unwrap();
    let billing_opts = LogicalMergeOptions {
        validate_sql: vec![
            "SELECT 'negative invoice' FROM invoices WHERE amount_cents <= 0 LIMIT 1".into(),
        ],
        ..Default::default()
    };
    let val = repo
        .validate_changeset(&billing_cs.id, &billing_opts)
        .unwrap();
    assert!(val.valid && val.foreign_keys_ok && val.invariants_ok);

    let merge_rep = repo.apply_changeset(&billing_cs.id, &billing_opts).unwrap();
    assert!(merge_rep.applied);

    // Dispatch outbox side effects ONLY after approved commit!
    let mut sent = Vec::new();
    let outbox_rep = repo
        .dispatch_outbox("main", |eff| {
            sent.push(eff.idempotency_key.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(outbox_rep.dispatched, 1);
    assert_eq!(sent, vec!["billing-q4-summary-acme".to_string()]);

    let sync1 = repl.sync_once().unwrap();
    assert!(sync1.txid > sync0.txid);

    // =========================================================================
    // WORKFLOW 2: 10 AM Accidental Deletion -> Noon Surgical Historical Recovery
    // =========================================================================
    let clean_10am = repo.checkpoint("main", Some("10am-clean")).unwrap();

    // 10:05 AM: Accidental operator mistake deletes customers 6..=10 AND all their railcars (50 rows)!
    {
        let mc = repo.open_branch_conn("main").unwrap();
        mc.execute("PRAGMA foreign_keys = ON;", []).unwrap();
        mc.execute("DELETE FROM invoices WHERE customer_id >= 6", [])
            .unwrap();
        mc.execute("DELETE FROM railcars WHERE customer_id >= 6", [])
            .unwrap();
        mc.execute("DELETE FROM customers WHERE id >= 6", [])
            .unwrap();
    }

    // 10:15 AM - 12:00 PM: Legitimate operations continue!
    {
        let mc = repo.open_branch_conn("main").unwrap();
        mc.execute("PRAGMA foreign_keys = ON;", []).unwrap();
        for rid in 201..=225i64 {
            let cid = ((rid - 1) % 5) + 1;
            mc.execute(
                "INSERT INTO railcars VALUES (?1, ?2, ?3, 1, 200000, 'afternoon-arrival')",
                (rid, cid, format!("CSX-{rid:04}")),
            )
            .unwrap();
        }
        mc.execute(
            "UPDATE railcars SET status = 'released-noon', weight_lbs = 210000 WHERE id <= 10 AND customer_id <= 5",
            [],
        )
        .unwrap();
    }
    repl.sync_once().unwrap();

    // Noon: Run SURGICAL HISTORICAL RECOVERY targeting ONLY `railcars` — with
    // `include_fk_dependencies = true` so the 5 deleted parent customers (6..=10) are
    // transitively restored automatically for FK integrity!
    let rec_rep = repo
        .recover_selective(&RecoverSelectiveRequest {
            from_rev_id: clean_10am.rev_id.clone(),
            target_branch: "main".into(),
            repair_branch_name: Some("repair-noon-railcars".into()),
            tables: vec!["railcars".into()],
            row_pks: BTreeMap::new(),
            include_modified: false,
            include_fk_dependencies: true,
            validate_sql: vec![
                "SELECT 'zero weight' FROM railcars WHERE weight_lbs <= 0 LIMIT 1".into(),
            ],
            ttl_secs: Some(3600),
            actor: Some("sre@rebulk.com".into()),
        })
        .unwrap();

    assert_eq!(rec_rep.rows_recovered, 50);
    assert_eq!(rec_rep.fk_dependencies_recovered, 5);
    assert!(rec_rep.foreign_keys_ok && rec_rep.invariants_ok && rec_rep.source_verify.ok);

    // Live `main` is STILL untouched until explicit approval!
    {
        let mc = repo.open_branch_conn("main").unwrap();
        let cust_cnt: i64 = mc
            .query_row("SELECT COUNT(*) FROM customers", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cust_cnt, 5);
    }

    // Operator reviews & applies the immutable repair changeset!
    let applied = repo
        .apply_changeset(&rec_rep.changeset_id, &LogicalMergeOptions::default())
        .unwrap();
    assert!(applied.applied);

    {
        let mc = repo.open_branch_conn("main").unwrap();
        let cust_cnt: i64 = mc
            .query_row("SELECT COUNT(*) FROM customers", [], |r| r.get(0))
            .unwrap();
        let car_cnt: i64 = mc
            .query_row("SELECT COUNT(*) FROM railcars", [], |r| r.get(0))
            .unwrap();
        let noon_arrivals: i64 = mc
            .query_row(
                "SELECT COUNT(*) FROM railcars WHERE status = 'afternoon-arrival'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let noon_updates: i64 = mc
            .query_row(
                "SELECT COUNT(*) FROM railcars WHERE status = 'released-noon' AND weight_lbs = 210000",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(cust_cnt, 10);
        assert_eq!(car_cnt, 126);
        assert_eq!(noon_arrivals, 25);
        assert_eq!(noon_updates, 5);
    }

    // Stream final repaired state to S3 via live WalReplicator and open via Cloud VFS reader!
    repl.sync_once().unwrap();
    let mut vfs_opts = S3VfsOptions::new(s3_prefix);
    vfs_opts.disk_cache_bytes = 0;
    let vfs_reader = S3SqliteDb::open_with_store(store, vfs_opts).unwrap();
    let rconn = vfs_reader.conn();
    let restored_cars: i64 = rconn
        .query_row("SELECT COUNT(*) FROM railcars", [], |r| r.get(0))
        .unwrap();
    let restored_custs: i64 = rconn
        .query_row("SELECT COUNT(*) FROM customers", [], |r| r.get(0))
        .unwrap();
    let restored_rate: i64 = rconn
        .query_row(
            "SELECT demurrage_cents_per_day FROM billing_rules WHERE id = 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(restored_cars, 126);
    assert_eq!(restored_custs, 10);
    assert_eq!(restored_rate, 7500);
    let _ = std::fs::remove_dir_all(&dir);
}
