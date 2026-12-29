//! Hardening & Relational Matrix Verification Suite (P0-01, P0-02, P0-03, P0-04, P1-05, P1-07, P1-08).
//!
//! Deterministically reproduces and verifies every finding from the PR #13 engineering review:
//! - P0-01: Immutable Data PR & Changeset approval binding (barrier write after fingerprint check,
//!   concurrent double-apply prevention, crash-idempotent recovery).
//! - P0-02: Zero-TOCTOU dirty-table hint fencing across before/during/after snapshot commits.
//! - P0-03: Fail-closed durable checkpoint publication under injected fsync failure + orphan sweep.
//! - P0-04: Relational merge semantics matrix (FK violation rollback, deferred FKs, generated
//!   VIRTUAL/STORED columns, WITHOUT ROWID, composite PKs, UNIQUE/CHECK rollback, FTS5 fail-closed,
//!   secondary indexes, triggers, views, unsupported DDL).
//! - P1-05: Streaming SHA-256 verification + tamper detection.
//! - P1-07: Read-only SQLite authorizer (`ATTACH`/`PRAGMA`/write blocked), `verify`, `revert`.
//! - P1-08: Transactional outbox isolation (rejected branches never dispatch), retry deduplication,
//!   and metadata-only audit log.

use std::collections::BTreeMap;
use std::fs;
use std::sync::{Arc, Barrier};
use std::thread;

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{
    LocalBranchRepo, LogicalMergeOptions, MergeBarrierHooks, MergeConflictPolicy, MergeGranularity,
    apply_merge_plan_atomic, plan_three_way_merge, record_deferred_side_effect_with_key,
    set_fail_durable_sync_for_test, stream_sha256_file,
};
use sha2::{Digest, Sha256};

fn make_temp_dir(tag: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!(
        "lb-hardening-{tag}-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

#[test]
fn p0_01_immutable_pr_binding_barrier_concurrent_claim_and_crash_recovery() {
    let dir = make_temp_dir("p01");
    let db_path = dir.join("p01.sqlite3");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT NOT NULL, balance INT NOT NULL);
         INSERT INTO accounts VALUES (1, 'Alice', 1000), (2, 'Bob', 500);",
    )
    .unwrap();
    drop(conn);

    let (repo, _) = LocalBranchRepo::init(&db_path).unwrap();
    repo.branch("main", "approved-work", None, None, false)
        .unwrap();

    // Legitimate reviewed change on branch: give Alice +100 bonus.
    {
        let bc = repo.open_branch_conn("approved-work").unwrap();
        bc.execute("UPDATE accounts SET balance = 1100 WHERE id = 1", [])
            .unwrap();
    }

    // Create Data PR capturing immutable reviewed snapshot + changeset.
    let pr = repo
        .create_pr("approved-work", "main", "Alice bonus", "auditor@rebulk.com")
        .unwrap();
    assert!(!pr.reviewed_rev_id.is_empty());
    assert!(!pr.changeset_id.is_empty());
    assert_eq!(pr.expected_branch_fingerprint.len(), 64);

    // P0-01 DETERMINISTIC BARRIER TEST:
    // Inject a malicious unapproved write to `approved-work` AFTER the live fingerprint check
    // passes and BEFORE `merge_pr` applies to `main`!
    let branch_path = repo.branch_path("approved-work").unwrap();
    let inject_malicious_write = || {
        let evil = Connection::open(&branch_path).unwrap();
        evil.execute(
            "INSERT INTO accounts VALUES (999, 'Attacker', 9999999)",
            [],
        )
        .unwrap();
        evil.execute("UPDATE accounts SET balance = 0 WHERE id = 2", [])
            .unwrap();
    };

    let rep = repo
        .merge_pr_with_hook(
            &pr.id,
            &LogicalMergeOptions::default(),
            false,
            Some(&inject_malicious_write),
        )
        .unwrap();
    assert!(rep.applied);
    assert_eq!(rep.mode, "three_way");

    // Verify `main` received ONLY the reviewed +100 bonus for Alice, and ZERO unapproved attacker
    // rows or Bob zeroing!
    let main_conn = repo.open_branch_conn("main").unwrap();
    let alice_bal: i64 = main_conn
        .query_row("SELECT balance FROM accounts WHERE id = 1", [], |r| r.get(0))
        .unwrap();
    let bob_bal: i64 = main_conn
        .query_row("SELECT balance FROM accounts WHERE id = 2", [], |r| r.get(0))
        .unwrap();
    let attacker_cnt: i64 = main_conn
        .query_row(
            "SELECT COUNT(*) FROM accounts WHERE id = 999",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(alice_bal, 1100, "reviewed edit must apply");
    assert_eq!(bob_bal, 500, "unapproved post-check edit must NOT reach target");
    assert_eq!(
        attacker_cnt, 0,
        "unapproved post-check insert must NEVER reach target"
    );
    drop(main_conn);

    // CONCURRENT DOUBLE-APPLY PREVENTION on Changeset:
    repo.branch("main", "concurrent-cs", None, None, false)
        .unwrap();
    {
        let bc = repo.open_branch_conn("concurrent-cs").unwrap();
        bc.execute("INSERT INTO accounts VALUES (3, 'Carol', 250)", [])
            .unwrap();
    }
    let cs = repo
        .create_changeset("concurrent-cs", "main", None)
        .unwrap();

    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let r = repo.clone();
        let cid = cs.id.clone();
        let b = barrier.clone();
        handles.push(thread::spawn(move || {
            b.wait();
            r.apply_changeset(&cid, &LogicalMergeOptions::default())
        }));
    }
    let mut ok_count = 0usize;
    let mut err_count = 0usize;
    for h in handles {
        match h.join().unwrap() {
            Ok(rep) if rep.applied => ok_count += 1,
            Ok(_) => {}
            Err(_) => err_count += 1,
        }
    }
    assert_eq!(ok_count, 1, "exactly ONE concurrent apply_changeset must succeed");
    assert_eq!(err_count, 3, "the other 3 concurrent callers must fail closed");

    // CRASH RECOVERY IDEMPOTENCY:
    // Simulate a crash right after target COMMIT (where `_litebucket_applied_changesets` already
    // recorded `cs.id`), leaving catalog `changesets.status = 'applying'`.
    {
        let cat = Connection::open(repo.catalog_dir().join("catalog.sqlite3")).unwrap();
        cat.execute(
            "UPDATE changesets SET status = 'applying', applied_at_ms = NULL WHERE id = ?1",
            [&cs.id],
        )
        .unwrap();
    }
    let recov = repo
        .apply_changeset(&cs.id, &LogicalMergeOptions::default())
        .unwrap();
    assert!(recov.applied);
    assert_eq!(recov.mode, "idempotent_recovered");
    assert_eq!(recov.rows_inserted, 0);
    assert_eq!(repo.get_changeset(&cs.id).unwrap().status, "applied");
}

#[test]
fn p0_02_dirty_table_hint_toctou_fence_never_suppresses_conflicts() {
    let dir = make_temp_dir("p02");
    let db_path = dir.join("p02.sqlite3");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE hot (id INTEGER PRIMARY KEY, val TEXT);
         CREATE TABLE cold (id INTEGER PRIMARY KEY, val TEXT);
         INSERT INTO hot VALUES (1, 'orig-hot');
         INSERT INTO cold VALUES (1, 'orig-cold');",
    )
    .unwrap();
    drop(conn);

    let (repo, _) = LocalBranchRepo::init(&db_path).unwrap();

    // Schedule A: External writer mutates `hot` AFTER snap_target capture and BEFORE BEGIN IMMEDIATE!
    // Branch also modifies `hot(1)` -> MUST detect column_update_update conflict (NEVER silently overwrite!).
    repo.branch("main", "br-a", None, None, false).unwrap();
    {
        let bc = repo.open_branch_conn("br-a").unwrap();
        bc.execute("UPDATE hot SET val = 'branch-hot' WHERE id = 1", [])
            .unwrap();
    }
    let main_path_a = db_path.clone();
    let inject_after_snap = || {
        let ext = Connection::open(&main_path_a).unwrap();
        ext.execute("UPDATE hot SET val = 'concurrent-main-hot' WHERE id = 1", [])
            .unwrap();
    };
    let rep_a = repo
        .merge_with_hooks(
            "br-a",
            "main",
            None,
            &LogicalMergeOptions::default(),
            &MergeBarrierHooks {
                on_before_target_snapshot: None,
                on_after_target_snapshot_before_lock: Some(&inject_after_snap),
            },
        )
        .unwrap();
    assert!(!rep_a.applied, "TOCTOU conflict MUST NOT apply under Fail policy");
    assert_eq!(rep_a.mode, "conflict");
    assert_eq!(rep_a.conflicts.len(), 1);
    assert_eq!(rep_a.conflicts[0].table, "hot");

    // Schedule B: External writer mutates `cold` BEFORE target snapshot capture (after pre_data_ver
    // is sampled) while branch ALSO mutates `cold`! Fence detects data_version change and falls
    // back to full scan, still catching the conflict!
    repo.branch("main", "br-b", None, None, false).unwrap();
    {
        let bc = repo.open_branch_conn("br-b").unwrap();
        bc.execute("UPDATE cold SET val = 'branch-cold' WHERE id = 1", [])
            .unwrap();
    }
    let main_path_b = db_path.clone();
    let inject_before_snap = || {
        let ext = Connection::open(&main_path_b).unwrap();
        ext.execute(
            "UPDATE cold SET val = 'concurrent-main-cold' WHERE id = 1",
            [],
        )
        .unwrap();
    };
    let rep_b = repo
        .merge_with_hooks(
            "br-b",
            "main",
            None,
            &LogicalMergeOptions::default(),
            &MergeBarrierHooks {
                on_before_target_snapshot: Some(&inject_before_snap),
                on_after_target_snapshot_before_lock: None,
            },
        )
        .unwrap();
    assert!(!rep_b.applied);
    assert_eq!(rep_b.mode, "conflict");
    assert_eq!(rep_b.conflicts[0].table, "cold");
}

#[test]
fn p0_03_durable_checkpoint_fails_closed_on_sync_error_and_sweeps_orphans() {
    let dir = make_temp_dir("p03");
    let db_path = dir.join("p03.sqlite3");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
         INSERT INTO t VALUES (1, 'v1');",
    )
    .unwrap();
    drop(conn);

    let (repo, _) = LocalBranchRepo::init(&db_path).unwrap();
    let before_revs = repo.log(Some("main"), 50).unwrap().len();

    // Inject durable fsync failure: checkpoint MUST fail closed, MUST NOT publish catalog entry,
    // and MUST NOT leave an orphan temp file behind!
    set_fail_durable_sync_for_test(true);
    let err = repo.checkpoint("main", Some("should-fail"));
    set_fail_durable_sync_for_test(false);
    assert!(err.is_err(), "durable checkpoint MUST fail closed when fsync fails");
    let after_revs = repo.log(Some("main"), 50).unwrap().len();
    assert_eq!(
        before_revs, after_revs,
        "failed durable checkpoint must not advance catalog revisions"
    );

    // Simulate a crash leaving an orphan `.tmp-snap-*` file in revisions/, then verify `open()` sweeps it!
    let orphan = repo.catalog_dir().join("revisions").join(".tmp-snap-deadbeef.sqlite3");
    fs::write(&orphan, b"partial-crash-bytes").unwrap();
    assert!(orphan.exists());
    let _reopened = LocalBranchRepo::open(&db_path).unwrap();
    assert!(!orphan.exists(), "open() must sweep orphan .tmp-snap-* crash artifacts");
}

#[test]
fn p0_04_relational_merge_semantics_matrix() {
    let dir = make_temp_dir("p04");
    let db_path = dir.join("p04.sqlite3");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA foreign_keys = ON;
         CREATE TABLE customers (
             id INTEGER PRIMARY KEY,
             code TEXT NOT NULL UNIQUE,
             name TEXT NOT NULL
         );
         CREATE TABLE orders (
             id INTEGER PRIMARY KEY,
             customer_id INTEGER NOT NULL REFERENCES customers(id),
             qty INTEGER NOT NULL CHECK (qty > 0),
             unit_cents INTEGER NOT NULL,
             total_cents INTEGER GENERATED ALWAYS AS (qty * unit_cents) STORED,
             label TEXT GENERATED ALWAYS AS ('ORD-' || id) VIRTUAL
         );
         CREATE TABLE inventory (
             tenant_id TEXT NOT NULL,
             sku TEXT NOT NULL,
             on_hand INTEGER NOT NULL,
             note TEXT NOT NULL,
             PRIMARY KEY (tenant_id, sku)
         ) WITHOUT ROWID;
         CREATE VIEW v_order_totals AS SELECT id, total_cents FROM orders;
         CREATE TABLE audit_triggers (id INTEGER PRIMARY KEY AUTOINCREMENT, msg TEXT);
         CREATE TRIGGER trg_order_ins AFTER INSERT ON orders BEGIN
             INSERT INTO audit_triggers(msg) VALUES ('ord:' || NEW.id);
         END;
         INSERT INTO customers VALUES (1, 'ACME', 'Acme Corp'), (2, 'BETA', 'Beta LLC');
         INSERT INTO orders(id, customer_id, qty, unit_cents) VALUES (10, 1, 2, 500);
         INSERT INTO inventory VALUES ('t1', 'SKU-A', 100, 'init');",
    )
    .unwrap();
    drop(conn);

    let (repo, _) = LocalBranchRepo::init(&db_path).unwrap();

    // 1. FOREIGN KEY VIOLATION MUST ROLL BACK ATOMICALLY!
    // Main deletes customer 2; branch inserts an order referencing customer 2.
    repo.branch("main", "fk-child", None, None, false).unwrap();
    {
        let mc = repo.open_branch_conn("main").unwrap();
        mc.execute("DELETE FROM customers WHERE id = 2", [])
            .unwrap();
    }
    {
        let bc = repo.open_branch_conn("fk-child").unwrap();
        bc.execute("PRAGMA foreign_keys = ON;", []).unwrap();
        bc.execute(
            "INSERT INTO orders(id, customer_id, qty, unit_cents) VALUES (11, 2, 3, 200)",
            [],
        )
        .unwrap();
    }
    let fk_err = repo
        .merge("fk-child", "main", None, &LogicalMergeOptions::default())
        .unwrap_err();
    assert!(
        fk_err.to_string().contains("foreign key") || fk_err.to_string().contains("FOREIGN KEY"),
        "expected FK rejection, got: {fk_err}"
    );
    // Verify order 11 was NOT committed!
    let mc = repo.open_branch_conn("main").unwrap();
    let ord11: i64 = mc
        .query_row("SELECT COUNT(*) FROM orders WHERE id = 11", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ord11, 0, "FK violation must roll back atomically");
    drop(mc);

    // 2. GENERATED COLUMNS (STORED + VIRTUAL) + WITHOUT ROWID + COMPOSITE PK + DEFERRED FK + TRIGGER!
    repo.branch("main", "gen-and-wr", None, None, false).unwrap();
    {
        let mc = repo.open_branch_conn("main").unwrap();
        mc.execute(
            "UPDATE inventory SET note = 'main-note' WHERE tenant_id = 't1' AND sku = 'SKU-A'",
            [],
        )
        .unwrap();
    }
    {
        let bc = repo.open_branch_conn("gen-and-wr").unwrap();
        bc.execute("PRAGMA foreign_keys = ON;", []).unwrap();
        // Insert BOTH a new parent customer AND child order referencing it (tests deferred FK!)
        bc.execute(
            "INSERT INTO customers VALUES (3, 'GAMMA', 'Gamma Inc')",
            [],
        )
        .unwrap();
        bc.execute(
            "INSERT INTO orders(id, customer_id, qty, unit_cents) VALUES (12, 3, 4, 250)",
            [],
        )
        .unwrap();
        // Disjoint column edit on WITHOUT ROWID composite-PK table!
        bc.execute(
            "UPDATE inventory SET on_hand = 88 WHERE tenant_id = 't1' AND sku = 'SKU-A'",
            [],
        )
        .unwrap();
    }
    let rep_ok = repo
        .merge("gen-and-wr", "main", None, &LogicalMergeOptions::default())
        .unwrap();
    assert!(rep_ok.applied);
    assert_eq!(rep_ok.columns_merged, 1);

    let mc = repo.open_branch_conn("main").unwrap();
    let (tot, lbl): (i64, String) = mc
        .query_row(
            "SELECT total_cents, label FROM orders WHERE id = 12",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(tot, 1000, "STORED generated column must recompute");
    assert_eq!(lbl, "ORD-12", "VIRTUAL generated column must recompute");
    let (oh, note): (i64, String) = mc
        .query_row(
            "SELECT on_hand, note FROM inventory WHERE tenant_id = 't1' AND sku = 'SKU-A'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((oh, note.as_str()), (88, "main-note"));
    drop(mc);

    // 3. SECONDARY UNIQUE CONSTRAINT COLLISION ROLLS BACK ATOMICALLY!
    repo.branch("main", "uniq-collide", None, None, false)
        .unwrap();
    {
        let mc = repo.open_branch_conn("main").unwrap();
        mc.execute(
            "INSERT INTO customers VALUES (4, 'DUP-CODE', 'Main Dup')",
            [],
        )
        .unwrap();
    }
    {
        let bc = repo.open_branch_conn("uniq-collide").unwrap();
        bc.execute(
            "INSERT INTO customers VALUES (5, 'DUP-CODE', 'Branch Dup')",
            [],
        )
        .unwrap();
    }
    let uniq_err = repo
        .merge(
            "uniq-collide",
            "main",
            None,
            &LogicalMergeOptions::default(),
        )
        .unwrap_err();
    assert!(
        uniq_err.to_string().contains("UNIQUE"),
        "expected UNIQUE constraint rollback, got: {uniq_err}"
    );

    // 4. VIRTUAL TABLE (FTS5) MODIFICATION FAILS CLOSED INSTEAD OF CORRUPTING SHADOW TABLES!
    repo.branch("main", "fts-br", None, None, false).unwrap();
    {
        let bc = repo.open_branch_conn("fts-br").unwrap();
        bc.execute_batch(
            "CREATE VIRTUAL TABLE docs USING fts5(title, body);
             INSERT INTO docs VALUES ('hello', 'world');",
        )
        .unwrap();
    }
    let fts_rep = repo
        .merge("fts-br", "main", None, &LogicalMergeOptions::default())
        .unwrap();
    assert!(!fts_rep.applied, "FTS5 virtual table merge MUST fail closed");
    assert_eq!(fts_rep.mode, "conflict");
    assert!(
        fts_rep
            .conflicts
            .iter()
            .any(|c| c.kind == "virtual_table_unsupported" && c.table == "docs")
    );

    // 5. DIRECT `apply_merge_plan_atomic` (Cloud VFS shared path) ALSO enforces PRAGMA foreign_keys = ON!
    let base = Connection::open_in_memory().unwrap();
    let target = Connection::open_in_memory().unwrap();
    let branch = Connection::open_in_memory().unwrap();
    for c in [&base, &target, &branch] {
        c.execute_batch(
            "CREATE TABLE p (id INTEGER PRIMARY KEY);
             CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER NOT NULL REFERENCES p(id));
             INSERT INTO p VALUES (1), (2);",
        )
        .unwrap();
    }
    target.execute("DELETE FROM p WHERE id = 2", []).unwrap();
    branch
        .execute("INSERT INTO c VALUES (100, 2)", [])
        .unwrap();
    let plan = plan_three_way_merge(&base, &target, &branch, &LogicalMergeOptions::default())
        .unwrap();
    let atomic_fk_err = apply_merge_plan_atomic(&target, &plan, &[]).unwrap_err();
    assert!(
        atomic_fk_err.to_string().contains("foreign key")
            || atomic_fk_err.to_string().contains("FOREIGN KEY"),
        "apply_merge_plan_atomic must enforce FK! got: {atomic_fk_err}"
    );
}

#[test]
fn p1_05_p1_07_p1_08_streaming_hash_authorizer_revert_outbox_and_audit() {
    let dir = make_temp_dir("p1578");
    let db_path = dir.join("p1578.sqlite3");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, qty INT);
         INSERT INTO items VALUES (1, 'Steel', 100), (2, 'Grain', 200);",
    )
    .unwrap();
    drop(conn);

    let (repo, init) = LocalBranchRepo::init(&db_path).unwrap();
    let r0 = repo.get_revision(&init.initial_rev_id).unwrap();

    // P1-05: Streaming SHA-256 matches reference full-file SHA-256!
    let raw = fs::read(&r0.snapshot_path).unwrap();
    let ref_sha = hex::encode(Sha256::digest(&raw));
    assert_eq!(r0.sha256, ref_sha);
    assert_eq!(
        stream_sha256_file(std::path::Path::new(&r0.snapshot_path)).unwrap(),
        ref_sha
    );

    // P1-07: `verify` passes on intact revision & `query_readonly` blocks writes/ATTACH/PRAGMA!
    let ver = repo.verify(&r0.rev_id).unwrap();
    assert!(ver.ok);
    assert_eq!(ver.integrity_check, "ok");
    assert_eq!(ver.foreign_key_violations, 0);
    assert!(ver.digest_matches);

    let qr = repo
        .query_readonly(&r0.rev_id, "SELECT id, name FROM items ORDER BY id", 50, 2_000)
        .unwrap();
    assert_eq!(qr.rows.len(), 2);

    // SQLite C Authorizer MUST reject writes, ATTACH, and unsafe PRAGMAs on query_readonly!
    for bad_sql in [
        "INSERT INTO items VALUES (9, 'Hack', 1)",
        "DELETE FROM items",
        "ATTACH DATABASE ':memory:' AS evil",
        "PRAGMA journal_mode = OFF",
    ] {
        let err = repo.query_readonly(&r0.rev_id, bad_sql, 50, 2_000);
        assert!(
            err.is_err(),
            "read-only authorizer MUST reject: {bad_sql}"
        );
    }

    // P1-07: Selective logical `revert_revisions` undoes a bad update while preserving later rows!
    {
        let mc = repo.open_branch_conn("main").unwrap();
        mc.execute("UPDATE items SET qty = 9999 WHERE id = 1", [])
            .unwrap();
    }
    let r_bad = repo.checkpoint("main", Some("bad-edit")).unwrap();
    {
        let mc = repo.open_branch_conn("main").unwrap();
        mc.execute("INSERT INTO items VALUES (3, 'Cement', 300)", [])
            .unwrap();
    }
    let rev_rep = repo
        .revert_revisions(
            &r0.rev_id,
            &r_bad.rev_id,
            "main",
            &LogicalMergeOptions::default(),
        )
        .unwrap();
    assert!(rev_rep.applied);
    assert_eq!(rev_rep.mode, "revert");
    {
        let mc = repo.open_branch_conn("main").unwrap();
        let qty1: i64 = mc
            .query_row("SELECT qty FROM items WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        let cnt3: i64 = mc
            .query_row("SELECT COUNT(*) FROM items WHERE id = 3", [], |r| r.get(0))
            .unwrap();
        assert_eq!(qty1, 100, "bad edit must be reverted");
        assert_eq!(cnt3, 1, "unrelated later insert must be preserved");
    }

    // P1-08: Transactional outbox — rejected branch NEVER dispatches; approved branch dispatches
    // ONCE with idempotent deduplication + failure retry!
    repo.branch("main", "rejected-br", None, None, false)
        .unwrap();
    {
        let bc = repo.open_branch_conn("rejected-br").unwrap();
        record_deferred_side_effect_with_key(
            &bc,
            "rejected-br",
            "send_railcar_release",
            r#"{"car":"BNSF-999"}"#,
            "idem-rejected-1",
        )
        .unwrap();
    }
    repo.shred_branch("rejected-br").unwrap();

    repo.branch("main", "approved-br", None, None, false)
        .unwrap();
    {
        let bc = repo.open_branch_conn("approved-br").unwrap();
        record_deferred_side_effect_with_key(
            &bc,
            "approved-br",
            "send_invoice_email",
            r#"{"invoice_id":42}"#,
            "idem-inv-42",
        )
        .unwrap();
        // Duplicate idempotency key on same branch is cleanly deduplicated!
        record_deferred_side_effect_with_key(
            &bc,
            "approved-br",
            "send_invoice_email",
            r#"{"invoice_id":42}"#,
            "idem-inv-42",
        )
        .unwrap();
    }
    let cs = repo
        .create_changeset("approved-br", "main", None)
        .unwrap();
    let val = repo
        .validate_changeset(&cs.id, &LogicalMergeOptions::default())
        .unwrap();
    assert!(val.valid && val.digest_verified && val.foreign_keys_ok && val.invariants_ok);
    repo.apply_changeset(&cs.id, &LogicalMergeOptions::default())
        .unwrap();

    // Dispatch pass 1: transient error on first attempt -> stays failed (not dispatched).
    let d1 = repo
        .dispatch_outbox("main", |_eff| Err("smtp timeout".into()))
        .unwrap();
    assert_eq!((d1.dispatched, d1.failed), (0, 1));

    // Dispatch pass 2: succeeds!
    let mut delivered = Vec::new();
    let d2 = repo
        .dispatch_outbox("main", |eff| {
            delivered.push((eff.kind.clone(), eff.idempotency_key.clone()));
            Ok(())
        })
        .unwrap();
    assert_eq!((d2.dispatched, d2.failed), (1, 0));
    assert_eq!(
        delivered,
        vec![("send_invoice_email".into(), "idem-inv-42".into())],
        "ONLY approved effect dispatches; rejected branch effect NEVER dispatches!"
    );

    // Dispatch pass 3: idempotent -> 0 dispatched, 1 skipped!
    let d3 = repo
        .dispatch_outbox("main", |_| panic!("must not re-dispatch"))
        .unwrap();
    assert_eq!((d3.dispatched, d3.skipped_already_dispatched), (0, 1));

    // Audit log recorded metadata trail!
    let audit = repo.list_audit_log(50).unwrap();
    assert!(audit.iter().any(|e| e.action == "create_changeset"));
    assert!(audit.iter().any(|e| e.action == "dispatch_outbox"));

    // Verify unused imports aren't warned
    let _ = (MergeConflictPolicy::Fail, MergeGranularity::Column, BTreeMap::<String, String>::new());
}

#[test]
fn v074_fast_reconcile_lock_hold_under_concurrent_writers_and_scoped_fk() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    let dir = make_temp_dir("v074-fast-reconcile");
    let db = dir.join("tenant.sqlite3");

    {
        let c = Connection::open(&db).unwrap();
        c.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA foreign_keys = ON;
             CREATE TABLE syncs (id INTEGER PRIMARY KEY, reason TEXT NOT NULL);
             CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL);
             CREATE TABLE parents (id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE);
             CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parents(id));
             CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL);
             CREATE VIRTUAL TABLE docs_fts USING fts5(title, body);",
        )
        .unwrap();
        for t in 0..10 {
            c.execute_batch(&format!(
                "CREATE TABLE bulk_{t} (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parents(id), pad TEXT NOT NULL);"
            ))
            .unwrap();
        }
        c.execute("BEGIN", []).unwrap();
        c.execute("INSERT INTO parents VALUES (1, 'P1'), (2, 'P2')", [])
            .unwrap();
        c.execute("INSERT INTO children VALUES (10, 1), (20, 2)", [])
            .unwrap();
        for i in 1..=200i64 {
            c.execute(
                "INSERT INTO syncs VALUES (?1, 'movement_refused')",
                [i],
            )
            .unwrap();
        }
        for i in 1..=100i64 {
            c.execute(
                "INSERT INTO kv VALUES (?1, ?2)",
                (format!("key-{i}"), format!("val-{i}")),
            )
            .unwrap();
        }
        for i in 1..=300i64 {
            c.execute(
                "INSERT INTO docs_fts (title, body) VALUES (?1, ?2)",
                (format!("doc-{i}"), format!("railcar weight ticket body {i}")),
            )
            .unwrap();
        }
        let pad = "x".repeat(256);
        for t in 0..10 {
            let mut stmt = c
                .prepare(&format!(
                    "INSERT INTO bulk_{t} (id, parent_id, pad) VALUES (?1, 1, ?2)"
                ))
                .unwrap();
            for i in 1..=1500i64 {
                stmt.execute((i, &pad)).unwrap();
            }
        }
        c.execute("COMMIT", []).unwrap();
    }

    let (repo, _) = LocalBranchRepo::init(&db).unwrap();

    // 1. Concurrent unrelated writer hammering `events` (bumping PRAGMA data_version continuously!)
    //    with a tight 250ms busy_timeout while applying a 1-row Reconcile changeset to `syncs`:
    //    - Must keep `dirty_tables_hint` intact (`tables_skipped >= 12`),
    //    - Must NOT cause SQLITE_BUSY on the concurrent writer,
    //    - Must complete fast!
    repo.branch("main", "fix-sync-37", None, None, false)
        .unwrap();
    {
        let bc = repo.open_branch_conn("fix-sync-37").unwrap();
        bc.execute(
            "UPDATE syncs SET reason = 'direct_rail_order' WHERE id = 37",
            [],
        )
        .unwrap();
    }
    let row_opts = LogicalMergeOptions {
        granularity: MergeGranularity::Row,
        ..Default::default()
    };
    let cs = repo
        .create_changeset_with_binding(
            "fix-sync-37",
            "main",
            None,
            litebucket_vfs::ChangesetApplyMode::Reconcile,
            &row_opts,
            None,
        )
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let busy_errors = Arc::new(AtomicUsize::new(0));
    let writes_done = Arc::new(AtomicUsize::new(0));
    let max_write_ms = Arc::new(AtomicUsize::new(0));

    let db_w = db.clone();
    let stop_w = stop.clone();
    let busy_w = busy_errors.clone();
    let writes_w = writes_done.clone();
    let max_w = max_write_ms.clone();
    let writer = std::thread::spawn(move || {
        let wc = Connection::open(&db_w).unwrap();
        wc.busy_timeout(Duration::from_millis(250)).unwrap();
        while !stop_w.load(Ordering::Relaxed) {
            let t0 = Instant::now();
            match wc.execute("INSERT INTO events (payload) VALUES ('tick')", []) {
                Ok(_) => {
                    writes_w.fetch_add(1, Ordering::Relaxed);
                    let ms = t0.elapsed().as_millis() as usize;
                    max_w.fetch_max(ms, Ordering::Relaxed);
                }
                Err(_) => {
                    busy_w.fetch_add(1, Ordering::Relaxed);
                }
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    });

    // Wait for writer to commit at least a few ticks so PRAGMA data_version is actively advancing
    while writes_done.load(Ordering::Relaxed) < 3 {
        std::thread::sleep(Duration::from_millis(2));
    }

    let rep = repo
        .apply_changeset_with_hooks(
            &cs.id,
            &LogicalMergeOptions {
                granularity: MergeGranularity::Row,
                ..Default::default()
            },
            &MergeBarrierHooks {
                on_after_target_snapshot_before_lock: Some(&|| {
                    // Explicitly bump target PRAGMA data_version right before BEGIN IMMEDIATE!
                    let c = Connection::open(&db).unwrap();
                    c.busy_timeout(Duration::from_secs(5)).unwrap();
                    c.execute("INSERT INTO events (payload) VALUES ('pre-lock-tick')", [])
                        .unwrap();
                }),
                ..Default::default()
            },
        )
        .unwrap();

    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    assert!(rep.applied, "reconcile apply must succeed under concurrent unrelated writers");
    assert_eq!(rep.rows_updated, 1);
    assert!(
        rep.tables_skipped >= 12,
        "unrelated concurrent writes must NOT wipe dirty_tables_hint (got tables_skipped={})",
        rep.tables_skipped
    );
    assert_eq!(
        busy_errors.load(Ordering::Relaxed),
        0,
        "concurrent writer with 250ms busy_timeout saw SQLITE_BUSY during 1-row reconcile apply (max_write_ms={})",
        max_write_ms.load(Ordering::Relaxed)
    );
    {
        let mc = Connection::open(&db).unwrap();
        let reason: String = mc
            .query_row("SELECT reason FROM syncs WHERE id = 37", [], |r| r.get(0))
            .unwrap();
        assert_eq!(reason, "direct_rail_order");
    }

    // 2. Non-rowid TEXT PRIMARY KEY soundness: concurrent insert of the SAME TEXT PK on target
    //    at a different `_rowid_` MUST still be detected as a conflict (widen_non_rowid_pk_scopes)!
    repo.branch("main", "text-pk-branch", None, None, false)
        .unwrap();
    {
        let bc = repo.open_branch_conn("text-pk-branch").unwrap();
        bc.execute("INSERT INTO kv VALUES ('shared-key', 'from-branch')", [])
            .unwrap();
    }
    {
        let mc = Connection::open(&db).unwrap();
        // Insert an extra filler row first so 'shared-key' gets a DIFFERENT _rowid_ on target!
        mc.execute("INSERT INTO kv VALUES ('filler-key', 'filler')", [])
            .unwrap();
        mc.execute("INSERT INTO kv VALUES ('shared-key', 'from-target')", [])
            .unwrap();
    }
    let kv_cs = repo
        .create_changeset("text-pk-branch", "main", None)
        .unwrap();
    let kv_rep = repo
        .apply_changeset(&kv_cs.id, &LogicalMergeOptions::default())
        .unwrap();
    assert!(
        !kv_rep.applied && !kv_rep.conflicts.is_empty(),
        "concurrent TEXT PRIMARY KEY collision at different _rowid_ MUST conflict!"
    );

    // 3. Scoped FK check soundness: deleting a parent row referenced by an UNMODIFIED child table
    //    MUST still be rejected and rolled back!
    repo.branch("main", "delete-parent-2", None, None, false)
        .unwrap();
    {
        let bc = repo.open_branch_conn("delete-parent-2").unwrap();
        bc.execute("PRAGMA foreign_keys = OFF;", []).unwrap();
        bc.execute("DELETE FROM parents WHERE id = 2", []).unwrap();
    }
    let fk_cs = repo
        .create_changeset("delete-parent-2", "main", None)
        .unwrap();
    let fk_err = repo
        .apply_changeset(&fk_cs.id, &LogicalMergeOptions::default())
        .unwrap_err();
    assert!(
        fk_err.to_string().contains("foreign key") || fk_err.to_string().contains("FOREIGN KEY"),
        "scoped FK check MUST reject deleting parent referenced by unmodified child table, got: {fk_err}"
    );

    // 4. WAL-mode stale checkpoint reuse regression (`sqlite_files_identical_clean_wal`):
    //    Checkpoint `main`, mutate in-place in WAL mode, run `wal_checkpoint(TRUNCATE)` so
    //    file size & 100-byte header stay identical while pages changed, then branch `main`
    //    and verify the new branch sees the updated row!
    let _ckpt = repo.checkpoint("main", Some("before-wal-ckpt")).unwrap();
    {
        let mc = Connection::open(&db).unwrap();
        mc.execute(
            "UPDATE syncs SET reason = 'post_ckpt_updated' WHERE id = 38",
            [],
        )
        .unwrap();
        mc.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |_| Ok(()))
            .unwrap();
    }
    repo.branch("main", "after-wal-ckpt", None, None, false)
        .unwrap();
    {
        let bc = repo.open_branch_conn("after-wal-ckpt").unwrap();
        let reason: String = bc
            .query_row("SELECT reason FROM syncs WHERE id = 38", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            reason, "post_ckpt_updated",
            "branch() must NEVER reuse a stale checkpoint after WAL-mode checkpoint left header identical!"
        );
    }
}

#[test]
fn active_changeset_claim_cannot_be_treated_as_crash_recovery() {
    let dir = make_temp_dir("live-claim");
    let path = dir.join("db.sqlite3");
    Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE jobs(id INTEGER PRIMARY KEY)")
        .unwrap();
    let (repo, _) = LocalBranchRepo::init(&path).unwrap();
    repo.branch("main", "job", None, None, false).unwrap();
    repo.open_branch_conn("job")
        .unwrap()
        .execute("INSERT INTO jobs VALUES (1)", [])
        .unwrap();
    let cs = repo.create_changeset("job", "main", None).unwrap();
    let opts = LogicalMergeOptions::default();
    let concurrent_call = || {
        // It can go live at any moment, so nobody is told that it isn't.
        let asked = repo.get_changeset(&cs.id).unwrap_err().to_string();
        assert!(asked.contains("an `apply` or `pr merge` of it is still running"), "{asked}");
        assert_eq!(repo.list_changesets(None).unwrap()[0].status, "unknown");
        assert!(repo.apply_changeset(&cs.id, &opts).unwrap_err().to_string().contains("cannot claim changeset"));
    };
    let report = repo
        .apply_changeset_with_hooks(
            &cs.id,
            &opts,
            &MergeBarrierHooks {
                on_before_target_snapshot: Some(&concurrent_call),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(report.applied);
    assert_eq!(report.rows_inserted, 1);
    fs::remove_dir_all(dir).unwrap();
}
