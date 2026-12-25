use std::collections::{BTreeMap, BTreeSet};

use litebucket_cas::BlockingObjectStore;
use serde::Serialize;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SnapshotManifest, VfsMutantHooks};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};

const NUM_ACCOUNTS: i64 = 6;
const INITIAL_BALANCE_PER_ACCOUNT: i64 = 10_000;
const INITIAL_TOTAL: i64 = NUM_ACCOUNTS * INITIAL_BALANCE_PER_ACCOUNT;

#[derive(Debug, Clone, Serialize)]
pub struct WorldOutcome {
    pub world: String,
    pub seed: u64,
    pub steps: usize,
    pub trace_digest: String,
    pub violations: Vec<String>,
    pub stats: serde_json::Value,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub trace: Vec<String>,
}

struct SimNode {
    id: String,
    db: Option<S3SqliteDb>,
    frozen: bool,
    partitioned: bool,
    /// When `Some(tag)`, this node has executed `BEGIN IMMEDIATE; UPDATE ...; INSERT tag`
    /// and is paused mid-transaction right before `COMMIT`, forcing real concurrent 412 races!
    in_flight_txn_tag: Option<String>,
}

#[derive(Debug, Clone)]
struct PitrCheckpoint {
    txid: u64,
    expected_total: i64,
    expected_transfers: i64,
    expected_blobs: i64,
}

/// World 1: Deterministic Simulation of Tier 2 (`s3ltx` VFS + bundled SQLite 3.x)
/// Exercises:
/// - Ledger transfers with FOREIGN KEY + CHECK(balance >= 0) + exact money conservation
/// - Deliberate SAVEPOINT / ROLLBACK aborts
/// - Multi-page overflow blobs (12 KB) + bulk DELETE + VACUUM (xTruncate!)
/// - Live schema migrations (ALTER TABLE ADD COLUMN, CREATE/DROP INDEX)
/// - Live snapshot compaction + PITR time-travel verification against recorded checkpoints
/// - SIGKILL + ephemeral wipe, SIGSTOP/SIGCONT zombie freezes, full hibernation wipe
/// - Network partitions, transient S3 503s, and Jepsen ambiguous-outcome PUTs
/// - Tiny LRU cache (16 pages) forcing constant page eviction & Range re-faults
pub fn run_vfs_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    vfs_mutants: VfsMutantHooks,
    keep_trace: bool,
) -> WorldOutcome {
    let mut rng = SimRng::new(seed);
    let mut trace = TraceLog::new(keep_trace);
    let mut violations = Vec::new();

    let s3 = SimulatedS3::new(seed, faults);
    let prefix = "sim/ledger";

    // Bootstrap schema cleanly on node-0 (before turning faults on)
    let saved_faults = faults;
    s3.set_faults(SimFaultConfig {
        error_503_per_mille: 0,
        ambiguous_put_per_mille: 0,
        ..faults
    });
    {
        let mut opts = S3VfsOptions::new(prefix);
        opts.cache_pages = 24;
        opts.mutant_hooks = vfs_mutants;
        let boot_db = S3SqliteDb::open_with_store(s3.node_view("bootstrap", true), opts)
            .expect("bootstrap open");
        boot_db
            .conn()
            .execute_batch(
                "PRAGMA foreign_keys = ON;
                CREATE TABLE accounts (
                    id INTEGER PRIMARY KEY,
                    balance INTEGER NOT NULL CHECK (balance >= 0)
                );
                CREATE TABLE transfers (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tag TEXT NOT NULL UNIQUE,
                    from_id INTEGER NOT NULL REFERENCES accounts(id),
                    to_id INTEGER NOT NULL REFERENCES accounts(id),
                    amount INTEGER NOT NULL CHECK (amount > 0)
                );
                CREATE TABLE blobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tag TEXT NOT NULL UNIQUE,
                    data TEXT NOT NULL
                );",
            )
            .expect("bootstrap schema");
        boot_db.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
        for acct in 1..=NUM_ACCOUNTS {
            boot_db
                .conn()
                .execute(
                    "INSERT INTO accounts (id, balance) VALUES (?1, ?2)",
                    (acct, INITIAL_BALANCE_PER_ACCOUNT),
                )
                .unwrap();
        }
        boot_db.conn().execute_batch("COMMIT").unwrap();
        trace.record(format!("bootstrap txid={}", boot_db.current_txid()));
    }
    s3.set_faults(saved_faults);

    let num_nodes = 3 + rng.gen_range(2); // 3 or 4 nodes
    let mut nodes: Vec<SimNode> = (0..num_nodes)
        .map(|i| {
            let id = format!("node-{i}");
            let mut opts = S3VfsOptions::new(prefix);
            opts.cache_pages = 16; // Tiny LRU cache -> constant eviction & Range faulting!
            opts.mutant_hooks = vfs_mutants;
            let db = S3SqliteDb::open_with_store(s3.node_view(&id, true), opts).ok();
            SimNode {
                id,
                db,
                frozen: false,
                partitioned: false,
                in_flight_txn_tag: None,
            }
        })
        .collect();

    // Reference oracle sets
    let mut acked_transfers: BTreeSet<String> = BTreeSet::new();
    let mut rolled_back_transfers: BTreeSet<String> = BTreeSet::new();
    let mut pitr_checkpoints: Vec<PitrCheckpoint> = Vec::new();
    let mut schema_col_added = false;
    let mut idx_created = false;
    let mut op_seq = 0u64;
    let mut kills = 0u64;
    let mut freezes = 0u64;
    let mut hibernations = 0u64;
    let mut vacuums = 0u64;
    let mut compactions = 0u64;
    let mut migrations = 0u64;
    let mut zombie_fences = 0u64;
    let mut interleaved_races = 0u64;
    let mut highest_manifest_txid = 0u64;

    for step in 0..steps {
        let idx = rng.gen_range(nodes.len());
        let action = rng.gen_range(100);

        // Respawn dead node occasionally
        if nodes[idx].db.is_none() {
            if action < 60 {
                let mut opts = S3VfsOptions::new(prefix);
                opts.cache_pages = 16;
                opts.mutant_hooks = vfs_mutants;
                match S3SqliteDb::open_with_store(s3.node_view(&nodes[idx].id, true), opts) {
                    Ok(db) => {
                        trace.record(format!("step={step} respawn {} txid={}", nodes[idx].id, db.current_txid()));
                        nodes[idx].db = Some(db);
                        nodes[idx].frozen = false;
                        nodes[idx].in_flight_txn_tag = None;
                    }
                    Err(e) => {
                        trace.record(format!("step={step} respawn_err {} {e}", nodes[idx].id));
                    }
                }
            }
            continue;
        }

        // If node has a paused mid-transaction (Phase 1 already ran): execute Phase 2 (`COMMIT`)!
        if let Some(tag) = nodes[idx].in_flight_txn_tag.take() {
            let node_id = nodes[idx].id.clone();
            let db = nodes[idx].db.as_mut().unwrap();
            let pre_txid = db.current_txid();
            let oracle_head = S3SqliteDb::open_with_store(s3.oracle_view(), S3VfsOptions::new(prefix))
                .map(|d| d.current_txid())
                .unwrap_or(0);
            interleaved_races += 1;
            match db.conn().execute_batch("COMMIT") {
                Ok(()) => {
                    if pre_txid < oracle_head {
                        violations.push(format!(
                            "INTERLEAVED_STALE_COMMIT_SUCCEEDED step={step} node={node_id} stale={pre_txid} head={oracle_head}"
                        ));
                    }
                    acked_transfers.insert(tag.clone());
                    trace.record(format!("step={step} interleaved_commit_ok {node_id} tag={tag} txid={}", db.current_txid()));
                }
                Err(_) => {
                    let _ = db.conn().execute_batch("ROLLBACK");
                    let was_fenced = db.was_fenced();
                    if was_fenced {
                        zombie_fences += 1;
                        rolled_back_transfers.insert(tag.clone());
                    }
                    // Always catch up after a clean 412 fence and verify the rejected tag is NOT visible locally!
                    if db.catch_up().is_ok() && was_fenced {
                        let phantom: i64 = db
                            .conn()
                            .query_row("SELECT COUNT(*) FROM transfers WHERE tag = ?1", [&tag], |r| r.get(0))
                            .unwrap_or(0);
                        if phantom > 0 {
                            violations.push(format!(
                                "DIRTY_PAGE_LEAKED_AFTER_FENCE step={step} node={node_id} tag={tag}"
                            ));
                        }
                    }
                    trace.record(format!("step={step} interleaved_commit_fenced {node_id} tag={tag} fenced={was_fenced}"));
                }
            }
            continue;
        }

        // If node is frozen (SIGSTOP zombie): wake it up (SIGCONT) and attempt a stale-txid atomic transfer!
        if nodes[idx].frozen {
            if action < 40 {
                nodes[idx].frozen = false;
                op_seq += 1;
                let tag = format!("sigcont-{seed}-{op_seq}");
                let node_id = nodes[idx].id.clone();
                let db = nodes[idx].db.as_mut().unwrap();
                let stale_txid = db.current_txid();
                let oracle_head = S3SqliteDb::open_with_store(s3.oracle_view(), S3VfsOptions::new(prefix))
                    .map(|d| d.current_txid())
                    .unwrap_or(0);
                // Deliberately attempt an atomic write WITHOUT catching up first (real SIGCONT zombie!)
                let res = (|| -> rusqlite::Result<()> {
                    db.conn().execute_batch("BEGIN IMMEDIATE")?;
                    db.conn().execute("UPDATE accounts SET balance = balance - 1 WHERE id = 1", [])?;
                    db.conn().execute("UPDATE accounts SET balance = balance + 1 WHERE id = 2", [])?;
                    db.conn().execute(
                        "INSERT INTO transfers (tag, from_id, to_id, amount) VALUES (?1, 1, 2, 1)",
                        [&tag],
                    )?;
                    db.conn().execute_batch("COMMIT")
                })();
                match res {
                    Ok(()) => {
                        if stale_txid < oracle_head {
                            violations.push(format!(
                                "SIGCONT_ZOMBIE_COMMITTED_STALE step={step} node={node_id} stale={stale_txid} head={oracle_head}"
                            ));
                        }
                        acked_transfers.insert(tag.clone());
                        trace.record(format!("step={step} sigcont_ok {node_id} txid={}", db.current_txid()));
                    }
                    Err(_) => {
                        let _ = db.conn().execute_batch("ROLLBACK");
                        if db.was_fenced() {
                            zombie_fences += 1;
                            rolled_back_transfers.insert(tag.clone());
                        }
                        trace.record(format!(
                            "step={step} sigcont_fenced {node_id} stale={stale_txid} head={oracle_head} fenced={}",
                            db.was_fenced()
                        ));
                    }
                }
            }
            continue;
        }

        // Clean atomic operations
        match action {
            // 0..25: Double-entry ledger transfer (conservation-preserving!)
            0..=24 => {
                op_seq += 1;
                let tag = format!("tx-{seed}-{op_seq}");
                let from = rng.gen_range_i64(1, NUM_ACCOUNTS + 1);
                let mut to = rng.gen_range_i64(1, NUM_ACCOUNTS + 1);
                if to == from {
                    to = (from % NUM_ACCOUNTS) + 1;
                }
                let amount = rng.gen_range_i64(1, 250);
                let node_id = nodes[idx].id.clone();
                let db = nodes[idx].db.as_mut().unwrap();
                let tag_c = tag.clone();
                let r = db.write_with_retry(4, move |c| {
                    c.execute_batch("PRAGMA foreign_keys = ON;")?;
                    let bal: i64 = c.query_row(
                        "SELECT balance FROM accounts WHERE id = ?1",
                        [from],
                        |r| r.get(0),
                    )?;
                    if bal < amount {
                        return Ok(false);
                    }
                    c.execute(
                        "UPDATE accounts SET balance = balance - ?1 WHERE id = ?2",
                        (amount, from),
                    )?;
                    c.execute(
                        "UPDATE accounts SET balance = balance + ?1 WHERE id = ?2",
                        (amount, to),
                    )?;
                    c.execute(
                        "INSERT INTO transfers (tag, from_id, to_id, amount) VALUES (?1, ?2, ?3, ?4)",
                        (&tag_c, from, to, amount),
                    )?;
                    Ok(true)
                });
                match r {
                    Ok(true) => {
                        acked_transfers.insert(tag.clone());
                        trace.record(format!(
                            "step={step} transfer_ok {node_id} tag={tag} txid={}",
                            db.current_txid()
                        ));
                    }
                    Ok(false) => {
                        trace.record(format!("step={step} transfer_insufficient {node_id}"));
                    }
                    Err(e) => {
                        trace.record(format!("step={step} transfer_err {node_id} {e}"));
                    }
                }
            }

            // 25..38: Phase 1 of an INTERLEAVED mid-transaction transfer (pauses right before COMMIT!)
            25..=37 => {
                op_seq += 1;
                let tag = format!("interleaved-{seed}-{op_seq}");
                let from = rng.gen_range_i64(1, NUM_ACCOUNTS + 1);
                let to = (from % NUM_ACCOUNTS) + 1;
                let amount = rng.gen_range_i64(1, 50);
                let node_id = nodes[idx].id.clone();
                let db = nodes[idx].db.as_mut().unwrap();
                if db.catch_up().is_ok() {
                    let begin_res = (|| -> rusqlite::Result<bool> {
                        db.conn().execute_batch("BEGIN IMMEDIATE")?;
                        let bal: i64 = db.conn().query_row(
                            "SELECT balance FROM accounts WHERE id = ?1",
                            [from],
                            |r| r.get(0),
                        )?;
                        if bal < amount {
                            db.conn().execute_batch("ROLLBACK")?;
                            return Ok(false);
                        }
                        db.conn().execute("UPDATE accounts SET balance = balance - ?1 WHERE id = ?2", (amount, from))?;
                        db.conn().execute("UPDATE accounts SET balance = balance + ?1 WHERE id = ?2", (amount, to))?;
                        db.conn().execute(
                            "INSERT INTO transfers (tag, from_id, to_id, amount) VALUES (?1, ?2, ?3, ?4)",
                            (&tag, from, to, amount),
                        )?;
                        Ok(true)
                    })();
                    if matches!(begin_res, Ok(true)) {
                        let cur_txid = db.current_txid();
                        nodes[idx].in_flight_txn_tag = Some(tag.clone());
                        trace.record(format!("step={step} interleaved_begin {node_id} tag={tag} txid={cur_txid}"));
                    } else {
                        let _ = db.conn().execute_batch("ROLLBACK");
                    }
                }
            }

            // 38..47: Deliberate SAVEPOINT + ROLLBACK (must NEVER leak into S3 or DB!)
            38..=46 => {
                op_seq += 1;
                let bad_tag = format!("rollback-{seed}-{op_seq}");
                let node_id = nodes[idx].id.clone();
                let db = nodes[idx].db.as_mut().unwrap();
                let res = (|| -> rusqlite::Result<()> {
                    db.conn().execute_batch("BEGIN IMMEDIATE")?;
                    db.conn().execute(
                        "UPDATE accounts SET balance = balance - 500 WHERE id = 1",
                        [],
                    )?;
                    db.conn().execute(
                        "INSERT INTO transfers (tag, from_id, to_id, amount) VALUES (?1, 1, 2, 500)",
                        [&bad_tag],
                    )?;
                    db.conn().execute_batch("ROLLBACK")?;
                    Ok(())
                })();
                if res.is_ok() {
                    rolled_back_transfers.insert(bad_tag.clone());
                } else {
                    let _ = db.conn().execute_batch("ROLLBACK");
                }
                trace.record(format!("step={step} rollback {node_id} tag={bad_tag}"));
            }

            // 47..56: Large multi-page overflow blob insert (12 KB -> B-tree splits!)
            47..=55 => {
                op_seq += 1;
                let tag = format!("blob-{seed}-{op_seq}");
                let payload = "B".repeat(12_000);
                let node_id = nodes[idx].id.clone();
                let db = nodes[idx].db.as_mut().unwrap();
                let tag_c = tag.clone();
                let r = db.write_with_retry(3, move |c| {
                    c.execute(
                        "INSERT OR IGNORE INTO blobs (tag, data) VALUES (?1, ?2)",
                        (&tag_c, &payload),
                    )?;
                    Ok(())
                });
                trace.record(format!(
                    "step={step} blob {node_id} ok={} txid={}",
                    r.is_ok(),
                    db.current_txid()
                ));
            }

            // 56..62: Bulk DELETE old blobs + VACUUM (exercises xTruncate page shrinking!)
            56..=61 => {
                let node_id = nodes[idx].id.clone();
                let db = nodes[idx].db.as_mut().unwrap();
                let del_r = db.write_with_retry(3, |c| {
                    c.execute(
                        "DELETE FROM blobs WHERE id IN (SELECT id FROM blobs ORDER BY id ASC LIMIT 2)",
                        [],
                    )?;
                    Ok(())
                });
                if del_r.is_ok() && rng.chance(1, 2) {
                    // VACUUM must run outside a transaction; triggers full rewrite + xTruncate!
                    let _ = db.catch_up();
                    let vr = db.conn().execute_batch("VACUUM;");
                    if vr.is_ok() {
                        vacuums += 1;
                    }
                    trace.record(format!(
                        "step={step} vacuum {node_id} ok={} txid={}",
                        vr.is_ok(),
                        db.current_txid()
                    ));
                }
            }

            // 62..67: Live schema migration (ALTER TABLE ADD COLUMN or CREATE/DROP INDEX)
            62..=66 => {
                let node_id = nodes[idx].id.clone();
                let db = nodes[idx].db.as_mut().unwrap();
                if !schema_col_added {
                    let r = db.write_with_retry(3, |c| {
                        c.execute_batch(
                            "ALTER TABLE accounts ADD COLUMN note TEXT NOT NULL DEFAULT 'v2';",
                        )?;
                        Ok(())
                    });
                    if r.is_ok() {
                        schema_col_added = true;
                        migrations += 1;
                    }
                    trace.record(format!("step={step} migrate_col {node_id} ok={}", r.is_ok()));
                } else if !idx_created {
                    let r = db.write_with_retry(3, |c| {
                        c.execute_batch(
                            "CREATE INDEX IF NOT EXISTS idx_transfers_from ON transfers(from_id);",
                        )?;
                        Ok(())
                    });
                    if r.is_ok() {
                        idx_created = true;
                        migrations += 1;
                    }
                    trace.record(format!("step={step} migrate_idx {node_id} ok={}", r.is_ok()));
                } else {
                    let r = db.write_with_retry(3, |c| {
                        c.execute_batch("DROP INDEX IF EXISTS idx_transfers_from;")?;
                        Ok(())
                    });
                    if r.is_ok() {
                        idx_created = false;
                        migrations += 1;
                    }
                    trace.record(format!("step={step} drop_idx {node_id} ok={}", r.is_ok()));
                }
            }

            // 67..74: Catch up + inline read conservation check (catches stale cache mutants!)
            67..=73 => {
                let node_id = nodes[idx].id.clone();
                let db = nodes[idx].db.as_mut().unwrap();
                if db.catch_up().is_ok()
                    && let Ok(sum) =
                        db.conn()
                            .query_row("SELECT SUM(balance) FROM accounts", [], |r| r.get::<_, i64>(0))
                        && sum != INITIAL_TOTAL {
                            violations.push(format!(
                                "CONSERVATION_READ_MISMATCH step={step} node={node_id} sum={sum} expected={INITIAL_TOTAL}"
                            ));
                        }
                trace.record(format!("step={step} read_check {node_id}"));
            }

            // 74..80: SIGKILL node + wipe ephemeral state!
            74..=79 => {
                let node_id = nodes[idx].id.clone();
                if let Some(uncommitted) = nodes[idx].in_flight_txn_tag.take() {
                    rolled_back_transfers.insert(uncommitted);
                }
                nodes[idx].db = None;
                nodes[idx].frozen = false;
                kills += 1;
                trace.record(format!("step={step} sigkill {node_id}"));
            }

            // 80..86: SIGSTOP zombie freeze + wake another zombie later to attempt stale write!
            80..=85 => {
                // Freeze this node OR do an immediate stale-txid zombie write test if behind head
                let node_id = nodes[idx].id.clone();
                let db = nodes[idx].db.as_mut().unwrap();
                let my_txid = db.current_txid();
                // Peek oracle head txid
                let oracle_head = {
                    let o = S3SqliteDb::open_with_store(s3.oracle_view(), S3VfsOptions::new(prefix));
                    o.map(|d| d.current_txid()).unwrap_or(0)
                };
                if my_txid < oracle_head {
                    // Attempt a stale write WITHOUT catching up! Must be fenced by 412!
                    op_seq += 1;
                    let ztag = format!("zombie-fenced-{seed}-{op_seq}");
                    let zres = (|| -> rusqlite::Result<()> {
                        db.conn().execute_batch("BEGIN IMMEDIATE")?;
                        db.conn().execute("UPDATE accounts SET balance = balance - 1 WHERE id = 1", [])?;
                        db.conn().execute("UPDATE accounts SET balance = balance + 1 WHERE id = 2", [])?;
                        db.conn().execute(
                            "INSERT INTO transfers (tag, from_id, to_id, amount) VALUES (?1, 1, 2, 1)",
                            [&ztag],
                        )?;
                        db.conn().execute_batch("COMMIT")
                    })();
                    if zres.is_ok() {
                        violations.push(format!(
                            "ZOMBIE_COMMIT_SUCCEEDED step={step} node={node_id} stale_txid={my_txid} oracle_head={oracle_head}"
                        ));
                    } else {
                        let _ = db.conn().execute_batch("ROLLBACK");
                        if db.was_fenced() {
                            zombie_fences += 1;
                            rolled_back_transfers.insert(ztag.clone());
                        }
                    }
                    trace.record(format!(
                        "step={step} zombie_attempt {node_id} stale={my_txid} head={oracle_head} fenced={}",
                        db.was_fenced()
                    ));
                } else {
                    nodes[idx].frozen = true;
                    freezes += 1;
                    trace.record(format!("step={step} sigstop {node_id} txid={my_txid}"));
                }
            }

            // 86..90: Toggle per-node S3 network partition
            86..=89 => {
                nodes[idx].partitioned = !nodes[idx].partitioned;
                s3.set_partitioned(&nodes[idx].id, nodes[idx].partitioned);
                trace.record(format!(
                    "step={step} partition {}={}",
                    nodes[idx].id, nodes[idx].partitioned
                ));
            }

            // 90..96: Snapshot compaction (including deliberate stale-node compaction race!) + PITR checkpoint
            90..=95 => {
                // First compaction catches up so `highest_manifest_txid` advances; subsequent
                // compactions intentionally pick a stale node when available to stress manifest CAS!
                let target_idx = if highest_manifest_txid > 0 {
                    nodes
                        .iter()
                        .position(|n| {
                            !n.frozen
                                && !n.partitioned
                                && n.db
                                    .as_ref()
                                    .map(|d| d.current_txid() > 0 && d.current_txid() < highest_manifest_txid)
                                    .unwrap_or(false)
                        })
                        .unwrap_or(idx)
                } else {
                    idx
                };
                let node_id = nodes[target_idx].id.clone();
                let db = nodes[target_idx].db.as_mut().unwrap();
                if highest_manifest_txid == 0 || rng.chance(1, 4) {
                    let _ = db.catch_up();
                }
                if let Ok(m) = db.compact() {
                    compactions += 1;
                    // Check manifest monotonicity directly on the clean oracle S3 view!
                    if let Ok(obj) = s3.oracle_view().get_object(&format!("{prefix}/manifest.json"))
                        && let Ok(stored) = serde_json::from_slice::<SnapshotManifest>(&obj.body) {
                            if stored.snapshot_txid < highest_manifest_txid {
                                violations.push(format!(
                                    "MANIFEST_REGRESSION step={step} node={node_id} stored={} prev_highest={highest_manifest_txid}",
                                    stored.snapshot_txid
                                ));
                            } else {
                                highest_manifest_txid = stored.snapshot_txid;
                            }
                        }
                    trace.record(format!(
                        "step={step} compact {node_id} snap_txid={}",
                        m.snapshot_txid
                    ));
                }
                if pitr_checkpoints.len() < 4
                    && let Ok(oracle) =
                        S3SqliteDb::open_with_store(s3.oracle_view(), S3VfsOptions::new(prefix))
                    {
                        let txid = oracle.current_txid();
                        let total: i64 = oracle
                            .conn()
                            .query_row("SELECT SUM(balance) FROM accounts", [], |r| r.get(0))
                            .unwrap_or(-1);
                        let tcnt: i64 = oracle
                            .conn()
                            .query_row("SELECT COUNT(*) FROM transfers", [], |r| r.get(0))
                            .unwrap_or(-1);
                        let bcnt: i64 = oracle
                            .conn()
                            .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
                            .unwrap_or(-1);
                        pitr_checkpoints.push(PitrCheckpoint {
                            txid,
                            expected_total: total,
                            expected_transfers: tcnt,
                            expected_blobs: bcnt,
                        });
                    }
            }

            // 95..100: Full Cluster Hibernation Wipe (kill ALL nodes, clear partitions, wake cold node!)
            _ => {
                for n in &mut nodes {
                    if let Some(uncommitted) = n.in_flight_txn_tag.take() {
                        rolled_back_transfers.insert(uncommitted);
                    }
                    n.db = None;
                    n.frozen = false;
                    n.partitioned = false;
                }
                s3.clear_all_partitions();
                hibernations += 1;
                trace.record(format!("step={step} full_hibernation_wipe"));
            }
        }
    }

    // Any node still holding an uncommitted interleaved txn at end of run must roll back cleanly
    for n in &mut nodes {
        if let Some(uncommitted) = n.in_flight_txn_tag.take() {
            if let Some(ref mut db) = n.db {
                let _ = db.conn().execute_batch("ROLLBACK");
            }
            rolled_back_transfers.insert(uncommitted);
        }
    }

    // Remove the dead-code bug check in frozen wake: unfreeze all nodes cleanly before end-of-run checks
    s3.clear_all_partitions();

    // =========================================================================
    // END-OF-RUN INVARIANT SUITE ON FRESH COLD-BOOTED EPHEMERAL ORACLE HANDLE
    // =========================================================================
    let oracle_res = S3SqliteDb::open_with_store(s3.oracle_view(), S3VfsOptions::new(prefix));
    match oracle_res {
        Err(e) => {
            violations.push(format!("ORACLE_OPEN_FAILED: {e}"));
        }
        Ok(oracle) => {
            // 1. SQLite structural integrity_check
            match oracle
                .conn()
                .query_row("PRAGMA integrity_check;", [], |r| r.get::<_, String>(0))
            {
                Ok(ref s) if s == "ok" => {}
                Ok(bad) => violations.push(format!("INTEGRITY_CHECK_FAILED: {bad}")),
                Err(e) => violations.push(format!("INTEGRITY_CHECK_ERR: {e}")),
            }

            // 2. Foreign key integrity check
            if let Ok(mut stmt) = oracle.conn().prepare("PRAGMA foreign_key_check;") {
                let fk_rows = stmt.query_map([], |_| Ok(())).map(|it| it.count()).unwrap_or(0);
                if fk_rows > 0 {
                    violations.push(format!("FOREIGN_KEY_VIOLATIONS: {fk_rows}"));
                }
            }

            // 3. Exact money conservation across all accounts
            match oracle
                .conn()
                .query_row("SELECT SUM(balance) FROM accounts", [], |r| r.get::<_, i64>(0))
            {
                Ok(sum) if sum == INITIAL_TOTAL => {}
                Ok(sum) => violations.push(format!(
                    "CONSERVATION_VIOLATED: sum={sum} expected={INITIAL_TOTAL}"
                )),
                Err(e) => violations.push(format!("CONSERVATION_QUERY_ERR: {e}")),
            }

            // 4. Zero lost acknowledged writes & zero leaked rolled-back/fenced writes
            let mut present_tags: BTreeSet<String> = BTreeSet::new();
            if let Ok(mut stmt) = oracle.conn().prepare("SELECT tag FROM transfers")
                && let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
                    for tag in rows.flatten() {
                        present_tags.insert(tag);
                    }
                }
            for tag in &acked_transfers {
                if !present_tags.contains(tag) {
                    violations.push(format!("LOST_ACKNOWLEDGED_WRITE: {tag}"));
                }
            }
            for tag in &rolled_back_transfers {
                if present_tags.contains(tag) {
                    violations.push(format!("PHANTOM_ROLLED_BACK_WRITE: {tag}"));
                }
            }

            // 5. Gapless, full-CRC64-verified LTX chain in S3
            if let Err(e) = oracle.verify_ltx_chain() {
                violations.push(format!("LTX_CHAIN_CORRUPT: {e}"));
            }

            // 6. PITR time-travel historical oracle verification
            for cp in &pitr_checkpoints {
                let mut pitr_opts = S3VfsOptions::new(prefix);
                pitr_opts.pin_txid = Some(cp.txid);
                match S3SqliteDb::open_with_store(s3.oracle_view(), pitr_opts) {
                    Ok(pitr) => {
                        let sum: i64 = pitr
                            .conn()
                            .query_row("SELECT SUM(balance) FROM accounts", [], |r| r.get(0))
                            .unwrap_or(-1);
                        let tcnt: i64 = pitr
                            .conn()
                            .query_row("SELECT COUNT(*) FROM transfers", [], |r| r.get(0))
                            .unwrap_or(-1);
                        let bcnt: i64 = pitr
                            .conn()
                            .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
                            .unwrap_or(-1);
                        if sum != cp.expected_total
                            || tcnt != cp.expected_transfers
                            || bcnt != cp.expected_blobs
                        {
                            violations.push(format!(
                                "PITR_MISMATCH txid={}: got (sum={sum}, transfers={tcnt}, blobs={bcnt}) expected ({}, {}, {})",
                                cp.txid, cp.expected_total, cp.expected_transfers, cp.expected_blobs
                            ));
                        }
                    }
                    Err(e) => violations.push(format!("PITR_OPEN_ERR txid={}: {e}", cp.txid)),
                }
            }

            // 7. Verify all still-alive nodes catch up cleanly & agree with oracle (catches stale cache!)
            let oracle_bal: BTreeMap<i64, i64> = {
                let mut m = BTreeMap::new();
                if let Ok(mut stmt) = oracle.conn().prepare("SELECT id, balance FROM accounts")
                    && let Ok(rows) = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))) {
                        for pair in rows.flatten() {
                            m.insert(pair.0, pair.1);
                        }
                    }
                m
            };
            s3.set_faults(SimFaultConfig {
                error_503_per_mille: 0,
                ambiguous_put_per_mille: 0,
                ..faults
            });
            for n in &mut nodes {
                if let Some(ref mut db) = n.db
                    && db.catch_up().is_ok() {
                        let mut node_bal = BTreeMap::new();
                        if let Ok(mut stmt) = db.conn().prepare("SELECT id, balance FROM accounts")
                            && let Ok(rows) = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))) {
                                for pair in rows.flatten() {
                                    node_bal.insert(pair.0, pair.1);
                                }
                            }
                        if node_bal != oracle_bal {
                            violations.push(format!(
                                "STALE_NODE_CACHE_DIVERGENCE node={} got={node_bal:?} oracle={oracle_bal:?}",
                                n.id
                            ));
                        }
                    }
            }
        }
    }

    reader_during_catch_up(seed, vfs_mutants.skip_catch_up_gate, &mut violations);

    let s3_stats = s3.stats();
    WorldOutcome {
        world: "vfs".into(),
        seed,
        steps,
        trace_digest: trace.digest_hex(),
        violations,
        stats: serde_json::json!({
            "acked_transfers": acked_transfers.len(),
            "rolled_back_checked": rolled_back_transfers.len(),
            "pitr_checkpoints_verified": pitr_checkpoints.len(),
            "kills": kills,
            "freezes": freezes,
            "hibernations": hibernations,
            "vacuums": vacuums,
            "compactions": compactions,
            "migrations": migrations,
            "zombie_fences": zombie_fences,
            "interleaved_races": interleaved_races,
            "highest_manifest_txid": highest_manifest_txid,
            "s3_412s": s3_stats.precondition_failures,
            "injected_503s": s3_stats.injected_503s,
            "injected_ambiguous_puts": s3_stats.injected_ambiguous_puts,
            "injected_partitions": s3_stats.injected_partition_blocks,
        }),
        trace: trace.lines,
    }
}

/// A pooled connection starts a read transaction while `catch_up` waits for its LIST, and a peer has
/// committed in between. The catch-up holds no lock during the LIST, so only its gate keeps the
/// reader from starting on the old version and finishing on the new one.
fn reader_during_catch_up(seed: u64, skip_catch_up_gate: bool, violations: &mut Vec<String>) {
    let s3 = SimulatedS3::new(seed, SimFaultConfig::default());
    let open = |node: &str| {
        let mut opts = S3VfsOptions::new("sim/gate");
        opts.auto_refresh_on_lock = false;
        opts.mutant_hooks.skip_catch_up_gate = skip_catch_up_gate;
        S3SqliteDb::open_with_store(s3.node_view(node, node == "reader"), opts).expect("gate open")
    };
    let peer = open("peer");
    peer.conn()
        .execute_batch(
            "CREATE TABLE a (v INTEGER); CREATE TABLE b (v INTEGER);
             INSERT INTO a VALUES (0); INSERT INTO b VALUES (0);",
        )
        .expect("gate schema");
    let mut db = open("reader");
    let pooled = db.open_pooled_conn().expect("gate pooled conn");
    let commits = 1 + (seed % 3) as i64;
    for v in 1..=commits {
        peer.conn()
            .execute_batch(&format!("BEGIN; UPDATE a SET v = {v}; UPDATE b SET v = {v}; COMMIT;"))
            .expect("gate peer commit");
    }

    s3.arm_list_pause();
    let (read_a, a_was_read) = std::sync::mpsc::channel();
    let (go_on, may_go_on) = std::sync::mpsc::channel();
    let (caught_up, seen) = std::thread::scope(|scope| {
        let catch_up = scope.spawn(|| db.catch_up());
        s3.wait_ltx_put_entered();
        let reader = scope.spawn(move || -> Result<(i64, i64), rusqlite::Error> {
            pooled.execute_batch("BEGIN")?;
            let a = pooled.query_row("SELECT v FROM a", [], |r| r.get(0));
            let _ = read_a.send(());
            let _ = may_go_on.recv();
            let b = pooled.query_row("SELECT v FROM b", [], |r| r.get(0));
            pooled.execute_batch("COMMIT")?;
            Ok((a?, b?))
        });
        // Times out unless the reader got in, which it must not.
        let _ = a_was_read.recv_timeout(std::time::Duration::from_millis(20));
        s3.release_ltx_put_pause();
        let caught_up = catch_up.join().expect("catch-up thread panicked");
        let _ = go_on.send(());
        (caught_up, reader.join().expect("reader thread panicked"))
    });
    if let Err(e) = caught_up {
        violations.push(format!("GATE_CATCH_UP_FAILED: {e}"));
    }
    match seen {
        Ok((a, b)) if a == b && a == commits => {}
        other => violations.push(format!(
            "READER_SAW_INDEX_SWAP: expected ({commits}, {commits}), got {other:?}"
        )),
    }
}
