use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use litebucket_cas::BlockingObjectStore;
use litebucket_vfs::rusqlite;
use litebucket_vfs::{
    WalReplicator, WalReplicatorConfig, WalReplicatorMutantHooks,
    prepare_restored_db_for_incremental_sync, pull_sqlite_file_with_store_opts,
    simulate_a_file_clock_that_stands_still, wal_pos_path_for,
};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

fn read_all_rows(path: &std::path::Path) -> Result<BTreeMap<i64, String>, String> {
    let conn = rusqlite::Connection::open(path).map_err(|e| format!("open failed: {e}"))?;
    let mut stmt = conn
        .prepare("SELECT id, val FROM kv ORDER BY id")
        .map_err(|e| format!("prepare failed: {e}"))?;
    let rows = stmt
        .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
        .map_err(|e| format!("query failed: {e}"))?;
    let mut out = BTreeMap::new();
    for r in rows {
        let (k, v) = r.map_err(|e| format!("row failed: {e}"))?;
        out.insert(k, v);
    }
    Ok(out)
}

fn open_wal_conn(path: &std::path::Path) -> Result<rusqlite::Connection, String> {
    let conn = rusqlite::Connection::open(path).map_err(|e| format!("open failed: {e}"))?;
    let _ = conn.busy_timeout(std::time::Duration::from_millis(500));
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA wal_autocheckpoint = 0;",
    )
    .map_err(|e| format!("pragma failed: {e}"))?;
    Ok(conn)
}

/// A rival writer that commits one WAL frame inside the checkpoint window, if it can. With the
/// write lock held it gets `SQLITE_BUSY` at once and changes nothing. `user_version` is not part
/// of the row oracle, so a write that does land shows up only as the full sync it forces.
fn write_in_checkpoint_window(path: &std::path::Path) {
    let Ok(conn) = rusqlite::Connection::open(path) else {
        return;
    };
    let _ = conn.busy_timeout(std::time::Duration::ZERO);
    let _ = conn.execute_batch("PRAGMA wal_autocheckpoint = 0;");
    if let Ok(v) = conn.query_row("PRAGMA user_version;", [], |r| r.get::<_, i64>(0)) {
        let _ = conn.execute_batch(&format!("PRAGMA user_version = {};", v + 1));
    }
}

/// Files are stamped with a clock that stands still for up to 10 ms at a time. Here it moves only
/// when the replicator waits for it, which is the worst case, and the same on every kernel.
struct StandingFileClock;

impl StandingFileClock {
    fn start() -> Self {
        simulate_a_file_clock_that_stands_still(true);
        Self
    }
}

impl Drop for StandingFileClock {
    fn drop(&mut self) {
        simulate_a_file_clock_that_stands_still(false);
    }
}

/// World 9: Deterministic Simulation of Gear 1 `WalReplicator` under S3 503 / Ambiguous-PUT chaos,
/// persisted WAL position rolling deploys, post-restore incremental seeding, offline external
/// checkpoints, and concurrent-writer `BEGIN IMMEDIATE` + `PASSIVE` lossless checkpoints.
pub fn run_wal_replicator_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    wal_mutants: WalReplicatorMutantHooks,
    keep_trace: bool,
) -> WorldOutcome {
    let _file_clock = StandingFileClock::start();
    let mut rng = SimRng::new(seed);
    let mut trace = TraceLog::new(keep_trace);
    let mut violations = Vec::new();
    let s3 = SimulatedS3::new(seed, faults);

    let dir = std::env::temp_dir().join(format!(
        "lb-sim-wal-s{}-{}",
        seed,
        uuid::Uuid::new_v4().simple()
    ));
    if let Err(e) = std::fs::create_dir_all(&dir) {
        violations.push(format!("create_dir_all failed: {e}"));
        return WorldOutcome {
            world: "wal_replicator".into(),
            seed,
            steps: 0,
            trace_digest: trace.digest_hex(),
            violations,
            stats: serde_json::json!({}),
            trace: trace.lines,
        };
    }

    let mut db_path = dir.join("app.sqlite3");
    let prefix = "wal/prod/main";
    let mut expected: BTreeMap<i64, String> = BTreeMap::new();
    let mut next_id: i64 = 1;

    let mut restarts: u64 = 0;
    let mut clean_resumes: u64 = 0;
    let mut dr_restores: u64 = 0;
    let mut offline_ext_ckpts: u64 = 0;
    let mut checkpoints_total: u64 = 0;
    let mut concurrent_bursts: u64 = 0;

    // One upload in ten gets no answer and arrives during one of the next requests, or later.
    let faults = SimFaultConfig { late_put_per_mille: 100, ..faults };

    // 1. Clean bootstrap (0 faults during initial schema creation).
    let saved_faults = faults;
    s3.set_faults(SimFaultConfig {
        error_503_per_mille: 0,
        ambiguous_put_per_mille: 0,
        late_put_per_mille: 0,
        ..faults
    });
    let mut conn = match open_wal_conn(&db_path) {
        Ok(c) => c,
        Err(e) => {
            violations.push(format!("bootstrap open failed: {e}"));
            let _ = std::fs::remove_dir_all(&dir);
            return WorldOutcome {
                world: "wal_replicator".into(),
                seed,
                steps: 0,
                trace_digest: trace.digest_hex(),
                violations,
                stats: serde_json::json!({}),
                trace: trace.lines,
            };
        }
    };
    if let Err(e) = conn.execute_batch("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL);")
    {
        violations.push(format!("create table failed: {e}"));
        let _ = std::fs::remove_dir_all(&dir);
        return WorldOutcome {
            world: "wal_replicator".into(),
            seed,
            steps: 0,
            trace_digest: trace.digest_hex(),
            violations,
            stats: serde_json::json!({}),
            trace: trace.lines,
        };
    }

    let pad = "W".repeat(1200);
    for _ in 0..8 {
        let id = next_id;
        next_id += 1;
        let val = format!("boot-{id}-{pad}");
        conn.execute("INSERT INTO kv VALUES (?1, ?2)", rusqlite::params![id, &val])
            .unwrap();
        expected.insert(id, val);
    }

    let make_cfg = || WalReplicatorConfig {
        checkpoint_threshold_pages: 6,
        compact_every_txids: 0,
        persist_position: true,
        ..Default::default()
    };

    let wal_mutants = WalReplicatorMutantHooks {
        in_checkpoint_window: Some(write_in_checkpoint_window),
        ..wal_mutants
    };
    let make_rep = |p: &std::path::Path| -> WalReplicator {
        let store: Arc<dyn BlockingObjectStore> = s3.node_view("wal-rep", true);
        WalReplicator::with_config(store, p, prefix, None, make_cfg()).with_mutants(wal_mutants)
    };

    let mut rep = make_rep(&db_path);
    match rep.sync_once() {
        Ok(r) if r.mode == "bootstrap" => {
            trace.record(format!("bootstrap txid={} pages={}", r.txid, r.pages_shipped));
        }
        Ok(r) => violations.push(format!("expected bootstrap mode, got {}", r.mode)),
        Err(e) => violations.push(format!("bootstrap sync failed: {e}")),
    }

    // Re-enable injected S3 503 & ambiguous-PUT chaos!
    s3.set_faults(saved_faults);

    let sync_until_ok = |rep: &mut WalReplicator, s3: &SimulatedS3| -> Result<litebucket_vfs::WalSyncReport, String> {
        for _ in 0..16 {
            match rep.sync_once() {
                Ok(r) => return Ok(r),
                Err(litebucket_vfs::VfsError::S3(_)) => continue,
                Err(e) => return Err(format!("unexpected sync error: {e}")),
            }
        }
        // Clear faults briefly to guarantee progress if RNG hit a long 503 streak.
        let prev = saved_faults;
        s3.set_faults(SimFaultConfig {
            error_503_per_mille: 0,
            ambiguous_put_per_mille: 0,
            late_put_per_mille: 0,
            ..prev
        });
        let res = rep.sync_once().map_err(|e| format!("drain sync failed: {e}"));
        s3.set_faults(prev);
        res
    };

    for step in 0..steps {
        if !violations.is_empty() {
            break;
        }
        let roll = rng.gen_range(100);

        if roll < 45 {
            // Normal incremental write batch (1..=4 rows).
            let batch = 1 + rng.gen_range(4);
            for _ in 0..batch {
                let id = next_id;
                next_id += 1;
                let val = format!("s{step}-r{id}-{pad}");
                if let Err(e) =
                    conn.execute("INSERT INTO kv VALUES (?1, ?2)", rusqlite::params![id, &val])
                {
                    violations.push(format!("step {step}: insert failed: {e}"));
                    break;
                }
                expected.insert(id, val);
            }
            match sync_until_ok(&mut rep, &s3) {
                Ok(r) => {
                    if r.checkpointed {
                        checkpoints_total += 1;
                    }
                    trace.record(format!(
                        "step {step}: write+sync mode={} txid={} ckpt={}",
                        r.mode, r.txid, r.checkpointed
                    ));
                }
                Err(e) => violations.push(format!("step {step}: {e}")),
            }
        } else if roll < 65 {
            // Rolling deploy / replicator restart while app writes 1..=2 new rows!
            if let Err(e) = sync_until_ok(&mut rep, &s3) {
                violations.push(format!("step {step}: pre-restart drain failed: {e}"));
                break;
            }
            let prev_ckpts = rep.checkpoint_count();
            drop(rep);
            restarts += 1;

            let offline_writes = rng.gen_range(3);
            for _ in 0..offline_writes {
                let id = next_id;
                next_id += 1;
                let val = format!("restart-s{step}-r{id}-{pad}");
                conn.execute("INSERT INTO kv VALUES (?1, ?2)", rusqlite::params![id, &val])
                    .unwrap();
                expected.insert(id, val);
            }

            rep = make_rep(&db_path);
            match sync_until_ok(&mut rep, &s3) {
                Ok(r) => {
                    if rep.resumed_from_position_count() != 1 {
                        violations.push(format!(
                            "step {step}: clean restart failed to resume from persisted WAL position (mode={})",
                            r.mode
                        ));
                    }
                    if rep.full_sync_count() != 0 {
                        violations.push(format!(
                            "step {step}: clean restart unexpectedly triggered full_sync_count={} (mode={})",
                            rep.full_sync_count(),
                            r.mode
                        ));
                    }
                    clean_resumes += 1;
                    checkpoints_total += rep.checkpoint_count().saturating_sub(prev_ckpts);
                    trace.record(format!("step {step}: clean restart resumed mode={}", r.mode));
                }
                Err(e) => violations.push(format!("step {step}: post-restart sync failed: {e}")),
            }
        } else if roll < 78 {
            // Offline write + external TRUNCATE checkpoint while replicator is down ->
            // persisted position MUST be rejected and offline rows MUST survive in S3!
            // Once as things are, and once right after a checkpoint of our own, when nothing but
            // the time of the main file shows that somebody has written to it.
            for right_after_our_checkpoint in [false, true] {
                let mut checkpointed = !right_after_our_checkpoint;
                for _ in 0..8 {
                    if checkpointed {
                        break;
                    }
                    for _ in 0..7 {
                        let id = next_id;
                        next_id += 1;
                        let val = format!("pre-ext-ckpt-s{step}-r{id}-{pad}");
                        conn.execute("INSERT INTO kv VALUES (?1, ?2)", rusqlite::params![id, &val])
                            .unwrap();
                        expected.insert(id, val);
                    }
                    checkpointed = sync_until_ok(&mut rep, &s3).is_ok_and(|r| r.checkpointed);
                }
                if let Err(e) = sync_until_ok(&mut rep, &s3) {
                    violations.push(format!("step {step}: pre-ext-ckpt drain failed: {e}"));
                    break;
                }
                drop(rep);
                offline_ext_ckpts += 1;

                let id = next_id;
                next_id += 1;
                let val = format!("offline-ext-ckpt-s{step}-r{id}-{pad}");
                conn.execute("INSERT INTO kv VALUES (?1, ?2)", rusqlite::params![id, &val])
                    .unwrap();
                expected.insert(id, val);

                // External checkpoint mutates main DB and truncates WAL!
                let _: (i64, i64, i64) = conn
                    .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })
                    .unwrap();

                rep = make_rep(&db_path);
                match sync_until_ok(&mut rep, &s3) {
                    Ok(r) => {
                        trace.record(format!(
                            "step {step}: offline-ext-ckpt mode={} full_syncs={}",
                            r.mode,
                            rep.full_sync_count()
                        ));
                    }
                    Err(e) => violations.push(format!("step {step}: offline-ext-ckpt sync failed: {e}")),
                }
                // Look at the backup now. The next commit often makes the replicator upload everything,
                // and with it a row that it had missed here.
                s3.set_faults(SimFaultConfig {
                    error_503_per_mille: 0,
                    ambiguous_put_per_mille: 0,
                    ..saved_faults
                });
                let copy = dir.join(format!("ext-ckpt-{step}.sqlite3"));
                let store: Arc<dyn BlockingObjectStore> = s3.node_view("ext-ckpt-verify", true);
                let restored = pull_sqlite_file_with_store_opts(store, prefix, &copy, None, None)
                    .map_err(|e| e.to_string())
                    .and_then(|_| read_all_rows(&copy));
                if restored.as_ref() != Ok(&expected) {
                    violations.push(format!(
                        "step {step}: after an offline commit and checkpoint, {} of {} rows restored",
                        restored.map_or(0, |rows| rows.len()),
                        expected.len()
                    ));
                }
                let _ = std::fs::remove_file(&copy);
                s3.set_faults(saved_faults);
            }
        } else if roll < 88 {
            // Concurrent writer burst across checkpoint boundary -> verifies `BEGIN IMMEDIATE` +
            // `PASSIVE` stays lossless (`full_sync_count` must NOT increase!).
            let full_before = rep.full_sync_count();
            let ckpt_before = rep.checkpoint_count();
            let stop = Arc::new(AtomicBool::new(false));
            let burst_rows: Arc<parking_lot::Mutex<Vec<(i64, String)>>> =
                Arc::new(parking_lot::Mutex::new(Vec::new()));
            let base_id = next_id;
            next_id += 40;
            let p_clone = db_path.clone();
            let stop_c = Arc::clone(&stop);
            let rows_c = Arc::clone(&burst_rows);
            let pad_c = pad.clone();
            let handle = std::thread::spawn(move || {
                let Ok(wconn) = open_wal_conn(&p_clone) else {
                    return;
                };
                for offset in 0..24i64 {
                    if stop_c.load(Ordering::Relaxed) {
                        break;
                    }
                    let id = base_id + offset;
                    let val = format!("burst-s{step}-r{id}-{pad_c}");
                    if wconn
                        .execute("INSERT INTO kv VALUES (?1, ?2)", rusqlite::params![id, &val])
                        .is_ok()
                    {
                        rows_c.lock().push((id, val));
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            });

            for _ in 0..14 {
                let _ = sync_until_ok(&mut rep, &s3);
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            stop.store(true, Ordering::Relaxed);
            handle.join().unwrap();
            for (id, val) in burst_rows.lock().drain(..) {
                expected.insert(id, val);
            }
            if let Err(e) = sync_until_ok(&mut rep, &s3) {
                violations.push(format!("step {step}: post-burst sync failed: {e}"));
                break;
            }
            if rep.full_sync_count() > full_before {
                violations.push(format!(
                    "step {step}: concurrent writer burst caused spurious full_sync_count {} -> {} during controlled checkpoint",
                    full_before,
                    rep.full_sync_count()
                ));
            }
            checkpoints_total += rep.checkpoint_count().saturating_sub(ckpt_before);
            concurrent_bursts += 1;
        } else {
            // DR auto-restore onto a fresh file + `prepare_restored_db_for_incremental_sync` +
            // post-restore delta write -> MUST resume incrementally with 0 full-DB re-upload!
            if let Err(e) = sync_until_ok(&mut rep, &s3) {
                violations.push(format!("step {step}: pre-DR drain failed: {e}"));
                break;
            }
            let new_db = dir.join(format!("dr-{step}.sqlite3"));
            s3.set_faults(SimFaultConfig {
                error_503_per_mille: 0,
                ambiguous_put_per_mille: 0,
                late_put_per_mille: 0,
                ..saved_faults
            });
            let pull_store: Arc<dyn BlockingObjectStore> = s3.node_view("dr-pull", true);
            let pull_txid = match pull_sqlite_file_with_store_opts(pull_store, prefix, &new_db, None, None) {
                Ok(pull_rep) => {
                    if let Err(e) = prepare_restored_db_for_incremental_sync(
                        &new_db,
                        prefix,
                        pull_rep.txid,
                        pull_rep.commit_pages,
                    ) {
                        violations.push(format!("step {step}: prepare_restored_db failed: {e}"));
                        break;
                    }
                    pull_rep.txid
                }
                Err(e) => {
                    violations.push(format!("step {step}: DR pull failed: {e}"));
                    break;
                }
            };
            s3.set_faults(saved_faults);

            db_path = new_db;
            conn = open_wal_conn(&db_path).unwrap();
            let id = next_id;
            next_id += 1;
            let val = format!("post-dr-s{step}-r{id}-{pad}");
            conn.execute("INSERT INTO kv VALUES (?1, ?2)", rusqlite::params![id, &val])
                .unwrap();
            expected.insert(id, val);

            rep = make_rep(&db_path);
            match sync_until_ok(&mut rep, &s3) {
                Ok(r) => {
                    // Note: if attempt 1 hit an injected ambiguous-PUT 503 after landing on S3,
                    // attempt 2 resolves it via CRC64 probe and legitimately returns `mode = "noop"`
                    // with `current_txid > pull_txid`, `resumed_from_position_count == 1`, `full_sync_count == 0`.
                    if (r.mode != "incremental_wal" && r.mode != "noop")
                        || rep.full_sync_count() != 0
                        || rep.resumed_from_position_count() != 1
                        || rep.current_txid() <= pull_txid
                    {
                        violations.push(format!(
                            "step {step}: post-DR write failed incremental resume (mode={}, full_syncs={}, resumed={}, txid={} vs pull_txid={})",
                            r.mode,
                            rep.full_sync_count(),
                            rep.resumed_from_position_count(),
                            rep.current_txid(),
                            pull_txid
                        ));
                    }
                    dr_restores += 1;
                }
                Err(e) => violations.push(format!("step {step}: post-DR sync failed: {e}")),
            }
        }
    }

    // Final clean drain & exact oracle verification!
    s3.set_faults(SimFaultConfig {
        error_503_per_mille: 0,
        ambiguous_put_per_mille: 0,
        late_put_per_mille: 0,
        ..saved_faults
    });
    if violations.is_empty() {
        for _ in 0..3 {
            if let Err(e) = rep.sync_once() {
                violations.push(format!("final drain sync failed: {e}"));
                break;
            }
        }
    }
    drop(rep);
    drop(conn);

    if violations.is_empty() {
        let verify_path = dir.join("final-verify.sqlite3");
        let vstore: Arc<dyn BlockingObjectStore> = s3.node_view("verify", true);
        match pull_sqlite_file_with_store_opts(vstore, prefix, &verify_path, None, None) {
            Ok(pull_rep) => {
                if pull_rep.integrity_check != "ok" {
                    violations.push(format!(
                        "final pull integrity_check != ok: {}",
                        pull_rep.integrity_check
                    ));
                }
                match read_all_rows(&verify_path) {
                    Ok(actual) => {
                        if actual != expected {
                            violations.push(format!(
                                "final oracle mismatch: expected {} rows, got {} rows (pos_exists={})",
                                expected.len(),
                                actual.len(),
                                wal_pos_path_for(&db_path).exists()
                            ));
                        }
                    }
                    Err(e) => violations.push(format!("final read_all_rows failed: {e}")),
                }
            }
            Err(e) => violations.push(format!("final pull failed: {e}")),
        }
    }

    let _ = std::fs::remove_dir_all(&dir);
    let s3_stats = s3.stats();

    WorldOutcome {
        world: "wal_replicator".into(),
        seed,
        steps,
        trace_digest: trace.digest_hex(),
        violations,
        stats: serde_json::json!({
            "expected_rows": expected.len(),
            "restarts": restarts,
            "clean_resumes": clean_resumes,
            "dr_restores": dr_restores,
            "offline_ext_ckpts": offline_ext_ckpts,
            "checkpoints_total": checkpoints_total,
            "concurrent_bursts": concurrent_bursts,
            "s3_412s": s3_stats.precondition_failures,
            "injected_503s": s3_stats.injected_503s,
            "injected_ambiguous_puts": s3_stats.injected_ambiguous_puts,
            "injected_late_puts": s3_stats.injected_late_puts,
            "late_puts_landed": s3_stats.late_puts_landed,
        }),
        trace: trace.lines,
    }
}
