//! World 7: Multi-Process × Multi-Connection Pooled `SyncMode::Batched` Chaos Simulation.
//!
//! Mirrors real production `rebulk-data` workloads:
//! - 3 independent processes (`p0`, `p1`, `p2`), each running 2 pooled SQLite connections
//!   (`db.conn()` + `db.open_pooled_conn()`) sharing one `DbInner` per process.
//! - Multi-index `sessions` table (`PRIMARY KEY`, `sessions_user_id_index`, `sessions_last_activity_index`)
//!   plus an `ephemeral_work` table that undergoes live `DROP TABLE; VACUUM; CREATE TABLE;` shrinks.
//! - Deterministic overlapping in-flight `Batched` flush PUT + concurrent partial-page commit on a
//!   second pooled connection + external 412 fence (proves `skip_cache_update_when_staged` is killed).
//! - Deterministic `Batched` `should_flush` S3 error + SQLite `ROLLBACK` (proves
//!   `skip_batched_should_flush_rollback_suppression` is killed).
//! - The same world in `SyncMode::Strict` (`pooled_strict`): while one pooled connection's commit is
//!   still uploading, the other reads the old state and cannot write; afterwards it sees the commit.
//! - Cooperative `write_lock.json` lease handoffs (`poll_write_lease_once`), compaction + GC,
//!   and full `PRAGMA integrity_check` (ALL rows) + index-vs-table count parity + LTX chain oracle.

use std::collections::BTreeMap;
use std::sync::Arc;

use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError, VfsMutantHooks};
use rusqlite::Connection;

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;
use crate::world_write_lease::expire_write_lock_in_s3;

const PREFIX: &str = "sim-pooled-chaos";

#[derive(Debug, Clone, PartialEq, Eq)]
struct SessionRow {
    user_id: i64,
    payload: String,
    last_activity: i64,
}

fn pooled_opts(mode: SyncMode, hooks: VfsMutantHooks) -> S3VfsOptions {
    let mut o = S3VfsOptions::new(PREFIX);
    o.sync_mode = mode;
    o.flush_interval_ms = 0; // Deterministic flushes driven by DST
    o.flush_max_pages = 8; // Low threshold so multi-page txns hit `should_flush` in xSync!
    o.compact_every_txids = 6;
    o.retain_txids = 3;
    o.cache_pages = 32;
    o.write_lease = true;
    o.write_lease_ttl_ms = 2_000;
    o.auto_refresh_on_lock = true;
    o.refresh_interval_ms = 0;
    o.async_compact = false;
    if mode == SyncMode::Strict {
        // So that a seed always replays. Strict retries take real time, so leases must not run out
        // by the clock: the world expires them itself. And with a refresh on every read, a read
        // during another connection's upload starts a LIST on a background thread, which would
        // draw from the shared fault stream at a random moment.
        o.write_lease_ttl_ms = 3_600_000;
        o.refresh_interval_ms = 3_600_000;
    }
    o.mutant_hooks = hooks;
    o
}

fn open_proc(
    s3: &Arc<SimulatedS3>,
    node: &str,
    mode: SyncMode,
    hooks: VfsMutantHooks,
) -> Result<(S3SqliteDb, Connection), VfsError> {
    let db = S3SqliteDb::open_with_store(s3.node_view(node, true), pooled_opts(mode, hooks))?;
    db.set_simulated_sigstop(true);
    let _ = db.conn().execute_batch("PRAGMA busy_timeout = 0;");
    let pooled = db.open_pooled_conn()?;
    let _ = pooled.execute_batch("PRAGMA busy_timeout = 0;");
    Ok((db, pooled))
}

fn full_integrity_check(conn: &Connection) -> Result<Vec<String>, String> {
    let mut stmt = conn
        .prepare("PRAGMA integrity_check;")
        .map_err(|e| e.to_string())?;
    let rows = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r.map_err(|e| e.to_string())?);
    }
    Ok(out)
}

fn read_sessions_and_check_indexes(
    conn: &Connection,
    label: &str,
    violations: &mut Vec<String>,
) -> Option<BTreeMap<String, SessionRow>> {
    // 1. Full PRAGMA integrity_check (all rows, never just row 0!)
    match full_integrity_check(conn) {
        Ok(rows) => {
            if rows.len() != 1 || rows[0] != "ok" {
                violations.push(format!("{label}: INTEGRITY_CHECK_FAILED: {rows:?}"));
                return None;
            }
        }
        Err(e) => {
            violations.push(format!("{label}: INTEGRITY_CHECK_ERR: {e}"));
            return None;
        }
    }

    // 2. Compare table scan count vs both secondary indexes (catches ghost index entries!)
    let tbl_rows: Vec<(String, i64, String, i64)> = match conn.prepare(
        "SELECT id, user_id, payload, last_activity FROM sessions ORDER BY id",
    ) {
        Ok(mut st) => match st.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
            ))
        }) {
            Ok(iter) => {
                let mut v = Vec::new();
                for row in iter {
                    match row {
                        Ok(t) => v.push(t),
                        Err(e) => {
                            violations.push(format!("{label}: TABLE_SCAN_ERR: {e}"));
                            return None;
                        }
                    }
                }
                v
            }
            Err(e) => {
                violations.push(format!("{label}: TABLE_QUERY_ERR: {e}"));
                return None;
            }
        },
        Err(e) => {
            violations.push(format!("{label}: TABLE_PREPARE_ERR: {e}"));
            return None;
        }
    };

    let idx_activity_cnt: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sessions INDEXED BY sessions_last_activity_index",
            [],
            |r| r.get(0),
        )
        .unwrap_or(-1);
    let idx_user_cnt: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sessions INDEXED BY sessions_user_id_index",
            [],
            |r| r.get(0),
        )
        .unwrap_or(-1);
    if idx_activity_cnt != tbl_rows.len() as i64 || idx_user_cnt != tbl_rows.len() as i64 {
        violations.push(format!(
            "{label}: INDEX_COUNT_MISMATCH table={} last_activity_idx={} user_id_idx={}",
            tbl_rows.len(),
            idx_activity_cnt,
            idx_user_cnt
        ));
    }

    let mut map = BTreeMap::new();
    for (id, user_id, payload, last_activity) in tbl_rows {
        map.insert(
            id,
            SessionRow {
                user_id,
                payload,
                last_activity,
            },
        );
    }
    Some(map)
}

fn verify_cold_oracle(
    s3: &Arc<SimulatedS3>,
    expected: &BTreeMap<String, SessionRow>,
    label: &str,
    violations: &mut Vec<String>,
) {
    let mut opts = S3VfsOptions::new(PREFIX);
    opts.cache_pages = 16;
    let cold = match S3SqliteDb::open_with_store(s3.oracle_view(), opts) {
        Ok(d) => d,
        Err(e) => {
            violations.push(format!("{label}: COLD_OPEN_FAILED: {e}"));
            return;
        }
    };
    if let Err(e) = cold.verify_ltx_chain() {
        violations.push(format!("{label}: LTX_CHAIN_VERIFY_FAILED: {e}"));
    }
    if let Some(actual) = read_sessions_and_check_indexes(cold.conn(), label, violations)
        && &actual != expected
    {
        violations.push(format!(
            "{label}: ORACLE_STATE_MISMATCH expected_rows={} actual_rows={}",
            expected.len(),
            actual.len()
        ));
    }
}

pub fn run_pooled_chaos_world(
    mode: SyncMode,
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    hooks: VfsMutantHooks,
    record_trace: bool,
) -> WorldOutcome {
    let world = match mode {
        SyncMode::Batched => "pooled_chaos",
        SyncMode::Strict => "pooled_strict",
    };
    let mut rng = SimRng::new(seed ^ 0x7001_EDCA_0500_0007);
    let mut trace = TraceLog::new(record_trace);
    let mut violations = Vec::new();
    let clean_faults = SimFaultConfig::default();
    let s3 = SimulatedS3::new(seed ^ 0x7001_5300_0000_0007, clean_faults);

    // Open 3 independent simulated processes, each with 2 pooled connections!
    let mut procs: Vec<(S3SqliteDb, Connection)> = Vec::new();
    for idx in 0..3 {
        match open_proc(&s3, &format!("p{idx}"), mode, hooks) {
            Ok(pair) => procs.push(pair),
            Err(e) => {
                violations.push(format!("BOOTSTRAP_OPEN_P{idx}_FAILED: {e}"));
                return WorldOutcome {
                    world: world.to_string(),
                    seed,
                    steps,
                    violations,
                    trace_digest: trace.digest_hex(),
                    trace: trace.lines,
                    stats: serde_json::json!({}),
                };
            }
        }
    }

    // Bootstrap production-like schema on p0 and flush cleanly
    let bootstrap_sql = "
        CREATE TABLE sessions (
            id TEXT PRIMARY KEY,
            user_id INTEGER NOT NULL,
            payload TEXT NOT NULL,
            last_activity INTEGER NOT NULL
        );
        CREATE INDEX sessions_user_id_index ON sessions(user_id);
        CREATE INDEX sessions_last_activity_index ON sessions(last_activity);
        CREATE TABLE ephemeral_work (
            id INTEGER PRIMARY KEY,
            body TEXT NOT NULL
        );
        INSERT INTO sessions (id, user_id, payload, last_activity) VALUES ('sess-0', 1, 'genesis', 100);
        INSERT INTO ephemeral_work (id, body) VALUES (1, zeroblob(4096)), (2, zeroblob(4096)), (3, zeroblob(4096));
    ";
    if let Err(e) = procs[0].0.conn().execute_batch(bootstrap_sql) {
        violations.push(format!("BOOTSTRAP_SCHEMA_FAILED: {e}"));
    }
    if let Err(e) = procs[0].0.flush() {
        violations.push(format!("BOOTSTRAP_FLUSH_FAILED: {e}"));
    }
    for p in procs.iter_mut().skip(1) {
        let _ = p.0.catch_up();
    }

    let mut expected: BTreeMap<String, SessionRow> = BTreeMap::new();
    expected.insert(
        "sess-0".to_string(),
        SessionRow {
            user_id: 1,
            payload: "genesis".to_string(),
            last_activity: 100,
        },
    );

    let mut active_idx: usize = 0;
    let mut next_sess: u64 = 1;
    let mut next_ts: i64 = 200;
    let mut overlap_flushes: u64 = 0;
    let mut lease_waits: u64 = 0;
    let mut should_flush_rollbacks: u64 = 0;
    let mut vacuum_shrinks: u64 = 0;
    let mut lease_handoffs: u64 = 0;
    let mut compactions: u64 = 0;

    s3.set_faults(faults);

    for step in 0..steps {
        let roll = rng.gen_range(100);

        if roll < 32 {
            // 1. Multi-index `sessions` INSERT / UPDATE / DELETE via pooled conn0 or conn1
            let use_pooled = rng.chance(500, 1000);
            let op = rng.gen_range(3);
            let ts = next_ts;
            next_ts += 1;

            let (db, pooled) = &procs[active_idx];
            let conn = if use_pooled { pooled } else { db.conn() };
            let res = if op == 0 || expected.len() < 2 {
                let sid = format!("sess-{next_sess}");
                let uid = (next_sess % 7) as i64 + 1;
                let payload = format!("p{active_idx}-s{step}-{}", "v".repeat(rng.gen_range(96)));
                next_sess += 1;
                conn.execute(
                    "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES (?1, ?2, ?3, ?4)",
                    rusqlite::params![&sid, uid, &payload, ts],
                )
                .map(|_| {
                    expected.insert(
                        sid,
                        SessionRow {
                            user_id: uid,
                            payload,
                            last_activity: ts,
                        },
                    );
                })
            } else if op == 1 {
                let keys: Vec<String> = expected.keys().cloned().collect();
                let target = keys[(rng.next_u64() as usize) % keys.len()].clone();
                let new_uid = (ts % 11) + 1;
                let new_payload = format!("upd-{step}-{}", "u".repeat(rng.gen_range(80)));
                conn.execute(
                    "UPDATE sessions SET user_id = ?1, payload = ?2, last_activity = ?3 WHERE id = ?4",
                    rusqlite::params![new_uid, &new_payload, ts, &target],
                )
                .map(|_| {
                    expected.insert(
                        target,
                        SessionRow {
                            user_id: new_uid,
                            payload: new_payload,
                            last_activity: ts,
                        },
                    );
                })
            } else {
                let keys: Vec<String> = expected.keys().cloned().collect();
                let target = keys[(rng.next_u64() as usize) % keys.len()].clone();
                conn.execute("DELETE FROM sessions WHERE id = ?1", [&target])
                    .map(|_| {
                        expected.remove(&target);
                    })
            };

            match res {
                Ok(()) => {
                    // Verify active process sees exact index parity & integrity immediately
                    if let Some(actual) =
                        read_sessions_and_check_indexes(conn, &format!("step={step}_local"), &mut violations)
                        && actual != expected
                    {
                        violations.push(format!(
                            "step={step}: LOCAL_POOLED_STATE_MISMATCH expected={} actual={}",
                            expected.len(),
                            actual.len()
                        ));
                    }
                    trace.record(format!("step={step} pooled_dml proc={active_idx} op={op}"));
                }
                Err(_) => {
                    // Cleanly recover after injected 503/412 fault and reconcile expected from oracle
                    s3.set_faults(clean_faults);
                    let _ = procs[active_idx].0.flush();
                    if procs[active_idx].0.was_fenced() {
                        let _ = procs[active_idx].0.catch_up();
                    }
                    if let Some(actual) = read_sessions_and_check_indexes(
                        procs[active_idx].0.conn(),
                        &format!("step={step}_dml_recover"),
                        &mut violations,
                    ) {
                        expected = actual;
                    }
                    s3.set_faults(faults);
                    trace.record(format!("step={step} pooled_dml_err_recovered"));
                }
            }
        } else if roll < 56 {
            // 2. Deterministic overlapping in-flight Batched flush + concurrent partial-page
            //    commit on second pooled connection + external 412 fence!
            //    Kills `skip_cache_update_when_staged` deterministically on seed 1!
            s3.set_faults(clean_faults);
            let _ = procs[active_idx].0.flush();
            if procs[active_idx].0.was_fenced() {
                let _ = procs[active_idx].0.catch_up();
            }
            if let Some(cur) = read_sessions_and_check_indexes(
                procs[active_idx].0.conn(),
                &format!("step={step}_pre_overlap"),
                &mut violations,
            ) {
                expected = cur;
            }

            let sid_a = format!("ovA-{step}-{next_sess}");
            next_sess += 1;
            let ts_a = next_ts;
            next_ts += 1;
            let sid_b = format!("ovB-{step}-{next_sess}");
            next_sess += 1;
            let ts_b = next_ts;
            next_ts += 1;
            let payload_a = format!("overlap-a-{step}");
            let payload_b = format!("overlap-b-{step}");
            const INSERT: &str = "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES (?1, ?2, ?3, ?4)";

            if mode == SyncMode::Strict {
                s3.arm_ltx_put_pause();
                let (committed, during, second_write) = {
                    let (db_ref, pooled_ref) = &mut procs[active_idx];
                    std::thread::scope(|scope| {
                        let (gate, sid, payload) = (&s3, &sid_b, &payload_b);
                        let handle = scope.spawn(move || {
                            gate.wait_ltx_put_entered();
                            let mut seen = Vec::new();
                            let rows = read_sessions_and_check_indexes(pooled_ref, "during_put", &mut seen);
                            let write = pooled_ref.execute(INSERT, rusqlite::params![sid, 43i64, payload, ts_b]);
                            gate.release_ltx_put_pause();
                            (rows, seen, write)
                        });
                        let res = db_ref.conn().execute(INSERT, rusqlite::params![&sid_a, 42i64, &payload_a, ts_a]);
                        // A commit that never reached its PUT must not leave the other thread waiting.
                        s3.release_ltx_put_pause();
                        let (rows, seen, write) = handle.join().expect("second connection panicked");
                        violations.extend(seen);
                        (res, rows, write)
                    })
                };
                if during.as_ref() != Some(&expected) {
                    violations.push(format!("step={step}: UNCOMMITTED_STATE_VISIBLE_TO_POOL"));
                }
                if committed.is_ok() && second_write.is_ok() {
                    violations.push(format!("step={step}: TWO_WRITERS_IN_ONE_POOL"));
                }
                if committed.is_err() {
                    // A lease claim whose answer was lost can leave another process as the owner in
                    // S3 without it knowing. Refusing is right until that lease expires, not after.
                    lease_waits += 1;
                    expire_write_lock_in_s3(&s3, PREFIX);
                    if second_write.is_ok() {
                        violations.push(format!("step={step}: SECOND_WRITER_PASSED_A_FOREIGN_LEASE"));
                    }
                    if let Err(e) = procs[active_idx]
                        .0
                        .conn()
                        .execute(INSERT, rusqlite::params![&sid_a, 42i64, &payload_a, ts_a])
                    {
                        violations.push(format!("step={step}: STRICT_COMMIT_FAILED_WITHOUT_FOREIGN_LEASE: {e}"));
                    }
                }
                expected.insert(sid_a, SessionRow { user_id: 42, payload: payload_a, last_activity: ts_a });
                // The second connection sees the commit at once and can now write itself.
                let pooled = &procs[active_idx].1;
                if read_sessions_and_check_indexes(pooled, "after_put", &mut violations).as_ref() != Some(&expected) {
                    violations.push(format!("step={step}: COMMIT_MISSING_IN_POOL"));
                }
                match pooled.execute(INSERT, rusqlite::params![&sid_b, 43i64, &payload_b, ts_b]) {
                    Ok(_) => {
                        expected.insert(sid_b, SessionRow { user_id: 43, payload: payload_b, last_activity: ts_b });
                    }
                    Err(e) => violations.push(format!("step={step}: SECOND_COMMIT_FAILED: {e}")),
                }
                verify_cold_oracle(&s3, &expected, &format!("step={step}_strict_overlap"), &mut violations);
                overlap_flushes += 1;
                s3.set_faults(faults);
                trace.record(format!("step={step} strict_overlap count={overlap_flushes}"));
                continue;
            }

            // Stage Tx1 (`sid_a`) on conn0
            if procs[active_idx]
                .0
                .conn()
                .execute(
                    "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES (?1, ?2, ?3, ?4)",
                    rusqlite::params![&sid_a, 42i64, &payload_a, ts_a],
                )
                .is_ok()
                && procs[active_idx].0.stats().staged_pages > 0
            {
                s3.arm_ltx_put_pause();
                let (fl_res, tx2_res, peer_fenced) = {
                    let (db_ref, pooled_ref) = &mut procs[active_idx];
                    std::thread::scope(|scope| {
                        let s3_ref = &s3;
                        let sid_b_ref = &sid_b;
                        let payload_b_ref = &payload_b;
                        let handle = scope.spawn(move || {
                            // Stage 1: Wait until Tx1 (`sid_a`) is in-flight in `put_if_none_match`.
                            s3_ref.wait_ltx_put_entered();
                            // Commit Tx2 (`sid_b`) on the SECOND pooled connection into `staged_pages`
                            // while Tx1 is still in `flushing_pages`!
                            let tx2 = pooled_ref.execute(
                                "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES (?1, ?2, ?3, ?4)",
                                rusqlite::params![sid_b_ref, 43i64, payload_b_ref, ts_b],
                            );
                            // Stage 2: Re-arm pause for Tx2's upcoming PUT (on `flush()` loop #2),
                            // then release Tx1 so Tx1 commits on S3 and updates (or under mutant,
                            // skips updating!) L1 cache while `staged_pages` holds Tx2!
                            if tx2.is_ok() {
                                // Release Tx1 first, wait isn't safe if we arm before release;
                                // instead we arm right after Tx1 is released? No — let's release
                                // Tx1 with a dedicated helper or release + arm atomically!
                                // Wait: `s3_ref.release_and_rearm_ltx_put_pause()` avoids any race!
                                s3_ref.release_and_rearm_ltx_put_pause();
                                s3_ref.wait_ltx_put_entered();
                                // Now Tx1 is committed at txid N and Tx2 is paused BEFORE checking S3
                                // for txid N+1! Have an external peer commit at txid N+1 (`ephemeral_work`)
                                // so Tx2 MUST hit HTTP 412 Fenced when released!
                                let mut rogue_opts = S3VfsOptions::new(PREFIX);
                                rogue_opts.sync_mode = SyncMode::Strict;
                                rogue_opts.write_lease = false;
                                rogue_opts.cache_pages = 16;
                                let fenced = S3SqliteDb::open_with_store(
                                    s3_ref.node_view("rogue-fence", false),
                                    rogue_opts,
                                )
                                .ok()
                                .and_then(|rogue| {
                                    rogue
                                        .conn()
                                        .execute(
                                            "INSERT INTO ephemeral_work (body) VALUES (?1)",
                                            [format!("fence-step-{step}")],
                                        )
                                        .ok()
                                })
                                .is_some();
                                s3_ref.release_ltx_put_pause();
                                (tx2, fenced)
                            } else {
                                s3_ref.release_ltx_put_pause();
                                (tx2, false)
                            }
                        });
                        let fl = db_ref.flush();
                        s3_ref.release_ltx_put_pause();
                        let (tx2, fenced) = handle.join().expect("tx2 thread panicked");
                        (fl, tx2, fenced)
                    })
                };
                if peer_fenced {
                    // Tx1 (`sid_a`) succeeded before Tx2 (`sid_b`) hit 412 Fenced!
                    expected.insert(
                        sid_a.clone(),
                        SessionRow {
                            user_id: 42,
                            payload: payload_a.clone(),
                            last_activity: ts_a,
                        },
                    );
                    overlap_flushes += 1;
                    if !matches!(fl_res, Err(VfsError::Fenced)) {
                        violations.push(format!(
                            "step={step}: EXPECTED_412_FENCE_ON_STAGED_TX2 got={fl_res:?}"
                        ));
                    }
                    let _ = procs[active_idx].0.catch_up();
                    // Now read `sessions` from `active_idx`! If L1 cache skipped updating
                    // Tx1 pages, `sid_a` vanishes or index/table splits right here!
                    if let Some(after) = read_sessions_and_check_indexes(
                        procs[active_idx].0.conn(),
                        &format!("step={step}_post_overlap_fence"),
                        &mut violations,
                    ) && after != expected
                    {
                        violations.push(format!(
                            "step={step}: STALE_L1_AFTER_OVERLAP_FLUSH expected_has_sid_a={} actual_has_sid_a={} expected_len={} actual_len={}",
                            expected.contains_key(&sid_a),
                            after.contains_key(&sid_a),
                            expected.len(),
                            after.len()
                        ));
                    }
                    // Also run a subsequent write on `active_idx` to make sure SQLite
                    // doesn't corrupt indexes on top of a stale L1 page!
                    let sid_c = format!("ovC-{step}-{next_sess}");
                    next_sess += 1;
                    let ts_c = next_ts;
                    next_ts += 1;
                    if procs[active_idx]
                        .0
                        .conn()
                        .execute(
                            "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES (?1, ?2, ?3, ?4)",
                            rusqlite::params![&sid_c, 44i64, "post-overlap", ts_c],
                        )
                        .is_ok()
                        && procs[active_idx].0.flush().is_ok()
                    {
                        expected.insert(
                            sid_c,
                            SessionRow {
                                user_id: 44,
                                payload: "post-overlap".to_string(),
                                last_activity: ts_c,
                            },
                        );
                        verify_cold_oracle(
                            &s3,
                            &expected,
                            &format!("step={step}_post_overlap_commit"),
                            &mut violations,
                        );
                    }
                } else if fl_res.is_ok() {
                    expected.insert(
                        sid_a.clone(),
                        SessionRow {
                            user_id: 42,
                            payload: payload_a.clone(),
                            last_activity: ts_a,
                        },
                    );
                    if tx2_res.is_ok() {
                        expected.insert(
                            sid_b,
                            SessionRow {
                                user_id: 43,
                                payload: payload_b,
                                last_activity: ts_b,
                            },
                        );
                    }
                    overlap_flushes += 1;
                }
            }
            s3.set_faults(faults);
            trace.record(format!("step={step} overlap_flush count={overlap_flushes}"));
        } else if roll < 72 && !(mode == SyncMode::Strict && should_flush_rollbacks >= 3) {
            // (Strict waits out real retry pauses here, so three per seed are enough.)
            // 3. `Batched` `should_flush` threshold hit under S3 503 followed by SQLite ROLLBACK!
            //    Kills `skip_batched_should_flush_rollback_suppression` deterministically!
            s3.set_faults(clean_faults);
            let _ = procs[active_idx].0.flush();
            if procs[active_idx].0.was_fenced() {
                let _ = procs[active_idx].0.catch_up();
            }
            if let Some(cur) = read_sessions_and_check_indexes(
                procs[active_idx].0.conn(),
                &format!("step={step}_pre_should_flush"),
                &mut violations,
            ) {
                expected = cur;
            }

            // Inject 100% 503 on S3 so `should_flush` (> 8 pages) fails during xSync!
            s3.set_faults(SimFaultConfig {
                error_503_per_mille: 1000,
                ..Default::default()
            });
            let bad_sid = format!("rb-shouldflush-{step}");
            let big_text = "z".repeat(40_000);
            let tx_res = (|| -> Result<(), rusqlite::Error> {
                procs[active_idx].0.conn().execute_batch("BEGIN IMMEDIATE;")?;
                procs[active_idx].0.conn().execute(
                    "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES (?1, 99, ?2, 99999)",
                    rusqlite::params![&bad_sid, &big_text],
                )?;
                procs[active_idx].0.conn().execute_batch("COMMIT;")?;
                Ok(())
            })();
            if tx_res.is_err() {
                // SQLite rolls back the transaction (invoking xWrite + xSync for rollback!)
                let _ = procs[active_idx].0.conn().execute_batch("ROLLBACK;");
                should_flush_rollbacks += 1;
                // Invariant: rollback after failed `should_flush` MUST NOT stage rollback pages
                // into `staged_pages` (kills `skip_batched_should_flush_rollback_suppression`!)
                if procs[active_idx].0.stats().staged_pages > 0 {
                    violations.push(format!(
                        "step={step}: ROLLBACK_STAGED_PAGES_AFTER_SHOULD_FLUSH_ERR (staged_pages={})",
                        procs[active_idx].0.stats().staged_pages
                    ));
                }
                s3.set_faults(clean_faults);
                let _ = procs[active_idx].0.flush();
                if let Some(after) = read_sessions_and_check_indexes(
                    procs[active_idx].0.conn(),
                    &format!("step={step}_post_should_flush_rb"),
                    &mut violations,
                ) && after != expected
                {
                    violations.push(format!(
                        "step={step}: STATE_CHANGED_AFTER_SHOULD_FLUSH_ROLLBACK expected={} actual={}",
                        expected.len(),
                        after.len()
                    ));
                }
            }
            s3.set_faults(faults);
            trace.record(format!(
                "step={step} should_flush_rb count={should_flush_rollbacks}"
            ));
        } else if roll < 86 {
            // 4. Live `DROP TABLE ephemeral_work; VACUUM; CREATE TABLE ephemeral_work` shrink!
            s3.set_faults(clean_faults);
            let _ = procs[active_idx].0.flush();
            if procs[active_idx].0.was_fenced() {
                let _ = procs[active_idx].0.catch_up();
            }
            if let Some(cur) = read_sessions_and_check_indexes(
                procs[active_idx].0.conn(),
                &format!("step={step}_pre_vacuum"),
                &mut violations,
            ) {
                expected = cur;
            }
            // Grow ephemeral_work first so VACUUM genuinely shrinks commit_pages
            let _ = procs[active_idx].0.conn().execute_batch(
                "INSERT INTO ephemeral_work (body) VALUES (zeroblob(12000)), (zeroblob(12000)), (zeroblob(12000));",
            );
            let _ = procs[active_idx].0.flush();
            let vac_res = procs[active_idx].0.conn().execute_batch(
                "DROP TABLE ephemeral_work;
                 VACUUM;
                 CREATE TABLE ephemeral_work (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
            );
            if vac_res.is_ok() && procs[active_idx].0.flush().is_ok() {
                vacuum_shrinks += 1;
                // Check pooled conn1 on same process + cold oracle immediately!
                let _ = read_sessions_and_check_indexes(
                    &procs[active_idx].1,
                    &format!("step={step}_post_vacuum_pooled"),
                    &mut violations,
                );
                verify_cold_oracle(
                    &s3,
                    &expected,
                    &format!("step={step}_post_vacuum_oracle"),
                    &mut violations,
                );
            }
            s3.set_faults(faults);
            trace.record(format!("step={step} vacuum_shrink count={vacuum_shrinks}"));
        } else {
            // 5. Cooperative write-lease handoff to another process + compaction + GC!
            s3.set_faults(clean_faults);
            let _ = procs[active_idx].0.flush();
            if procs[active_idx].0.was_fenced() {
                let _ = procs[active_idx].0.catch_up();
            }
            if let Some(cur) = read_sessions_and_check_indexes(
                procs[active_idx].0.conn(),
                &format!("step={step}_pre_handoff"),
                &mut violations,
            ) {
                expected = cur;
            }
            if rng.chance(500, 1000) && procs[active_idx].0.compact_and_gc().is_ok() {
                compactions += 1;
            }
            let next_idx = (active_idx + 1) % procs.len();
            procs[active_idx].0.release_write_lease();
            let _ = procs[active_idx].0.poll_write_lease_once();
            let _ = procs[next_idx].0.poll_write_lease_once();
            let _ = procs[next_idx].0.catch_up();
            active_idx = next_idx;
            lease_handoffs += 1;
            s3.set_faults(faults);
            trace.record(format!(
                "step={step} handoff active={active_idx} count={lease_handoffs}"
            ));
        }

        if violations.len() >= 5 {
            break;
        }
    }

    // Final clean flush & cold-boot oracle verification
    s3.set_faults(clean_faults);
    if procs[active_idx].0.flush().is_ok()
        && let Some(cur) =
            read_sessions_and_check_indexes(procs[active_idx].0.conn(), "final_active", &mut violations)
    {
        expected = cur;
    }
    verify_cold_oracle(&s3, &expected, "final_cold_oracle", &mut violations);

    let s3_stats = s3.stats();
    WorldOutcome {
        world: world.to_string(),
        seed,
        steps,
        violations,
        trace_digest: trace.digest_hex(),
        trace: trace.lines,
        stats: serde_json::json!({
            "overlap_flushes": overlap_flushes,
            "lease_waits": lease_waits,
            "should_flush_rollbacks": should_flush_rollbacks,
            "vacuum_shrinks": vacuum_shrinks,
            "lease_handoffs": lease_handoffs,
            "compactions": compactions,
            "s3_412s": s3_stats.precondition_failures,
            "injected_503s": s3_stats.injected_503s,
            "injected_ambiguous_puts": s3_stats.injected_ambiguous_puts,
        }),
    }
}
