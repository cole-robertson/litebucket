use std::collections::BTreeSet;
use std::sync::Arc;

use litebucket_cas::BlockingObjectStore;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError, VfsMutantHooks};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

const PREFIX: &str = "sim-write-lease";
const INITIAL_TOTAL_BALANCE: i64 = 10_000;
const NUM_ACCOUNTS: i64 = 5;

fn lease_vfs_opts(mode: SyncMode, hooks: VfsMutantHooks) -> S3VfsOptions {
    let mut o = S3VfsOptions::new(PREFIX);
    o.sync_mode = mode;
    o.flush_interval_ms = 0; // DST drives flushes & lease polls deterministically!
    o.flush_max_pages = 32;
    o.write_lease = true;
    o.write_lease_ttl_ms = 4_000;
    o.auto_refresh_on_lock = true;
    o.refresh_interval_ms = 0;
    o.compact_every_txids = 8;
    o.retain_txids = 3;
    o.async_compact = false; // deterministic synchronous compaction inside DST
    o.cache_pages = 24;
    o.mutant_hooks = hooks;
    o
}

fn open_sim_node(
    s3: &Arc<SimulatedS3>,
    name: &str,
    mode: SyncMode,
    hooks: VfsMutantHooks,
) -> Result<S3SqliteDb, VfsError> {
    let store = s3.node_view(name, true);
    let db = S3SqliteDb::open_with_store(store, lease_vfs_opts(mode, hooks))?;
    // Freeze background wall-clock threads immediately so DST drives every poll/flush deterministically!
    db.set_simulated_sigstop(true);
    // Disable C-level sleep in busy_timeout so DST observes SQLITE_BUSY immediately and drives
    // the cooperative holder's `poll_write_lease_once()` synchronously.
    let _ = db.conn().execute_batch("PRAGMA busy_timeout = 0;");
    Ok(db)
}

/// Expire `{PREFIX}/write_lock.json` directly in S3 (simulating TTL expiry while a SIGSTOP'd
/// holder cannot renew its lease, without sleeping real wall-clock seconds).
fn expire_write_lock_in_s3(s3: &Arc<SimulatedS3>) {
    let oracle = s3.oracle_view();
    let lock_key = format!("{PREFIX}/write_lock.json");
    if let Ok(obj) = oracle.get_object(&lock_key)
        && let Ok(mut v) = serde_json::from_slice::<serde_json::Value>(&obj.body) {
            v["expires_at_ms"] = serde_json::json!(1);
            let _ = oracle.put_object(&lock_key, serde_json::to_vec(&v).unwrap());
        }
}

/// The node that holds the write lease, unless it is frozen or was fenced.
fn healthy_holder(nodes: &[Option<S3SqliteDb>], frozen: &[bool]) -> Option<usize> {
    (0..nodes.len()).find(|&j| {
        !frozen[j] && nodes[j].as_ref().is_some_and(|d| d.holds_write_lease() && !d.was_fenced())
    })
}

/// Execute a single transfer on `nodes[actor]`, deterministically driving cooperative
/// `yield_to` handoffs on any other live (non-frozen) node that holds the write lease!
#[allow(clippy::too_many_arguments)]
fn try_transfer_with_handoff(
    nodes: &mut [Option<S3SqliteDb>],
    frozen: &[bool],
    actor: usize,
    from: i64,
    to: i64,
    amt: i64,
    tx_id: i64,
    use_pooled_conn: bool,
) -> Result<bool, String> {
    for attempt in 0..8 {
        let res = {
            let db = nodes[actor].as_ref().ok_or_else(|| "node dead".to_string())?;
            let pooled = if use_pooled_conn {
                let c = db.open_pooled_conn().map_err(|e| e.to_string())?;
                let _ = c.execute_batch("PRAGMA busy_timeout = 0;");
                Some(c)
            } else {
                None
            };
            let conn = pooled.as_ref().unwrap_or_else(|| db.conn());
            let run = (|| -> Result<bool, rusqlite::Error> {
                conn.execute_batch("BEGIN IMMEDIATE;")?;
                let bal: i64 = conn.query_row(
                    "SELECT bal FROM accounts WHERE id = ?1",
                    [from],
                    |r| r.get(0),
                )?;
                if bal < amt {
                    conn.execute_batch("ROLLBACK;")?;
                    return Ok(false);
                }
                conn.execute("UPDATE accounts SET bal = bal - ?1 WHERE id = ?2", (amt, from))?;
                conn.execute("UPDATE accounts SET bal = bal + ?1 WHERE id = ?2", (amt, to))?;
                conn.execute(
                    "INSERT INTO ledger (id, src, dst, amt) VALUES (?1, ?2, ?3, ?4)",
                    (tx_id, from, to, amt),
                )?;
                conn.execute_batch("COMMIT;")?;
                Ok(true)
            })();
            if run.is_err() {
                let _ = conn.execute_batch("ROLLBACK;");
            }
            run
        };

        match res {
            Ok(committed) => return Ok(committed),
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("locked") || msg.contains("busy") {
                    // Drive every live (non-frozen) peer's cooperative lease poller so `yield_to`
                    // flushes staged commits and hands `write_lock.json` directly to `actor`!
                    for (j, peer) in nodes.iter().enumerate() {
                        if j != actor && !frozen[j]
                            && let Some(p) = peer {
                                // A renewal must notice the yield request as well as a poll.
                                if attempt % 2 == 0 {
                                    p.renew_write_lease_for_sim();
                                } else {
                                    let _ = p.poll_write_lease_once();
                                }
                            }
                    }
                    continue;
                }
                return Err(msg);
            }
        }
    }
    Err("busy_exhausted".to_string())
}

fn verify_cold_invariants(
    s3: &Arc<SimulatedS3>,
    durable_ledger_ids: &BTreeSet<i64>,
    rolled_back_ids: &BTreeSet<i64>,
    migrated: bool,
    step_label: &str,
    violations: &mut Vec<String>,
) -> Option<BTreeSet<i64>> {
    let cold = match S3SqliteDb::open_with_store(s3.oracle_view(), S3VfsOptions::new(PREFIX)) {
        Ok(d) => d,
        Err(e) => {
            violations.push(format!("{step_label}: COLD_OPEN_FAILED {e}"));
            return None;
        }
    };
    let chk: String = cold
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap_or_else(|e| format!("ERR:{e}"));
    if chk != "ok" {
        violations.push(format!("{step_label}: INTEGRITY_CHECK_FAILED ({chk})"));
    }
    if let Err(e) = cold.verify_ltx_chain() {
        violations.push(format!("{step_label}: LTX_CHAIN_VERIFY_FAILED ({e})"));
    }
    let sum_bal: i64 = cold
        .conn()
        .query_row("SELECT COALESCE(SUM(bal), 0) FROM accounts", [], |r| r.get(0))
        .unwrap_or(-1);
    if sum_bal != INITIAL_TOTAL_BALANCE {
        violations.push(format!(
            "{step_label}: BALANCE_CONSERVATION_VIOLATED expected={INITIAL_TOTAL_BALANCE} got={sum_bal}"
        ));
    }
    let min_bal: i64 = cold
        .conn()
        .query_row("SELECT COALESCE(MIN(bal), 0) FROM accounts", [], |r| r.get(0))
        .unwrap_or(-1);
    if min_bal < 0 {
        violations.push(format!("{step_label}: NEGATIVE_BALANCE min={min_bal}"));
    }
    if migrated
        && let Err(e) = cold
            .conn()
            .query_row("SELECT COUNT(note) FROM ledger", [], |r| r.get::<_, i64>(0))
        {
            violations.push(format!("{step_label}: MIGRATED_COLUMN_MISSING ({e})"));
        }

    let mut actual_ids = BTreeSet::new();
    if let Ok(mut st) = cold.conn().prepare("SELECT id FROM ledger ORDER BY id")
        && let Ok(rows) = st.query_map([], |r| r.get::<_, i64>(0)) {
            for id in rows.flatten() {
                actual_ids.insert(id);
            }
        }
    for &did in durable_ledger_ids {
        if !actual_ids.contains(&did) {
            violations.push(format!("{step_label}: DURABLE_TX_LOST id={did}"));
        }
    }
    for &bid in rolled_back_ids {
        if actual_ids.contains(&bid) {
            violations.push(format!("{step_label}: ROLLED_BACK_OR_ZOMBIE_TX_LEAKED id={bid}"));
        }
    }
    Some(actual_ids)
}

/// World 5: Deterministic Simulation of Distributed `write_lock.json` Cooperative Handoffs,
/// Multi-Container Rolling Cutovers, In-Process Pooled Connections, Live DDL, `VACUUM` (`xTruncate`),
/// `SIGSTOP` Zombie Freezes + TTL Expiry + Post-Fence Recovery, and Hard `SIGKILL` under S3 Faults.
pub fn run_write_lease_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    hooks: VfsMutantHooks,
    record_trace: bool,
) -> WorldOutcome {
    let mut rng = SimRng::new(seed ^ 0x1EA5_E001_5EED_0005);
    let mut trace = TraceLog::new(record_trace);
    let mut violations = Vec::new();
    let s3 = SimulatedS3::new(seed ^ 0x1EA5_E530_0000_0005, faults);
    let clean_faults = SimFaultConfig::default();

    // Alternate Batched (even seeds) and Strict (odd seeds) so BOTH production modes get fuzzed!
    let mode = if seed.is_multiple_of(2) {
        SyncMode::Batched
    } else {
        SyncMode::Strict
    };

    // Bootstrap accounts + ledger + bloat table cleanly
    s3.set_faults(clean_faults);
    let n0 = match open_sim_node(&s3, "c0", mode, hooks) {
        Ok(d) => d,
        Err(e) => {
            violations.push(format!("BOOTSTRAP_OPEN_FAILED: {e}"));
            return WorldOutcome {
                world: "write_lease".to_string(),
                seed,
                steps,
                violations,
                trace_digest: trace.digest_hex(),
                trace: trace.lines,
                stats: serde_json::json!({}),
            };
        }
    };
    let per_acct = INITIAL_TOTAL_BALANCE / NUM_ACCOUNTS;
    if let Err(e) = n0.conn().execute_batch(&format!(
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL);
         CREATE TABLE ledger (id INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, amt INTEGER NOT NULL);
         CREATE TABLE scratch (id INTEGER PRIMARY KEY AUTOINCREMENT, blob BLOB NOT NULL);
         INSERT INTO accounts VALUES (1, {per_acct}), (2, {per_acct}), (3, {per_acct}), (4, {per_acct}), (5, {per_acct});"
    )) {
        violations.push(format!("BOOTSTRAP_SQL_FAILED: {e}"));
    }
    let _ = n0.flush();

    let n1 = open_sim_node(&s3, "c1", mode, hooks).ok();
    let n2 = open_sim_node(&s3, "c2", mode, hooks).ok();
    let mut nodes: Vec<Option<S3SqliteDb>> = vec![Some(n0), n1, n2];
    let mut frozen = vec![false; 3];
    s3.set_faults(faults);

    let mut durable_ids: BTreeSet<i64> = BTreeSet::new();
    let mut staged_per_node: Vec<BTreeSet<i64>> = vec![BTreeSet::new(); 3];
    let mut rolled_back_ids: BTreeSet<i64> = BTreeSet::new();
    let mut next_tx_id: i64 = 1;
    let mut migrated = false;

    let mut commits_ok = 0u64;
    let mut handoffs = 0u64;
    let mut sigstop_fences = 0u64;
    let mut sigkills = 0u64;
    let mut vacuums = 0u64;
    let mut idle_releases = 0u64;
    let mut late_renewals = 0u64;

    for step in 0..steps {
        let roll = rng.gen_range(100);
        let actor = rng.gen_range(3);

        // Respawn dead node
        if nodes[actor].is_none() {
            s3.set_faults(clean_faults);
            nodes[actor] = open_sim_node(&s3, &format!("c{actor}"), mode, hooks).ok();
            frozen[actor] = false;
            staged_per_node[actor].clear();
            s3.set_faults(faults);
            trace.record(format!("step={step} respawn c{actor}"));
            continue;
        }

        // Unfreeze a SIGSTOP'd node cleanly and verify post-freeze fencing + recovery!
        if frozen[actor] {
            frozen[actor] = false;
            if let Some(ref db) = nodes[actor] {
                let had_staged = !staged_per_node[actor].is_empty();
                match db.flush() {
                    Ok(true) => {
                        durable_ids.extend(std::mem::take(&mut staged_per_node[actor]));
                    }
                    Ok(false) => {
                        staged_per_node[actor].clear();
                    }
                    Err(VfsError::Fenced) => {
                        sigstop_fences += 1;
                        // Stale zombie staged commits MUST NOT appear in S3!
                        rolled_back_ids.extend(std::mem::take(&mut staged_per_node[actor]));
                        if had_staged && db.stats().staged_pages != 0 {
                            violations.push(format!(
                                "step {step}: ZOMBIE_STAGED_NOT_CLEARED c{actor}"
                            ));
                        }
                    }
                    Err(_) => {
                        // Transient 503: keep staged conservative
                    }
                }
            }
            trace.record(format!("step={step} sigcont c{actor}"));
            continue;
        }

        if roll < 46 {
            // 1. Bank transfer (30% of the time via a pooled second connection on the same node!)
            let from = (rng.gen_range(NUM_ACCOUNTS as usize) as i64) + 1;
            let mut to = (rng.gen_range(NUM_ACCOUNTS as usize) as i64) + 1;
            if to == from {
                to = (to % NUM_ACCOUNTS) + 1;
            }
            let amt = (rng.gen_range(150) as i64) + 1;
            let tx_id = next_tx_id;
            next_tx_id += 1;
            let use_pool = rng.chance(300, 1000);

            let xfer_res = try_transfer_with_handoff(
                &mut nodes,
                &frozen,
                actor,
                from,
                to,
                amt,
                tx_id,
                use_pool,
            );
            // Any peer that cooperatively yielded flushed its staged rows to S3 (even if
            // `actor`'s own transfer subsequently hit insufficient funds or a transient 503!).
            for j in 0..3 {
                if j != actor && !frozen[j]
                    && let Some(ref p) = nodes[j]
                        && p.stats().staged_pages == 0 && !staged_per_node[j].is_empty() {
                            if p.was_fenced() {
                                rolled_back_ids.extend(std::mem::take(&mut staged_per_node[j]));
                            } else {
                                durable_ids.extend(std::mem::take(&mut staged_per_node[j]));
                                handoffs += 1;
                            }
                        }
            }
            match xfer_res {
                Ok(true) => {
                    commits_ok += 1;
                    if mode == SyncMode::Strict
                        || nodes[actor]
                            .as_ref()
                            .map(|d| d.stats().staged_pages == 0)
                            .unwrap_or(false)
                    {
                        durable_ids.extend(std::mem::take(&mut staged_per_node[actor]));
                        durable_ids.insert(tx_id);
                    } else {
                        staged_per_node[actor].insert(tx_id);
                    }
                    trace.record(format!("step={step} xfer c{actor} {from}->{to} amt={amt} id={tx_id} pool={use_pool}"));
                }
                Ok(false) => {
                    trace.record(format!("step={step} xfer_insuff c{actor} {from}->{to}"));
                }
                Err(_) => {
                    trace.record(format!("step={step} xfer_err c{actor}"));
                }
            }
        } else if roll < 49 {
            // 2a. The lease ended in S3 because its renewals were late, a peer took it over, and
            // only then the renewal arrives. It must not bring the old lease back.
            let holder = healthy_holder(&nodes, &frozen);
            if let Some(actor) = holder
                && let thief = (actor + 1) % 3
                && !frozen[thief]
                && nodes[thief].is_some()
            {
                s3.set_faults(clean_faults);
                expire_write_lock_in_s3(&s3);
                // From here on the holder's unsaved commits are not guaranteed any more.
                staged_per_node[actor].clear();
                let tx_id = next_tx_id;
                next_tx_id += 1;
                if let Ok(true) = try_transfer_with_handoff(
                    &mut nodes, &frozen, thief, 3, 4, 1, tx_id, false,
                ) {
                    commits_ok += 1;
                    staged_per_node[thief].insert(tx_id);
                    if let (Some(old), Some(new)) = (&nodes[actor], &nodes[thief]) {
                        old.renew_write_lease_for_sim();
                        if old.holds_write_lease() && new.holds_write_lease() {
                            violations.push(format!("step {step}: TWO_LEASE_HOLDERS c{actor} c{thief}"));
                        }
                        let _ = old.flush();
                        if new.flush().is_ok() {
                            durable_ids.extend(std::mem::take(&mut staged_per_node[thief]));
                        }
                    }
                }
                s3.set_faults(faults);
                late_renewals += 1;
                trace.record(format!("step={step} late_renewal c{actor}"));
                if !violations.is_empty() {
                    break;
                }
            }
        } else if roll < 52 {
            // 2. The lease holder goes idle and a peer writes at once. Whether the idle release
            // happened or was refused (staged commits), every commit a healthy holder acknowledged
            // must be in S3 once the peer has the lease.
            let holder = healthy_holder(&nodes, &frozen);
            if let Some(actor) = holder
                && let thief = (actor + 1) % 3
                && !frozen[thief]
                && nodes[thief].is_some()
            {
                s3.set_faults(clean_faults);
                let released = nodes[actor]
                    .as_ref()
                    .is_some_and(|d| d.release_idle_write_lease_for_sim());
                idle_releases += u64::from(released);
                let tx_id = next_tx_id;
                next_tx_id += 1;
                let transfer = try_transfer_with_handoff(
                    &mut nodes, &frozen, thief, 2, 3, 1, tx_id, false,
                );
                if let (Some(old), Some(new)) = (&nodes[actor], &nodes[thief]) {
                    let new_saved = new.flush().is_ok();
                    let _ = old.flush();
                    if transfer == Ok(true) && new_saved {
                        commits_ok += 1;
                        durable_ids.insert(tx_id);
                        durable_ids.extend(std::mem::take(&mut staged_per_node[thief]));
                    }
                    if released || new.holds_write_lease() {
                        durable_ids.extend(std::mem::take(&mut staged_per_node[actor]));
                    }
                }
                let label = format!("step={step} idle_release_c{actor}");
                if let Some(actual) = verify_cold_invariants(
                    &s3, &durable_ids, &rolled_back_ids, migrated, &label, &mut violations,
                ) {
                    durable_ids = actual;
                }
                s3.set_faults(faults);
                trace.record(format!("step={step} idle_release c{actor} released={released}"));
                if !violations.is_empty() {
                    break;
                }
            }
        } else if roll < 58 {
            // 2b. Explicit ROLLBACK + SAVEPOINT rollback: must never leak rows or alter balances!
            let ghost_id = -(step as i64 + 1000);
            if let Some(ref db) = nodes[actor] {
                let _ = db.conn().execute_batch(&format!(
                    "BEGIN IMMEDIATE;
                     UPDATE accounts SET bal = bal - 500 WHERE id = 1;
                     INSERT INTO ledger VALUES ({ghost_id}, 1, 2, 500);
                     ROLLBACK;"
                ));
                let _ = db.conn().execute_batch("ROLLBACK;");
                rolled_back_ids.insert(ghost_id);
            }
            trace.record(format!("step={step} rollback c{actor}"));
        } else if roll < 70 {
            // 3. Explicit durability flush (or cooperative graceful lease release!)
            if let Some(ref db) = nodes[actor] {
                match db.flush() {
                    Ok(flushed) => {
                        if flushed || db.stats().staged_pages == 0 {
                            durable_ids.extend(std::mem::take(&mut staged_per_node[actor]));
                        }
                        if rng.chance(500, 1000) {
                            db.release_write_lease();
                            handoffs += 1;
                        }
                    }
                    Err(VfsError::Fenced) => {
                        sigstop_fences += 1;
                        rolled_back_ids.extend(std::mem::take(&mut staged_per_node[actor]));
                    }
                    Err(_) => {}
                }
            }
            trace.record(format!("step={step} flush_or_release c{actor}"));
        } else if roll < 80 {
            // 4. SIGSTOP zombie freeze + TTL expiry -> peer steals lease & commits!
            let holder = (0..3).find(|&j| {
                !frozen[j]
                    && nodes[j]
                        .as_ref()
                        .map(|d| d.holds_write_lease())
                        .unwrap_or(false)
            });
            if let Some(h) = holder {
                frozen[h] = true;
                // Advance simulated time past `write_lease_ttl_ms`: expire `write_lock.json` in S3
                // AND expire every node's in-RAM `lease_held_until` monotonic deadline (keeping
                // `staged_pages` intact so `SIGCONT` flush fencing is still exercised!).
                expire_write_lock_in_s3(&s3);
                for node in nodes.iter().flatten() {
                    node.expire_local_lease_for_sim();
                }
                // Once a frozen container's lease expires past TTL, its unflushed in-RAM batched
                // buffer is no longer guaranteed durable (may be fenced/discarded if another node
                // claims the expired lease before `h` wakes up).
                staged_per_node[h].clear();
                // Immediately have a DIFFERENT node steal the expired lease & commit a transfer!
                let thief = (h + 1) % 3;
                if nodes[thief].is_some() && !frozen[thief] {
                    let tx_id = next_tx_id;
                    next_tx_id += 1;
                    s3.set_faults(clean_faults);
                    if let Ok(true) = try_transfer_with_handoff(
                        &mut nodes, &frozen, thief, 1, 2, 5, tx_id, false,
                    ) {
                        if let Some(ref tdb) = nodes[thief]
                            && tdb.flush().is_ok() {
                                durable_ids.extend(std::mem::take(&mut staged_per_node[thief]));
                                durable_ids.insert(tx_id);
                                // S3 has now advanced past frozen zombie `h`: clear its unflushed
                                // staged tracker (note: if an earlier ambiguous PUT had already
                                // committed some of those rows before SIGSTOP, they are already in S3
                                // rather than rolled back; only genuinely unflushed rows vanish).
                                staged_per_node[h].clear();
                            }
                        commits_ok += 1;
                    }
                    s3.set_faults(faults);
                }
                trace.record(format!("step={step} sigstop_freeze c{h}"));
            }
        } else if roll < 88 && !migrated {
            // 5. Live DDL schema migration (`ALTER TABLE ADD COLUMN` + `CREATE INDEX`)
            s3.set_faults(clean_faults);
            for (j, p) in nodes.iter().enumerate() {
                if j != actor && !frozen[j]
                    && let Some(pdb) = p {
                        match pdb.flush() {
                            Ok(_) => durable_ids.extend(std::mem::take(&mut staged_per_node[j])),
                            Err(VfsError::Fenced) => {
                                sigstop_fences += 1;
                                rolled_back_ids.extend(std::mem::take(&mut staged_per_node[j]));
                            }
                            Err(_) => {}
                        }
                        pdb.release_write_lease();
                    }
            }
            if let Some(ref db) = nodes[actor]
                && db
                    .conn()
                    .execute_batch(
                        "ALTER TABLE ledger ADD COLUMN note TEXT NOT NULL DEFAULT 'ok';
                         CREATE INDEX idx_ledger_src ON ledger(src);",
                    )
                    .is_ok()
                {
                    if db.flush().is_ok() {
                        durable_ids.extend(std::mem::take(&mut staged_per_node[actor]));
                    }
                    migrated = true;
                }
            s3.set_faults(faults);
            trace.record(format!("step={step} ddl_migrate c{actor} ok={migrated}"));
        } else if roll < 94 {
            // 6. Bloat + DELETE + VACUUM (`xTruncate`) under write_lease!
            s3.set_faults(clean_faults);
            for (j, p) in nodes.iter().enumerate() {
                if j != actor && !frozen[j]
                    && let Some(pdb) = p {
                        match pdb.flush() {
                            Ok(_) => durable_ids.extend(std::mem::take(&mut staged_per_node[j])),
                            Err(VfsError::Fenced) => {
                                sigstop_fences += 1;
                                rolled_back_ids.extend(std::mem::take(&mut staged_per_node[j]));
                            }
                            Err(_) => {}
                        }
                        pdb.release_write_lease();
                    }
            }
            if let Some(ref db) = nodes[actor] {
                let bloat = vec![0xABu8; 40_000];
                let ok_ins = (0..3).all(|_| {
                    db.conn()
                        .execute("INSERT INTO scratch (blob) VALUES (?1)", [&bloat])
                        .is_ok()
                });
                if ok_ins {
                    let _ = db.flush();
                    let pages_before = db.stats().commit_pages;
                    if db.conn().execute("DELETE FROM scratch", []).is_ok()
                        && db.conn().execute_batch("VACUUM;").is_ok()
                    {
                        if db.flush().is_ok() {
                            durable_ids.extend(std::mem::take(&mut staged_per_node[actor]));
                        }
                        let pages_after = db.stats().commit_pages;
                        if pages_before > 20 && pages_after >= pages_before {
                            violations.push(format!(
                                "step {step}: VACUUM_DID_NOT_SHRINK before={pages_before} after={pages_after}"
                            ));
                        }
                        vacuums += 1;
                    }
                }
            }
            s3.set_faults(faults);
            trace.record(format!("step={step} vacuum c{actor}"));
        } else {
            // 7. Hard SIGKILL of a container (unflushed staged rows vanish; durable rows survive!)
            if let Some(victim) = nodes[actor].take() {
                let victim_held_lease = victim.holds_write_lease();
                drop(victim);
                staged_per_node[actor].clear();
                frozen[actor] = false;
                if victim_held_lease {
                    expire_write_lock_in_s3(&s3);
                }
                sigkills += 1;

                s3.set_faults(clean_faults);
                if let Some(actual) = verify_cold_invariants(
                    &s3,
                    &durable_ids,
                    &rolled_back_ids,
                    migrated,
                    &format!("step={step} sigkill_c{actor}"),
                    &mut violations,
                ) {
                    durable_ids = actual;
                }
                s3.set_faults(faults);
            }
            trace.record(format!("step={step} sigkill c{actor}"));
        }
    }

    // Final graceful drain + cold-boot oracle verification!
    s3.set_faults(clean_faults);
    for (j, node) in nodes.iter().enumerate() {
        if let Some(db) = node
            && !frozen[j] {
                match db.flush() {
                    Ok(true) => durable_ids.extend(std::mem::take(&mut staged_per_node[j])),
                    Ok(false) => {
                        if !db.was_fenced() {
                            durable_ids.extend(std::mem::take(&mut staged_per_node[j]));
                        }
                    }
                    Err(VfsError::Fenced) => {
                        rolled_back_ids.extend(std::mem::take(&mut staged_per_node[j]));
                    }
                    Err(_) => {}
                }
                db.release_write_lease();
            }
    }
    let _ = verify_cold_invariants(
        &s3,
        &durable_ids,
        &rolled_back_ids,
        migrated,
        "final_cold_boot",
        &mut violations,
    );

    let s3_stats = s3.stats();
    WorldOutcome {
        world: "write_lease".to_string(),
        seed,
        steps,
        violations,
        trace_digest: trace.digest_hex(),
        trace: trace.lines,
        stats: serde_json::json!({
            "mode": format!("{mode:?}"),
            "commits_ok": commits_ok,
            "handoffs": handoffs,
            "idle_releases": idle_releases,
            "late_renewals": late_renewals,
            "sigstop_fences": sigstop_fences,
            "sigkills": sigkills,
            "vacuums": vacuums,
            "migrated": migrated,
            "durable_txs": durable_ids.len(),
            "s3_412s": s3_stats.precondition_failures,
            "injected_503s": s3_stats.injected_503s,
            "injected_ambiguous_puts": s3_stats.injected_ambiguous_puts,
        }),
    }
}
