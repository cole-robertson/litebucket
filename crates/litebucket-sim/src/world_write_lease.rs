use std::collections::BTreeSet;
use std::sync::Arc;

use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError, VfsMutantHooks};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

const PREFIX: &str = "sim-write-lease";
const INITIAL_TOTAL_BALANCE: i64 = 10_000;
const NUM_ACCOUNTS: i64 = 5;
const TTL_MS: i64 = 4_000;
/// How far a server's clock can be off, in both directions. The lease only works as long as two clocks differ by less than a second.
const CLOCK_OFF_MS: i64 = 450;

fn lease_vfs_opts(mode: SyncMode, hooks: VfsMutantHooks) -> S3VfsOptions {
    let mut o = S3VfsOptions::new(PREFIX);
    o.sync_mode = mode;
    o.flush_interval_ms = 0; // DST drives flushes & lease polls deterministically!
    o.flush_max_pages = 32;
    o.write_lease = true;
    o.write_lease_ttl_ms = TTL_MS;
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

/// Time passes, and each server that runs does what its background threads do: it uploads commits that wait, and looks after its lease. The real
/// uploader begins right after a commit, and again 0.1 s after a failure.
fn pass(s3: &Arc<SimulatedS3>, nodes: &[Option<S3SqliteDb>], frozen: &[bool], ms: i64, uploads: bool, label: &str, violations: &mut Vec<String>) {
    two_owners(nodes, label, violations);
    for _ in 0..ms / 100 {
        s3.pass(100);
        for db in nodes.iter().zip(frozen).filter(|(_, frozen)| !**frozen).filter_map(|(node, _)| node.as_ref()) {
            db.upload_once(uploads);
            db.poll_write_lease_once();
        }
        two_owners(nodes, label, violations);
    }
}

/// While one server trusts its lease, no other one may. Otherwise the commits of one of them are lost, although they said OK.
fn two_owners(nodes: &[Option<S3SqliteDb>], label: &str, violations: &mut Vec<String>) {
    let owners: Vec<_> = (0..nodes.len()).filter(|&j| nodes[j].as_ref().is_some_and(S3SqliteDb::holds_write_lease)).collect();
    if owners.len() > 1 {
        violations.push(format!("{label}: TWO_OWNERS of the write lease: c{owners:?}"));
    }
}

/// The transfer was acknowledged and then dropped by a fence, with everything that waited before it.
const LOST: &str = "lost";

/// Execute a single transfer on `nodes[actor]`, deterministically driving cooperative
/// `yield_to` handoffs on any other live (non-frozen) node that holds the write lease!
#[allow(clippy::too_many_arguments)]
fn try_transfer_with_handoff(
    s3: &Arc<SimulatedS3>,
    nodes: &mut [Option<S3SqliteDb>],
    frozen: &[bool],
    actor: usize,
    from: i64,
    to: i64,
    amt: i64,
    tx_id: i64,
    use_pooled_conn: bool,
    uploads: bool,
    // The last txid that somebody wrote without the lease.
    written_without_lease: u64,
    violations: &mut Vec<String>,
) -> Result<bool, String> {
    for _attempt in 0..8 {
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
            let fences = std::cell::Cell::new(0);
            let up_to_date = std::cell::Cell::new(false);
            let run = (|| -> Result<bool, rusqlite::Error> {
                conn.execute_batch("BEGIN IMMEDIATE;")?;
                fences.set(db.stats().fenced_events);
                up_to_date.set(db.current_txid() >= written_without_lease);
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
            drop(pooled); // closing it uploads what waits
            // `actor` had the write lease all along, so nobody else can have written since BEGIN. If the
            // commit is dropped all the same, `actor` never was where it thought it was. (It can't know
            // about a writer without the lease, and may lose what it said OK to from RAM.)
            if matches!(run, Ok(true)) && db.stats().fenced_events > fences.get() {
                if up_to_date.get() {
                    violations.push(format!("ACKNOWLEDGED_TX_LOST id={tx_id}: c{actor} was fenced right after COMMIT"));
                }
                return Err(LOST.into());
            }
            run
        };

        match res {
            Ok(committed) => return Ok(committed),
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("locked") || msg.contains("busy") {
                    // Meanwhile, whoever has the lease uploads what waits, and hands it over.
                    pass(s3, nodes, frozen, 200, uploads, "while waiting", violations);
                    continue;
                }
                return Err(msg);
            }
        }
    }
    Err("busy_exhausted".to_string())
}

/// A process that writes without the lease, as Python, Node and plain URIs do by default, and then
/// cleans up like `litebucket compact`. Returns the last txid, if every commit was told to be safe.
fn write_without_the_lease(s3: &Arc<SimulatedS3>, tx_ids: std::ops::Range<i64>) -> Result<u64, String> {
    let mut o = S3VfsOptions::new(PREFIX);
    o.retain_txids = 3;
    let db = S3SqliteDb::open_with_store(s3.node_view("no-lease", true), o).map_err(|e| e.to_string())?;
    for id in tx_ids {
        db.conn()
            .execute("INSERT INTO ledger (id, src, dst, amt) VALUES (?1, 1, 1, 0)", [id])
            .map_err(|e| e.to_string())?;
    }
    db.compact_and_gc().map_err(|e| e.to_string())?;
    Ok(db.current_txid())
}

/// The transactions that a process would find if it started now.
fn ids_in_the_bucket(s3: &Arc<SimulatedS3>) -> BTreeSet<i64> {
    let ids = || -> Result<BTreeSet<i64>, Box<dyn std::error::Error>> {
        let db = S3SqliteDb::open_with_store(s3.quiet_copy().oracle_view(), S3VfsOptions::new(PREFIX))?;
        let mut ids = db.conn().prepare("SELECT id FROM ledger")?;
        Ok(ids.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?)
    };
    ids().unwrap_or_default()
}

/// What a node has said OK to since the last answer of a flush.
struct SinceFlush {
    node: String,
    ids: BTreeSet<i64>,
    /// [`SimulatedS3::doubts`] at that answer.
    doubts: u64,
    /// `Fenced`, but nothing was lost: an upload was in doubt, and somebody took over before it was settled.
    needless_reports: u64,
    /// It stood still for longer than its lease, so what waited in its memory may be lost.
    stood_still: bool,
    /// Commits that said OK and are lost, although it ran all the time.
    lost_while_running: u64,
}

/// Flushes, and compares the answer with the bucket. The answer is about every commit since the last one. OK:
/// all of them are there. `Fenced`: at least one isn't, but not which one.
fn flush_and_check(
    s3: &Arc<SimulatedS3>,
    db: &S3SqliteDb,
    label: &str,
    since: &mut SinceFlush,
    durable_ids: &mut BTreeSet<i64>,
    rolled_back_ids: &mut BTreeSet<i64>,
    violations: &mut Vec<String>,
) -> Result<bool, VfsError> {
    let told = db.flush();
    let lost = matches!(told, Err(VfsError::Fenced));
    if told.is_err() && !lost {
        return told;
    }
    let doubts = s3.doubts(&since.node);
    let in_doubt = std::mem::replace(&mut since.doubts, doubts) != doubts;
    if since.ids.is_empty() {
        return told;
    }
    let on_its_way = s3.commit_on_its_way(); // before the look, or it can land in between
    let there = ids_in_the_bucket(s3);
    let (kept, gone): (BTreeSet<_>, BTreeSet<_>) =
        std::mem::take(&mut since.ids).into_iter().partition(|id| there.contains(id));
    if !std::mem::take(&mut since.stood_still) {
        since.lost_while_running += gone.len() as u64;
    }
    if lost && gone.is_empty() {
        if in_doubt {
            since.needless_reports += 1;
        } else {
            violations.push(format!("{label}: LOSS_REPORTED_BUT_NOTHING_LOST ids={kept:?}"));
        }
    }
    if !lost && !gone.is_empty() {
        violations.push(format!("{label}: LOSS_NOT_REPORTED ids={gone:?}"));
    }
    durable_ids.extend(kept);
    // What is on its way can land after this look. Then `Fenced` was a false alarm, which is documented.
    if !on_its_way {
        rolled_back_ids.extend(gone);
    }
    told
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
    let hooks = crate::in_turn(hooks);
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
    let mut clock_rng = SimRng::new(seed ^ 0xC10C_0000_0000_0007);
    for server in ["c0", "c1", "c2"] {
        s3.set_clock(server, clock_rng.gen_range_i64(-500, 501), clock_rng.gen_range_i64(-CLOCK_OFF_MS, CLOCK_OFF_MS + 1));
    }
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
    let mut since_flush: Vec<SinceFlush> = (0..3)
        .map(|j| SinceFlush { node: format!("c{j}"), ids: BTreeSet::new(), doubts: 0, needless_reports: 0, stood_still: false, lost_while_running: 0 })
        .collect();
    let mut rolled_back_ids: BTreeSet<i64> = BTreeSet::new();
    let mut next_tx_id: i64 = 1;
    let mut migrated = false;

    let mut commits_ok = 0u64;
    let mut handoffs = 0u64;
    let mut sigstop_fences = 0u64;
    let mut sigkills = 0u64;
    let mut vacuums = 0u64;
    let mut written_without_lease = 0u64;
    // Drawn apart, and only in every third seed: the others stay what they were.
    let mut other_rng = SimRng::new(seed ^ 0x0E1E_A5E0_0000_0006);
    let has_writer_without_lease = seed.is_multiple_of(3);
    // Without it (`flush_interval_ms` 0), commits wait until the app flushes, or somebody else asks for the lease.
    let uploads = mode == SyncMode::Batched && (seed / 2).is_multiple_of(2);

    for step in 0..steps {
        let label = format!("step={step}");
        // While others write, too, each commit is uploaded before it says OK. Ten seconds after the last sign of them, commits wait in memory again.
        let pause = if clock_rng.chance(1, 6) { 12_000 } else { clock_rng.gen_range_i64(0, 1_500) };
        pass(&s3, &nodes, &frozen, pause, uploads, &label, &mut violations);
        if has_writer_without_lease && other_rng.chance(80, 1000) {
            let first = next_tx_id;
            next_tx_id += 4 + other_rng.gen_range(6) as i64;
            s3.set_faults(clean_faults);
            match write_without_the_lease(&s3, first..next_tx_id) {
                Ok(head) => {
                    written_without_lease = head;
                    durable_ids.extend(first..next_tx_id);
                }
                Err(e) => violations.push(format!("{label}: WRITER_WITHOUT_LEASE {e}")),
            }
            s3.set_faults(faults);
            trace.record(format!("step={step} written_without_lease up_to={written_without_lease}"));
            continue;
        }

        let roll = rng.gen_range(100);
        let actor = rng.gen_range(3);

        // Respawn dead node
        if nodes[actor].is_none() {
            s3.set_faults(clean_faults);
            nodes[actor] = open_sim_node(&s3, &format!("c{actor}"), mode, hooks).ok();
            frozen[actor] = false;
            staged_per_node[actor].clear();
            since_flush[actor].ids.clear();
            since_flush[actor].doubts = s3.doubts(&since_flush[actor].node);
            s3.set_faults(faults);
            trace.record(format!("step={step} respawn c{actor}"));
            continue;
        }

        // Unfreeze a SIGSTOP'd node cleanly and verify post-freeze fencing + recovery!
        if frozen[actor] {
            frozen[actor] = false;
            if let Some(ref db) = nodes[actor] {
                let had_staged = !staged_per_node[actor].is_empty();
                match flush_and_check(
                    &s3, db, &label, &mut since_flush[actor], &mut durable_ids, &mut rolled_back_ids, &mut violations,
                ) {
                    Ok(_) => staged_per_node[actor].clear(),
                    Err(VfsError::Fenced) => {
                        sigstop_fences += 1;
                        staged_per_node[actor].clear();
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
                &s3,
                &mut nodes,
                &frozen,
                actor,
                from,
                to,
                amt,
                tx_id,
                use_pool,
                uploads,
                written_without_lease,
                &mut violations,
            );
            // Next to a writer without the lease, a commit that waited can be gone in every step, and the
            // process may have caught up since. So only the bucket tells. The same goes for uploads in the background, which nobody asks.
            if has_writer_without_lease || mode == SyncMode::Batched {
                let there = ids_in_the_bucket(&s3);
                for (node, staged) in nodes.iter().zip(&mut staged_per_node) {
                    if node.as_ref().is_some_and(|db| db.stats().staged_pages == 0) {
                        durable_ids.extend(std::mem::take(staged).intersection(&there));
                    }
                }
            }
            // Any peer that cooperatively yielded flushed its staged rows to S3 (even if
            // `actor`'s own transfer subsequently hit insufficient funds or a transient 503!).
            for j in 0..3 {
                if j != actor && !frozen[j]
                    && let Some(ref p) = nodes[j]
                        && p.stats().staged_pages == 0 && !staged_per_node[j].is_empty() {
                            if p.was_fenced() {
                                let on_its_way = s3.commit_on_its_way();
                                let there = ids_in_the_bucket(&s3);
                                for id in std::mem::take(&mut staged_per_node[j]) {
                                    if there.contains(&id) {
                                        durable_ids.insert(id);
                                    } else if !on_its_way {
                                        rolled_back_ids.insert(id);
                                    }
                                }
                            } else {
                                durable_ids.extend(std::mem::take(&mut staged_per_node[j]));
                                handoffs += 1;
                            }
                        }
            }
            match xfer_res {
                Ok(true) => {
                    commits_ok += 1;
                    since_flush[actor].ids.insert(tx_id);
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
                Err(e) => {
                    if e == LOST {
                        staged_per_node[actor].clear();
                        since_flush[actor].ids.insert(tx_id); // it was told OK, so the loss has to be reported
                    }
                    trace.record(format!("step={step} xfer_err c{actor}"));
                }
            }
        } else if roll < 58 {
            // 2. Explicit ROLLBACK + SAVEPOINT rollback: must never leak rows or alter balances!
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
                match flush_and_check(
                    &s3, db, &label, &mut since_flush[actor], &mut durable_ids, &mut rolled_back_ids, &mut violations,
                ) {
                    Ok(_) => {
                        staged_per_node[actor].clear();
                        if rng.chance(500, 1000) {
                            db.release_write_lease();
                            handoffs += 1;
                        }
                    }
                    Err(VfsError::Fenced) => {
                        sigstop_fences += 1;
                        staged_per_node[actor].clear();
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
                since_flush[h].stood_still = true;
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
                    let mut gets_it = Err("busy_exhausted".to_string());
                    let mut left = 3 * TTL_MS;
                    while left > 0 && gets_it.as_ref().is_err_and(|e| e == "busy_exhausted") {
                        gets_it = try_transfer_with_handoff(
                            &s3, &mut nodes, &frozen, thief, 1, 2, 5, tx_id, false, uploads, written_without_lease, &mut violations,
                        );
                        left -= 8 * 200;
                    }
                    if gets_it.as_ref().is_err_and(|e| e == "busy_exhausted") {
                        violations.push(format!("{label}: NOBODY_CAN_WRITE: c{h} stands still, and c{thief} doesn't get the lease"));
                    }
                    if let Ok(true) = gets_it {
                        since_flush[thief].ids.insert(tx_id);
                        if let Some(ref tdb) = nodes[thief]
                            && flush_and_check(
                                &s3, tdb, &label, &mut since_flush[thief], &mut durable_ids, &mut rolled_back_ids, &mut violations,
                            )
                            .is_ok() {
                                staged_per_node[thief].clear();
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
                        match flush_and_check(
                            &s3, pdb, &label, &mut since_flush[j], &mut durable_ids, &mut rolled_back_ids, &mut violations,
                        ) {
                            Ok(_) => staged_per_node[j].clear(),
                            Err(VfsError::Fenced) => {
                                sigstop_fences += 1;
                                staged_per_node[j].clear();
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
                    if flush_and_check(
                        &s3, db, &label, &mut since_flush[actor], &mut durable_ids, &mut rolled_back_ids, &mut violations,
                    )
                    .is_ok()
                    {
                        staged_per_node[actor].clear();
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
                        match flush_and_check(
                            &s3, pdb, &label, &mut since_flush[j], &mut durable_ids, &mut rolled_back_ids, &mut violations,
                        ) {
                            Ok(_) => staged_per_node[j].clear(),
                            Err(VfsError::Fenced) => {
                                sigstop_fences += 1;
                                staged_per_node[j].clear();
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
                    let _ = flush_and_check(
                        &s3, db, &label, &mut since_flush[actor], &mut durable_ids, &mut rolled_back_ids, &mut violations,
                    );
                    let pages_before = db.stats().commit_pages;
                    if db.conn().execute("DELETE FROM scratch", []).is_ok()
                        && db.conn().execute_batch("VACUUM;").is_ok()
                    {
                        if flush_and_check(
                            &s3, db, &label, &mut since_flush[actor], &mut durable_ids, &mut rolled_back_ids, &mut violations,
                        )
                        .is_ok()
                        {
                            staged_per_node[actor].clear();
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
                // Dropped, it would upload what waits and give the lease back. A killed one does nothing any more.
                std::mem::forget(victim);
                staged_per_node[actor].clear();
                since_flush[actor].ids.clear();
                frozen[actor] = false;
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
                let _ = flush_and_check(
                    &s3, db, "final_flush", &mut since_flush[j], &mut durable_ids, &mut rolled_back_ids, &mut violations,
                );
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

    let lost_while_running = since_flush.iter().map(|s| s.lost_while_running).sum::<u64>();
    if lost_while_running > 0 && !has_writer_without_lease {
        violations.push(format!("LOST_WHILE_RUNNING: {lost_while_running} commits that said OK, on a server that ran all the time"));
    }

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
            "sigstop_fences": sigstop_fences,
            "sigkills": sigkills,
            "written_without_lease": written_without_lease,
            "vacuums": vacuums,
            "lost_while_running": lost_while_running,
            "needless_loss_reports": since_flush.iter().map(|s| s.needless_reports).sum::<u64>(),
            "migrated": migrated,
            "durable_txs": durable_ids.len(),
            "s3_412s": s3_stats.precondition_failures,
            "injected_503s": s3_stats.injected_503s,
            "injected_ambiguous_puts": s3_stats.injected_ambiguous_puts,
            "injected_late_puts": s3_stats.injected_late_puts,
            "late_puts_landed": s3_stats.late_puts_landed,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use litebucket_cas::BlockingObjectStore;

    /// The upload of a commit gets no answer. Somebody begins to restore the database, but gives up and writes nothing, so the
    /// txid stays free. The flush doesn't find the commit and says that it is lost. Then the upload lands.
    #[test]
    fn a_commit_can_land_after_the_flush_that_says_it_is_lost() {
        let quiet = SimFaultConfig::default();
        let mut landed_late = 0;
        for seed in 0..40 {
            let s3 = SimulatedS3::new(seed, quiet);
            let open = |name| open_sim_node(&s3, name, SyncMode::Batched, VfsMutantHooks::default()).unwrap();
            let db = open("c0");
            db.conn()
                .execute_batch(&format!(
                    "CREATE TABLE accounts (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL);
                     CREATE TABLE ledger (id INTEGER PRIMARY KEY);
                     INSERT INTO accounts VALUES (1, {INITIAL_TOTAL_BALANCE});"
                ))
                .unwrap();
            db.flush().unwrap();

            s3.set_faults(SimFaultConfig { late_put_per_mille: 1000, ..quiet });
            db.conn().execute("INSERT INTO ledger VALUES (1)", []).unwrap();
            db.flush().unwrap_err();
            // From here on every request gets its answer, but the upload stays on its way.
            s3.set_faults(SimFaultConfig { late_put_per_mille: 1, ..quiet });
            let (oracle, lock) = (s3.oracle_view(), format!("{PREFIX}/write_lock.json"));
            let mut lease: serde_json::Value = serde_json::from_slice(&oracle.get_object(&lock).unwrap().body).unwrap();
            lease["owner"] = "__ops_fence__".into();
            oracle.put_object(&lock, serde_json::to_vec(&lease).unwrap()).unwrap();
            db.expire_local_lease_for_sim();

            let mut since = SinceFlush { node: "c0".into(), ids: [1].into(), doubts: 0, needless_reports: 0, stood_still: false, lost_while_running: 0 };
            let (mut durable_ids, mut rolled_back_ids, mut violations) = Default::default();
            let told =
                flush_and_check(&s3, &db, "flush", &mut since, &mut durable_ids, &mut rolled_back_ids, &mut violations);
            s3.set_faults(quiet); // Now it arrives, unless it already has.
            if !matches!(told, Err(VfsError::Fenced)) || durable_ids.contains(&1) || !ids_in_the_bucket(&s3).contains(&1) {
                continue;
            }
            landed_late += 1;
            verify_cold_invariants(&s3, &durable_ids, &rolled_back_ids, false, "cold boot", &mut violations);
            assert!(violations.is_empty(), "seed {seed}: {violations:?}");
        }
        assert!(landed_late > 0, "the upload never arrived after the answer");
    }
}
