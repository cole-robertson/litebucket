use std::collections::{BTreeMap, BTreeSet, VecDeque};

use litebucket_vfs::{S3SqliteDb, S3VfsOptions, VfsMutantHooks};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

const TENANTS: [&str; 5] = ["acme", "globex", "initech", "umbrella", "stark"];
const TENANT_INITIAL_TOTAL: i64 = 4 * 5_000;

struct TenantLruNode {
    id: String,
    is_worker: bool,
    max_open: usize,
    handles: BTreeMap<String, (S3SqliteDb, u64)>,
    lru: VecDeque<(String, u64)>,
    tick: u64,
    evictions: u64,
    partitioned: bool,
    /// Optional paused mid-transaction `(tenant, tag)` right before COMMIT so two nodes genuinely
    /// race on the SAME tenant's next `txid` and exercise real 412 catch-up & retry!
    in_flight_race: Option<(String, String)>,
}

impl TenantLruNode {
    fn new(id: impl Into<String>, is_worker: bool, max_open: usize) -> Self {
        Self {
            id: id.into(),
            is_worker,
            max_open,
            handles: BTreeMap::new(),
            lru: VecDeque::new(),
            tick: 0,
            evictions: 0,
            partitioned: false,
            in_flight_race: None,
        }
    }

    fn kill_wipe(&mut self) {
        self.handles.clear();
        self.lru.clear();
        self.in_flight_race = None;
    }

    fn get_or_open(
        &mut self,
        s3: &std::sync::Arc<SimulatedS3>,
        tenant: &str,
        vfs_mutants: VfsMutantHooks,
    ) -> Result<&mut S3SqliteDb, litebucket_vfs::VfsError> {
        if self.handles.contains_key(tenant) {
            self.tick += 1;
            let t = self.tick;
            self.handles.get_mut(tenant).unwrap().1 = t;
            self.lru.push_back((tenant.to_string(), t));
            return Ok(&mut self.handles.get_mut(tenant).unwrap().0);
        }
        let mut opts = S3VfsOptions::new(format!("mt/tenants/{tenant}"));
        opts.cache_pages = 24;
        opts.mutant_hooks = vfs_mutants;
        let db = S3SqliteDb::open_with_store(s3.node_view(&self.id, true), opts)?;
        self.tick += 1;
        let t = self.tick;
        self.handles.insert(tenant.to_string(), (db, t));
        self.lru.push_back((tenant.to_string(), t));
        while self.handles.len() > self.max_open {
            if let Some((cand, stamp)) = self.lru.pop_front() {
                if self.handles.get(&cand).map(|(_, s)| *s == stamp).unwrap_or(false) {
                    self.handles.remove(&cand);
                    self.evictions += 1;
                }
            } else {
                break;
            }
        }
        Ok(&mut self.handles.get_mut(tenant).unwrap().0)
    }
}

/// World 3: Deterministic Simulation of Tier 3 (Multi-Instance Stateless Web + Separate Flex Worker, DB-per-Tenant)
/// Exercises:
/// - 3 stateless Web Nodes + 2 independent Flex Workers across 5 isolated tenant SQLite DBs
/// - `max_open = 2` forcing aggressive LRU eviction across tenants on every node
/// - Cross-node same-tenant write collisions (automatic 412 catch-up & retry!)
/// - Per-tenant ledger conservation, independent Flex Worker job execution, zero cross-tenant leakage
/// - Random SIGKILLs, network partitions, transient S3 503s, and ambiguous-outcome PUTs
pub fn run_multitenant_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    vfs_mutants: VfsMutantHooks,
    keep_trace: bool,
) -> WorldOutcome {
    let vfs_mutants = crate::in_turn(vfs_mutants);
    let mut rng = SimRng::new(seed);
    let mut trace = TraceLog::new(keep_trace);
    let mut violations = Vec::new();
    let s3 = SimulatedS3::new(seed, faults);

    // Bootstrap all 5 tenant DBs cleanly before fault storm
    let saved_faults = faults;
    s3.set_faults(SimFaultConfig {
        error_503_per_mille: 0,
        ambiguous_put_per_mille: 0,
        late_put_per_mille: 0,
        ..faults
    });
    for &t in &TENANTS {
        let mut opts = S3VfsOptions::new(format!("mt/tenants/{t}"));
        opts.mutant_hooks = vfs_mutants;
        let db = S3SqliteDb::open_with_store(s3.node_view("boot", true), opts).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, balance INTEGER NOT NULL CHECK(balance >= 0));
                 CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, tag TEXT NOT NULL UNIQUE, actor TEXT NOT NULL);
                 CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, uid TEXT NOT NULL UNIQUE, status TEXT NOT NULL DEFAULT 'pending', worker TEXT);",
            )
            .unwrap();
        db.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
        for acct in 1..=4i64 {
            db.conn()
                .execute(
                    "INSERT INTO accounts (id, tenant, balance) VALUES (?1, ?2, 5000)",
                    (acct, t),
                )
                .unwrap();
        }
        db.conn().execute_batch("COMMIT").unwrap();
    }
    s3.set_faults(saved_faults);

    let mut nodes = [TenantLruNode::new("web-0", false, 2),
        TenantLruNode::new("web-1", false, 2),
        TenantLruNode::new("web-2", false, 2),
        TenantLruNode::new("worker-0", true, 2),
        TenantLruNode::new("worker-1", true, 2)];

    let mut acked_events: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut pending_queue: VecDeque<(String, String)> = VecDeque::new();
    let mut acked_jobs: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut seq = 0u64;
    let mut kills = 0u64;
    let mut jobs_done = 0u64;

    for step in 0..steps {
        let idx = rng.gen_range(nodes.len());
        let action = rng.gen_range(100);
        // Bias 50% of traffic onto "acme" to guarantee heavy 3-way same-tenant contention!
        let tenant = if rng.chance(1, 2) {
            TENANTS[0]
        } else {
            TENANTS[rng.gen_range(TENANTS.len())]
        };

        if nodes[idx].is_worker {
            // Flex Worker pops a queued tenant job and writes directly to that tenant's DB!
            if action < 75 {
                if let Some((qt, juid)) = pending_queue.pop_front() {
                    let wid = nodes[idx].id.clone();
                    match nodes[idx].get_or_open(&s3, &qt, vfs_mutants) {
                        Ok(db) => {
                            let j_c = juid.clone();
                            let w_c = wid.clone();
                            let r = db.write_with_retry(8, move |c| {
                                let changed = c.execute(
                                    "UPDATE jobs SET status = 'done', worker = ?1 WHERE uid = ?2 AND status = 'pending'",
                                    (&w_c, &j_c),
                                )?;
                                if changed > 0 {
                                    c.execute(
                                        "INSERT OR IGNORE INTO events (tag, actor) VALUES (?1, ?2)",
                                        (format!("done:{j_c}"), &w_c),
                                    )?;
                                }
                                Ok(changed)
                            });
                            if r.is_ok() {
                                jobs_done += 1;
                                // 25% of the time simulate worker crashing AFTER SQLite commit but BEFORE
                                // deleting the queue notice -> another worker receives duplicate delivery and
                                // must be 100% idempotent (exactly-once side-effect row)!
                                if rng.chance(1, 4) {
                                    pending_queue.push_back((qt.clone(), juid.clone()));
                                    nodes[idx].kill_wipe();
                                    kills += 1;
                                    trace.record(format!("step={step} worker_crash_before_ack {wid} tenant={qt} job={juid}"));
                                } else {
                                    trace.record(format!("step={step} worker_done {wid} tenant={qt} job={juid}"));
                                }
                            } else {
                                // Requeue on transient 503/partition
                                pending_queue.push_back((qt, juid));
                            }
                        }
                        Err(_) => pending_queue.push_back((qt, juid)),
                    }
                }
            } else if action < 88 {
                nodes[idx].kill_wipe();
                kills += 1;
                trace.record(format!("step={step} sigkill {}", nodes[idx].id));
            } else {
                nodes[idx].partitioned = !nodes[idx].partitioned;
                s3.set_partitioned(&nodes[idx].id, nodes[idx].partitioned);
            }
            continue;
        }

        // If this web node has a paused mid-transaction on a tenant, attempt COMMIT now (real 412 race!)
        if let Some((rt, rtag)) = nodes[idx].in_flight_race.take() {
            let wid = nodes[idx].id.clone();
            if let Some((db, _)) = nodes[idx].handles.get_mut(&rt) {
                match db.conn().execute_batch("COMMIT") {
                    Ok(()) => {
                        acked_events.entry(rt.clone()).or_default().insert(rtag.clone());
                        trace.record(format!("step={step} mt_race_commit_ok {wid} tenant={rt} tag={rtag}"));
                    }
                    Err(_) => {
                        let _ = db.conn().execute_batch("ROLLBACK");
                        let fenced = db.was_fenced();
                        let _ = db.catch_up();
                        trace.record(format!("step={step} mt_race_commit_fenced {wid} tenant={rt} fenced={fenced}"));
                    }
                }
            }
            continue;
        }

        // Stateless Web Node operations
        match action {
            // 0..38: Tenant ledger transfer + event row
            0..=37 => {
                seq += 1;
                let tag = format!("ev-{seed}-{seq}");
                let from = rng.gen_range_i64(1, 5);
                let to = (from % 4) + 1;
                let amt = rng.gen_range_i64(1, 200);
                let wid = nodes[idx].id.clone();
                if let Ok(db) = nodes[idx].get_or_open(&s3, tenant, vfs_mutants) {
                    let tag_c = tag.clone();
                    let w_c = wid.clone();
                    let r = db.write_with_retry(8, move |c| {
                        let bal: i64 = c.query_row(
                            "SELECT balance FROM accounts WHERE id = ?1",
                            [from],
                            |r| r.get(0),
                        )?;
                        if bal < amt {
                            return Ok(false);
                        }
                        c.execute("UPDATE accounts SET balance = balance - ?1 WHERE id = ?2", (amt, from))?;
                        c.execute("UPDATE accounts SET balance = balance + ?1 WHERE id = ?2", (amt, to))?;
                        c.execute("INSERT INTO events (tag, actor) VALUES (?1, ?2)", (&tag_c, &w_c))?;
                        Ok(true)
                    });
                    if matches!(r, Ok(true)) {
                        acked_events.entry(tenant.to_string()).or_default().insert(tag.clone());
                        trace.record(format!("step={step} web_tx {wid} tenant={tenant} tag={tag}"));
                    }
                }
            }
            // 38..55: Phase 1 of an INTERLEAVED same-tenant transfer (pauses right before COMMIT!)
            38..=54 => {
                seq += 1;
                let tag = format!("race-{seed}-{seq}");
                let from = rng.gen_range_i64(1, 5);
                let to = (from % 4) + 1;
                let amt = rng.gen_range_i64(1, 40);
                let wid = nodes[idx].id.clone();
                if let Ok(db) = nodes[idx].get_or_open(&s3, tenant, vfs_mutants)
                    && db.catch_up().is_ok() {
                        let ok = (|| -> rusqlite::Result<bool> {
                            db.conn().execute_batch("BEGIN IMMEDIATE")?;
                            let bal: i64 = db.conn().query_row(
                                "SELECT balance FROM accounts WHERE id = ?1",
                                [from],
                                |r| r.get(0),
                            )?;
                            if bal < amt {
                                db.conn().execute_batch("ROLLBACK")?;
                                return Ok(false);
                            }
                            db.conn().execute("UPDATE accounts SET balance = balance - ?1 WHERE id = ?2", (amt, from))?;
                            db.conn().execute("UPDATE accounts SET balance = balance + ?1 WHERE id = ?2", (amt, to))?;
                            db.conn().execute("INSERT INTO events (tag, actor) VALUES (?1, ?2)", (&tag, &wid))?;
                            Ok(true)
                        })();
                        if matches!(ok, Ok(true)) {
                            nodes[idx].in_flight_race = Some((tenant.to_string(), tag.clone()));
                            trace.record(format!("step={step} mt_race_begin {wid} tenant={tenant} tag={tag}"));
                        } else {
                            let _ = db.conn().execute_batch("ROLLBACK");
                        }
                    }
            }
            // 55..75: Enqueue Flex Worker job in tenant DB
            55..=74 => {
                seq += 1;
                let juid = format!("j-{seed}-{seq}");
                let wid = nodes[idx].id.clone();
                if let Ok(db) = nodes[idx].get_or_open(&s3, tenant, vfs_mutants) {
                    let j_c = juid.clone();
                    let r = db.write_with_retry(8, move |c| {
                        c.execute("INSERT OR IGNORE INTO jobs (uid, status) VALUES (?1, 'pending')", [&j_c])?;
                        Ok(())
                    });
                    if r.is_ok() {
                        acked_jobs.entry(tenant.to_string()).or_default().insert(juid.clone());
                        pending_queue.push_back((tenant.to_string(), juid.clone()));
                        trace.record(format!("step={step} enqueue {wid} tenant={tenant} job={juid}"));
                    }
                }
            }
            // 75..88: SIGKILL web node + wipe all open handles
            75..=87 => {
                nodes[idx].kill_wipe();
                kills += 1;
                trace.record(format!("step={step} sigkill {}", nodes[idx].id));
            }
            // 88..100: Toggle network partition
            _ => {
                nodes[idx].partitioned = !nodes[idx].partitioned;
                s3.set_partitioned(&nodes[idx].id, nodes[idx].partitioned);
            }
        }
    }

    // Drain any remaining pending jobs cleanly with faults off
    s3.clear_all_partitions();
    s3.set_faults(SimFaultConfig {
        error_503_per_mille: 0,
        ambiguous_put_per_mille: 0,
        late_put_per_mille: 0,
        ..faults
    });
    while let Some((qt, juid)) = pending_queue.pop_front() {
        if let Ok(db) = nodes[3].get_or_open(&s3, &qt, vfs_mutants) {
            let j_c = juid.clone();
            let _ = db.write_with_retry(8, move |c| {
                let changed = c.execute(
                    "UPDATE jobs SET status = 'done', worker = 'worker-0' WHERE uid = ?1 AND status = 'pending'",
                    [&j_c],
                )?;
                if changed > 0 {
                    c.execute(
                        "INSERT OR IGNORE INTO events (tag, actor) VALUES (?1, 'worker-0')",
                        [format!("done:{j_c}")],
                    )?;
                }
                Ok(())
            });
            jobs_done += 1;
        }
    }

    // Verify EVERY tenant DB independently on a fresh cold-booted oracle!
    for &t in &TENANTS {
        match S3SqliteDb::open_with_store(s3.oracle_view(), S3VfsOptions::new(format!("mt/tenants/{t}"))) {
            Err(e) => violations.push(format!("TENANT_OPEN_ERR {t}: {e}")),
            Ok(oracle) => {
                let check: String = oracle
                    .conn()
                    .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                    .unwrap_or_else(|e| format!("err:{e}"));
                if check != "ok" {
                    violations.push(format!("TENANT_INTEGRITY_FAIL {t}: {check}"));
                }
                let sum: i64 = oracle
                    .conn()
                    .query_row("SELECT SUM(balance) FROM accounts", [], |r| r.get(0))
                    .unwrap_or(-1);
                if sum != TENANT_INITIAL_TOTAL {
                    violations.push(format!(
                        "TENANT_CONSERVATION_FAIL {t}: sum={sum} expected={TENANT_INITIAL_TOTAL}"
                    ));
                }
                // Zero cross-tenant leakage
                let foreign_rows: i64 = oracle
                    .conn()
                    .query_row("SELECT COUNT(*) FROM accounts WHERE tenant != ?1", [t], |r| r.get(0))
                    .unwrap_or(-1);
                if foreign_rows != 0 {
                    violations.push(format!("CROSS_TENANT_LEAK {t}: {foreign_rows}"));
                }
                // Zero lost acknowledged events
                let mut present = BTreeSet::new();
                if let Ok(mut stmt) = oracle.conn().prepare("SELECT tag FROM events")
                    && let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
                        for tag in rows.flatten() {
                            present.insert(tag);
                        }
                    }
                if let Some(expected) = acked_events.get(t) {
                    for tag in expected {
                        if !present.contains(tag) {
                            violations.push(format!("TENANT_LOST_EVENT {t}: {tag}"));
                        }
                    }
                }
                // All acknowledged jobs reached 'done' AND produced strictly 1 side-effect row (idempotency!)
                if let Some(jobs) = acked_jobs.get(t) {
                    let done_cnt: i64 = oracle
                        .conn()
                        .query_row("SELECT COUNT(*) FROM jobs WHERE status = 'done'", [], |r| r.get(0))
                        .unwrap_or(-1);
                    if (done_cnt as usize) < jobs.len() {
                        violations.push(format!(
                            "TENANT_LOST_JOBS {t}: done={done_cnt} expected_at_least={}",
                            jobs.len()
                        ));
                    }
                    let done_events: i64 = oracle
                        .conn()
                        .query_row("SELECT COUNT(*) FROM events WHERE tag LIKE 'done:%'", [], |r| r.get(0))
                        .unwrap_or(-1);
                    if done_events != done_cnt {
                        violations.push(format!(
                            "JOB_IDEMPOTENCY_VIOLATED {t}: done_events={done_events} done_jobs={done_cnt}"
                        ));
                    }
                }
                if let Err(e) = oracle.verify_ltx_chain() {
                    violations.push(format!("TENANT_LTX_CHAIN_ERR {t}: {e}"));
                }
            }
        }
    }

    let total_evictions: u64 = nodes.iter().map(|n| n.evictions).sum();
    let s3_stats = s3.stats();
    WorldOutcome {
        world: "multitenant".into(),
        seed,
        steps,
        trace_digest: trace.digest_hex(),
        violations,
        stats: serde_json::json!({
            "tenants": TENANTS.len(),
            "total_evictions": total_evictions,
            "kills": kills,
            "jobs_done": jobs_done,
            "s3_412s": s3_stats.precondition_failures,
            "injected_503s": s3_stats.injected_503s,
            "injected_ambiguous_puts": s3_stats.injected_ambiguous_puts,
            "injected_late_puts": s3_stats.injected_late_puts,
            "late_puts_landed": s3_stats.late_puts_landed,
        }),
        trace: trace.lines,
    }
}
