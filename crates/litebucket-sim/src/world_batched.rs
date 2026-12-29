use std::collections::BTreeSet;
use std::sync::Arc;

use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError, VfsMutantHooks};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

const PREFIX: &str = "sim-batched";

fn batched_opts(hooks: VfsMutantHooks, compact_every: u64, retain_txids: u64) -> S3VfsOptions {
    let mut o = S3VfsOptions::new(PREFIX);
    o.sync_mode = SyncMode::Batched;
    o.flush_interval_ms = 0; // DST drives flushes deterministically
    o.flush_max_pages = 32;
    o.compact_every_txids = compact_every;
    o.retain_txids = retain_txids;
    o.cache_pages = 16;
    o.mutant_hooks = hooks;
    o
}

fn open_batched(
    s3: &Arc<SimulatedS3>,
    node: &str,
    fault_enabled: bool,
    hooks: VfsMutantHooks,
    compact_every: u64,
    retain_txids: u64,
) -> Result<S3SqliteDb, VfsError> {
    let store = s3.node_view(node, fault_enabled);
    S3SqliteDb::open_with_store(store, batched_opts(hooks, compact_every, retain_txids))
}

/// On a database of its own, a rival writes first, so our next row is lost. Nobody flushes. Then we save
/// another row. True if the next flushes still report the loss.
fn reports_a_loss_after_a_later_commit(
    s3: &Arc<SimulatedS3>,
    round: u64,
    hooks: VfsMutantHooks,
) -> Result<bool, VfsError> {
    let open = |node: &str| {
        let mut opts = batched_opts(hooks, 0, 0);
        opts.prefix = format!("{PREFIX}-loss-{round}");
        S3SqliteDb::open_with_store(s3.node_view(node, true), opts)
    };
    let mut ours = open("ours")?;
    ours.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")?;
    ours.flush()?;
    let rival = open("rival")?;
    rival.conn().execute_batch("INSERT INTO t VALUES (1)")?;
    rival.flush()?;
    ours.conn().execute_batch("INSERT INTO t VALUES (2)")?;
    // Catching up uploads what waits, and so it finds the fence.
    if !matches!(ours.catch_up(), Err(VfsError::Fenced)) {
        return Ok(false);
    }
    ours.catch_up()?;
    ours.conn().execute_batch("INSERT INTO t VALUES (3)")?;
    ours.catch_up()?;
    let by_pragma = ours.conn().execute_batch("PRAGMA litebucket_flush;");
    Ok(by_pragma.is_err() && ours.flush().is_err())
}

/// What a new process finds, if the database is whole.
fn ids_in_the_bucket(s3: &Arc<SimulatedS3>, hooks: VfsMutantHooks) -> Result<BTreeSet<i64>, String> {
    let cold = open_batched(s3, "after-the-zombie", false, hooks, 0, 0).map_err(|e| e.to_string())?;
    cold.verify_ltx_chain().map_err(|e| e.to_string())?;
    let check = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0));
    match check.map_err(|e| e.to_string())?.as_str() {
        "ok" => read_all_ids(&cold),
        damage => Err(damage.to_string()),
    }
}

fn read_all_ids(db: &S3SqliteDb) -> Result<BTreeSet<i64>, String> {
    let mut stmt = db
        .conn()
        .prepare("SELECT id FROM items ORDER BY id")
        .map_err(|e| e.to_string())?;
    let rows = stmt
        .query_map([], |r| r.get::<_, i64>(0))
        .map_err(|e| e.to_string())?;
    let mut set = BTreeSet::new();
    for r in rows {
        set.insert(r.map_err(|e| e.to_string())?);
    }
    Ok(set)
}

/// Upload what is staged while nobody else writes. A fence then means that the writer took its own
/// upload for a rival's, and threw away commits it had acknowledged.
fn flush_alone(
    primary: &S3SqliteDb,
    step: usize,
    use_pragma: bool,
    violations: &mut Vec<String>,
) -> Result<bool, String> {
    let fenced_before = primary.was_fenced();
    let res = if use_pragma {
        let flushed = primary.conn().execute_batch("PRAGMA litebucket_flush;");
        flushed.map(|_| true).map_err(|e| e.to_string())
    } else {
        primary.flush().map_err(|e| e.to_string())
    };
    if let Err(e) = &res
        && !fenced_before
        && primary.was_fenced()
    {
        violations.push(format!("step {step}: FLUSH_FENCED_WITHOUT_A_RIVAL {e}"));
    }
    res
}

/// `max_unflushed_pages` refuses a commit with `SQLITE_BUSY`. Running COMMIT again must not turn
/// that into an OK for a transaction that is gone.
fn repeat_commit_into_full_buffer(s3: &Arc<SimulatedS3>, hooks: VfsMutantHooks) -> Result<(), String> {
    let mut o = batched_opts(hooks, 0, 3);
    o.prefix = format!("{PREFIX}-full");
    o.flush_max_pages = 0;
    o.max_unflushed_pages = 1;
    let prefix = o.prefix.clone();
    let db = S3SqliteDb::open_with_store(s3.node_view("full", true), o).map_err(|e| e.to_string())?;
    let sql = |sql: &str| db.conn().execute_batch(sql).map_err(|e| format!("`{sql}`: {e}"));
    sql("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")?;
    sql("BEGIN; INSERT INTO items VALUES (1, 'refused')")?;
    if sql("COMMIT").is_ok() {
        return Err("COMMIT_NOT_REFUSED".into());
    }
    let said_ok = sql("COMMIT").is_ok();
    if !db.conn().is_autocommit() {
        sql("ROLLBACK")?;
    }
    db.flush().map_err(|e| e.to_string())?;
    let cold = S3SqliteDb::open_with_store(s3.oracle_view(), S3VfsOptions::new(prefix)).map_err(|e| e.to_string())?;
    let durable = !read_all_ids(&cold)?.is_empty();
    if said_ok != durable {
        return Err(format!("COMMIT_REPEATED said_ok={said_ok} durable={durable}"));
    }
    sql("INSERT INTO items VALUES (2, 'next')")
}

/// In a bucket of its own, where most uploads land late, a query is open on another connection of the pool
/// while the writer finds out what became of its uploads, uploads newer commits and compacts. The flush
/// must not wait for the query, and the query must get the rows it began with.
fn query_open_over_late_uploads(seed: u64) -> Result<(), String> {
    let faults = SimFaultConfig { late_put_per_mille: 700, ..SimFaultConfig::default() };
    let s3 = SimulatedS3::new(seed, faults);
    let mut rng = SimRng::new(seed);
    let db = open_batched(&s3, "query", true, VfsMutantHooks::default(), 5, 3).map_err(|e| e.to_string())?;
    let sql = |sql: &str| db.conn().execute_batch(sql).map_err(|e| format!("`{sql}`: {e}"));
    sql("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")?;
    for round in 0..20 {
        for commit in 0..1 + rng.gen_range(3) {
            let id = round * 10 + commit;
            sql(&format!("INSERT INTO items VALUES ({id}, printf('%05000d', {id}))"))?;
            let _ = db.flush();
        }
        let expected = read_all_ids(&db)?;
        let reader = db.open_pooled_conn().map_err(|e| e.to_string())?;
        let (started, has_started) = std::sync::mpsc::channel();
        let (flushed, has_flushed) = std::sync::mpsc::channel();
        let got = std::thread::scope(|s| {
            let query = s.spawn(move || {
                let mut stmt = reader.prepare("SELECT id FROM items WHERE length(val) > 0 ORDER BY id")?;
                let mut rows = stmt.query_map([], |r| r.get::<_, i64>(0))?;
                let first = rows.next();
                let _ = started.send(());
                let in_time = has_flushed.recv_timeout(std::time::Duration::from_secs(20)).is_ok();
                let got = first.into_iter().chain(rows).collect::<Result<BTreeSet<_>, _>>()?;
                Ok::<_, rusqlite::Error>((in_time, got))
            });
            let _ = has_started.recv();
            // It takes some tries until one of the uploads has landed.
            let _ = (0..50).any(|_| db.flush().is_ok());
            let _ = flushed.send(());
            query.join().expect("the query panicked")
        });
        match got.map_err(|e| format!("OPEN_QUERY_FAILED round={round}: {e}"))? {
            (false, _) => return Err(format!("FLUSH_WAITS_FOR_AN_OPEN_QUERY round={round}")),
            (true, got) if got != expected => return Err(format!("OPEN_QUERY_LEFT_ITS_SNAPSHOT round={round}")),
            _ => {}
        }
    }
    Ok(())
}

/// Deterministic simulation world for `SyncMode::Batched` write-back durability,
/// rollback isolation, `PRAGMA litebucket_flush`, zombie 412 flush fencing, and automatic
/// snapshot compaction + LTX garbage collection with PITR retention verification.
pub fn run_batched_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    hooks: VfsMutantHooks,
    record_trace: bool,
) -> WorldOutcome {
    let hooks = crate::in_turn(hooks);
    let mut rng = SimRng::new(seed ^ 0xB47C_4ED1_0000_0001);
    let mut trace = TraceLog::new(record_trace);
    let mut violations = Vec::new();
    let s3 = SimulatedS3::new(seed ^ 0xB47C_5300_0000_0002, faults);
    let clean_faults = SimFaultConfig::default();

    let compact_every = 5u64;
    let retain_txids = 3u64;

    // Bootstrap schema with faults paused so initial table exists cleanly
    s3.set_faults(clean_faults);
    let mut primary = match open_batched(&s3, "p0", true, hooks, compact_every, retain_txids) {
        Ok(d) => d,
        Err(e) => {
            violations.push(format!("BOOTSTRAP_OPEN_FAILED: {e}"));
            return WorldOutcome {
                world: "batched".to_string(),
                seed,
                steps,
                violations,
                trace_digest: trace.digest_hex(),
                trace: trace.lines,
                stats: serde_json::json!({}),
            };
        }
    };
    if let Err(e) = primary.conn().execute_batch(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT NOT NULL);
         INSERT INTO items (id, val) VALUES (0, 'genesis');",
    ) {
        violations.push(format!("BOOTSTRAP_SQL_FAILED: {e}"));
    }
    if let Err(e) = primary.flush() {
        violations.push(format!("BOOTSTRAP_FLUSH_FAILED: {e}"));
    }
    s3.set_faults(faults);
    if let Err(e) = query_open_over_late_uploads(seed) {
        violations.push(e);
    }

    let mut durable_ids: BTreeSet<i64> = BTreeSet::from([0]);
    let mut staged_ids: BTreeSet<i64> = BTreeSet::new();
    let mut ambiguous_ids: BTreeSet<i64> = BTreeSet::new();
    let mut rolled_back_ids: BTreeSet<i64> = BTreeSet::new();
    let mut pitr_history: Vec<(u64, usize)> = vec![(primary.current_txid(), 1)];
    let mut next_id: i64 = 1;
    let mut generation: u64 = 1;
    let mut local_batched_commits: u64 = 0;
    let mut s3_flushes: u64 = 0;
    let mut zombie_fences: u64 = 0;
    let mut gc_runs: u64 = 0;
    let mut sigkills: u64 = 0;
    let mut rollbacks: u64 = 0;

    for step in 0..steps {
        let roll = rng.gen_range(100);

        if roll < 38 {
            // 1. Sub-ms local batched commit (must NOT require an S3 PUT when below flush_max_pages)
            let id = next_id;
            next_id += 1;
            // Now and then a commit that is too big to wait in RAM and is uploaded at once.
            let big = faults.late_put_per_mille > 0 && rng.chance(1, 5);
            let len = if big { 40 * 4096 } else { rng.gen_range(64) };
            let payload = format!("step-{step}-id-{id}-{}", "x".repeat(len));
            let puts_before = primary.stats().s3.put_requests;
            let staged_before = primary.stats().staged_pages;
            let res = primary.conn().execute(
                "INSERT INTO items (id, val) VALUES (?1, ?2)",
                rusqlite::params![id, payload],
            );
            match res {
                Ok(_) => {
                    local_batched_commits += 1;
                    let puts_after = primary.stats().s3.put_requests;
                    if staged_before + 4 < 32 && puts_after != puts_before {
                        if primary.stats().staged_pages == 0 {
                            durable_ids.extend(std::mem::take(&mut staged_ids));
                            durable_ids.insert(id);
                            s3_flushes += 1;
                        } else {
                            violations.push(format!(
                                "step {step}: UNEXPECTED_S3_PUT_IN_BATCHED_COMMIT (puts {puts_before}->{puts_after})"
                            ));
                        }
                    } else if primary.stats().staged_pages == 0 && puts_after > puts_before {
                        durable_ids.extend(std::mem::take(&mut staged_ids));
                        durable_ids.insert(id);
                        s3_flushes += 1;
                    } else {
                        staged_ids.insert(id);
                    }
                    let read = || {
                        let count = "SELECT count(*) FROM items WHERE id = ?1";
                        primary.conn().query_row(count, [id], |r| r.get::<_, i64>(0))
                    };
                    let outages = s3.stats().injected_503s;
                    let mut got = read();
                    if got.is_err() && s3.stats().injected_503s > outages {
                        // A download failed. That is an error, and no missing row: without faults it is there.
                        s3.set_faults(clean_faults);
                        got = read();
                        s3.set_faults(faults);
                    }
                    match got {
                        Ok(1) => {}
                        other => violations.push(format!(
                            "step {step}: BATCHED_READ_YOUR_WRITES_MISSING id={id} got={other:?}"
                        )),
                    }
                    trace.record(format!("step={step} batched_insert id={id}"));
                }
                Err(e) => {
                    // Reported as failed, but its upload may still land.
                    ambiguous_ids.insert(id);
                    if primary.was_fenced() {
                        let _ = primary.catch_up();
                    }
                    trace.record(format!("step={step} batched_insert_err id={id} err={e}"));
                }
            }
        } else if roll < 50 {
            // 2. Interleaved ROLLBACK while staged_pages may be non-empty
            let bad_id = next_id;
            next_id += 1;
            let _ = primary.conn().execute_batch(&format!(
                "BEGIN IMMEDIATE; INSERT INTO items (id, val) VALUES ({bad_id}, 'should-rollback'); ROLLBACK;"
            ));
            rolled_back_ids.insert(bad_id);
            rollbacks += 1;
            if let Ok(cur) = read_all_ids(&primary) {
                if cur.contains(&bad_id) {
                    violations.push(format!("step {step}: ROLLED_BACK_ROW_VISIBLE id={bad_id}"));
                }
                for &sid in &staged_ids {
                    if !cur.contains(&sid) {
                        violations.push(format!(
                            "step {step}: ROLLBACK_CLOBBERED_STAGED_COMMIT id={sid}"
                        ));
                    }
                }
            }
            trace.record(format!("step={step} rollback bad_id={bad_id}"));
        } else if roll < 68 {
            // 3. Explicit durability barrier via `PRAGMA litebucket_flush;` or `flush()`
            let use_pragma = rng.chance(500, 1000);
            let mut res = flush_alone(&primary, step, use_pragma, &mut violations);
            // The background flusher tries again soon, and the application commits in the meantime.
            for _ in 0..3 {
                if res.is_ok() || primary.was_fenced() {
                    break;
                }
                let id = next_id;
                next_id += 1;
                let insert = "INSERT INTO items (id, val) VALUES (?1, 'between flushes')";
                if primary.conn().execute(insert, [id]).is_ok() {
                    staged_ids.insert(id);
                }
                res = flush_alone(&primary, step, use_pragma, &mut violations);
            }
            match res {
                Ok(_) => {
                    if !staged_ids.is_empty() {
                        durable_ids.extend(std::mem::take(&mut staged_ids));
                        s3_flushes += 1;
                        pitr_history.push((primary.current_txid(), durable_ids.len()));
                    }
                    trace.record(format!(
                        "step={step} flush_ok txid={} pragma={use_pragma}",
                        primary.current_txid()
                    ));
                }
                Err(e) => {
                    if primary.was_fenced() {
                        ambiguous_ids.extend(std::mem::take(&mut staged_ids));
                        s3.set_faults(clean_faults);
                        let _ = primary.catch_up();
                        if let Ok(actual) = read_all_ids(&primary) {
                            for id in actual {
                                if ambiguous_ids.remove(&id) {
                                    durable_ids.insert(id);
                                }
                            }
                        }
                        s3.set_faults(faults);
                    } else {
                        ambiguous_ids.extend(staged_ids.iter().copied());
                    }
                    trace.record(format!("step={step} flush_err err={e}"));
                }
            }
        } else if roll < 80 {
            // 4. Zombie SIGSTOP takeover + zombie flush MUST hit 412 fence & clear staged_pages!
            s3.set_faults(clean_faults);
            let _ = flush_alone(&primary, step, false, &mut violations);
            if primary.was_fenced() {
                let _ = primary.catch_up();
            }
            if let Ok(actual) = read_all_ids(&primary) {
                durable_ids = actual;
            }
            staged_ids.clear();
            ambiguous_ids.clear();

            let node_name = format!("p{generation}");
            generation += 1;
            let takeover_id = next_id;
            next_id += 1;
            match open_batched(&s3, &node_name, true, hooks, compact_every, retain_txids) {
                Ok(mut new_primary) => {
                    let _ = new_primary.conn().execute(
                        "INSERT INTO items (id, val) VALUES (?1, 'takeover')",
                        [takeover_id],
                    );
                    if new_primary.flush().is_ok() {
                        durable_ids.insert(takeover_id);
                        s3_flushes += 1;
                        pitr_history.push((new_primary.current_txid(), durable_ids.len()));

                        // Paused old primary wakes up as ZOMBIE, writes locally, and flushes!
                        let zombie_id = next_id;
                        next_id += 1;
                        let zombie_wrote = primary.conn().execute(
                            "INSERT INTO items (id, val) VALUES (?1, 'zombie-row')",
                            [zombie_id],
                        );
                        match primary.flush() {
                            Err(VfsError::Fenced) => {
                                zombie_fences += 1;
                                // Invariant: after 412 fence, staged_pages MUST be cleared (kills Mutant #9!)
                                if primary.stats().staged_pages != 0 {
                                    violations.push(format!(
                                        "step {step}: ZOMBIE_STAGED_NOT_CLEARED_ON_FENCE (staged_pages={})",
                                        primary.stats().staged_pages
                                    ));
                                }
                                // Invariant: the flush after the one that lost the row has nothing to
                                // upload, and MUST still not report the row as durable (kills Mutant #23!)
                                let by_pragma = primary.conn().execute_batch("PRAGMA litebucket_flush;");
                                if by_pragma.is_ok() || primary.flush().is_ok() {
                                    violations.push(format!(
                                        "step {step}: LOST_COMMIT_REPORTED_DURABLE id={zombie_id}"
                                    ));
                                }
                                // Invariant: fenced batched zombie MUST refuse subsequent writes!
                                let extra_id = zombie_id + 100_000;
                                let extra_write = primary.conn().execute(
                                    "INSERT INTO items (id, val) VALUES (?1, 'post-fence')",
                                    [extra_id],
                                );
                                // Unless it has loaded the new primary's commit by now: it looks in the background.
                                let caught_up = read_all_ids(&primary).is_ok_and(|ids| ids.contains(&takeover_id));
                                if extra_write.is_ok() && !caught_up {
                                    violations.push(format!(
                                        "step {step}: FENCED_ZOMBIE_ACCEPTED_WRITE_AFTER_412"
                                    ));
                                }
                                // Then that row counts, and the new primary hears of it. Otherwise it would only go up once the old one is
                                // closed, and the new primary's next flush would be fenced by it.
                                if extra_write.is_ok() {
                                    let _ = primary.flush();
                                    let _ = new_primary.catch_up();
                                    if ids_in_the_bucket(&s3, hooks).is_ok_and(|there| there.contains(&extra_id)) {
                                        durable_ids.insert(extra_id);
                                    }
                                }
                                // Invariant: a commit that arrives MUST not hide one that was lost
                                // before it, and that nobody asked about (kills Mutant #24!)
                                match reports_a_loss_after_a_later_commit(&s3, generation, hooks) {
                                    Ok(true) => {}
                                    Ok(false) => violations
                                        .push(format!("step {step}: LOST_COMMIT_HIDDEN_BY_A_LATER_ONE")),
                                    Err(e) => violations.push(format!("step {step}: LATER_COMMIT_ERR {e}")),
                                }
                            }
                            // Without a write lease, a writer whose commit failed can stay locked.
                            // Then the zombie wrote nothing, and has nothing to flush.
                            Ok(_) if zombie_wrote.is_err() => {}
                            // If its last commit failed, it looks into the bucket in the background. Once that has shown
                            // it the new primary's commit, it may write after it, and then its row counts like any other.
                            // It may never write over it (kills Mutant #30!)
                            Ok(_) => match ids_in_the_bucket(&s3, hooks) {
                                Ok(there) if there.contains(&zombie_id) && durable_ids.is_subset(&there) => {
                                    durable_ids.insert(zombie_id);
                                    let _ = new_primary.catch_up();
                                }
                                there => violations.push(format!(
                                    "step {step}: ZOMBIE_FLUSH_SUCCEEDED_OVER_NEW_PRIMARY takeover={takeover_id} zombie={zombie_id} there={there:?}"
                                )),
                            },
                            Err(e) => {
                                violations.push(format!("step {step}: ZOMBIE_FLUSH_UNEXPECTED_ERR {e}"));
                            }
                        }
                        if !durable_ids.contains(&zombie_id) {
                            rolled_back_ids.insert(zombie_id);
                        }
                        primary = new_primary;
                    }
                }
                Err(e) => violations.push(format!("step {step}: TAKEOVER_OPEN_ERR {e}")),
            }
            s3.set_faults(faults);
            trace.record(format!("step={step} zombie_takeover fences={zombie_fences}"));
        } else if roll < 90 {
            // 5. Hard SIGKILL (unflushed staged writes vanish, durable writes 100% survive!)
            s3.set_faults(clean_faults);
            let node_name = format!("p{generation}");
            generation += 1;
            match open_batched(&s3, &node_name, true, hooks, compact_every, retain_txids) {
                Ok(fresh) => {
                    let check: String = fresh
                        .conn()
                        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                        .unwrap_or_else(|e| format!("ERR:{e}"));
                    if check != "ok" {
                        violations.push(format!("step {step}: SIGKILL_INTEGRITY_FAILED: {check}"));
                    }
                    if let Ok(actual) = read_all_ids(&fresh) {
                        for &did in &durable_ids {
                            if !actual.contains(&did) {
                                violations.push(format!(
                                    "step {step}: DURABLE_ROW_LOST_AFTER_SIGKILL id={did}"
                                ));
                            }
                        }
                        for &bid in &rolled_back_ids {
                            if actual.contains(&bid) {
                                violations.push(format!(
                                    "step {step}: ROLLED_BACK_ROW_RESURRECTED_AFTER_SIGKILL id={bid}"
                                ));
                            }
                        }
                        durable_ids = actual;
                    }
                    // Advance fresh by 1 txid so old `primary`'s Drop flush gets fenced cleanly
                    let post_kill_id = next_id;
                    next_id += 1;
                    let _ = fresh.conn().execute(
                        "INSERT INTO items (id, val) VALUES (?1, 'post-sigkill')",
                        [post_kill_id],
                    );
                    if fresh.flush().is_ok() {
                        durable_ids.insert(post_kill_id);
                        s3_flushes += 1;
                    }
                    staged_ids.clear();
                    ambiguous_ids.clear();
                    sigkills += 1;
                    primary = fresh;
                }
                Err(e) => violations.push(format!("step {step}: SIGKILL_COLD_BOOT_ERR {e}")),
            }
            s3.set_faults(faults);
            trace.record(format!("step={step} sigkill count={sigkills}"));
        } else {
            // 6. Explicit compact_and_gc + chain & PITR verification (kills Mutant #10!)
            s3.set_faults(clean_faults);
            let _ = flush_alone(&primary, step, false, &mut violations);
            if primary.was_fenced() {
                let _ = primary.catch_up();
            }
            if let Ok(actual) = read_all_ids(&primary) {
                durable_ids = actual;
            }
            staged_ids.clear();
            // A commit that was reported as failed can be in the bucket already, or still land. The cleanup must not bring it back.
            let mut may_appear = std::mem::take(&mut ambiguous_ids);
            if !may_appear.is_empty() && !s3.commit_on_its_way() {
                let there = open_batched(&s3, "before-gc", false, hooks, 0, retain_txids)
                    .map_err(|e| e.to_string())
                    .and_then(|db| read_all_ids(&db));
                match there {
                    Ok(there) => may_appear.retain(|id| there.contains(id)),
                    Err(e) => violations.push(format!("step {step}: PRE_GC_COLD_OPEN_ERR {e}")),
                }
            }

            match primary.compact_and_gc() {
                Ok(rep) => {
                    gc_runs += 1;
                    let post_gc_id = next_id;
                    next_id += 1;
                    let wrote = primary.conn().execute(
                        "INSERT INTO items (id, val) VALUES (?1, 'post-gc')",
                        [post_gc_id],
                    );
                    if primary.flush().is_ok() && wrote.is_ok() {
                        durable_ids.insert(post_gc_id);
                        s3_flushes += 1;
                        pitr_history.push((primary.current_txid(), durable_ids.len()));
                    }
                    if let Err(e) = primary.verify_ltx_chain() {
                        violations.push(format!("step {step}: POST_GC_CHAIN_VERIFY_FAILED: {e}"));
                    }
                    match open_batched(&s3, "gc-verify", false, hooks, 0, retain_txids) {
                        Ok(cold) => {
                            let check: String = cold
                                .conn()
                                .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                                .unwrap_or_else(|e| format!("ERR:{e}"));
                            if check != "ok" {
                                violations.push(format!("step {step}: POST_GC_COLD_INTEGRITY_FAILED: {check}"));
                            }
                            if let Ok(cold_ids) = read_all_ids(&cold) {
                                // Once it is there, it has to stay.
                                durable_ids.extend(cold_ids.intersection(&may_appear));
                                if cold_ids != durable_ids {
                                    violations.push(format!(
                                        "step {step}: POST_GC_ROW_MISMATCH expected={} actual={}",
                                        durable_ids.len(),
                                        cold_ids.len()
                                    ));
                                }
                            }
                        }
                        Err(e) => violations.push(format!("step {step}: POST_GC_COLD_OPEN_ERR {e}")),
                    }
                    let snap_tx = rep.manifest.snapshot_txid;
                    let mut pitr_opts = S3VfsOptions::new(PREFIX);
                    pitr_opts.pin_txid = Some(snap_tx);
                    match S3SqliteDb::open_with_store(s3.oracle_view(), pitr_opts) {
                        Ok(pitr_db) => {
                            let check: String = pitr_db
                                .conn()
                                .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                                .unwrap_or_else(|e| format!("ERR:{e}"));
                            if check != "ok" {
                                violations.push(format!(
                                    "step {step}: POST_GC_PITR_INTEGRITY_FAILED txid={snap_tx}: {check}"
                                ));
                            }
                        }
                        Err(e) => violations.push(format!(
                            "step {step}: POST_GC_PITR_OPEN_FAILED txid={snap_tx}: {e}"
                        )),
                    }
                }
                Err(e) => violations.push(format!("step {step}: COMPACT_GC_ERR {e}")),
            }
            s3.set_faults(faults);
            trace.record(format!("step={step} compact_gc runs={gc_runs}"));
        }
    }

    // Final end-of-world flush + full integrity & chain audit
    s3.set_faults(clean_faults);
    if !primary.was_fenced()
        && primary.flush().is_ok() {
            durable_ids.extend(std::mem::take(&mut staged_ids));
        }
    if let Ok(cold) = open_batched(&s3, "final-audit", false, hooks, 0, retain_txids) {
        let check: String = cold
            .conn()
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap_or_else(|e| format!("ERR:{e}"));
        if check != "ok" {
            violations.push(format!("FINAL_INTEGRITY_FAILED: {check}"));
        }
        if let Err(e) = cold.verify_ltx_chain() {
            violations.push(format!("FINAL_CHAIN_VERIFY_FAILED: {e}"));
        }
        if let Ok(actual) = read_all_ids(&cold) {
            for &did in &durable_ids {
                if !actual.contains(&did) {
                    violations.push(format!("FINAL_DURABLE_ROW_LOST id={did}"));
                }
            }
            for &bid in &rolled_back_ids {
                if actual.contains(&bid) {
                    violations.push(format!("FINAL_ROLLED_BACK_ROW_PRESENT id={bid}"));
                }
            }
        }
    } else {
        violations.push("FINAL_COLD_OPEN_FAILED".to_string());
    }

    if let Err(e) = repeat_commit_into_full_buffer(&s3, hooks) {
        violations.push(format!("FULL_BUFFER: {e}"));
    }

    let s3_stats = s3.stats();
    WorldOutcome {
        world: "batched".to_string(),
        seed,
        steps,
        violations,
        trace_digest: trace.digest_hex(),
        trace: trace.lines,
        stats: serde_json::json!({
            "local_batched_commits": local_batched_commits,
            "s3_flushes": s3_flushes,
            "zombie_fences": zombie_fences,
            "gc_runs": gc_runs,
            "sigkills": sigkills,
            "rollbacks": rollbacks,
            "durable_rows": durable_ids.len(),
            "s3_412s": s3_stats.precondition_failures,
            "injected_503s": s3_stats.injected_503s,
            "injected_ambiguous_puts": s3_stats.injected_ambiguous_puts,
            "injected_late_puts": s3_stats.injected_late_puts,
            "late_puts_landed": s3_stats.late_puts_landed,
        }),
    }
}
