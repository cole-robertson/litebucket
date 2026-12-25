//! Strict group commit, as a last phase of the `batched`, `pooled_chaos` and `write_lease` worlds.
//!
//! Every round holds one commit PUT, stages the other writers behind it in a fixed order, looks at
//! what everybody can see at that moment, and then decides what becomes of the PUT. The threads
//! only ever wait for each other, so a seed replays exactly.
//!
//! Invariants:
//! - nobody is told "ok" while the PUT is held, and a process killed right then loses nothing;
//! - readers see the last durable state, never a staged one;
//! - a failed PUT fails its transactions and all that were staged on top, and leaves no trace;
//! - every writer can commit again right after.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use litebucket_cas::BlockingObjectStore;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsMutantHooks};
use rusqlite::Connection;

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};

const WRITERS: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    Lands,
    /// Lands, but every answer is a 503.
    AnswerLost,
    /// Every attempt is refused, and then the bucket works again: a transaction that was staged on
    /// top could now be uploaded without the one below it.
    Refused,
    /// A writer that ignores the lease takes the txid.
    Overtaken,
    /// The lease runs out, and another process claims it and commits.
    LeaseLost,
    /// Another process asks for the lease and gets it, after the group has landed.
    HandedOver,
}

pub struct StrictGroupPhase<'a> {
    pub world: &'a str,
    pub seed: u64,
    pub rounds: usize,
    pub hooks: VfsMutantHooks,
    pub lease: bool,
}

struct Process {
    db: S3SqliteDb,
    writers: Vec<Connection>,
    reader: Connection,
}

impl StrictGroupPhase<'_> {
    fn prefix(&self) -> String {
        format!("sim-strict-group-{}", self.world)
    }

    fn open(&self, s3: &Arc<SimulatedS3>, node: &str) -> Result<Process, String> {
        let mut o = S3VfsOptions::new(self.prefix());
        o.sync_mode = SyncMode::Strict;
        o.strict_group_commit = Some(true);
        o.auto_refresh_on_lock = true;
        o.refresh_interval_ms = 0;
        o.write_lease = self.lease;
        // Nothing renews the lease while the background threads are paused.
        o.write_lease_ttl_ms = 600_000;
        o.compact_every_txids = 7;
        o.retain_txids = 3;
        o.cache_pages = 24;
        o.mutant_hooks = self.hooks;
        let db = S3SqliteDb::open_with_store(s3.node_view(node, true), o).map_err(|e| e.to_string())?;
        db.set_simulated_sigstop(true);
        let conn = || {
            let c = db.open_pooled_conn().map_err(|e| e.to_string())?;
            c.busy_timeout(Duration::from_secs(10)).map_err(|e| e.to_string())?;
            Ok::<_, String>(c)
        };
        let writers = (0..WRITERS).map(|_| conn()).collect::<Result<_, _>>()?;
        let reader = conn()?;
        Ok(Process { db, writers, reader })
    }

    /// What a process that starts now finds, after checking that it is sound.
    fn cold(&self, s3: &Arc<SimulatedS3>) -> Result<BTreeSet<i64>, String> {
        let db = S3SqliteDb::open_with_store(s3.oracle_view(), S3VfsOptions::new(self.prefix()))
            .map_err(|e| format!("cold open: {e}"))?;
        db.verify_ltx_chain().map_err(|e| format!("chain: {e}"))?;
        let check: String = db
            .conn()
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        if check != "ok" {
            return Err(format!("integrity_check: {check}"));
        }
        read_ids(db.conn())
    }

    pub fn run(
        &self,
        s3: &Arc<SimulatedS3>,
        trace: &mut TraceLog,
        violations: &mut Vec<String>,
    ) -> serde_json::Value {
        s3.set_faults(SimFaultConfig::default());
        let mut rng = SimRng::new(self.seed ^ 0x57A1_C760_0000_0010);
        let mut tally = [0u64; 3]; // rounds, answered, failed
        if let Err(e) = self.rounds(s3, &mut rng, trace, violations, &mut tally) {
            violations.push(format!("STRICT_GROUP_{e}"));
        }
        s3.set_faults(SimFaultConfig::default());
        serde_json::json!({ "rounds": tally[0], "answered": tally[1], "failed": tally[2] })
    }

    fn rounds(
        &self,
        s3: &Arc<SimulatedS3>,
        rng: &mut SimRng,
        trace: &mut TraceLog,
        violations: &mut Vec<String>,
        tally: &mut [u64; 3],
    ) -> Result<(), String> {
        let mut us = self.open(s3, "group-us")?;
        us.db
            .conn()
            .execute_batch(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT NOT NULL);
                 CREATE INDEX items_val ON items (val);
                 CREATE TABLE rival (id INTEGER PRIMARY KEY);",
            )
            .map_err(|e| format!("BOOTSTRAP: {e}"))?;
        let mut durable = BTreeSet::new();
        let mut next_id = 1i64;

        for round in 0..self.rounds {
            let fate = match rng.gen_range(if self.lease { 6 } else { 4 }) {
                0 => Fate::Lands,
                1 => Fate::AnswerLost,
                2 => Fate::Refused,
                3 => Fate::Overtaken,
                4 => Fate::LeaseLost,
                _ => Fate::HandedOver,
            };
            let n = 2 + rng.gen_range(WRITERS - 1);
            let label = format!("STRICT_GROUP round={round} fate={fate:?} writers={n}");
            tally[0] += 1;
            let sound_so_far = violations.len();

            // Everybody is up to date and, with leases, this process holds it.
            us.writers[0]
                .execute("INSERT INTO items VALUES (?1, 'before')", [next_id])
                .map_err(|e| format!("{label}: BEFORE {e}"))?;
            durable.insert(next_id);
            next_id += 1;
            let them = matches!(fate, Fate::LeaseLost | Fate::HandedOver)
                .then(|| self.open(s3, "group-them"))
                .transpose()?;

            let plan: Vec<(i64, String)> = (0..n)
                .map(|w| {
                    let id = next_id;
                    next_id += 1;
                    let val = "v".repeat(1 + rng.gen_range(900));
                    let insert = format!("INSERT INTO items VALUES ({id}, '{id}-{val}')");
                    let sql = match rng.gen_range(5) {
                        0 => insert,
                        1 => format!("BEGIN; {insert}; COMMIT"),
                        2 => format!("SAVEPOINT s; {insert}; RELEASE s"),
                        // Last, because a statement that meets a new schema first waits for it.
                        3 if w == n - 1 => {
                            format!("BEGIN IMMEDIATE; CREATE TABLE x{id} (a); {insert}; COMMIT")
                        }
                        _ => format!(
                            "BEGIN IMMEDIATE; {insert}; UPDATE items SET val = 'z' || val WHERE id = {id}; COMMIT"
                        ),
                    };
                    (id, sql)
                })
                .collect();

            s3.arm_ltx_put_pause();
            let Process { db, writers, reader } = &mut us;
            let (db, reader) = (&*db, &*reader);
            let mut taken_over_by = BTreeSet::new();
            let results: Vec<bool> = std::thread::scope(|scope| {
                let (tx, rx) = mpsc::channel();
                for (w, (conn, (_, sql))) in writers.iter_mut().zip(&plan).enumerate() {
                    let tx = tx.clone();
                    scope.spawn(move || {
                        let told_ok = conn.execute_batch(sql).is_ok();
                        if !told_ok {
                            let _ = conn.execute_batch("ROLLBACK");
                        }
                        let _ = tx.send((w, told_ok));
                    });
                    if w == 0 {
                        // It never gets there if an earlier round left a broken database behind.
                        if !until(|| s3.ltx_put_entered()) {
                            violations.push(format!("{label}: WRITER_0_DID_NOT_UPLOAD"));
                        }
                    } else if !until(|| db.stats().staged_commits == w as u64) {
                        violations.push(format!("{label}: WRITER_{w}_DID_NOT_JOIN"));
                    }
                }
                drop(tx);

                // The PUT is still held.
                let early = rx.recv_timeout(Duration::from_millis(5)).ok();
                if early.is_some() {
                    violations.push(format!("{label}: ANSWERED_BEFORE_THE_PUT"));
                }
                match self.cold(s3) {
                    Ok(found) if found == durable => {}
                    other => violations.push(format!("{label}: KILLED_NOW expected={durable:?} got={other:?}")),
                }
                match read_ids(reader) {
                    Ok(seen) if seen == durable => {}
                    other => violations.push(format!("{label}: READER_SAW_STAGED expected={durable:?} got={other:?}")),
                }

                match fate {
                    Fate::Lands => {}
                    Fate::AnswerLost => s3.set_faults(SimFaultConfig {
                        ambiguous_put_per_mille: 1000,
                        ..Default::default()
                    }),
                    Fate::Refused => s3.set_faults(SimFaultConfig {
                        error_503_per_mille: 1000,
                        ..Default::default()
                    }),
                    Fate::Overtaken => {
                        let mut o = S3VfsOptions::new(self.prefix());
                        o.sync_mode = SyncMode::Strict;
                        let rival = S3SqliteDb::open_with_store(s3.node_view("rival", false), o);
                        let done = rival.map(|r| r.conn().execute("INSERT INTO rival DEFAULT VALUES", []).is_ok());
                        if !matches!(done, Ok(true)) {
                            violations.push(format!("{label}: RIVAL_COULD_NOT_COMMIT"));
                        }
                    }
                    Fate::LeaseLost => {
                        expire_lease(s3, &self.prefix());
                        db.expire_local_lease_for_sim();
                    }
                    Fate::HandedOver => {}
                }
                if let Some(them) = &them {
                    let id = next_id;
                    let insert = move |c: &Connection| c.execute("INSERT INTO items VALUES (?1, 'them')", [id]);
                    let theirs = if fate == Fate::HandedOver {
                        let _ = them.writers[0].busy_timeout(Duration::ZERO);
                        // Asks for the lease, and is told to wait.
                        if insert(&them.writers[0]).is_ok() {
                            violations.push(format!("{label}: LEASE_MOVED_WITH_A_GROUP_IN_FLIGHT"));
                        }
                        scope.spawn(|| {
                            std::thread::sleep(Duration::from_millis(10));
                            s3.release_ltx_put_pause();
                        });
                        if !db.poll_write_lease_once() {
                            violations.push(format!("{label}: NO_HANDOVER"));
                        }
                        insert(&them.writers[0])
                    } else {
                        insert(&them.writers[0])
                    };
                    match theirs {
                        Ok(_) => drop(taken_over_by.insert(id)),
                        Err(e) => violations.push(format!("{label}: THEY_COULD_NOT_COMMIT {e}")),
                    }
                }
                s3.release_ltx_put_pause();
                let first = early.or_else(|| rx.recv().ok());
                s3.set_faults(SimFaultConfig::default());
                let mut results = vec![false; n];
                for (w, told_ok) in first.into_iter().chain(rx) {
                    results[w] = told_ok;
                }
                results
            });
            next_id += i64::from(them.is_some());

            let lands = matches!(fate, Fate::Lands | Fate::AnswerLost | Fate::HandedOver);
            for (w, ((id, sql), told_ok)) in plan.iter().zip(&results).enumerate() {
                tally[if *told_ok { 1 } else { 2 }] += 1;
                if *told_ok != lands {
                    violations.push(format!("{label}: WRITER_{w} told_ok={told_ok} `{sql:.40}`"));
                }
                if lands {
                    durable.insert(*id);
                }
            }
            durable.extend(taken_over_by);
            match self.cold(s3) {
                Ok(found) if found == durable => {}
                Ok(found) => {
                    let lost: Vec<_> = durable.difference(&found).collect();
                    let ghosts: Vec<_> = found.difference(&durable).collect();
                    violations.push(format!("{label}: AFTER lost={lost:?} ghosts={ghosts:?}"));
                }
                Err(e) => violations.push(format!("{label}: AFTER {e}")),
            }
            if let Some(them) = them {
                them.db.release_write_lease();
            }

            // Usable at once: no page of a lost transaction left, and no fence that lingers.
            for (w, writer) in us.writers.iter().enumerate() {
                let start = Instant::now();
                let id = next_id;
                next_id += 1;
                match writer.execute("INSERT INTO items VALUES (?1, 'after')", [id]) {
                    Ok(_) => drop(durable.insert(id)),
                    Err(e) => violations.push(format!("{label}: WRITER_{w}_AFTERWARDS {e}")),
                }
                if start.elapsed() > Duration::from_secs(2) {
                    violations.push(format!("{label}: WRITER_{w}_STUCK_AFTERWARDS"));
                }
                match read_ids(writer) {
                    Ok(seen) if seen == durable => {}
                    other => violations.push(format!("{label}: WRITER_{w}_SEES expected={durable:?} got={other:?}")),
                }
            }
            trace.record(format!("{label} results={results:?} rows={}", durable.len()));
            if violations.len() > sound_so_far {
                return Ok(()); // everything after this would only be noise
            }
        }
        match self.cold(s3) {
            Ok(found) if found == durable => Ok(()),
            other => Err(format!("FINAL expected={durable:?} got={other:?}")),
        }
    }
}

fn until(done: impl Fn() -> bool) -> bool {
    let start = Instant::now();
    while !done() {
        if start.elapsed() > Duration::from_secs(5) {
            return false;
        }
        std::thread::sleep(Duration::from_micros(200));
    }
    true
}

fn read_ids(c: &Connection) -> Result<BTreeSet<i64>, String> {
    let ids = |sql: &str| {
        c.prepare(sql)
            .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect::<Result<BTreeSet<i64>, _>>())
            .map_err(|e| e.to_string())
    };
    let table = ids("SELECT id FROM items NOT INDEXED")?;
    if ids("SELECT id FROM items INDEXED BY items_val WHERE val > ''")? != table {
        return Err("table and index disagree".into());
    }
    Ok(table)
}

fn expire_lease(s3: &Arc<SimulatedS3>, prefix: &str) {
    let (oracle, key) = (s3.oracle_view(), format!("{prefix}/write_lock.json"));
    if let Ok(obj) = oracle.get_object(&key)
        && let Ok(mut lock) = serde_json::from_slice::<serde_json::Value>(&obj.body)
    {
        lock["expires_at_ms"] = serde_json::json!(1);
        let _ = oracle.put_object(&key, serde_json::to_vec(&lock).unwrap());
    }
}
