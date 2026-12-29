//! World: catching up while batched commits wait for their upload.
//!
//! Three processes write to one database in `SyncMode::Batched` without a write lease, so they lose
//! races for a txid all the time. Each one commits, flushes, and catches up in every way there is.
//! Answers of uploads get lost.
//!
//! - A commit that a flush or a catch-up called safe is in the bucket, whole, for good.
//! - Every other commit is there whole or not at all, and the database is never corrupt.
//! - A process that is told it has caught up sees every safe commit.

use std::collections::{BTreeMap, BTreeSet};

use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsMutantHooks};
use rusqlite::Connection;

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

const PREFIX: &str = "sim-catch-up";

struct Node {
    db: S3SqliteDb,
    /// Acknowledged, and nobody has said yet whether they are in the bucket.
    waiting: BTreeSet<i64>,
    fences: u64,
}

/// commit -> number of its rows
fn commits_in(conn: &Connection) -> Result<BTreeMap<i64, i64>, rusqlite::Error> {
    let mut stmt = conn.prepare("SELECT c, count(*) FROM t NOT INDEXED GROUP BY +c")?;
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect()
}

pub fn run_catch_up_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    hooks: VfsMutantHooks,
    record_trace: bool,
) -> WorldOutcome {
    let hooks = crate::in_turn(hooks);
    let mut rng = SimRng::new(seed ^ 0xCA7C_4000_0000_000B);
    let mut trace = TraceLog::new(record_trace);
    let mut violations: Vec<String> = Vec::new();
    let s3 = SimulatedS3::new(seed ^ 0xCA7C_5300, SimFaultConfig::default());
    let open = |name: &str| {
        let mut o = S3VfsOptions::new(PREFIX);
        o.sync_mode = SyncMode::Batched;
        o.flush_interval_ms = 0;
        o.flush_max_pages = 0;
        o.cache_pages = 64;
        o.mutant_hooks = hooks;
        let db = S3SqliteDb::open_with_store(s3.node_view(name, true), o).expect("open");
        let _ = db.conn().execute_batch("PRAGMA busy_timeout = 0");
        db
    };
    let first = open("n0");
    first
        .conn()
        .execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, c INTEGER, v TEXT); CREATE INDEX t_c ON t(c);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 200)
             INSERT INTO t SELECT i * 1000, 0, hex(randomblob(60)) FROM s",
        )
        .expect("schema");
    first.flush().expect("flush");
    let mut nodes = vec![Node { db: first, waiting: BTreeSet::new(), fences: 0 }];
    for i in 1..3 {
        nodes.push(Node { db: open(&format!("n{i}")), waiting: BTreeSet::new(), fences: 0 });
    }

    let mut sizes: BTreeMap<i64, i64> = BTreeMap::from([(0, 200)]);
    let mut safe: BTreeSet<i64> = BTreeSet::from([0]);
    let (mut next, mut caught_up, mut over_staged, mut lost) = (1i64, 0u64, 0u64, 0u64);
    s3.set_faults(faults);

    for step in 0..steps {
        let n = rng.gen_range(nodes.len());
        let node = &mut nodes[n];
        let roll = rng.gen_range(100);
        if roll < 50 {
            let c = next;
            next += 1;
            let rows = 1 + rng.gen_range(60) as i64;
            sizes.insert(c, rows);
            // Scattered, so that commits of different processes share pages.
            let res = node.db.conn().execute(
                "WITH RECURSIVE s(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM s WHERE i + 1 < ?1)
                 INSERT INTO t SELECT (i * 7919 % 200) * 1000 + ?2, ?2, hex(randomblob(60)) FROM s",
                [rows, c],
            );
            if res.is_ok() {
                node.waiting.insert(c);
            }
            trace.record(format!("step={step} n{n} commit {c} ok={}", res.is_ok()));
        } else {
            let waiting = node.waiting.len();
            let how = rng.gen_range(if roll < 65 { 1 } else { 4 });
            let res = match how {
                0 => node.db.flush().map(drop).map_err(|e| e.to_string()),
                1 => node.db.catch_up().map(drop).map_err(|e| e.to_string()),
                _ => node.db.conn().execute_batch("PRAGMA litebucket_catch_up").map_err(|e| e.to_string()),
            };
            if res.is_ok() {
                safe.append(&mut node.waiting);
                if how > 0 {
                    caught_up += 1;
                    over_staged += u64::from(waiting > 0);
                    let outages = s3.stats().injected_503s;
                    match commits_in(node.db.conn()) {
                        Ok(sees) => {
                            if let Some(c) = safe.iter().find(|c| sees.get(c) != sizes.get(c)) {
                                violations.push(format!(
                                    "step={step}: n{n} SAID_IT_CAUGHT_UP but sees {:?} of {:?} rows of commit {c}",
                                    sees.get(c), sizes[c]
                                ));
                            }
                        }
                        // A download that failed is an error to the reader, and no wrong answer.
                        Err(_) if s3.stats().injected_503s > outages => {}
                        Err(e) => violations.push(format!("step={step}: n{n} READ_AFTER_CATCH_UP {e}")),
                    }
                }
            }
            trace.record(format!("step={step} n{n} how={how} waiting={waiting} ok={}", res.is_ok()));
        }
        // Fenced: what waited was dropped. An upload without an answer may have landed all the same.
        let fences = node.db.stats().fenced_events;
        if fences > node.fences {
            node.fences = fences;
            lost += node.waiting.len() as u64;
            node.waiting.clear();
        }
        if step % 8 == 7 || step + 1 == steps {
            let mut o = S3VfsOptions::new(PREFIX);
            o.cache_pages = 64;
            let cold = match S3SqliteDb::open_with_store(s3.oracle_view(), o) {
                Ok(db) => db,
                Err(e) => {
                    violations.push(format!("step={step}: COLD_OPEN {e}"));
                    break;
                }
            };
            let ok = cold.conn().query_row("PRAGMA integrity_check(1)", [], |r| r.get::<_, String>(0));
            if ok.as_deref() != Ok("ok") {
                violations.push(format!("step={step}: CORRUPT {ok:?}"));
                break;
            }
            let there = commits_in(cold.conn()).unwrap_or_default();
            if let Some(c) = safe.iter().find(|c| !there.contains_key(c)) {
                violations.push(format!("step={step}: SAFE_COMMIT_GONE commit {c}"));
                break;
            }
            if let Some((c, rows)) = there.iter().find(|(c, rows)| sizes.get(c) != Some(rows)) {
                violations.push(format!("step={step}: HALF_A_COMMIT {c}: {rows} of {:?} rows", sizes.get(c)));
                break;
            }
        }
    }
    let stats = s3.stats();
    WorldOutcome {
        world: "catch_up".to_string(),
        seed,
        steps,
        violations,
        trace_digest: trace.digest_hex(),
        trace: trace.lines,
        stats: serde_json::json!({
            "commits": next - 1, "safe": safe.len(), "lost_to_a_rival": lost,
            "caught_up": caught_up, "caught_up_with_commits_waiting": over_staged,
            "s3_412s": stats.precondition_failures, "injected_503s": stats.injected_503s,
            "injected_ambiguous_puts": stats.injected_ambiguous_puts,
            "injected_late_puts": stats.injected_late_puts,
            "late_puts_landed": stats.late_puts_landed,
        }),
    }
}
