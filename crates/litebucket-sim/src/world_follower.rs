//! World 10: warm followers behind a writer that commits, bulk-loads, vacuums, compacts and rolls
//! up its history, while a paused writer wakes up now and then and commits at a txid that was
//! rolled up long ago. Followers keep a warm L1 across all of it. At every txid they reach, their
//! rows must equal those of a cold open, which has no L1 to be stale.

use std::collections::BTreeMap;
use std::sync::Arc;

use litebucket_cas::BlockingObjectStore;
use litebucket_vfs::ltx::page_checksum;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, VfsMutantHooks};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{NodeS3View, SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

const PREFIX: &str = "sim-follower";
/// One row per page: a follower reloads rather than fetch more frames than it has pages cached.
const ROWS: usize = 240;

fn open(view: Arc<NodeS3View>, chunk_pages: u32, hooks: VfsMutantHooks) -> Option<S3SqliteDb> {
    let mut opts = S3VfsOptions::new(PREFIX);
    opts.cache_pages = 4_096; // the whole database fits: only invalidation makes a page leave
    opts.snapshot_chunk_pages = chunk_pages;
    opts.retain_txids = 2;
    opts.retain_duration_secs = 3_600; // superseded frames are rolled up, not deleted
    opts.mutant_hooks = hooks;
    S3SqliteDb::open_with_store(view, opts).ok()
}

fn digest(db: &S3SqliteDb) -> Result<u64, rusqlite::Error> {
    let mut sum = 0u64;
    for sql in [
        "SELECT id, k, body FROM t NOT INDEXED ORDER BY id",
        "SELECT id, k, '' FROM t INDEXED BY t_k ORDER BY k, id",
    ] {
        let mut st = db.conn().prepare(sql)?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            let line = format!(
                "{}|{}|{}",
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?
            );
            sum = sum.rotate_left(1) ^ page_checksum(0, line.as_bytes());
        }
    }
    Ok(sum)
}

pub fn run_follower_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    hooks: VfsMutantHooks,
    record_trace: bool,
) -> WorldOutcome {
    // A catch-up here takes dozens of requests, and the simulated store has none of the real
    // client's retries: at the full rate most would fail before they reach what is tested.
    let faults = SimFaultConfig {
        error_503_per_mille: faults.error_503_per_mille / 8,
        ..faults
    };
    let mut rng = SimRng::new(seed ^ 0xF011_03E5_0000_0010);
    let mut trace = TraceLog::new(record_trace);
    let mut violations = Vec::new();
    let s3 = SimulatedS3::new(seed ^ 0xF011_03E5, faults);

    // Even seeds: 8-page chunks, so bulk updates and vacuums are chunk commits. Odd seeds: one big
    // chunk, so everything stays in frames and rollups.
    let chunk_pages = if seed.is_multiple_of(2) { 8 } else { 1_024 };
    let open = |view, hooks| open(view, chunk_pages, hooks);

    // The writer and the oracle see no faults: other worlds cover those. Followers and the paused
    // writer do.
    let writer = open(s3.node_view("writer", false), VfsMutantHooks::default()).expect("writer");
    writer
        .conn()
        .execute_batch(&format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT, body TEXT);
             CREATE INDEX t_k ON t(k);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {ROWS})
             INSERT INTO t SELECT i, 'k' || (i * 7919 % {ROWS}), hex(zeroblob(1500)) || i FROM n;"
        ))
        .expect("seed");
    writer.compact_and_gc().expect("first compaction");

    let mut followers: Vec<Option<S3SqliteDb>> = (0..3).map(|_| None).collect();
    let mut paused: Option<S3SqliteDb> = None;
    let mut expected: BTreeMap<u64, u64> = BTreeMap::new();
    let (mut checked, mut wakes, mut late_commits) = (0u64, 0u64, 0u64);

    for step in 0..steps {
        let id = 1 + rng.gen_range(ROWS) as i64;
        let update = |id: i64, tag: String| {
            writer
                .conn()
                .execute(
                    "UPDATE t SET k = ?2, body = ?2 || substr(body, length(?2) + 1) WHERE id = ?1",
                    (id, tag),
                )
                .expect("update");
        };
        let what = match rng.gen_range(100) {
            0..=29 => {
                update(id, format!("s{step}-"));
                "commit"
            }
            30..=49 => {
                // A full rollup window, rolled up by the compaction right after it.
                for i in 0..66 {
                    update(1 + rng.gen_range(ROWS / 4) as i64, format!("r{step}.{i}-"));
                }
                writer.compact_and_gc().expect("compact");
                "rollup"
            }
            50..=64 => {
                writer
                    .conn()
                    .execute(
                        "UPDATE t SET body = ?1 || body WHERE id BETWEEN ?2 AND ?2 + 60",
                        (format!("bulk{step}"), id),
                    )
                    .expect("bulk");
                "bulk"
            }
            65..=74 => {
                writer
                    .conn()
                    .execute("DELETE FROM t WHERE id BETWEEN ?1 AND ?1 + 20", [id])
                    .expect("delete");
                writer.conn().execute_batch("VACUUM").expect("vacuum");
                "vacuum"
            }
            75..=84 => {
                writer
                    .conn()
                    .execute(
                        "INSERT OR IGNORE INTO t SELECT id + ?1, 'n' || id, body FROM t LIMIT 30",
                        [id],
                    )
                    .expect("insert");
                "insert"
            }
            _ => {
                writer.compact_and_gc().expect("compact");
                "compact"
            }
        };
        let head = writer.current_txid();
        let oracle = open(s3.oracle_view(), VfsMutantHooks::default()).expect("cold open");
        expected.insert(head, digest(&oracle).expect("cold read"));

        // The paused writer: stopped right before COMMIT at some txid, it goes on once the next
        // txid has been rolled up and its key is free again, so the PUT lands. With S3 failing half
        // the time it may not get to notice and clean up.
        // Follower 0 waits at the paused writer's txid: to it, the late commit looks like the next
        // one. A chunk commit is never rolled up, so do not wait for that key forever.
        let mut slot = 1 + rng.gen_range(followers.len() - 1);
        if paused.as_ref().is_none_or(|z| z.current_txid() + 140 < head) {
            paused = open(s3.node_view("paused", true), hooks);
            if let Some(z) = &paused {
                let _ = z.conn().execute_batch(&format!(
                    "BEGIN IMMEDIATE; UPDATE t SET body = 'late' || body WHERE id = {id};"
                ));
            }
            slot = 0;
        }
        let paused_at = paused.as_ref().map_or(head, |z| z.current_txid());
        let next_key = format!("{PREFIX}/ltx/{:016x}.ltx", paused_at + 1);
        let taken = || s3.oracle_view().get_object(&next_key).is_ok();
        if paused_at < head && !taken() {
            wakes += 1;
            s3.set_faults(SimFaultConfig {
                error_503_per_mille: 500,
                ..faults
            });
            if let Some(z) = paused.take() {
                let _ = z.conn().execute_batch("COMMIT");
            }
            s3.set_faults(faults);
            if taken() {
                late_commits += 1;
                slot = 0;
            }
        }

        if followers[slot].is_none() {
            followers[slot] = open(s3.node_view(format!("follower-{slot}"), true), hooks);
        }
        let Some(f) = followers[slot].as_mut() else {
            continue;
        };
        let before = f.current_txid();
        if f.catch_up().is_err() {
            continue; // S3 said no: tries again on a later step
        }
        let at = f.current_txid();
        // A read that hits a 503 proves nothing. One that succeeds must be right.
        match digest(f) {
            Ok(got) if expected.get(&at) == Some(&got) => checked += 1,
            Ok(_) => violations.push(format!(
                "STALE_FOLLOWER step={step} after={what} follower={slot} txid {before}->{at}"
            )),
            Err(e) if e.to_string().contains("malformed") => violations.push(format!(
                "CORRUPT_FOLLOWER step={step} after={what} follower={slot} txid {before}->{at}: {e}"
            )),
            Err(_) => followers[slot] = None,
        }
        if at > head {
            violations.push(format!("FOLLOWER_AHEAD step={step} at={at} head={head}"));
        }
        trace.record(format!("step={step} {what} head={head} follower={slot} {before}->{at}"));
    }

    let stats = s3.stats();
    WorldOutcome {
        world: "follower".into(),
        seed,
        steps,
        trace_digest: trace.digest_hex(),
        violations,
        stats: serde_json::json!({
            "checked": checked,
            "paused_writer_wakes": wakes,
            "late_commits_left_behind": late_commits,
            "s3_412s": stats.precondition_failures,
            "injected_503s": stats.injected_503s,
            "injected_ambiguous_puts": stats.injected_ambiguous_puts,
        }),
        trace: trace.lines,
    }
}
