//! World 10: every commit inside the retention window can be restored, exactly, whatever happens
//! between the steps of a compaction and its cleanup: 503s, ambiguous PUTs, stale nodes racing on the
//! manifest, huge commits, `VACUUM`.

use std::collections::BTreeMap;
use std::sync::Arc;

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SnapshotManifest, VfsMutantHooks};
use sha2::{Digest, Sha256};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

const PREFIX: &str = "sim-restore";

fn open(
    s3: &Arc<SimulatedS3>,
    node: Option<&str>,
    pin: Option<u64>,
    retain_txids: u64,
    hooks: VfsMutantHooks,
) -> Result<S3SqliteDb, String> {
    let mut opts = S3VfsOptions::new(PREFIX);
    opts.snapshot_chunk_pages = 8;
    opts.dirty_spill_pages = 10;
    opts.retain_txids = retain_txids;
    opts.pin_txid = pin;
    opts.mutant_hooks = hooks;
    let view = node.map_or_else(|| s3.oracle_view(), |n| s3.node_view(n, true));
    S3SqliteDb::open_with_store(view, opts).map_err(|e| e.to_string())
}

/// Every row, or why it can't be read.
fn state(c: &Connection) -> Result<String, String> {
    let read = || -> Result<String, litebucket_vfs::rusqlite::Error> {
        let mut h = Sha256::new();
        let mut rows = c.prepare("SELECT id, body FROM docs ORDER BY id")?;
        let mut rows = rows.query([])?;
        while let Some(r) = rows.next()? {
            h.update(r.get::<_, i64>(0)?.to_le_bytes());
            h.update(r.get::<_, String>(1)?);
        }
        Ok(hex::encode(h.finalize()))
    };
    read().map_err(|e| e.to_string())
}

pub fn run_restore_window_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    hooks: VfsMutantHooks,
    record_trace: bool,
) -> WorldOutcome {
    let mut rng = SimRng::new(seed ^ 0x0E57_04E5);
    let mut trace = TraceLog::new(record_trace);
    let mut violations = Vec::new();
    let retain = 2 + rng.gen_range(9) as u64;
    let s3 = SimulatedS3::new(seed, SimFaultConfig::default());
    let names = ["a", "b"];
    let mut nodes = names.map(|n| open(&s3, Some(n), None, retain, hooks).expect("open node"));
    nodes[0].conn().execute_batch("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)").unwrap();
    // What the database held at every txid, read at the moment it was the newest.
    let mut wrote: BTreeMap<u64, String> = BTreeMap::new();
    let (mut compactions, mut restored, mut refused) = (0u64, 0u64, 0u64);

    for step in 0..steps {
        let i = rng.gen_range(2);
        s3.set_faults(faults);
        match rng.gen_range(100) {
            0..=69 => {
                let _ = nodes[i].catch_up();
                let id = rng.gen_range(60);
                let sql = match rng.gen_range(20) {
                    0 => format!(
                        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 40)
                         INSERT OR REPLACE INTO docs SELECT 100 + i, {step} || hex(zeroblob(700)) FROM n"
                    ),
                    1 => "DELETE FROM docs WHERE id > 100".into(),
                    2 => "VACUUM".into(),
                    _ => format!(
                        "INSERT OR REPLACE INTO docs VALUES ({id}, {step} || hex(zeroblob({})))",
                        rng.gen_range(900)
                    ),
                };
                let ok = nodes[i].conn().execute_batch(&sql).is_ok();
                trace.record(format!("step {step}: {} wrote: {ok}", names[i]));
            }
            70..=74 => {
                if let Ok(db) = open(&s3, Some(names[i]), None, retain, hooks) {
                    nodes[i] = db;
                }
                trace.record(format!("step {step}: {} restarted", names[i]));
            }
            _ => {
                // Half the time from a node that is behind. Most compactions lose a few requests.
                if rng.chance(1, 2) {
                    let _ = nodes[i].catch_up();
                }
                s3.set_faults(SimFaultConfig {
                    error_503_per_mille: faults.error_503_per_mille * 3,
                    ..faults
                });
                let ok = nodes[i].compact_and_gc().is_ok();
                compactions += u64::from(ok);
                trace.record(format!("step {step}: {} compacted: {ok}", names[i]));
            }
        }
        s3.set_faults(SimFaultConfig::default());
        let head = match open(&s3, None, None, retain, hooks) {
            Ok(db) => {
                let head = db.current_txid();
                match state(db.conn()) {
                    Ok(now) => wrote.entry(head).or_insert(now),
                    Err(e) => {
                        violations.push(format!("step {step}: head {head} unreadable: {e}"));
                        break;
                    }
                };
                head
            }
            Err(e) => {
                violations.push(format!("step {step}: head can't be opened: {e}"));
                break;
            }
        };
        if step % 4 != 3 && step + 1 != steps {
            continue;
        }
        let snapshot = litebucket_cas::BlockingObjectStore::get_object(
            s3.oracle_view().as_ref(),
            &format!("{PREFIX}/manifest.json"),
        )
        .ok()
        .and_then(|o| serde_json::from_slice::<SnapshotManifest>(&o.body).ok())
        .map_or(0, |m| m.snapshot_txid);
        for (&txid, expected) in wrote.range(..head) {
            let got = open(&s3, None, Some(txid), retain, hooks).and_then(|db| state(db.conn()));
            match got {
                Ok(got) if got == *expected => restored += 1,
                Ok(_) => violations.push(format!("step {step}: txid {txid} restored wrong data")),
                Err(e) if txid + retain > snapshot => violations.push(format!(
                    "step {step}: txid {txid} is inside the window (snapshot {snapshot}, keep {retain}): {e}"
                )),
                Err(_) => refused += 1,
            }
        }
        if !violations.is_empty() {
            break;
        }
    }
    trace.record(format!("restored {restored}, refused {refused}, compactions {compactions}"));
    let s = s3.stats();
    WorldOutcome {
        world: "restore_window".into(),
        seed,
        steps,
        trace_digest: trace.digest_hex(),
        violations,
        stats: serde_json::json!({
            "commits": wrote.len(),
            "compactions": compactions,
            "restored": restored,
            "refused_outside_window": refused,
            "s3_412s": s.precondition_failures,
            "injected_503s": s.injected_503s,
            "injected_ambiguous_puts": s.injected_ambiguous_puts,
        }),
        trace: trace.lines,
    }
}
