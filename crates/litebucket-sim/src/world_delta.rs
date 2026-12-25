use std::cell::Cell;
use std::collections::BTreeSet;
use std::sync::Arc;

use litebucket_cas::BlockingObjectStore;
use litebucket_vfs::{
    DeltaLimits, S3SqliteDb, S3VfsOptions, SnapshotManifest, VfsMutantHooks,
    branch_sqlite_prefix_with_store_keys, shred_prefix_with_store,
};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{NodeS3View, SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

thread_local! {
    static LAYERED: Cell<bool> = const { Cell::new(false) };
}

/// The other worlds' databases are so small that compaction always folds. On half of the seeds,
/// make those worlds layer delta runs instead and fold every 20 commits or so.
pub fn layer_on_half_of(seed: u64) -> bool {
    let on = seed / 2 % 2 == 1;
    LAYERED.set(on);
    on
}

pub fn world_limits() -> DeltaLimits {
    if !LAYERED.get() {
        return DeltaLimits::default();
    }
    DeltaLimits {
        enabled: true,
        min_fold_bytes: 0,
        fold_share: 0,
        min_tail_frames: 20,
        tail_frames_per_chunk: 0,
        collect_every_txids: 8,
        ..DeltaLimits::default()
    }
}

const PREFIX: &str = "sim-delta";
const ACCOUNTS: usize = 6;
const TOTAL: i64 = 6_000;

struct Node {
    name: String,
    /// Runs a release that doesn't know `delta_runs`: it folds every time, and drops the field from
    /// any manifest it writes back.
    old_release: bool,
    db: Option<S3SqliteDb>,
    /// SIGSTOP: skips turns, then commits without looking at the bucket first.
    frozen: bool,
}

fn options(prefix: &str, old_release: bool, hooks: VfsMutantHooks) -> S3VfsOptions {
    let mut o = S3VfsOptions::new(prefix);
    o.compact_every_txids = 4;
    o.retain_txids = 4;
    o.cache_pages = 12;
    o.snapshot_chunk_pages = 8;
    o.delta = DeltaLimits {
        enabled: !old_release,
        min_fold_bytes: 0,
        fold_share: 0,
        min_tail_frames: 45,
        tail_frames_per_chunk: 0,
        collect_every_txids: 10,
        ..DeltaLimits::default()
    };
    o.mutant_hooks = hooks;
    o
}

fn open(
    s3: &Arc<SimulatedS3>,
    node: &str,
    old_release: bool,
    faults: bool,
    o: S3VfsOptions,
) -> Result<S3SqliteDb, String> {
    let view: Arc<NodeS3View> = if old_release {
        s3.old_release_view(node, faults)
    } else {
        s3.node_view(node, faults)
    };
    S3SqliteDb::open_with_store(view, o).map_err(|e| e.to_string())
}

/// Everything in the database, as one string.
fn contents(db: &S3SqliteDb) -> Result<String, String> {
    let c = db.conn();
    let check: String = c
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    if check != "ok" {
        return Err(format!("integrity_check: {check}"));
    }
    c.query_row(
        "SELECT (SELECT group_concat(id || ':' || bal) FROM (SELECT * FROM accounts ORDER BY id))
             || '|' || (SELECT count(*) || ':' || coalesce(group_concat(tag), '') FROM (SELECT * FROM ledger ORDER BY tag))
             || '|' || (SELECT count(*) || ':' || coalesce(sum(length(data)), 0) FROM blobs)",
        [],
        |r| r.get(0),
    )
    .map_err(|e| e.to_string())
}

fn tags(db: &S3SqliteDb) -> BTreeSet<String> {
    let mut st = db.conn().prepare("SELECT tag FROM ledger").unwrap();
    let rows = st.query_map([], |r| r.get(0)).unwrap();
    rows.flatten().collect()
}

fn transfer(db: &S3SqliteDb, rng: &mut SimRng, tag: &str) -> Result<(), String> {
    let (a, b) = (rng.gen_range(ACCOUNTS), rng.gen_range(ACCOUNTS));
    let res = db.conn().execute_batch(&format!(
        "BEGIN IMMEDIATE;
         UPDATE accounts SET bal = bal - 5 WHERE id = {a};
         UPDATE accounts SET bal = bal + 5 WHERE id = {b};
         INSERT INTO ledger VALUES ('{tag}');
         COMMIT;"
    ));
    res.map_err(|e| {
        let _ = db.conn().execute_batch("ROLLBACK");
        e.to_string()
    })
}

/// World 10: delta compaction. Old and new releases commit to and compact one prefix with a long
/// tail, through 503s, lost responses, kills and SIGSTOP zombies, while blobs come and go with
/// VACUUM, branches fork off the tail, pins read inside it, and replaced runs are collected under
/// handles that still use them.
///
/// Invariants: no acknowledged commit lost, no stale commit accepted, both releases read the same
/// database at the head and at any pin in the tail, and every run equals the frames it covers.
pub fn run_delta_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    hooks: VfsMutantHooks,
    record_trace: bool,
) -> WorldOutcome {
    let mut rng = SimRng::new(seed ^ 0xDE17_A000_0000_000A);
    let mut trace = TraceLog::new(record_trace);
    let mut violations: Vec<String> = Vec::new();
    let s3 = SimulatedS3::new(seed ^ 0xDE17_A530_0000_000A, faults);
    let quiet = SimFaultConfig {
        error_503_per_mille: 0,
        ambiguous_put_per_mille: 0,
        ..faults
    };

    s3.set_faults(quiet);
    {
        let db = open(&s3, "boot", false, true, options(PREFIX, false, hooks)).expect("boot open");
        let mut sql = String::from(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL);
             CREATE TABLE ledger (tag TEXT PRIMARY KEY);
             CREATE TABLE blobs (id INTEGER PRIMARY KEY, data BLOB NOT NULL);",
        );
        for id in 0..ACCOUNTS {
            sql += &format!("INSERT INTO accounts VALUES ({id}, {});", TOTAL / ACCOUNTS as i64);
        }
        db.conn().execute_batch(&sql).expect("boot schema");
        db.compact().expect("boot compact");
    }
    s3.set_faults(faults);

    let mut nodes: Vec<Node> = (0..4)
        .map(|i| Node {
            name: format!("n{i}"),
            // An old writer folds on nearly every turn. On odd seeds the old release only reads, so
            // that the tail grows long enough to be collected around and folded by its own limits.
            old_release: i == 3 && seed.is_multiple_of(2),
            db: None,
            frozen: false,
        })
        .collect();
    let mut acked: BTreeSet<String> = BTreeSet::new();
    let mut fenced_tags: BTreeSet<String> = BTreeSet::new();
    let mut points: Vec<(u64, String)> = Vec::new();
    let (mut seen_runs, mut long_tail, mut fences, mut branches, mut pins) = (0u64, 0u64, 0u64, 0u64, 0u64);
    let (mut collected, mut unloaded, mut overtaken) = (0u64, 0u64, 0u64);

    let live = || -> SnapshotManifest {
        let obj = s3.oracle_view().get_object(&format!("{PREFIX}/manifest.json")).unwrap();
        serde_json::from_slice(&obj.body).unwrap()
    };
    let read = |old_release: bool, pin: Option<u64>| -> Result<(u64, String), String> {
        let mut o = S3VfsOptions::new(PREFIX);
        o.pin_txid = pin;
        let db = open(&s3, "oracle", old_release, false, o)?;
        Ok((db.current_txid(), contents(&db)?))
    };

    for step in 0..steps {
        let i = rng.gen_range(nodes.len());
        let roll = rng.gen_range(100);
        let old_release = nodes[i].old_release;
        if nodes[i].db.is_none() {
            let o = options(PREFIX, old_release, hooks);
            nodes[i].db = open(&s3, &nodes[i].name, old_release, true, o).ok();
            nodes[i].frozen = false;
            trace.record(format!("step={step} open {} {}", nodes[i].name, nodes[i].db.is_some()));
            continue;
        }
        if nodes[i].frozen && roll < 80 {
            continue;
        }
        let was_frozen = std::mem::take(&mut nodes[i].frozen);
        let tag = format!("t{step}");
        match roll {
            // A commit. A thawed node goes straight ahead with whatever state it froze with.
            0..=62 | 80..=99 if was_frozen || roll <= 62 => {
                let db = nodes[i].db.as_mut().unwrap();
                if !was_frozen && let Err(e) = db.catch_up() {
                    trace.record(format!("step={step} catch_up n{i} at={} {e}", db.current_txid()));
                    continue;
                }
                let before = db.current_txid();
                let head = read(false, None).map_or(0, |(t, _)| t);
                let res = transfer(db, &mut rng, &tag);
                trace.record(format!("step={step} commit n{i} at={before} head={head} ok={}", res.is_ok()));
                match res {
                    Ok(()) => {
                        if before < head {
                            violations.push(format!(
                                "step {step}: STALE_COMMIT_ACCEPTED n{i} at {before}, head {head}"
                            ));
                        }
                        acked.insert(tag);
                    }
                    Err(_) if db.was_fenced() => {
                        fences += 1;
                        fenced_tags.insert(tag);
                    }
                    Err(_) => {}
                }
            }
            63..=70 => {
                let db = nodes[i].db.as_mut().unwrap();
                if db.catch_up().is_ok() {
                    let sql = if rng.chance(500, 1000) {
                        "INSERT INTO blobs (data) VALUES (randomblob(9000))"
                    } else {
                        "DELETE FROM blobs; VACUUM"
                    };
                    let ok = db.conn().execute_batch(sql).is_ok();
                    trace.record(format!("step={step} blobs n{i} ok={ok}"));
                }
            }
            71..=76 => nodes[i].frozen = true,
            77..=79 => nodes[i].db = None,
            // Time passes: the collector drops every run the live manifest no longer names. Open
            // handles, frozen ones included, keep working.
            80..=85 => {
                let names: BTreeSet<String> = live().delta_runs.into_iter().map(|r| r.key).collect();
                let view = s3.oracle_view();
                for o in view.list_prefix(&format!("{PREFIX}/snapshots/d")).unwrap() {
                    if !names.contains(&o.key) {
                        view.delete_object(&o.key).unwrap();
                        collected += 1;
                    }
                }
                s3.set_faults(quiet);
                for n in nodes.iter().filter(|n| !n.frozen) {
                    let Some(db) = n.db.as_ref() else { continue };
                    if db.current_txid() == 0 {
                        // A 503 in the middle of the reload after a gap. The handle holds nothing
                        // until its next catch-up works.
                        unloaded += 1;
                        continue;
                    }
                    let (at, snapshot, got) = (db.current_txid(), live().snapshot_txid, contents(db));
                    if at < snapshot {
                        // A peer folded past this handle and collected frames it needs: it may fail
                        // until it catches up, as it always did.
                        overtaken += u64::from(got.is_err());
                    } else if got != read(false, Some(at)).map(|(_, want)| want) {
                        violations.push(format!(
                            "step {step}: HANDLE_BROKEN_BY_COLLECTION {} at {at}, base {snapshot}: {got:?}",
                            n.name
                        ));
                    }
                }
                s3.set_faults(faults);
            }
            // A branch off the tail, read by both releases.
            86..=90 => {
                s3.set_faults(quiet);
                let name = format!("{PREFIX}-branch-{step}");
                let want = read(false, None);
                let rep = branch_sqlite_prefix_with_store_keys(
                    s3.node_view("branch", true), PREFIX, &name, None, false, None, None, true,
                );
                match (rep, want) {
                    (Ok(_), Ok((_, want))) => {
                        branches += 1;
                        for old in [false, true] {
                            let got = open(&s3, "branch", old, false, S3VfsOptions::new(&name))
                                .and_then(|db| contents(&db));
                            if got.as_ref() != Ok(&want) {
                                violations.push(format!("step {step}: BRANCH_DIFFERS old={old} {got:?}"));
                            }
                        }
                    }
                    (rep, want) => violations.push(format!(
                        "step {step}: BRANCH_FAILED {:?} {:?}",
                        rep.err().map(|e| e.to_string()),
                        want.err()
                    )),
                }
                // A live branch pins everything since its fork, and cleanup then has nothing to do.
                if !seed.is_multiple_of(3)
                    && let Err(e) = shred_prefix_with_store(s3.node_view("branch", true), &name)
                {
                    violations.push(format!("step {step}: BRANCH_SHRED_FAILED {e}"));
                }
                s3.set_faults(faults);
            }
            // Both releases agree on the head, and on an earlier point still in the tail.
            _ => {
                let m = live();
                seen_runs += u64::from(!m.delta_runs.is_empty());
                match (read(false, None), read(true, None)) {
                    (Ok(new), Ok(old)) if new == old => {
                        long_tail = long_tail.max(new.0 - m.snapshot_txid);
                        points.push(new);
                    }
                    other => violations.push(format!("step {step}: RELEASES_DISAGREE {other:?}")),
                }
                let in_tail: Vec<_> = points.iter().filter(|(t, _)| *t >= m.snapshot_txid).collect();
                if !in_tail.is_empty() {
                    let (t, want) = in_tail[rng.gen_range(in_tail.len())];
                    pins += 1;
                    for old in [false, true] {
                        match read(old, Some(*t)) {
                            Ok((at, got)) if at == *t && got == *want => {}
                            other => violations.push(format!("step {step}: PIN_DIFFERS {t} old={old} {other:?}")),
                        }
                    }
                }
            }
        }
    }

    s3.set_faults(SimFaultConfig::default());
    match open(&s3, "final", false, false, S3VfsOptions::new(PREFIX)) {
        Ok(db) => {
            if let Err(e) = db.verify_ltx_chain() {
                violations.push(format!("CHAIN_VERIFY_FAILED: {e}"));
            }
            match contents(&db) {
                Ok(_) => {
                    let present = tags(&db);
                    for t in acked.difference(&present) {
                        violations.push(format!("ACKNOWLEDGED_COMMIT_LOST {t}"));
                    }
                    for t in fenced_tags.intersection(&present) {
                        violations.push(format!("FENCED_COMMIT_PRESENT {t}"));
                    }
                    let sum: i64 = db
                        .conn()
                        .query_row("SELECT SUM(bal) FROM accounts", [], |r| r.get(0))
                        .unwrap_or(-1);
                    if sum != TOTAL {
                        violations.push(format!("MONEY_NOT_CONSERVED {sum}"));
                    }
                }
                Err(e) => violations.push(format!("FINAL_READ_FAILED: {e}")),
            }
        }
        Err(e) => violations.push(format!("FINAL_OPEN_FAILED: {e}")),
    }

    let st = s3.stats();
    WorldOutcome {
        world: "delta".into(),
        seed,
        steps,
        trace_digest: trace.digest_hex(),
        violations,
        stats: serde_json::json!({
            "acked": acked.len(),
            "fences": fences,
            "checks_with_runs": seen_runs,
            "longest_tail": long_tail,
            "branches": branches,
            "pins": pins,
            "runs_collected": collected,
            "handles_unloaded_by_a_503": unloaded,
            "handles_overtaken_by_a_fold": overtaken,
            "s3_412s": st.precondition_failures,
            "injected_503s": st.injected_503s,
            "injected_ambiguous_puts": st.injected_ambiguous_puts,
        }),
        trace: trace.lines,
    }
}
