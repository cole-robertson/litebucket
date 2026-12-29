use std::collections::BTreeMap;

use litebucket_cas::BlockingObjectStore;
use litebucket_vfs::{
    LogicalMergeOptions, MergeConflictPolicy, MergeGranularity, S3SqliteDb, S3VfsOptions,
    SnapshotManifest, VfsMutantHooks, branch_sqlite_prefix_with_store_keys, ltx::LtxHeader,
    merge_branch_with_store_opts,
    shred_prefix_with_store,
};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

struct BranchModel {
    prefix: String,
    from_parent: bool,
    expected: BTreeMap<i64, (String, String)>,
}

fn read_all_docs(db: &S3SqliteDb) -> Result<BTreeMap<i64, (String, String)>, String> {
    let mut stmt = db
        .conn()
        .prepare("SELECT id, label, note FROM docs ORDER BY id")
        .map_err(|e| format!("prepare failed: {e}"))?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                (r.get::<_, String>(1)?, r.get::<_, String>(2)?),
            ))
        })
        .map_err(|e| format!("query failed: {e}"))?;
    let mut out = BTreeMap::new();
    for r in rows {
        let (id, pair) = r.map_err(|e| format!("row read failed: {e}"))?;
        out.insert(id, pair);
    }
    Ok(out)
}

fn open_db(
    store: std::sync::Arc<dyn BlockingObjectStore>,
    prefix: &str,
    mutants: VfsMutantHooks,
) -> Result<S3SqliteDb, litebucket_vfs::VfsError> {
    let mut opts = S3VfsOptions::new(prefix);
    opts.snapshot_chunk_pages = 4;
    opts.retain_txids = 1;
    opts.cache_pages = 8;
    opts.mutant_hooks = mutants;
    S3SqliteDb::open_with_store(store, opts)
}

/// Whether a commit after the parent's snapshot has written whole chunks. That happens when its own
/// update of the manifest failed. Such a commit can't be shared, so `branch` has to make a full copy.
fn tail_has_a_chunk_commit(s3: &std::sync::Arc<SimulatedS3>, prefix: &str) -> bool {
    let store = s3.oracle_view();
    let manifest = store.get_object(&format!("{prefix}/manifest.json")).unwrap();
    let snapshot = serde_json::from_slice::<SnapshotManifest>(&manifest.body).unwrap().snapshot_txid;
    store.list_prefix(&format!("{prefix}/ltx/")).unwrap().iter().any(|o| {
        let frame = LtxHeader::decode(&store.get_object(&o.key).unwrap().body).unwrap();
        frame.max_txid > snapshot && frame.is_chunk_commit()
    })
}

/// World 8: Deterministic Simulation of 1-PUT Virtual CoW Branching & Fail-Closed Parent GC Pins.
/// Exercises:
/// - Multi-chunk parent DB (`snapshot_chunk_pages = 4`, `retain_txids = 1`) with large payload rows
/// - Multi-level virtual CoW branches (parent -> branch -> branch-of-branch) with 0 chunk copies
/// - Aggressive parent mutations + `compact_and_gc()` while live branches pin old parent chunks
/// - Independent branch mutations + branch compaction (partial & full chunk rewrites + pin retirement)
/// - Cold reopens of branches under S3 503 / ambiguous-PUT fault injection verifying exact isolation
/// - Shredding retired branches and asserting zero leaked parent pin markers
pub fn run_virtual_branch_world(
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

    let parent_prefix = "vb/prod/main";
    let mut parent_expected: BTreeMap<i64, (String, String)> = BTreeMap::new();
    let mut branches: Vec<BranchModel> = Vec::new();
    let mut next_branch_id: u64 = 1;
    let mut virtual_branches_created: u64 = 0;
    let mut parent_compactions: u64 = 0;
    let mut cold_verifications: u64 = 0;
    let mut three_way_ancestor_checks: u64 = 0;
    let mut shreds: u64 = 0;

    // 1. Clean bootstrap of multi-chunk parent DB.
    let saved_faults = faults;
    s3.set_faults(SimFaultConfig {
        error_503_per_mille: 0,
        ambiguous_put_per_mille: 0,
        late_put_per_mille: 0,
        ..faults
    });
    let boot_store = s3.node_view("boot", true);
    let mut parent_db = match open_db(boot_store, parent_prefix, vfs_mutants) {
        Ok(db) => db,
        Err(e) => {
            violations.push(format!("bootstrap open failed: {e}"));
            return WorldOutcome {
                world: "virtual_branch".into(),
                seed,
                steps,
                trace_digest: trace.digest_hex(),
                violations,
                trace: trace.lines,
                stats: serde_json::json!({}),
            };
        }
    };
    if let Err(e) = parent_db.conn().execute_batch(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, label TEXT NOT NULL, note TEXT NOT NULL DEFAULT '', pad BLOB NOT NULL);
         INSERT INTO docs VALUES (1, 'init-1', 'n1', zeroblob(10000));
         INSERT INTO docs VALUES (2, 'init-2', 'n2', zeroblob(10000));
         INSERT INTO docs VALUES (3, 'init-3', 'n3', zeroblob(10000));
         INSERT INTO docs VALUES (4, 'init-4', 'n4', zeroblob(10000));",
    ) {
        violations.push(format!("bootstrap seed failed: {e}"));
    }
    for id in 1..=4i64 {
        parent_expected.insert(id, (format!("init-{id}"), format!("n{id}")));
    }
    if let Err(e) = parent_db.compact_and_gc() {
        violations.push(format!("bootstrap compact_and_gc failed: {e}"));
    }
    // Create an initial virtual CoW branch right away so even short runs exercise pin protection.
    let first_branch_prefix = format!("vb/preview/b{next_branch_id}");
    next_branch_id += 1;
    match branch_sqlite_prefix_with_store_keys(
        s3.node_view("branch-init", true),
        parent_prefix,
        &first_branch_prefix,
        None,
        false,
        None,
        None,
        true,
    ) {
        Ok(rep) => {
            if !rep.virtual_branch {
                violations.push("initial branch did not use 1-PUT virtual CoW path".into());
            } else {
                virtual_branches_created += 1;
            }
            branches.push(BranchModel {
                prefix: first_branch_prefix,
                from_parent: true,
                expected: parent_expected.clone(),
            });
        }
        Err(e) => violations.push(format!("initial branch failed: {e}")),
    }
    s3.set_faults(saved_faults);

    // 2. Randomized fault-injected simulation loop.
    for step in 0..steps {
        let roll = rng.next_u64() % 100;
        if roll < 30 {
            // Mutate parent DB (rewriting different chunks so GC creates orphan candidates!).
            let id = (rng.next_u64() % 4 + 1) as i64;
            let val = format!("p-s{step}-r{id}");
            let res = parent_db.conn().execute(
                "UPDATE docs SET label = ?1, pad = zeroblob(10000) WHERE id = ?2",
                rusqlite::params![&val, id],
            );
            match res {
                Ok(_) => {
                    if let Some(entry) = parent_expected.get_mut(&id) {
                        entry.0 = val;
                    }
                    trace.record(format!("step {step}: parent update id={id}"));
                }
                Err(_) => {
                    // Fault injected: temporarily quiet faults to resync ground-truth oracle from durable S3.
                    s3.set_faults(SimFaultConfig {
                        error_503_per_mille: 0,
                        ambiguous_put_per_mille: 0,
                        late_put_per_mille: 0,
                        ..faults
                    });
                    if let Ok(fresh) = open_db(s3.node_view("parent-recover", true), parent_prefix, vfs_mutants) {
                        if let Ok(actual) = read_all_docs(&fresh) {
                            parent_expected = actual;
                        }
                        parent_db = fresh;
                    }
                    s3.set_faults(saved_faults);
                }
            }
        } else if roll < 52 {
            // Aggressive parent compact_and_gc: MUST preserve chunks pinned by live branches!
            match parent_db.compact_and_gc() {
                Ok(_) => {
                    parent_compactions += 1;
                    trace.record(format!("step {step}: parent compact_and_gc"));
                }
                Err(_) => {
                    // Transient 503 during GC is safe because Phase 3 fails closed.
                    s3.set_faults(SimFaultConfig {
                        error_503_per_mille: 0,
                        ambiguous_put_per_mille: 0,
                        late_put_per_mille: 0,
                        ..faults
                    });
                    if let Ok(fresh) = open_db(s3.node_view("parent-gc-rec", true), parent_prefix, vfs_mutants) {
                        if let Ok(actual) = read_all_docs(&fresh) {
                            parent_expected = actual;
                        }
                        parent_db = fresh;
                    }
                    s3.set_faults(saved_faults);
                }
            }
        } else if roll < 68 && branches.len() < 4 {
            // Spawn a new virtual CoW branch (either from parent or 2nd/3rd-level branch-of-branch!).
            let from_branch = !branches.is_empty() && rng.next_u64().is_multiple_of(2);
            let (src_pfx, src_expected) = if from_branch {
                let idx = (rng.next_u64() as usize) % branches.len();
                (branches[idx].prefix.clone(), branches[idx].expected.clone())
            } else {
                (parent_prefix.to_string(), parent_expected.clone())
            };
            let dst_pfx = format!("vb/preview/b{next_branch_id}");
            next_branch_id += 1;
            let store = s3.node_view("branch-op", true);
            if let Ok(rep) = branch_sqlite_prefix_with_store_keys(
                store,
                &src_pfx,
                &dst_pfx,
                None,
                false,
                None,
                None,
                true,
            ) {
                if rep.virtual_branch {
                    virtual_branches_created += 1;
                    let dst_snaps = s3
                        .node_view("branch-chk", false)
                        .list_prefix(&format!("{dst_pfx}/snapshots/"))
                        .unwrap_or_default();
                    if !dst_snaps.is_empty() {
                        violations.push(format!(
                            "step {step}: virtual branch {dst_pfx} unexpectedly copied {} snapshot chunks",
                            dst_snaps.len()
                        ));
                    }
                }
                trace.record(format!("step {step}: branched {src_pfx} -> {dst_pfx} (virtual={})", rep.virtual_branch));
                branches.push(BranchModel {
                    prefix: dst_pfx,
                    from_parent: !from_branch,
                    expected: src_expected,
                });
            }
        } else if roll < 84 && !branches.is_empty() {
            // Mutate & optionally compact an active branch independently of parent.
            let idx = (rng.next_u64() as usize) % branches.len();
            let pfx = branches[idx].prefix.clone();
            if let Ok(bdb) = open_db(s3.node_view("branch-rw", true), &pfx, vfs_mutants) {
                let id = (rng.next_u64() % 4 + 1) as i64;
                let edit_note = rng.next_u64().is_multiple_of(2);
                let val = format!("b{idx}-s{step}-r{id}");
                let sql = if edit_note {
                    "UPDATE docs SET note = ?1 WHERE id = ?2"
                } else {
                    "UPDATE docs SET label = ?1 WHERE id = ?2"
                };
                if bdb.conn().execute(sql, rusqlite::params![&val, id]).is_ok() {
                    if let Some(entry) = branches[idx].expected.get_mut(&id) {
                        if edit_note {
                            entry.1 = val;
                        } else {
                            entry.0 = val;
                        }
                    }
                    if rng.next_u64().is_multiple_of(2) {
                        let _ = bdb.compact_and_gc();
                    }
                    trace.record(format!("step {step}: branch {pfx} updated id={id}"));
                } else {
                    s3.set_faults(SimFaultConfig {
                        error_503_per_mille: 0,
                        ambiguous_put_per_mille: 0,
                        late_put_per_mille: 0,
                        ..faults
                    });
                    if let Ok(fresh) = open_db(s3.node_view("branch-rec", true), &pfx, vfs_mutants)
                        && let Ok(actual) = read_all_docs(&fresh)
                    {
                        branches[idx].expected = actual;
                    }
                    s3.set_faults(saved_faults);
                }
            }
        } else if roll < 94 && !branches.is_empty() {
            // Cold-open a random branch (zero cached pages!) with faults temporarily off to
            // immediately catch any missing/deleted parent chunk caused by broken GC pin protection!
            let idx = (rng.next_u64() as usize) % branches.len();
            let pfx = branches[idx].prefix.clone();
            let exp = branches[idx].expected.clone();
            s3.set_faults(SimFaultConfig {
                error_503_per_mille: 0,
                ambiguous_put_per_mille: 0,
                late_put_per_mille: 0,
                ..faults
            });
            match open_db(s3.node_view("cold-verify", true), &pfx, vfs_mutants) {
                Ok(bdb) => {
                    cold_verifications += 1;
                    match read_all_docs(&bdb) {
                        Ok(actual) => {
                            if actual != exp {
                                violations.push(format!(
                                    "step {step}: branch {pfx} data mismatch (expected {exp:?}, got {actual:?})"
                                ));
                            }
                        }
                        Err(e) => violations.push(format!("step {step}: branch {pfx} cold read failed (pinned parent chunk lost?): {e}")),
                    }
                    match bdb.conn().query_row("PRAGMA integrity_check;", [], |r| r.get::<_, String>(0)) {
                        Ok(chk) if chk == "ok" => {}
                        Ok(bad) => violations.push(format!("step {step}: branch {pfx} integrity_check={bad}")),
                        Err(e) => violations.push(format!("step {step}: branch {pfx} integrity_check err={e}")),
                    }
                }
                Err(e) => violations.push(format!("step {step}: branch {pfx} cold open failed: {e}")),
            }
            s3.set_faults(saved_faults);
        } else if branches.len() > 1 {
            // Attempt to shred an old branch: if live child branches still pin its snapshot chunks,
            // `shred_prefix_with_store` MUST fail closed and preserve it; otherwise it succeeds!
            let idx = (rng.next_u64() as usize) % branches.len();
            let candidate_prefix = branches[idx].prefix.clone();
            s3.set_faults(SimFaultConfig {
                error_503_per_mille: 0,
                ambiguous_put_per_mille: 0,
                late_put_per_mille: 0,
                ..faults
            });
            let pin_objs = s3
                .node_view("shred-chk", false)
                .list_prefix(&format!("{candidate_prefix}/branches/"))
                .unwrap_or_default();
            let snaps_pfx = format!("{candidate_prefix}/snapshots/");
            let has_child_pins = pin_objs.iter().any(|p| {
                if !p.key.ends_with(".json") {
                    return false;
                }
                let view = s3.node_view("shred-chk", false);
                let Ok(obj) = view.get_object(&p.key) else {
                    return true;
                };
                let Ok(val) = serde_json::from_slice::<serde_json::Value>(&obj.body) else {
                    return true;
                };
                let Some(child) = val.get("branch_prefix").and_then(|v| v.as_str()) else {
                    return true;
                };
                let child_clean = child.trim_matches('/');
                match view.get_object(&format!("{child_clean}/manifest.json")) {
                    Ok(m_obj) => {
                        let Ok(bm) =
                            serde_json::from_slice::<litebucket_vfs::SnapshotManifest>(&m_obj.body)
                        else {
                            return true;
                        };
                        // A marker that names no chunks is only there for `merge`.
                        let names_chunks = val["pinned_keys"].as_array().is_none_or(|keys| !keys.is_empty());
                        names_chunks && bm.parent_prefixes.iter().any(|par| par.trim_matches('/') == candidate_prefix)
                            || bm.chunks.iter().any(|c| c.key.starts_with(&snaps_pfx))
                            || bm
                                .boot_pack_key
                                .as_deref()
                                .is_some_and(|k| k.starts_with(&snaps_pfx))
                    }
                    Err(_) => false,
                }
            });
            match shred_prefix_with_store(s3.node_view("shred", true), &candidate_prefix) {
                Ok(_) => {
                    if has_child_pins {
                        violations.push(format!(
                            "step {step}: shred({candidate_prefix}) succeeded despite active child branch pins!"
                        ));
                    }
                    branches.remove(idx);
                    shreds += 1;
                    trace.record(format!("step {step}: shredded {candidate_prefix}"));
                }
                Err(e) => {
                    if !has_child_pins {
                        violations.push(format!("step {step}: shred {candidate_prefix} failed unexpectedly: {e}"));
                    } else {
                        trace.record(format!("step {step}: shred {candidate_prefix} safely blocked by child pin"));
                    }
                }
            }
            s3.set_faults(saved_faults);
        }
    }

    // 3. Final deterministic invariant verification (faults disabled):
    //    - Cold-open parent + every surviving branch: integrity_check == "ok" & exact state match!
    //    - Shred all surviving branches and assert zero orphaned pin markers under `prod/main/branches/`.
    s3.set_faults(SimFaultConfig {
        error_503_per_mille: 0,
        ambiguous_put_per_mille: 0,
        late_put_per_mille: 0,
        ..faults
    });
    drop(parent_db);

    match open_db(s3.node_view("final-parent", true), parent_prefix, vfs_mutants) {
        Ok(db) => {
            match db.conn().query_row("PRAGMA integrity_check;", [], |r| r.get::<_, String>(0)) {
                Ok(chk) if chk == "ok" => {}
                Ok(bad) => violations.push(format!("final parent integrity_check={bad}")),
                Err(e) => violations.push(format!("final parent integrity_check err={e}")),
            }
            match read_all_docs(&db) {
                Ok(actual) => {
                    if actual != parent_expected {
                        violations.push(format!(
                            "final parent mismatch (expected {parent_expected:?}, got {actual:?})"
                        ));
                    }
                }
                Err(e) => violations.push(format!("final parent read failed: {e}")),
            }
        }
        Err(e) => violations.push(format!("final parent open failed: {e}")),
    }

    for br in &branches {
        match open_db(s3.node_view("final-branch", true), &br.prefix, vfs_mutants) {
            Ok(db) => {
                cold_verifications += 1;
                match db.conn().query_row("PRAGMA integrity_check;", [], |r| r.get::<_, String>(0)) {
                    Ok(chk) if chk == "ok" => {}
                    Ok(bad) => violations.push(format!("final branch {} integrity_check={bad}", br.prefix)),
                    Err(e) => violations.push(format!("final branch {} integrity_check err={e}", br.prefix)),
                }
                match read_all_docs(&db) {
                    Ok(actual) => {
                        if actual != br.expected {
                            violations.push(format!(
                                "final branch {} mismatch (expected {:?}, got {:?})",
                                br.prefix, br.expected, actual
                            ));
                        }
                    }
                    Err(e) => violations.push(format!(
                        "final branch {} read failed (pinned parent chunk lost?): {e}",
                        br.prefix
                    )),
                }
            }
            Err(e) => violations.push(format!("final branch {} open failed: {e}", br.prefix)),
        }
        // Verify Phase 1 fork_txid + fork_manifest ancestor pin protection: every surviving direct
        // child of parent_prefix that still holds a pin must reconstruct `parent@fork_txid` and
        // plan a column-level 3-way merge even after aggressive parent compaction/GC (retain_txids=1)!
        if br.from_parent {
            let parent_pins = s3
                .node_view("pin-chk", false)
                .list_prefix(&format!("{parent_prefix}/branches/"))
                .unwrap_or_default();
            let pin_still_active = parent_pins.iter().any(|p| {
                s3.node_view("pin-chk", false)
                    .get_object(&p.key)
                    .ok()
                    .and_then(|o| serde_json::from_slice::<serde_json::Value>(&o.body).ok())
                    .and_then(|v| v.get("branch_prefix").and_then(|s| s.as_str()).map(|s| s == br.prefix))
                    .unwrap_or(false)
            });
            if pin_still_active {
                let merge_opts = LogicalMergeOptions {
                    granularity: MergeGranularity::Column,
                    policy: MergeConflictPolicy::Fail,
                    dry_run: true,
                    ..Default::default()
                };
                match merge_branch_with_store_opts(
                    s3.node_view("final-merge-dry", true),
                    &br.prefix,
                    parent_prefix,
                    None,
                    None,
                    &merge_opts,
                    None,
                    None,
                ) {
                    Ok(_) => {
                        three_way_ancestor_checks += 1;
                    }
                    Err(e) => violations.push(format!(
                        "final branch {} 3-way ancestor merge dry-run failed (parent@fork_txid pruned by GC?): {e}",
                        br.prefix
                    )),
                }
            }
        }
    }

    // Dedicated deterministic column-level 3-way merge proof after 3 aggressive parent compactions
    // (`retain_txids = 1`) while a live branch edits a disjoint column (`note` vs `label`)!
    if !vfs_mutants.disable_branch_pin_protection && !vfs_mutants.gc_deletes_uncompacted_ltx {
        let merge_br_pfx = format!("vb/preview/merge-proof-{seed}");
        let must_copy = tail_has_a_chunk_commit(&s3, parent_prefix);
        if let Ok(rep) = branch_sqlite_prefix_with_store_keys(
            s3.node_view("merge-proof-fork", true),
            parent_prefix,
            &merge_br_pfx,
            None,
            false,
            None,
            None,
            true,
        ) {
            if rep.virtual_branch == must_copy {
                violations.push(format!(
                    "merge-proof branch: virtual={}, but a chunk commit after the snapshot={must_copy}",
                    rep.virtual_branch
                ));
            }
            let mark = s3.oracle_view().get_object(&format!("{merge_br_pfx}/manifest.json")).ok();
            let mark = mark.and_then(|m| serde_json::from_slice::<SnapshotManifest>(&m.body).ok());
            if mark.and_then(|m| m.fork_parent_prefix).as_deref() != Some(parent_prefix) {
                violations.push("merge-proof branch does not say what it was forked from".into());
            }
            if let Ok(pdb) = open_db(s3.node_view("merge-proof-parent", true), parent_prefix, vfs_mutants) {
                for r in 0..3 {
                    let _ = pdb.conn().execute(
                        "UPDATE docs SET label = ?1, pad = zeroblob(10000) WHERE id = 1",
                        rusqlite::params![format!("mp-parent-{r}")],
                    );
                    let _ = pdb.compact_and_gc();
                }
            }
            if let Ok(bdb) = open_db(s3.node_view("merge-proof-br", true), &merge_br_pfx, vfs_mutants) {
                let _ = bdb.conn().execute(
                    "UPDATE docs SET note = 'mp-branch-note' WHERE id = 1",
                    [],
                );
            }
            let parent_docs = || {
                let db = open_db(s3.node_view("merge-proof-check", false), parent_prefix, vfs_mutants);
                db.map_err(|e| e.to_string()).and_then(|db| read_all_docs(&db))
            };
            let before = parent_docs();
            match merge_branch_with_store_opts(
                s3.node_view("merge-proof-apply", true),
                &merge_br_pfx,
                parent_prefix,
                None,
                None,
                &LogicalMergeOptions {
                    granularity: MergeGranularity::Column,
                    policy: MergeConflictPolicy::Fail,
                    dry_run: false,
                    ..Default::default()
                },
                None,
                None,
            ) {
                Ok(mrep) if mrep.mode == "three_way" && mrep.columns_merged >= 1 && mrep.conflicts.is_empty() => {
                    three_way_ancestor_checks += 1;
                }
                Ok(mrep) => violations.push(format!(
                    "merge-proof expected clean column merge, got mode={} columns_merged={} conflicts={}",
                    mrep.mode,
                    mrep.columns_merged,
                    mrep.conflicts.len()
                )),
                // Nothing in the parent keeps the commit that a full copy was forked from. Once it is
                // cleaned up, `merge` has to say so and leave the parent as it is.
                Err(e)
                    if must_copy
                        && (e.to_string().contains("no commits for txid")
                            || e.to_string().contains("the snapshot it builds on is gone")
                            || e.to_string().contains("garbage-collected"))
                        && before.is_ok()
                        && parent_docs() == before => {}
                Err(e) => violations.push(format!("merge-proof failed after 3 parent compactions: {e}")),
            }
            let _ = shred_prefix_with_store(s3.node_view("merge-proof-shred", true), &merge_br_pfx);
        }
    }

    // Shred branches newest-first so child branches release pins on parent branches before parents shred.
    for br in branches.into_iter().rev() {
        if let Err(e) = shred_prefix_with_store(s3.node_view("final-shred", true), &br.prefix) {
            violations.push(format!("final shred {} failed: {e}", br.prefix));
        } else {
            shreds += 1;
        }
    }

    let remaining_pins = s3
        .node_view("final-pins", false)
        .list_prefix(&format!("{parent_prefix}/branches/"))
        .unwrap_or_default();
    if !remaining_pins.is_empty() {
        let pin_details: Vec<String> = remaining_pins
            .iter()
            .map(|o| {
                let who = s3
                    .node_view("final-pins", false)
                    .get_object(&o.key)
                    .ok()
                    .and_then(|d| serde_json::from_slice::<serde_json::Value>(&d.body).ok())
                    .and_then(|v| v.get("branch_prefix").and_then(|s| s.as_str()).map(str::to_string))
                    .unwrap_or_else(|| o.key.clone());
                format!("{}({})", o.key, who)
            })
            .collect();
        violations.push(format!(
            "leaked {} branch pin marker(s) under {parent_prefix}/branches/ after shredding all branches: {}",
            remaining_pins.len(),
            pin_details.join(", ")
        ));
    }

    let s3_stats = s3.stats();
    WorldOutcome {
        world: "virtual_branch".into(),
        seed,
        steps,
        trace_digest: trace.digest_hex(),
        violations,
        trace: trace.lines,
        stats: serde_json::json!({
            "virtual_branches_created": virtual_branches_created,
            "parent_compactions": parent_compactions,
            "cold_verifications": cold_verifications,
            "three_way_ancestor_checks": three_way_ancestor_checks,
            "shreds": shreds,
            "s3_412s": s3_stats.precondition_failures,
            "injected_503s": s3_stats.injected_503s,
            "injected_ambiguous_puts": s3_stats.injected_ambiguous_puts,
            "injected_late_puts": s3_stats.injected_late_puts,
            "late_puts_landed": s3_stats.late_puts_landed,
        }),
    }
}
