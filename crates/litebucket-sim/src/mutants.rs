use serde::Serialize;
use litebucket_vfs::{VfsMutantHooks, WalReplicatorMutantHooks};

use crate::sim_s3::SimFaultConfig;
use crate::world_batched::run_batched_world;
use crate::world_catch_up::run_catch_up_world;
use crate::world_chunked_large::run_chunked_large_world;
use crate::world_lease::run_lease_world;
use crate::world_pooled_chaos::run_pooled_chaos_world;
use crate::world_vfs::run_vfs_world;
use crate::world_virtual_branch::run_virtual_branch_world;
use crate::world_wal_replicator::run_wal_replicator_world;

#[derive(Debug, Clone, Serialize)]
pub struct MutantResult {
    pub name: String,
    pub world: String,
    pub seeds_run: usize,
    pub seeds_killed: usize,
    pub killed: bool,
    pub witness_seed: Option<u64>,
    pub sample_violation: Option<String>,
}

/// Built-in mutation testing suite (rails-sim style: "Is the checker checking anything?").
/// Injects 6 realistic distributed-systems / VFS / CAS bugs one at a time and proves our
/// deterministic worlds catch EVERY single one with exact replayable witness seeds.
pub fn run_mutation_suite(seed_start: u64, seed_count: usize) -> Vec<MutantResult> {
    let base_faults = SimFaultConfig {
        error_503_per_mille: 25,
        ambiguous_put_per_mille: 10,
        ..Default::default()
    };

    let mut results = Vec::new();

    // 1. Disable S3 If-None-Match: * on VFS LTX uploads -> split-brain overwrites!
    results.push(eval_mutant(
        "disable_if_none_match_vfs",
        "vfs",
        seed_start,
        seed_count,
        |seed| {
            let mut f = base_faults;
            f.mutant_disable_if_none_match = true;
            run_vfs_world(seed, 70, f, VfsMutantHooks::default(), false)
        },
    ));

    // 2. Skip LRU cache invalidation on catch-up -> stale pages read after another node commits!
    results.push(eval_mutant(
        "skip_cache_invalidation_on_catch_up",
        "vfs",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                skip_cache_invalidation: true,
                ..Default::default()
            };
            run_vfs_world(seed, 70, base_faults, m, false)
        },
    ));

    // 3. Skip clearing dirty pages on 412 fence -> phantom/corrupt pages leak into later reads/commits!
    results.push(eval_mutant(
        "skip_dirty_clear_on_fence",
        "vfs",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                skip_dirty_clear_on_fence: true,
                ..Default::default()
            };
            run_vfs_world(seed, 70, base_faults, m, false)
        },
    ));

    // 4. Flip 1 bit in an uploaded LTX payload -> CRC64 chain verification must catch it!
    results.push(eval_mutant(
        "corrupt_ltx_payload_bit",
        "vfs",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                corrupt_uploaded_ltx_bit: true,
                ..Default::default()
            };
            run_vfs_world(seed, 30, base_faults, m, false)
        },
    ));

    // 5. Disable S3 If-Match CAS on Tier 1 FencedLease -> zombie clobbers new primary's epoch!
    results.push(eval_mutant(
        "disable_lease_if_match_cas",
        "lease",
        seed_start,
        seed_count,
        |seed| {
            let mut f = base_faults;
            f.mutant_disable_if_match = true;
            run_lease_world(seed, 120, f, false, false)
        },
    ));

    // 6. Ignore lease expiry / release guard on try_promote -> premature dual-primary takeover!
    results.push(eval_mutant(
        "ignore_lease_expiry_guard",
        "lease",
        seed_start,
        seed_count,
        |seed| run_lease_world(seed, 120, base_faults, true, false),
    ));

    // 7. Disable monotonic CAS on manifest.json during compaction -> stale compactor regresses manifest!
    results.push(eval_mutant(
        "disable_manifest_cas",
        "vfs",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                disable_manifest_cas: true,
                ..Default::default()
            };
            run_vfs_world(seed, 100, base_faults, m, false)
        },
    ));

    // 8. Revert our seed-63 bug fix (disable rollback xSync suppression) -> rollback after ambiguous 503
    //    spuriously hits 412 / leaks phantom rollback state!
    results.push(eval_mutant(
        "disable_rollback_sync_suppression",
        "vfs",
        seed_start,
        seed_count,
        |seed| {
            let mut f = base_faults;
            f.ambiguous_put_per_mille = 80; // Stress ambiguous-outcome PUTs
            // Commit PUTs now resolve transient 503s (probe + bounded re-PUT), so a commit only
            // fails xSync once every attempt is exhausted: run a heavy 503 storm so failed syncs
            // (and SQLite's rollback re-sync this mutant breaks) still happen in every seed.
            f.error_503_per_mille = 400;
            let m = VfsMutantHooks {
                disable_rollback_sync_suppression: true,
                ..Default::default()
            };
            run_vfs_world(seed, 100, f, m, false)
        },
    ));

    // 9. Skip clearing staged write-back pages on batched 412 fence -> zombie retains stale buffer!
    results.push(eval_mutant(
        "skip_staged_clear_on_batched_fence",
        "batched",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                skip_staged_clear_on_batched_fence: true,
                ..Default::default()
            };
            run_batched_world(seed, 80, base_faults, m, false)
        },
    ));

    // 9b. Forget a flush that got no answer once a look finds nothing -> it lands after the look, and
    //     our own frame fences us!
    results.push(eval_mutant(
        "forget_ambiguous_flush",
        "batched",
        seed_start,
        seed_count,
        |seed| {
            let f = SimFaultConfig { late_put_per_mille: 900, ..base_faults };
            let m = VfsMutantHooks {
                forget_ambiguous_flush: true,
                ..Default::default()
            };
            run_batched_world(seed, 200, f, m, false)
        },
    ));

    // 9c. Acknowledge commits from RAM although a failed one can still land -> it lands, takes their
    //     txid, and they are lost!
    results.push(eval_mutant(
        "acknowledge_over_failed_commit",
        "pooled_chaos",
        seed_start,
        seed_count,
        |seed| {
            let f = SimFaultConfig { late_put_per_mille: 10, ..base_faults };
            let m = VfsMutantHooks {
                acknowledge_over_failed_commit: true,
                ..Default::default()
            };
            run_pooled_chaos_world(seed, 80, f, m, false)
        },
    ));

    // 10. Buggy LTX GC deletes frames newer than compacted snapshot -> breaks chain & cold boot!
    results.push(eval_mutant(
        "gc_deletes_uncompacted_ltx",
        "batched",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                gc_deletes_uncompacted_ltx: true,
                ..Default::default()
            };
            run_batched_world(seed, 80, base_faults, m, false)
        },
    ));

    // 11. Buggy chunk GC deletes an untouched live chunk whose txid < snapshot_txid -> breaks cold boot & chain!
    results.push(eval_mutant(
        "gc_deletes_live_unchanged_chunk",
        "chunked_large",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                gc_deletes_live_unchanged_chunk: true,
                ..Default::default()
            };
            run_chunked_large_world(seed, 30, base_faults, m, false)
        },
    ));

    // 12. Corrupt 1 bit in LTX_FLAG_CHUNK_COMMIT manifest payload -> CRC64 must reject it!
    results.push(eval_mutant(
        "corrupt_chunk_commit_manifest_crc",
        "chunked_large",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                corrupt_chunk_commit_manifest_crc: true,
                ..Default::default()
            };
            run_chunked_large_world(seed, 30, base_faults, m, false)
        },
    ));

    // 13. Buggy /tmp spill file drops in-place overwrites to already-spilled dirty pages -> data corruption!
    results.push(eval_mutant(
        "skip_spill_overwrite_update",
        "chunked_large",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                skip_spill_overwrite_update: true,
                ..Default::default()
            };
            run_chunked_large_world(seed, 30, base_faults, m, false)
        },
    ));

    // 14. Skip updating L1 cache in flush_staged_unlocked_impl when pgno is in staged_pages ->
    //     stale L1 page survives 412 fence and corrupts multi-index `sessions`!
    results.push(eval_mutant(
        "skip_cache_update_when_staged",
        "pooled_chaos",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                skip_cache_update_when_staged: true,
                ..Default::default()
            };
            run_pooled_chaos_world(seed, 40, base_faults, m, false)
        },
    ));

    // 15. Skip setting failed_sync_in_txn when Batched should_flush fails -> SQLite ROLLBACK
    //     stages rollback pages into staged_pages!
    results.push(eval_mutant(
        "skip_batched_should_flush_rollback_suppression",
        "pooled_chaos",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                skip_batched_should_flush_rollback_suppression: true,
                ..Default::default()
            };
            run_pooled_chaos_world(seed, 40, base_faults, m, false)
        },
    ));

    // 16. Skip clamping manifest hot_page_ranges to commit_pages during rekey after VACUUM ->
    //     out-of-bounds hot_page_ranges fails manifest validation on reopen!
    results.push(eval_mutant(
        "skip_rekey_hotlist_clamp",
        "chunked_large",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                skip_rekey_hotlist_clamp: true,
                ..Default::default()
            };
            run_chunked_large_world(seed, 60, base_faults, m, false)
        },
    ));

    // 17. Disable Phase 3 GC branch-pin protection -> parent compaction deletes snapshot chunks
    //     still referenced by live 1-PUT virtual CoW branches, breaking cold branch reads!
    results.push(eval_mutant(
        "disable_branch_pin_protection",
        "virtual_branch",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                disable_branch_pin_protection: true,
                ..Default::default()
            };
            run_virtual_branch_world(seed, 60, base_faults, m, false)
        },
    ));

    // 18. Ignore persisted WAL position validation (main DB stamp + change counter + WAL frame
    //     checksum) -> offline external checkpoint silently drops rows!
    results.push(eval_mutant(
        "ignore_wal_pos_validation",
        "wal_replicator",
        seed_start,
        seed_count,
        |seed| {
            let m = WalReplicatorMutantHooks {
                ignore_pos_validation: true,
                ..Default::default()
            };
            run_wal_replicator_world(seed, 35, base_faults, m, false)
        },
    ));

    // 19. Skip BEGIN IMMEDIATE write lock during controlled checkpoint -> concurrent writers slip
    //     frames into the checkpoint window, forcing spurious full-DB re-uploads!
    results.push(eval_mutant(
        "skip_checkpoint_write_lock",
        "wal_replicator",
        seed_start,
        seed_count,
        |seed| {
            let m = WalReplicatorMutantHooks {
                skip_checkpoint_write_lock: true,
                ..Default::default()
            };
            run_wal_replicator_world(seed, 35, base_faults, m, false)
        },
    ));

    // 20. Trust the time of a file that was written in the current tick of the file clock -> a
    //     commit and checkpoint in the same tick leaves the same time, and is never uploaded!
    results.push(eval_mutant(
        "trust_fresh_stamps",
        "wal_replicator",
        seed_start,
        seed_count,
        |seed| {
            let m = WalReplicatorMutantHooks {
                trust_fresh_stamps: true,
                ..Default::default()
            };
            run_wal_replicator_world(seed, 35, base_faults, m, false)
        },
    ));

    // 21. Forget an upload that got no answer once a look finds nothing -> when it arrives later, the
    //     replicator takes it for a rival's, and stops for good!
    results.push(eval_mutant(
        "forget_unanswered_puts",
        "wal_replicator",
        seed_start,
        seed_count,
        |seed| {
            let m = WalReplicatorMutantHooks {
                forget_unanswered_puts: true,
                ..Default::default()
            };
            run_wal_replicator_world(seed, 35, base_faults, m, false)
        },
    ));

    // 22. Load another writer's commits under batched commits that are not uploaded yet -> the next
    //     flush uploads pages of two histories: safe commits vanish and the database is corrupt!
    results.push(eval_mutant(
        "catch_up_under_staged",
        "catch_up",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                catch_up_under_staged: true,
                ..Default::default()
            };
            run_catch_up_world(seed, 60, base_faults, m, false)
        },
    ));

    // 23. Forget commits that a fence dropped -> the next flush has nothing to upload and
    //     reports a lost commit as durable!
    results.push(eval_mutant(
        "forget_lost_commits",
        "batched",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                forget_lost_commits: true,
                ..Default::default()
            };
            run_batched_world(seed, 80, base_faults, m, false)
        },
    ));

    // 24. Let a connection's next commit replace what it knows about a lost one -> a flush says OK
    //     because the later commit arrived!
    results.push(eval_mutant(
        "later_commit_hides_lost_one",
        "batched",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                later_commit_hides_lost_one: true,
                ..Default::default()
            };
            run_batched_world(seed, 80, base_faults, m, false)
        },
    ));

    // 27. A COMMIT that lost its txid to a rival is run again and says OK -> the caller believes in
    //     a transaction that is nowhere!
    results.push(eval_mutant(
        "accept_repeated_commit_after_fence",
        "vfs",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                accept_repeated_commit: true,
                ..Default::default()
            };
            run_vfs_world(seed, 70, base_faults, m, false)
        },
    ));

    // 28. The same after `max_unflushed_pages` refused the commit.
    results.push(eval_mutant(
        "accept_repeated_commit_into_full_buffer",
        "batched",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                accept_repeated_commit: true,
                ..Default::default()
            };
            run_batched_world(seed, 5, base_faults, m, false)
        },
    ));

    // 29. Take the xSync at the end of a big rollback for a stale commit -> the handle is fenced and
    //     refuses the next write!
    results.push(eval_mutant(
        "take_rollback_for_commit",
        "chunked_large",
        seed_start,
        seed_count,
        |seed| {
            let m = VfsMutantHooks {
                take_rollback_for_commit: true,
                ..Default::default()
            };
            run_chunked_large_world(seed, 30, base_faults, m, false)
        },
    ));

    // 30. A batched zombie writes over the new primary's commit, instead of being refused!
    results.push(eval_mutant(
        "zombie_overwrites_new_primary",
        "batched",
        seed_start,
        seed_count,
        |seed| {
            let mut f = base_faults;
            f.mutant_disable_if_none_match = true;
            run_batched_world(seed, 60, f, VfsMutantHooks::default(), false)
        },
    ));

    results
}

fn eval_mutant<F>(
    name: &str,
    world: &str,
    seed_start: u64,
    seed_count: usize,
    mut run: F,
) -> MutantResult
where
    F: FnMut(u64) -> crate::world_vfs::WorldOutcome,
{
    let mut killed = 0usize;
    let mut witness = None;
    let mut sample = None;
    for i in 0..seed_count {
        let seed = seed_start + i as u64;
        crate::now_running(format!("the mutant {name}, world {world}, seed {seed}"));
        let out = run(seed);
        if !out.violations.is_empty() {
            killed += 1;
            if witness.is_none() {
                witness = Some(seed);
                sample = Some(out.violations[0].clone());
            }
        }
    }
    MutantResult {
        name: name.to_string(),
        world: world.to_string(),
        seeds_run: seed_count,
        seeds_killed: killed,
        killed: killed > 0,
        witness_seed: witness,
        sample_violation: sample,
    }
}
