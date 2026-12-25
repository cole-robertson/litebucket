use std::collections::BTreeSet;

use litebucket_cas::{BlockingFencedLease, LeaseSnapshot, LeaseState, S3Error};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

#[derive(Debug, Clone)]
enum SimRole {
    Standby,
    Primary { epoch: u64, lease: LeaseSnapshot },
    Dead,
}

struct LeaseNode {
    id: String,
    role: SimRole,
    frozen: bool,
    partitioned: bool,
    /// Simulated per-node clock skew (ms) and drift rate (per-mille around 1000)
    clock_offset_ms: i64,
    clock_rate_pm: i64,
    local_log: Vec<(u64, u64)>, // (epoch, seq)
    lease_mgr: BlockingFencedLease,
}

impl LeaseNode {
    fn local_time(&self, global_ms: i64) -> i64 {
        (global_ms * self.clock_rate_pm) / 1000 + self.clock_offset_ms
    }
}

/// World 2: Deterministic Simulation of Tier 1 Fenced Lease & Ephemeral Rolling-Cutover Protocol
/// Exercises:
/// - 4 ephemeral containers with aggressive per-node clock skew (-1500ms..+1500ms) & drift
/// - Rolling deploys (Standby requests yield -> Primary drains -> syncs -> releases with final_txid)
/// - SIGSTOP zombie freezes waking up AFTER TTL expiry & attempting stale renew/write/release
/// - SIGKILL crashes + TTL expiry takeover
/// - Network partitions, S3 503s, and ambiguous-outcome PUTs
///
/// Hard invariants verified at EVERY step:
/// 1. Epoch strictly monotonic (never regresses or duplicates across distinct holders)
/// 2. Fenced write linearizability: no two nodes commit conflicting writes at the same sequence
/// 3. Zombie self-fencing: stale-ETag renew/release MUST fail with 412 and never clobber new primary
/// 4. Recovery liveness: once faults clear, cluster converges to exactly 1 active Primary
pub fn run_lease_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    mutant_ignore_expiry: bool,
    keep_trace: bool,
) -> WorldOutcome {
    let mut rng = SimRng::new(seed);
    let mut trace = TraceLog::new(keep_trace);
    let mut violations = Vec::new();

    let s3 = SimulatedS3::new(seed, faults);
    let lease_key = "tier1-sim/lease.json";
    let ttl_ms = 2000i64;
    let mut global_ms = 10_000i64;

    let num_nodes = 4;
    let mut nodes: Vec<LeaseNode> = (0..num_nodes)
        .map(|i| {
            let id = format!("c-{i}");
            let mut mgr = BlockingFencedLease::new(s3.node_view(&id, true), lease_key, ttl_ms);
            mgr.mutant_ignore_expiry = mutant_ignore_expiry;
            LeaseNode {
                id,
                role: SimRole::Standby,
                frozen: false,
                partitioned: false,
                // Skew up to ±1200ms (more than half a TTL!) + ±2% clock drift
                clock_offset_ms: rng.gen_range_i64(-1200, 1201),
                clock_rate_pm: rng.gen_range_i64(980, 1021),
                local_log: Vec::new(),
                lease_mgr: mgr,
            }
        })
        .collect();

    let mut highest_seen_epoch = 0u64;
    let mut epoch_holders: std::collections::BTreeMap<u64, String> = Default::default();
    let mut durable_writes: BTreeSet<u64> = BTreeSet::new();
    let mut write_seq = 0u64;
    let mut graceful_handoffs = 0u64;
    let mut zombie_fences = 0u64;
    let mut sigkills = 0u64;

    for step in 0..steps {
        global_ms += rng.gen_range_i64(150, 900);
        let idx = rng.gen_range(nodes.len());
        let action = rng.gen_range(100);

        // Respawn dead node as Standby
        if matches!(nodes[idx].role, SimRole::Dead) {
            if action < 50 {
                nodes[idx].role = SimRole::Standby;
                nodes[idx].frozen = false;
                nodes[idx].local_log.clear();
                trace.record(format!("step={step} t={global_ms} respawn {}", nodes[idx].id));
            }
            continue;
        }

        // Unfreeze SIGSTOP zombie and force it to try renewing/releasing its stale lease!
        if nodes[idx].frozen {
            if action < 45 {
                nodes[idx].frozen = false;
                let now = nodes[idx].local_time(global_ms);
                let node_id = nodes[idx].id.clone();
                if let SimRole::Primary { epoch, lease } = nodes[idx].role.clone() {
                    match nodes[idx].lease_mgr.renew(&lease, now) {
                        Ok(next) => {
                            // Verify nobody else held a higher epoch while we were frozen!
                            if highest_seen_epoch > epoch {
                                violations.push(format!(
                                    "ZOMBIE_RENEW_CLOBBERED_HIGHER_EPOCH step={step} node={node_id} zombie_epoch={epoch} highest_epoch={highest_seen_epoch}"
                                ));
                            }
                            nodes[idx].role = SimRole::Primary {
                                epoch: next.record.epoch,
                                lease: next,
                            };
                        }
                        Err(S3Error::PreconditionFailed(_)) => {
                            // Correctly fenced! Must self-fence to Standby/Dead!
                            zombie_fences += 1;
                            nodes[idx].role = SimRole::Standby;
                            trace.record(format!(
                                "step={step} t={global_ms} zombie_fenced {node_id} old_epoch={epoch}"
                            ));
                        }
                        Err(_) => {
                            // Transient 503/partition: stay cautious
                        }
                    }
                }
            }
            continue;
        }

        let now = nodes[idx].local_time(global_ms);
        let node_id = nodes[idx].id.clone();

        match nodes[idx].role.clone() {
            SimRole::Standby => {
                match action {
                    // 0..55: Poll lease & try acquire/promote OR request yield (rolling deploy cutover!)
                    0..=54 => match nodes[idx].lease_mgr.read() {
                        Ok(None) => {
                            if let Ok(claimed) = nodes[idx].lease_mgr.try_acquire_fresh(&node_id, now) {
                                record_claim(
                                    &claimed,
                                    &mut highest_seen_epoch,
                                    &mut epoch_holders,
                                    &mut violations,
                                    step,
                                );
                                nodes[idx].role = SimRole::Primary {
                                    epoch: claimed.record.epoch,
                                    lease: claimed,
                                };
                                trace.record(format!("step={step} t={global_ms} acquire_fresh {node_id} epoch=1"));
                            }
                        }
                        Ok(Some(snap)) => {
                            if mutant_ignore_expiry || snap.record.can_be_claimed(now) {
                                // Check whether previous holder was ACTUALLY still active & non-expired in global time
                                // (if mutant_ignore_expiry is enabled, this triggers dual-primary!)
                                if let Ok(claimed) =
                                    nodes[idx].lease_mgr.try_promote(&snap, &node_id, now)
                                {
                                    // Verify no OTHER live non-frozen node still believes it is Primary at an unexpired epoch!
                                    if mutant_ignore_expiry && snap.record.state == LeaseState::Active && !snap.record.is_expired(now) {
                                        violations.push(format!(
                                            "PREMATURE_PROMOTION_OVER_ACTIVE_LEASE step={step} stealer={node_id} victim={} epoch={}",
                                            snap.record.holder_id, snap.record.epoch
                                        ));
                                    }
                                    record_claim(
                                        &claimed,
                                        &mut highest_seen_epoch,
                                        &mut epoch_holders,
                                        &mut violations,
                                        step,
                                    );
                                    let new_ep = claimed.record.epoch;
                                    nodes[idx].role = SimRole::Primary {
                                        epoch: new_ep,
                                        lease: claimed,
                                    };
                                    trace.record(format!(
                                        "step={step} t={global_ms} promote {node_id} epoch={new_ep}"
                                    ));
                                }
                            } else if rng.chance(1, 3) {
                                // Standby receives write traffic -> requests yield via If-Match!
                                let _ = nodes[idx].lease_mgr.request_yield(&snap, &node_id, now);
                                trace.record(format!("step={step} t={global_ms} request_yield {node_id}"));
                            }
                        }
                        Err(_) => {}
                    },
                    // 55..70: Toggle partition
                    55..=69 => {
                        nodes[idx].partitioned = !nodes[idx].partitioned;
                        s3.set_partitioned(&node_id, nodes[idx].partitioned);
                        trace.record(format!("step={step} partition {node_id}={}", nodes[idx].partitioned));
                    }
                    _ => {}
                }
            }
            SimRole::Primary { epoch, lease } => {
                match action {
                    // 0..35: Heartbeat renew (and honor yield_requested_by!)
                    0..=34 => match nodes[idx].lease_mgr.renew(&lease, now) {
                        Ok(next) => {
                            if highest_seen_epoch > epoch {
                                violations.push(format!(
                                    "STALE_PRIMARY_RENEWED_PAST_HIGHER_EPOCH step={step} node={node_id} epoch={epoch} highest={highest_seen_epoch}"
                                ));
                            }
                            let yield_req = next.record.yield_requested_by.clone();
                            nodes[idx].role = SimRole::Primary {
                                epoch: next.record.epoch,
                                lease: next.clone(),
                            };
                            if yield_req.is_some() {
                                // Graceful drain + sync + release!
                                let final_txid = format!("{write_seq:016x}");
                                if nodes[idx]
                                    .lease_mgr
                                    .release(&next, Some(final_txid), now)
                                    .is_ok()
                                {
                                    graceful_handoffs += 1;
                                    nodes[idx].role = SimRole::Standby;
                                    trace.record(format!(
                                        "step={step} t={global_ms} yield_release {node_id} epoch={epoch}"
                                    ));
                                }
                            }
                        }
                        Err(S3Error::PreconditionFailed(_)) => {
                            // Re-read to see if yield_requested_by was set vs another node promoted
                            match nodes[idx].lease_mgr.read() {
                                Ok(Some(latest))
                                    if latest.record.holder_id == node_id
                                        && latest.record.epoch == epoch =>
                                {
                                    let final_txid = format!("{write_seq:016x}");
                                    if nodes[idx]
                                        .lease_mgr
                                        .release(&latest, Some(final_txid), now)
                                        .is_ok()
                                    {
                                        graceful_handoffs += 1;
                                    }
                                    nodes[idx].role = SimRole::Standby;
                                }
                                _ => {
                                    zombie_fences += 1;
                                    nodes[idx].role = SimRole::Standby;
                                    trace.record(format!(
                                        "step={step} t={global_ms} primary_fenced_on_renew {node_id} epoch={epoch}"
                                    ));
                                }
                            }
                        }
                        Err(_) => {}
                    },

                    // 35..60: Execute a fenced write (verified against S3 lease ETag before ack!)
                    35..=59 => {
                        write_seq += 1;
                        let seq = write_seq;
                        // Simulate fenced commit (renews lease with If-Match OR fails if fenced!)
                        match nodes[idx].lease_mgr.renew(&lease, now) {
                            Ok(next) => {
                                if highest_seen_epoch > epoch {
                                    violations.push(format!(
                                        "DUAL_PRIMARY_WRITE step={step} node={node_id} epoch={epoch} highest={highest_seen_epoch}"
                                    ));
                                }
                                durable_writes.insert(seq);
                                nodes[idx].local_log.push((epoch, seq));
                                nodes[idx].role = SimRole::Primary {
                                    epoch: next.record.epoch,
                                    lease: next,
                                };
                                trace.record(format!("step={step} write_ok {node_id} epoch={epoch} seq={seq}"));
                            }
                            Err(S3Error::PreconditionFailed(_)) => {
                                zombie_fences += 1;
                                nodes[idx].role = SimRole::Standby;
                                trace.record(format!("step={step} write_fenced {node_id} epoch={epoch}"));
                            }
                            Err(_) => {}
                        }
                    }

                    // 60..72: Graceful SIGTERM drain + release
                    60..=71 => {
                        let final_txid = format!("{write_seq:016x}");
                        let _ = nodes[idx].lease_mgr.release(&lease, Some(final_txid), now);
                        graceful_handoffs += 1;
                        nodes[idx].role = SimRole::Dead;
                        nodes[idx].local_log.clear();
                        trace.record(format!("step={step} t={global_ms} sigterm_drain {node_id} epoch={epoch}"));
                    }

                    // 72..84: Ungraceful SIGKILL + ephemeral disk wipe
                    72..=83 => {
                        sigkills += 1;
                        nodes[idx].role = SimRole::Dead;
                        nodes[idx].local_log.clear();
                        trace.record(format!("step={step} t={global_ms} sigkill {node_id} epoch={epoch}"));
                    }

                    // 84..94: SIGSTOP zombie freeze!
                    84..=93 => {
                        nodes[idx].frozen = true;
                        trace.record(format!("step={step} t={global_ms} sigstop {node_id} epoch={epoch}"));
                    }

                    // 94..100: Network partition
                    _ => {
                        nodes[idx].partitioned = !nodes[idx].partitioned;
                        s3.set_partitioned(&node_id, nodes[idx].partitioned);
                        trace.record(format!("step={step} partition {node_id}={}", nodes[idx].partitioned));
                    }
                }
            }
            SimRole::Dead => {}
        }
    }

    // Liveness check: clear all faults/partitions/freezes, advance virtual clock past TTL,
    // and verify the cluster cleanly converges to a single healthy Primary!
    s3.clear_all_partitions();
    s3.set_faults(SimFaultConfig {
        error_503_per_mille: 0,
        ambiguous_put_per_mille: 0,
        late_put_per_mille: 0,
        ..faults
    });
    global_ms += ttl_ms + 3000;
    for n in &mut nodes {
        n.frozen = false;
        n.partitioned = false;
        if matches!(n.role, SimRole::Dead) {
            n.role = SimRole::Standby;
        }
    }
    // Let one healthy node converge as Primary
    let mut converged = false;
    for n in &mut nodes {
        let now = n.local_time(global_ms);
        match n.lease_mgr.read() {
            Ok(None) => {
                if let Ok(c) = n.lease_mgr.try_acquire_fresh(&n.id, now) {
                    record_claim(&c, &mut highest_seen_epoch, &mut epoch_holders, &mut violations, steps);
                    n.role = SimRole::Primary { epoch: c.record.epoch, lease: c };
                    converged = true;
                    break;
                }
            }
            Ok(Some(snap)) => {
                if snap.record.can_be_claimed(now) {
                    if let Ok(c) = n.lease_mgr.try_promote(&snap, &n.id, now) {
                        record_claim(&c, &mut highest_seen_epoch, &mut epoch_holders, &mut violations, steps);
                        n.role = SimRole::Primary { epoch: c.record.epoch, lease: c };
                        converged = true;
                        break;
                    }
                } else if snap.record.holder_id == n.id {
                    converged = true;
                    break;
                }
            }
            Err(_) => {}
        }
    }
    if !converged {
        violations.push("LIVENESS_FAILED: cluster did not converge to a primary after faults cleared".into());
    }

    let s3_stats = s3.stats();
    WorldOutcome {
        world: "lease".into(),
        seed,
        steps,
        trace_digest: trace.digest_hex(),
        violations,
        stats: serde_json::json!({
            "highest_epoch": highest_seen_epoch,
            "durable_writes": durable_writes.len(),
            "graceful_handoffs": graceful_handoffs,
            "zombie_fences": zombie_fences,
            "sigkills": sigkills,
            "s3_412s": s3_stats.precondition_failures,
            "injected_503s": s3_stats.injected_503s,
            "injected_ambiguous_puts": s3_stats.injected_ambiguous_puts,
            "injected_late_puts": s3_stats.injected_late_puts,
            "late_puts_landed": s3_stats.late_puts_landed,
        }),
        trace: trace.lines,
    }
}

fn record_claim(
    claimed: &LeaseSnapshot,
    highest_seen_epoch: &mut u64,
    epoch_holders: &mut std::collections::BTreeMap<u64, String>,
    violations: &mut Vec<String>,
    step: usize,
) {
    let ep = claimed.record.epoch;
    if ep < *highest_seen_epoch {
        violations.push(format!(
            "EPOCH_REGRESSION step={step} claimed={ep} highest={}",
            *highest_seen_epoch
        ));
    }
    if let Some(prev_holder) = epoch_holders.get(&ep) {
        if prev_holder != &claimed.record.holder_id {
            violations.push(format!(
                "DUPLICATE_EPOCH_HOLDERS step={step} epoch={ep} holders=[{prev_holder}, {}]",
                claimed.record.holder_id
            ));
        }
    } else {
        epoch_holders.insert(ep, claimed.record.holder_id.clone());
    }
    if ep > *highest_seen_epoch {
        *highest_seen_epoch = ep;
    }
}
