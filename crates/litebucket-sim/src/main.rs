mod mutants;
#[cfg(test)]
mod overlay_merge;
mod regressions;
mod rng;
mod sim_s3;
mod world_batched;
mod world_catch_up;
mod world_chunked_large;
mod world_forced_push;
mod world_lease;
mod world_multitenant;
mod world_pooled_chaos;
mod world_vfs;
mod world_virtual_branch;
mod world_wal_replicator;
mod world_write_lease;

use std::time::Instant;

use litebucket_vfs::{VfsMutantHooks, WalReplicatorMutantHooks};

use crate::mutants::run_mutation_suite;
use crate::sim_s3::SimFaultConfig;
use crate::world_batched::run_batched_world;
use crate::world_catch_up::run_catch_up_world;
use crate::world_chunked_large::run_chunked_large_world;
use crate::world_forced_push::run_forced_push_world;
use crate::world_lease::run_lease_world;
use crate::world_multitenant::run_multitenant_world;
use crate::world_pooled_chaos::run_pooled_chaos_world;
use crate::world_vfs::{WorldOutcome, run_vfs_world};
use crate::world_virtual_branch::run_virtual_branch_world;
use crate::world_wal_replicator::run_wal_replicator_world;
use crate::world_write_lease::run_write_lease_world;

/// What `run` uses unless told otherwise.
const DEFAULT_FAULTS: SimFaultConfig = SimFaultConfig {
    error_503_per_mille: 30,
    ambiguous_put_per_mille: 15,
    late_put_per_mille: 10,
    mutant_disable_if_none_match: false,
    mutant_disable_if_match: false,
};

fn usage() -> ! {
    eprintln!(
        "litebucket-sim — Deterministic Simulation Testing (DST) & Mutation Suite for LiteBucket

Usage:
  litebucket-sim run --world <vfs|lease|multitenant|batched|write_lease|chunked_large|pooled_chaos|virtual_branch|wal_replicator|catch_up|forced_push|all> [--seeds START..END] [--steps N] [--fault-503 PM] [--ambiguous-put PM] [--late-put PM]
  litebucket-sim replay --world <vfs|lease|multitenant|batched|write_lease|chunked_large|pooled_chaos|virtual_branch|wal_replicator|catch_up|forced_push> --seed N [--steps N] [--trace]
  litebucket-sim twice [--world <...|all>] [--seeds START..END] [--steps N]
  litebucket-sim regressions
  litebucket-sim mutate [--seeds N]"
    );
    std::process::exit(2);
}

fn parse_seed_range(s: &str) -> (u64, u64) {
    if let Some((a, b)) = s.split_once("..") {
        let lo = a.parse::<u64>().unwrap_or(1);
        let hi = b.parse::<u64>().unwrap_or(lo);
        (lo, hi)
    } else {
        let n = s.parse::<u64>().unwrap_or(1);
        (n, n)
    }
}

/// What is running, for a panic.
static NOW: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());

/// A panic in the code under test only says where it was. This also says in which world and with which seed, after the message.
fn name_the_seed_on_a_panic() {
    let message = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        message(info);
        if let Ok(now) = NOW.lock() {
            eprintln!("PANIC in {now}");
        }
    }));
}

pub(crate) fn now_running(what: String) {
    if let Ok(mut now) = NOW.lock() {
        *now = what;
    }
}

/// For all databases of a world, see `loads_in_turn`.
pub(crate) fn in_turn(hooks: VfsMutantHooks) -> VfsMutantHooks {
    VfsMutantHooks { loads_in_turn: true, ..hooks }
}

fn run_one(world: &str, seed: u64, steps: usize, faults: SimFaultConfig, trace: bool) -> WorldOutcome {
    now_running(format!("--world {world} --seed {seed} --steps {steps}. Try: litebucket-sim replay --world {world} --seed {seed} --steps {steps} --trace"));
    match world {
        "vfs" => run_vfs_world(seed, steps, faults, VfsMutantHooks::default(), trace),
        "lease" => run_lease_world(seed, steps, faults, false, trace),
        "multitenant" => run_multitenant_world(seed, steps, faults, VfsMutantHooks::default(), trace),
        "batched" => run_batched_world(seed, steps, faults, VfsMutantHooks::default(), trace),
        "write_lease" => run_write_lease_world(seed, steps, faults, VfsMutantHooks::default(), trace),
        "chunked_large" => run_chunked_large_world(seed, steps, faults, VfsMutantHooks::default(), trace),
        "pooled_chaos" => run_pooled_chaos_world(seed, steps, faults, VfsMutantHooks::default(), trace),
        "virtual_branch" => run_virtual_branch_world(seed, steps, faults, VfsMutantHooks::default(), trace),
        "wal_replicator" => run_wal_replicator_world(seed, steps, faults, WalReplicatorMutantHooks::default(), trace),
        "catch_up" => run_catch_up_world(seed, steps, faults, VfsMutantHooks::default(), trace),
        "forced_push" => run_forced_push_world(seed, steps, faults, trace),
        // Only for the test of what we say then.
        "panic" => panic!("this world does nothing else"),
        other => {
            eprintln!("unknown world: {other}");
            std::process::exit(2);
        }
    }
}

const WORLDS: [&str; 11] =
    ["vfs", "lease", "multitenant", "batched", "write_lease", "chunked_large", "pooled_chaos", "virtual_branch", "wal_replicator", "catch_up", "forced_push"];

/// Where two runs with the same seed part, with the steps before that. If they do, something else than the seed decides: a thread of ours, the clock, or what an
/// earlier run has left in this process. Then nobody can replay a failure.
fn where_they_part(a: &WorldOutcome, b: &WorldOutcome) -> Option<String> {
    let same = a.trace.iter().zip(&b.trace).take_while(|(a, b)| a == b).count();
    if same < a.trace.len().max(b.trace.len()) {
        let line = |of: &WorldOutcome| of.trace.get(same).map_or("(it has ended)".to_string(), Clone::clone);
        let before: String = a.trace[same.saturating_sub(3)..same].iter().map(|line| format!("      {line}\n")).collect();
        return Some(format!("after {same} equal lines:\n{before}    first run:  {}\n    second run: {}", line(a), line(b)));
    }
    if a.violations != b.violations {
        return Some(format!("all steps are equal, but not what is wrong: {:?} and {:?}", a.violations, b.violations));
    }
    (a.stats != b.stats).then(|| format!("all steps are equal, but not the numbers:\n    first run:  {}\n    second run: {}", a.stats, b.stats))
}

fn main() {
    name_the_seed_on_a_panic();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "error".into()),
        )
        .init();

    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        usage();
    }

    match args[1].as_str() {
        "run" => {
            let mut world = "all".to_string();
            let mut seed_range = (1u64, 50u64);
            let mut steps = 80usize;
            let mut fault_503 = DEFAULT_FAULTS.error_503_per_mille;
            let mut ambiguous_put = DEFAULT_FAULTS.ambiguous_put_per_mille;
            let mut late_put = DEFAULT_FAULTS.late_put_per_mille;

            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--world" => {
                        i += 1;
                        world = args.get(i).cloned().unwrap_or_else(|| usage());
                    }
                    "--seeds" => {
                        i += 1;
                        seed_range = parse_seed_range(args.get(i).map(|s| s.as_str()).unwrap_or("1..50"));
                    }
                    "--steps" => {
                        i += 1;
                        steps = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(80);
                    }
                    "--fault-503" => {
                        i += 1;
                        fault_503 = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(30);
                    }
                    "--ambiguous-put" => {
                        i += 1;
                        ambiguous_put = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(15);
                    }
                    "--late-put" => {
                        i += 1;
                        late_put = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(10);
                    }
                    _ => usage(),
                }
                i += 1;
            }

            let faults = SimFaultConfig {
                error_503_per_mille: fault_503,
                ambiguous_put_per_mille: ambiguous_put,
                late_put_per_mille: late_put,
                ..Default::default()
            };

            let worlds: Vec<&str> = if world == "all" {
                WORLDS.to_vec()
            } else {
                vec![world.as_str()]
            };

            let mut any_failed = false;
            for w in worlds {
                let t0 = Instant::now();
                let mut passed = 0usize;
                let mut failed = 0usize;
                let mut total_412 = 0u64;
                let mut total_503 = 0u64;
                let mut total_ambig = 0u64;
                let mut total_late = 0u64;
                let mut total_landed = 0u64;
                let mut total_needless = 0u64;
                let mut first_fail: Option<WorldOutcome> = None;

                for seed in seed_range.0..=seed_range.1 {
                    let out = run_one(w, seed, steps, faults, false);
                    total_412 += out.stats.get("s3_412s").and_then(|v| v.as_u64()).unwrap_or(0);
                    total_503 += out.stats.get("injected_503s").and_then(|v| v.as_u64()).unwrap_or(0);
                    total_ambig += out
                        .stats
                        .get("injected_ambiguous_puts")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    let count = |name: &str| out.stats.get(name).and_then(|v| v.as_u64()).unwrap_or(0);
                    total_late += count("injected_late_puts");
                    total_landed += count("late_puts_landed");
                    total_needless += count("needless_loss_reports");
                    if out.violations.is_empty() {
                        passed += 1;
                    } else {
                        failed += 1;
                        any_failed = true;
                        if first_fail.is_none() {
                            first_fail = Some(out);
                        }
                    }
                }

                println!(
                    "{}",
                    serde_json::json!({
                        "world": w,
                        "seeds": format!("{}..={}", seed_range.0, seed_range.1),
                        "steps_per_seed": steps,
                        "passed": passed,
                        "failed": failed,
                        "elapsed_ms": t0.elapsed().as_millis(),
                        "total_s3_412_fences": total_412,
                        "total_injected_503s": total_503,
                        "total_injected_ambiguous_puts": total_ambig,
                        "total_injected_late_puts": total_late,
                        "total_late_puts_landed": total_landed,
                        "total_needless_loss_reports": total_needless,
                    })
                );
                if let Some(fail) = first_fail {
                    eprintln!("FIRST FAILURE in world={} seed={}:", fail.world, fail.seed);
                    for v in &fail.violations {
                        eprintln!("  - {v}");
                    }
                    eprintln!(
                        "Replay with: litebucket-sim replay --world {} --seed {} --steps {} --trace",
                        fail.world, fail.seed, steps
                    );
                }
            }
            if any_failed {
                std::process::exit(1);
            }
        }

        "twice" => {
            let (mut world, mut seeds, mut steps) = ("all".to_string(), (1, 3), 80usize);
            for option in args[2..].chunks(2) {
                match (option[0].as_str(), option.get(1)) {
                    ("--world", Some(name)) => world = name.clone(),
                    ("--seeds", Some(range)) => seeds = parse_seed_range(range),
                    ("--steps", Some(n)) => steps = n.parse().unwrap_or(80),
                    _ => usage(),
                }
            }
            let mut failed = 0;
            for w in WORLDS.into_iter().filter(|w| world == "all" || world == *w) {
                let mut parted = 0;
                for seed in seeds.0..=seeds.1 {
                    let [a, b] = [(); 2].map(|()| run_one(w, seed, steps, DEFAULT_FAULTS, true));
                    if let Some(how) = where_they_part(&a, &b) {
                        println!("FAILED {w} seed={seed} steps={steps}: two runs part {how}");
                        parted += 1;
                    }
                }
                println!("{} {w}: {parted} of {} seeds give another run the second time", if parted == 0 { "ok    " } else { "FAILED" }, seeds.1 + 1 - seeds.0);
                failed += parted;
            }
            if failed > 0 {
                std::process::exit(1);
            }
        }

        "regressions" => {
            let mut failed = 0;
            for &(world, seed, steps, what) in regressions::SEEDS {
                let out = run_one(world, seed, steps, DEFAULT_FAULTS, false);
                let ok = out.violations.is_empty();
                println!("{} {world} seed={seed} steps={steps}: {what}", if ok { "ok    " } else { "FAILED" });
                for v in &out.violations {
                    println!("  - {v}");
                }
                failed += usize::from(!ok);
            }
            println!("{} seeds, {failed} failed", regressions::SEEDS.len());
            if failed > 0 {
                std::process::exit(1);
            }
        }

        "replay" => {
            let mut world = "vfs".to_string();
            let mut seed = 1u64;
            let mut steps = 80usize;
            let mut show_trace = false;
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--world" => {
                        i += 1;
                        world = args.get(i).cloned().unwrap_or_else(|| usage());
                    }
                    "--seed" => {
                        i += 1;
                        seed = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(1);
                    }
                    "--steps" => {
                        i += 1;
                        steps = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(80);
                    }
                    "--trace" => show_trace = true,
                    _ => usage(),
                }
                i += 1;
            }
            let run1 = run_one(&world, seed, steps, DEFAULT_FAULTS, show_trace);
            let run2 = run_one(&world, seed, steps, DEFAULT_FAULTS, false);
            let identical = run1.trace_digest == run2.trace_digest && run1.violations == run2.violations;
            println!(
                "{}",
                serde_json::json!({
                    "world": world,
                    "seed": seed,
                    "identical": identical,
                    "digest_run1": run1.trace_digest,
                    "digest_run2": run2.trace_digest,
                    "violations": run1.violations,
                    "stats": run1.stats,
                })
            );
            if show_trace {
                for line in &run1.trace {
                    println!("  {line}");
                }
            }
            if !identical || !run1.violations.is_empty() {
                std::process::exit(1);
            }
        }

        "mutate" => {
            let mut seed_count = 15usize;
            let mut i = 2;
            while i < args.len() {
                if args[i] == "--seeds" {
                    i += 1;
                    seed_count = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(15);
                }
                i += 1;
            }
            let t0 = Instant::now();
            let results = run_mutation_suite(1, seed_count);
            let total = results.len();
            let killed = results.iter().filter(|r| r.killed).count();
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "mutants_total": total,
                    "mutants_killed": killed,
                    "elapsed_ms": t0.elapsed().as_millis(),
                    "results": results,
                }))
                .unwrap()
            );
            if killed != total {
                std::process::exit(1);
            }
        }

        _ => usage(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_says_after_which_step_two_runs_part() {
        let run = |steps: &[&str], wrong: &[&str], flushes: u64| WorldOutcome {
            world: "batched".into(),
            seed: 1,
            steps: 80,
            violations: wrong.iter().map(|wrong| wrong.to_string()).collect(),
            trace_digest: String::new(),
            trace: steps.iter().map(|step| step.to_string()).collect(),
            stats: serde_json::json!({ "flushes": flushes }),
        };
        let one = run(&["a", "b", "c", "d", "e"], &[], 7);
        assert_eq!(where_they_part(&one, &run(&["a", "b", "c", "d", "e"], &[], 7)), None);
        let how = where_they_part(&one, &run(&["a", "b", "c", "d", "x"], &[], 7)).unwrap();
        assert_eq!(how, "after 4 equal lines:\n      b\n      c\n      d\n    first run:  e\n    second run: x");
        assert!(where_they_part(&one, &run(&["a"], &[], 7)).unwrap().ends_with("first run:  b\n    second run: (it has ended)"));
        assert!(where_they_part(&one, &run(&["a", "b", "c", "d", "e"], &["lost"], 7)).unwrap().contains("not what is wrong"));
        assert!(where_they_part(&one, &run(&["a", "b", "c", "d", "e"], &[], 8)).unwrap().contains("not the numbers"));
    }
}
