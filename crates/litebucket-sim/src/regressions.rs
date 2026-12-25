//! Seeds that once found a bug. `litebucket-sim regressions` replays them with the default faults, and
//! CI runs it.
//!
//! To add one, add a line. A seed only leads to the same place while the engine sends the same requests,
//! so it is no substitute for a test of its own.

/// (world, seed, steps, what it was)
pub const SEEDS: &[(&str, u64, usize, &str)] = &[
    ("batched", 988, 80, "the simulator took a read that failed for a missing row (fixed in #94)"),
    ("write_lease", 184, 80, "a paused writer took its lease back and uploaded to a txid that had been cleaned up"),
];
