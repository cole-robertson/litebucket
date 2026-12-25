//! Seeds that once found a bug. `litebucket-sim regressions` replays them with the default faults, and
//! CI runs it.
//!
//! To add one, add a line. A seed only leads to the same place while the engine sends the same requests,
//! so it is no substitute for a test of its own.

/// (world, seed, steps, what it was)
pub const SEEDS: &[(&str, u64, usize, &str)] = &[
    ("batched", 988, 80, "the simulator took a read that failed for a missing row (fixed in #94)"),
    ("write_lease", 184, 80, "a paused writer took its lease back and uploaded to a txid that had been cleaned up"),
    ("virtual_branch", 8, 80, "one failed read left the marker of a deleted branch in its parent"),
    ("virtual_branch", 538, 80, "one failed read left the marker of a deleted branch in its parent"),
    ("virtual_branch", 604, 80, "a branch that had to be a full copy lost the note of what it was forked from"),
    ("virtual_branch", 1263, 80, "one failed read left the marker of a deleted branch in its parent"),
    ("virtual_branch", 1364, 80, "one failed read left the marker of a deleted branch in its parent"),
    ("virtual_branch", 1583, 80, "one failed read left the marker of a deleted branch in its parent"),
    ("virtual_branch", 1619, 80, "one failed read left the marker of a deleted branch in its parent"),
];

/// The same, but found with `--late-put 0`.
pub const SEEDS_WITHOUT_LATE_PUTS: &[(&str, u64, usize, &str)] = &[
    ("write_lease", 105280, 80, "an upload that S3 had confirmed was in doubt again after a failed read"),
    ("write_lease", 108030, 80, "an upload that S3 had confirmed was in doubt again after a failed read"),
];
