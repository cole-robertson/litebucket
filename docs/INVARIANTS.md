# LiteBucket Property Tests, Formal Invariant Specs & Counterexamples

This document catalogs:
1. **Bugfix-to-Property-Test Traceability** across LiteBucket's historical `fix` commits (261 fix commits in git history) mapped to executable property tests and deterministic simulation (DST) worlds.
2. **Implicit Invariants**: formal state-machine models (`specs/tla/`), executable model/property checks, and **4 real counterexamples** discovered and fixed by those checks.

---

## 1. Confirmed Counterexamples Found & Fixed

Every counterexample below was discovered by formulating an implicit invariant, writing an executable property test in [`crates/litebucket-vfs/tests/invariant_property_suite.rs`](../crates/litebucket-vfs/tests/invariant_property_suite.rs), confirming the test **failed before the fix**, and applying a minimal patch.

### Counterexample 1 — Overlay `ALTER TABLE ADD COLUMN` breaks column affinity & bareword defaults
- **Implicit Invariant:** An overlay performing any valid SQLite `ALTER TABLE t ADD COLUMN ... DEFAULT <val>` on a clean base `B` must record zero spurious updates on untouched rows in `freeze_overlay` and must apply cleanly (`apply_overlay_changeset`) to the unmodified base `B`.
- **Where:** [`crates/litebucket-vfs/src/overlay_logic.rs`](../crates/litebucket-vfs/src/overlay_logic.rs) (`project_add_column`)
- **Minimal Witness:**
  - Base: `CREATE TABLE items (id INTEGER PRIMARY KEY, title TEXT); INSERT INTO items VALUES (1, 'one'), (2, 'two'), (3, 'three');`
  - Overlay: `ALTER TABLE items ADD COLUMN code TEXT DEFAULT 42; UPDATE items SET code = 'custom' WHERE id = 1;`
  - Also: `ALTER TABLE items ADD COLUMN status TEXT DEFAULT pending;` (valid SQLite bareword default)
- **Before Fix:** `project_add_column` evaluated `SELECT ({expr})` without SQLite column affinity, producing `SqlVal::Integer(42)` while SQLite returned `SqlVal::Text("42")` for `TEXT` affinity. `freeze_overlay` recorded **3 spurious updates** (instead of 1), and `apply_overlay_changeset` on the unmodified base rejected row 1 as a `column_update_update` conflict. Bareword defaults (`DEFAULT pending`) crashed with `no such column: pending`.
- **Fix:** Reused `crate::logical::default_of(conn, &delta.table, last)` (which evaluates the default inside an in-memory SQLite table preserving column affinity and `STRICT` mode, supports bareword literals, and fails closed on non-deterministic defaults).
- **Regression Test:** `property_overlay_add_column_default_affinity_self_apply`

### Counterexample 2 — `plan_changeset_against_target` diverges from `plan_three_way_merge`
- **Implicit Invariant:** For any `(Base, Target, Branch)` without DDL differences, `plan_changeset_against_target(Target, build_logical_changeset(Base, Branch), opts)` must produce the exact same post-apply target state, no-op status, and conflict classification as `plan_three_way_merge(Base, Target, Branch, opts)` across all `(MergeGranularity, MergeConflictPolicy)` combinations.
- **Where:** [`crates/litebucket-vfs/src/logical.rs`](../crates/litebucket-vfs/src/logical.rs) (`plan_changeset_since`)
- **Minimal Witnesses:**
  - **2a (`Column` + `TargetWins` silently drops non-conflicting branch column edits):**
    `seed=4` in `property_three_way_merge_algebra_and_changeset_equivalence`: on row 6, Target edited `a` while Branch edited `a` and `note`. `plan_three_way_merge` kept Target's `a` and applied Branch's non-conflicting `note = "br_note_6"`, whereas `plan_changeset_against_target` dropped Branch's `note` edit and left `"n6"`.
  - **2b (`Column` convergent edit emits spurious no-op `UPDATE`):**
    When Target already converged to Branch's value on all branch-edited columns while differing on another column, `plan_changeset_against_target` emitted a spurious `UPDATE` (`rows_updated += 1`) instead of a no-op (unlike `plan_three_way_merge`).
  - **2c (Target dropped table modified by changeset):**
    When Target executed `DROP TABLE t` while the changeset inserted, updated, or deleted rows in `t`, `plan_changeset_against_target` emitted `INSERT` ops (zero conflicts!), misclassified `UPDATE` as `delete_update`, or silently treated `DELETE` as a no-op instead of reporting `schema_conflict`.
- **Fix:** Aligned `plan_changeset_since` with `plan_three_way_merge_inner`: flag `schema_conflict` when `target_snaps.get(&tc.table)` is absent for a non-created table; track `took_branch_col` to skip convergent no-op updates and preserve non-conflicting branch columns under `Column + TargetWins`.
- **Regression Tests:** `property_three_way_merge_algebra_and_changeset_equivalence`, `property_changeset_against_dropped_table_matches_three_way_schema_conflict`

### Counterexample 3 — `restore_revision` of a `--merkle` checkpoint creates an unverifiable `restore:<rev>` revision
- **Implicit Invariant:** Every revision recorded by `LocalBranchRepo` (`init`, `checkpoint`, `checkpoint_with_merkle`, `restore_revision`) must immediately pass `repo.verify(&rev_id).ok == true` (`digest_matches == true`) and remain restorable.
- **Where:** [`crates/litebucket-vfs/src/local_branch.rs`](../crates/litebucket-vfs/src/local_branch.rs) (`restore_revision_with_options`)
- **Minimal Witness:**
  1. `let (m1, _, _) = repo.checkpoint_with_merkle("main", Some("m1"))?;` (records Merkle root in `revisions.sha256` and writes `<m1>.merkle.json`).
  2. `let rep = repo.restore_revision_with_options(&m1.rev_id, "main", ...)?;`
  3. `repo.verify(&rep.restored_rev.rev_id)` returned `ok: false, digest_matches: false`, and restoring `rep.restored_rev.rev_id` failed with `"refusing to restore corrupt revision"`.
- **Root Cause:** The O(1) hard-link path copied `src_rev.sha256` (the Merkle root) to `restored_rev` without hard-linking `<src_rev>.merkle.json` to `<restored_rev>.merkle.json`, causing `verify()` to compare the Merkle root against `stream_sha256_file()`.
- **Fix:** Hard-link `<src_rev>.merkle.json` alongside `<src_rev>.sqlite3` when present (and clean up the sidecar on rollback in `add_revision`).
- **Regression Test:** `property_merkle_checkpoint_restore_and_local_at_overlay_remain_verifiable`

### Counterexample 4 — Local time-travel overlay (`--at`) rejects valid `--merkle` checkpoints
- **Implicit Invariant:** Any verified local revision (`repo.verify(&rev_id).ok == true`) must be usable as a time-travel pin for `OverlaySession::create(..., OverlayOptions { at: Some(...), .. })`.
- **Where:** [`crates/litebucket-vfs/src/overlay/image.rs`](../crates/litebucket-vfs/src/overlay/image.rs) (`local_base`)
- **Minimal Witness:** `OverlaySession::create` with `at: Some(...)` landing on a `--merkle` checkpoint failed with `overlay: local checkpoint checksum mismatch`.
- **Root Cause:** `local_base` unconditionally compared `rev.sha256` against `stream_sha256_file(&path)` even when `<rev_id>.merkle.json` existed (where `rev.sha256` is the Merkle root).
- **Fix:** Match `LocalBranchRepo::verify`: when `<rev_id>.merkle.json` exists, verify `rev.sha256` against `PageMerkleIndex::compute_full(&path)?.0.root_sha256`, otherwise `stream_sha256_file(&path)`.
- **Regression Test:** `property_merkle_checkpoint_restore_and_local_at_overlay_remain_verifiable`

---

## 2. Formal State-Machine Specifications (`specs/tla/`)

Three TLA+ specifications formalize LiteBucket's highest-stakes state machines (alongside executable model-based Rust property tests and `litebucket-sim` DST):

| Spec | Subsystem | Safety Invariants Formalized | Executable Proof |
|---|---|---|---|
| [`specs/tla/OverlayStoreCrash.tla`](../specs/tla/OverlayStoreCrash.tla) | `.lbo` dual-slot alternating-pair publication + inline metadata `redo` + truncation | `AlwaysRecoverable`, `AcknowledgedDurability`, `NoTornPageWrite`, `NoContradictoryRoots`, `HistoricalLogComplete`, `TruncateNeverResurrectsBase` | `property_overlay_store_stateful_model_and_crash_recovery` + `overlay_store::tests::crash_matrix_*` |
| [`specs/tla/LocalChangesetLifecycle.tla`](../specs/tla/LocalChangesetLifecycle.tla) | Catalog + live `_litebucket_applied_changesets` + OS claim lock + GC/prune + Merkle sidecars | `NoDoubleApply`, `LiveNeverReportedOpen`, `AncestorPinIntegrity`, `VerifiedRevisionModeConsistency` | `property_branch_name_validation_and_gc_prune_ancestor_pinning` + `property_merkle_checkpoint_restore_and_local_at_overlay_remain_verifiable` |
| [`specs/tla/WalReplicatorRecovery.tla`](../specs/tla/WalReplicatorRecovery.tla) | Incremental WAL streaming, salt rotation, ambiguous PUTs, full-snapshot fallback | `BucketStateMonotonic`, `NoSilentCommitGap`, `TxidBounds` | `property_wal_replicator_preserves_exact_state_across_checkpoints_and_restarts` + `litebucket-sim --world wal_replicator` |

*(Note: TLC (`tla2tools.jar`) is not installed in the Takt devcontainer image, so the TLA+ specs serve as machine-checkable specifications ready for TLC while the exact state transitions and invariants are exhaustively exercised in Rust model-based property tests and `litebucket-sim`.)*

---

## 3. Bugfix-to-Property-Test Coverage Matrix

| Subsystem & Historical Bugfix Classes (Git PRs) | Property Test / DST Coverage |
|---|---|
| **`.lbo` Overlays & Crash Recovery** (#126 unfinished images, #367 child lock contention, truncate/regrow base resurrection, GC preservation, AEAD encryption) | `invariant_property_suite::property_overlay_store_stateful_model_and_crash_recovery`, `invariant_property_suite::property_overlay_add_column_default_affinity_self_apply`, `overlay_store::tests::crash_matrix_*`, `litebucket-sim::overlay_merge` |
| **3-Way SQL Merge & `.lbcs` Changesets** (#133 triggers, #287 AUTOINCREMENT, #298 concurrent ALTER TABLE, #299 schema parts, #315 unique-value cycles/swaps, #348 cycle timeout, #378 later-column preservation, #384 revert guidance) | `invariant_property_suite::property_three_way_merge_algebra_and_changeset_equivalence`, `invariant_property_suite::property_changeset_against_dropped_table_matches_three_way_schema_conflict`, `invariant_property_suite::property_changeset_inversion_and_unique_cycles_roundtrip`, `logical::tests::property_sqlval_json_roundtrip_is_lossless_and_total_order_holds` |
| **Local Branches, Revisions, Restore, GC/Prune & Outbox** (#16 outbox leases / Merkle / binding / restore fencing, #27 wip sweep, #38 missing branch file, #61 ancestor pin, #134/#172/#260/#276 branch force/case/race, #204 moved repo, #340 live-marker recovery, #361/#364/#379/#403/#423 revert idempotence) | `invariant_property_suite::property_merkle_checkpoint_restore_and_local_at_overlay_remain_verifiable`, `invariant_property_suite::property_branch_name_validation_and_gc_prune_ancestor_pinning`, `invariant_property_suite::property_outbox_state_machine_atomic_claim_lease_and_dead_letter`, `invariant_property_suite::property_incremental_page_merkle_always_equals_full_across_page_sizes` |
| **Cloud VFS, LTX1, BootPack, PageIndex, DirtyPageBuffer & Compaction** (#54/#149/#165/#171/#179/#183/#188/#199/#267/#345/#388/#390/#396/#397/#433) | `invariant_property_suite::property_ltx_and_boot_pack_roundtrip_tamper_and_anti_downgrade`, `invariant_property_suite::property_merge_rowid_ranges_exact_set_preservation_and_idempotence`, `page_index::tests::property_page_index_stateful_model_matches_reference_map`, `dirty_buf::tests::property_dirty_buffer_ram_and_spill_match_reference_map`, `random_history_tests`, `litebucket-sim` (11 worlds + 26 mutants) |
| **WAL Replicator & Crash/Mtime Recovery** (#49/#73/#90/#132/#215/#231/#321/#368/#373/#454/#462/#464) | `invariant_property_suite::property_wal_replicator_preserves_exact_state_across_checkpoints_and_restarts`, `litebucket-sim --world wal_replicator` |
| **CLI Options, Database URLs & Tenant Sanitization** (#228/#279/#405/#406/#411/#417/#421/#424/#456/#457/#458) | `options::tests::property_every_unknown_option_empty_name_and_bad_number_is_rejected`, `invariant_property_suite::property_url_prefix_and_tenant_id_sanitization_never_bypass_or_leak_secrets` |
