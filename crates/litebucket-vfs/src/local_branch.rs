//! **Native Local SQLite Branching** (Zero S3 / Zero Custom VFS Required):
//!
//! Brings Git-for-SQLite (`init`, `checkpoint`, `branch`, `diff --rows`, column-level 3-way
//! `merge`, SQL invariant validators, TTL/reaper, and Data Pull Requests) to ordinary native
//! SQLite files on persistent disk:
//! - Production stays on **100% stock SQLite** (10 µs NVMe reads/writes, any ORM/driver/CLI).
//! - **WAL-consistent snapshot capture** using APFS `clonefile` / Linux Btrfs+XFS `FICLONE`
//!   reflinks (0 bytes copied when WAL is cleanly checkpointed) with automatic verified fallback
//!   to SQLite's online backup API (`rusqlite::backup::Backup`) under active readers or ext4.
//! - **Crash-safe `.litebucket/` catalog** (`catalog.sqlite3` in WAL + `synchronous=FULL`) with
//!   immutable common-ancestor snapshots, ancestor pin protection, TTL expiration, and Data PRs.
//! - **Seamless coexistence with S3/R2 WAL replication:** `local_merge` commits through a normal
//!   SQLite `BEGIN IMMEDIATE ... COMMIT` transaction on the live native file, so `WalReplicator`
//!   streams merged transactions to S3/R2 automatically with zero file swaps and zero split-brain.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File};
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use chrono::Utc;
use litebucket_cas::S3Error;
use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::logical::{
    ChangesetApplyMode, ChangesetApprovalBinding, DirtyScopeHint, LogicalChangeset,
    LogicalMergeOptions, LogicalMergePlan, MergeConflict, MergeRowOp, PageMerkleIndex,
    PageMerkleStats, SqliteSandboxMode, SqliteTableAccessPolicy, TableDiffEntry, TableRowDiff,
    apply_merge_plan_body_and_validate,
    NO_SIDE, both_scopes, build_logical_changeset, changed_places, check_virtual_table_changes, refuse_schema_changes, schema_left,
    diff_connections_scoped, diff_open_sqlite_files, install_query_budget,
    install_sqlite_authorizer, install_sqlite_authorizer_with_policy, invert_logical_changeset,
    only_write_the_plan, plan_changeset_since, plan_three_way_merge_inner, quote_sql_ident, read_full_or_eof, read_sqlite_file_page, read_into_the_cache, read_sqlite_header, read_what_differs,
};
use crate::local_snapshot::{borrow_main_file, committed_wal_frames, main_file_len, read_into_memory};
use crate::ops::{format_ts_iso, in_quotes};
use crate::vfs::VfsError;
use crate::wal_replicator::{has_uncounted_commit, quoted_path, wal_path_for};
use crate::wip_copy::WipCopy;

thread_local! {
    /// Thread-local test fault-injection toggle to deterministically simulate `EIO` on durable
    /// `sync_all` without racing sibling parallel test threads.
    static FAIL_DURABLE_SYNC_FOR_TEST: Cell<bool> = const { Cell::new(false) };
    /// Is told when a command has made a copy, or has its revision, and the row that needs it doesn't exist yet. Tests stop the command there.
    /// And between two steps of a copy: there, an app writes.
    static AT_PLACE_FOR_TEST: Cell<fn(&str)> = const { Cell::new(|_| ()) };
}

static SAY_WHEN_LIVE: AtomicBool = AtomicBool::new(false);

/// From now on, a merge, an `apply` or a revert says on stderr when it's live, before it writes its copy. For the command line: somebody may end that
/// while it copies, and only the answer after it said that it had worked.
pub fn say_when_live() {
    SAY_WHEN_LIVE.store(true, Ordering::Relaxed);
}

static CHECKS_MAY_MAP: AtomicBool = AtomicBool::new(false);

/// Only for a process of our own that ends after its work, see `read_large_pieces`: the `litebucket` command, and the worker of the Ruby, Python and Node
/// packages.
pub fn let_checks_map_files() {
    CHECKS_MAY_MAP.store(true, Ordering::Relaxed);
}

#[doc(hidden)]
pub fn set_at_place_for_test(at: fn(&str)) {
    AT_PLACE_FOR_TEST.set(at);
}

#[doc(hidden)]
pub fn set_fail_durable_sync_for_test(fail: bool) {
    FAIL_DURABLE_SYNC_FOR_TEST.with(|c| c.set(fail));
}

fn should_fail_durable_sync_for_test() -> bool {
    FAIL_DURABLE_SYNC_FOR_TEST.with(Cell::get)
}

/// Optional deterministic barrier hooks for testing concurrency schedules (P0-01 / P0-02).
#[derive(Default)]
pub struct MergeBarrierHooks<'a> {
    pub on_before_target_snapshot: Option<&'a dyn Fn()>,
    pub on_after_target_snapshot_before_lock: Option<&'a dyn Fn()>,
}

/// Optional deterministic barrier hooks for testing production restore linearization (P0-04).
#[derive(Default)]
pub struct RestoreBarrierHooks<'a> {
    pub on_after_exclusive_lock: Option<&'a dyn Fn()>,
    pub on_after_pre_checkpoint: Option<&'a dyn Fn()>,
    pub on_after_backup_before_release: Option<&'a dyn Fn()>,
    /// After the last checkpoint, right before the lock goes.
    pub on_before_release: Option<&'a dyn Fn()>,
}

/// Options controlling fenced point-in-time restoration (P0-04).
#[derive(Debug, Clone, Default)]
pub struct RestoreOptions {
    /// Optional optimistic CAS fence: refuse restore if `target_branch`'s current catalog
    /// `head_rev_id` does not match this revision ID.
    pub expected_head_rev_id: Option<String>,
}

/// Detailed report returned by [`LocalBranchRepo::restore_revision_with_options`] including both
/// the mandatory pre-restore safety checkpoint and the post-restore revision (P0-04).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalRestoreReport {
    pub target_branch: String,
    pub restored_from_rev_id: String,
    pub pre_restore_rev: LocalRevisionInfo,
    pub restored_rev: LocalRevisionInfo,
}

/// See [`LocalBranchRepo::count_changes`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowsOverwritten {
    pub rows_gone: i64,
    pub rows_back: i64,
    pub rows_changed: i64,
}

/// Options governing atomic outbox claiming, expiring leases, retries, dead-lettering, and
/// authorized target branches (P0-01).
///
/// **Delivery contract:** Explicit **at-least-once** delivery. A crash after the handler succeeds
/// externally but before the local commit marks `dispatched` causes redelivery once `lease_ms`
/// expires; receivers MUST deduplicate irreversible effects using [`OutboxEffect::idempotency_key`].
#[derive(Debug, Clone)]
pub struct OutboxDispatchOptions {
    pub worker_id: String,
    pub lease_ms: i64,
    pub max_attempts: u32,
    pub base_backoff_ms: i64,
    pub max_backoff_ms: i64,
    pub batch_size: usize,
    /// Branches authorized for side-effect dispatch (defaults to `{"main"}` so speculative
    /// branches can NEVER accidentally fire external webhooks/emails/payments).
    pub authorized_branches: BTreeSet<String>,
    /// Optional clock override for deterministic lease-expiry & backoff tests.
    pub now_ms_override: Option<i64>,
}

impl Default for OutboxDispatchOptions {
    fn default() -> Self {
        let mut authorized_branches = BTreeSet::new();
        authorized_branches.insert("main".to_string());
        Self {
            worker_id: format!("worker-{}", &uuid::Uuid::new_v4().simple().to_string()[..10]),
            lease_ms: 30_000,
            max_attempts: 5,
            base_backoff_ms: 0,
            max_backoff_ms: 60_000,
            batch_size: 100,
            authorized_branches,
            now_ms_override: None,
        }
    }
}

/// Snapshot physical strategy actually executed by the local backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SnapshotStrategy {
    Reflink,
    Backup,
    /// A second name for the file of another revision with the same state.
    Link,
}

impl SnapshotStrategy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reflink => "reflink",
            Self::Backup => "backup",
            Self::Link => "link",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalRepoInitReport {
    pub db_id: String,
    pub main_path: String,
    pub catalog_dir: String,
    pub initial_rev_id: String,
    pub strategy: String,
    pub bytes_copied: u64,
    pub already_initialized: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalRevisionInfo {
    pub rev_id: String,
    pub branch_name: String,
    pub snapshot_path: String,
    pub label: Option<String>,
    pub parent_rev_id: Option<String>,
    pub strategy: String,
    pub bytes_copied: u64,
    #[serde(default)]
    pub sha256: String,
    pub created_at_ms: i64,
    pub created_at_iso: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalBranchInfo {
    pub name: String,
    pub path: String,
    pub parent_branch: Option<String>,
    pub fork_rev_id: Option<String>,
    pub head_rev_id: String,
    pub strategy: String,
    pub bytes_copied: u64,
    pub ttl_secs: Option<u64>,
    pub expires_at_ms: Option<i64>,
    pub expires_at_iso: Option<String>,
    pub created_at_ms: i64,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalDiffReport {
    pub base_branch: String,
    pub branch: String,
    pub fork_rev_id: Option<String>,
    pub total_tables_compared: usize,
    pub tables_skipped: usize,
    pub changed_tables: Vec<TableDiffEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_diffs: Vec<TableRowDiff>,
    /// The statements for everything that has changed beside tables and rows: indexes, views, triggers and `user_version`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schema_changes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalMergeReport {
    pub branch: String,
    pub target: String,
    pub base_rev_id: String,
    pub new_target_rev_id: Option<String>,
    /// `"three_way"`, `"noop"`, `"dry_run"`, or `"conflict"`. For `revert`: `"revert"`, `"already_reverted"`, or `"set_again"`.
    pub mode: String,
    pub applied: bool,
    pub dry_run: bool,
    pub policy: String,
    pub granularity: String,
    pub tables_created: Vec<String>,
    pub tables_dropped: Vec<String>,
    /// The statements that the merge runs on the target beside tables and rows: for indexes, views, triggers and `user_version`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schema_changes: Vec<String>,
    /// Indexes, triggers and views that this change doesn't know: they go with a dropped table, or fail without it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gone_with_tables: Vec<String>,
    /// Only for `revert`, which takes back rows and new tables. What was changed beside them stays, and these statements would undo it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schema_not_reverted: Vec<String>,
    /// Only for `revert`: when this very change was taken back before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverted_before_at_ms: Option<i64>,
    pub rows_inserted: usize,
    pub rows_updated: usize,
    pub rows_deleted: usize,
    pub columns_merged: usize,
    pub tables_skipped: usize,
    pub conflicts: Vec<MergeConflict>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalGcReport {
    pub expired_branches: usize,
    pub reaped_branches: Vec<String>,
    pub skipped_live_children: Vec<String>,
    pub reclaimed_revisions: usize,
    /// Changes that are live and could be taken back until now. Their copies are among the reclaimed ones.
    #[serde(default)]
    pub without_a_way_back: Vec<String>,
    pub dry_run: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalPruneReport {
    pub branch: String,
    pub keep: usize,
    pub pruned_count: usize,
    pub kept_count: usize,
    pub reclaimed_bytes: u64,
    pub pruned_rev_ids: Vec<String>,
    pub unlink_errors: Vec<String>,
    pub dry_run: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataPullRequest {
    pub id: String,
    pub title: String,
    pub author: String,
    pub branch_name: String,
    pub target_branch: String,
    pub base_rev_id: String,
    #[serde(default)]
    pub reviewed_rev_id: String,
    #[serde(default)]
    pub changeset_id: String,
    pub expected_branch_fingerprint: String,
    #[serde(default = "default_policy_str")]
    pub policy: String,
    #[serde(default = "default_granularity_str")]
    pub granularity: String,
    #[serde(default)]
    pub validate_sql: Vec<String>,
    pub status: String,
    /// Where `status` is known from: `catalog`, or `live database` if the change is live and the catalog doesn't know yet. That is so while
    /// `apply` still writes its copy of the database, and after it was stopped there. In a list, it can also say why nobody knows it.
    #[serde(default)]
    pub status_from: String,
    pub diff_summary: serde_json::Value,
    pub review_note: Option<String>,
    pub created_at_ms: i64,
    pub created_at_iso: String,
    pub merged_at_ms: Option<i64>,
}

fn default_policy_str() -> String {
    "fail".into()
}

fn default_granularity_str() -> String {
    "column".into()
}

/// Persisted immutable changeset record in the local catalog.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalChangesetRecord {
    pub id: String,
    pub branch_name: String,
    pub target_branch: String,
    pub base_rev_id: String,
    pub source_rev_id: String,
    pub source_sha256: String,
    pub changeset_sha256: String,
    pub status: String,
    /// Where `status` is known from: `catalog`, or `live database` if the change is live and the catalog doesn't know yet. That is so while
    /// `apply` still writes its copy of the database, and after it was stopped there. In a list, it can also say why nobody knows it.
    #[serde(default)]
    pub status_from: String,
    pub invertible: bool,
    pub rows_inserted: usize,
    pub rows_updated: usize,
    pub rows_deleted: usize,
    pub changeset: LogicalChangeset,
    pub created_at_ms: i64,
    pub created_at_iso: String,
    pub applied_at_ms: Option<i64>,
}

/// What closing a changeset has freed. `kept_rev_ids` are the copies that stay, because a branch or another changeset needs them, or because
/// they are checkpoints of the user's own.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangesetCloseReport {
    pub changeset_id: String,
    pub status: String,
    /// Somebody had begun to make it live, and nobody can tell whether that was stopped. Versions before 0.9.0 take no lock for a `pr merge`, so one
    /// of those can still be at it. [`LocalBranchRepo::inspect_changeset`] says whether it's live.
    pub was_begun: bool,
    pub reclaimed_bytes: u64,
    pub removed_rev_ids: Vec<String>,
    pub kept_rev_ids: Vec<String>,
}

/// Structured result of validating a changeset against a target without mutating target.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangesetValidationReport {
    pub changeset_id: String,
    pub target_branch: String,
    pub valid: bool,
    pub digest_verified: bool,
    pub foreign_keys_ok: bool,
    pub invariants_ok: bool,
    pub conflicts: Vec<MergeConflict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Structured integrity & recoverability verification report (P1-07).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalVerifyReport {
    pub target: String,
    pub path: String,
    pub ok: bool,
    pub integrity_check: String,
    pub foreign_key_violations: usize,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_sha256: Option<String>,
    pub digest_matches: bool,
    pub size_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision_created_at_iso: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpo_seconds: Option<i64>,
    pub elapsed_ms: u64,
}

/// Read-only query result returned by `query_revision` / MCP `query`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadOnlyQueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub truncated: bool,
    pub elapsed_ms: u64,
}

/// Request for selective surgical historical recovery (P1-07).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoverSelectiveRequest {
    /// Historical immutable revision ID to recover records from.
    pub from_rev_id: String,
    /// Current live target branch (usually `"main"`).
    pub target_branch: String,
    /// Optional explicit repair branch name (auto-generated if `None`).
    #[serde(default)]
    pub repair_branch_name: Option<String>,
    /// Tables to recover (empty = all user tables).
    #[serde(default)]
    pub tables: Vec<String>,
    /// Optional explicit primary-key filter per table (`table -> Vec<pk_json>`).
    /// When empty, recovers all rows deleted between `from_rev_id` and `target_branch` in `tables`.
    #[serde(default)]
    pub row_pks: BTreeMap<String, Vec<serde_json::Value>>,
    /// If `true`, also restore modified rows back to their `from_rev_id` values; if `false`
    /// (default), restore ONLY deleted rows so later legitimate updates remain untouched!
    #[serde(default)]
    pub include_modified: bool,
    /// If `true` (default), transitively restore any missing FK parent rows required by recovered
    /// child rows so `PRAGMA foreign_key_check` passes cleanly.
    #[serde(default = "default_true")]
    pub include_fk_dependencies: bool,
    /// Optional post-recovery SQL invariants validated before returning the repair changeset.
    #[serde(default)]
    pub validate_sql: Vec<String>,
    /// Optional TTL for the isolated repair branch.
    #[serde(default)]
    pub ttl_secs: Option<u64>,
    /// Optional actor recorded in the audit log.
    #[serde(default)]
    pub actor: Option<String>,
}

fn default_true() -> bool {
    true
}

/// Result of preparing a selective historical recovery proposal (never overwrites live state!).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoverSelectiveReport {
    pub from_rev_id: String,
    pub target_branch: String,
    pub repair_branch: String,
    pub changeset_id: String,
    pub changeset_sha256: String,
    pub rows_recovered: usize,
    /// How many of them are still there with other values, which they lose. Only with `include_modified`.
    #[serde(default)]
    pub rows_overwritten: usize,
    pub fk_dependencies_recovered: usize,
    pub tables_touched: Vec<String>,
    pub foreign_keys_ok: bool,
    pub invariants_ok: bool,
    pub source_verify: LocalVerifyReport,
}

/// Audit log entry (metadata only — never logs sensitive row contents).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalAuditEntry {
    pub id: i64,
    pub ts_ms: i64,
    pub ts_iso: String,
    pub actor: String,
    pub scope: String,
    pub action: String,
    pub target: String,
    pub rev_id: Option<String>,
    pub changeset_id: Option<String>,
    pub decision: String,
    pub detail: Option<String>,
}

/// Entry from `_litebucket_outbox` dispatched after approved commit (P1-08).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxEffect {
    pub id: i64,
    pub branch: String,
    pub kind: String,
    pub payload_json: String,
    pub idempotency_key: String,
    pub status: String,
    pub attempts: i64,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxDispatchReport {
    pub target_branch: String,
    pub dispatched: usize,
    pub failed: usize,
    #[serde(default)]
    pub dead_lettered: usize,
    #[serde(default)]
    pub reclaimed_expired: usize,
    pub skipped_already_dispatched: usize,
}

/// Sanitize and validate a local branch name (prevents path traversal, symlinks, and empty names).
pub fn validate_local_branch_name(name: &str) -> Result<String, VfsError> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.len() > 96 {
        return Err(VfsError::S3(S3Error::Config(format!(
            "invalid branch name {name:?} (must be 1..=96 chars)"
        ))));
    }
    if trimmed == "." || trimmed == ".." || trimmed.contains("..") {
        return Err(VfsError::S3(S3Error::Config(format!(
            "invalid branch name {name:?}: path traversal not allowed"
        ))));
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(VfsError::S3(S3Error::Config(format!(
            "invalid branch name {name:?}: only ASCII letters, digits, '-', '_', '.' allowed"
        ))));
    }
    Ok(trimmed.to_string())
}

/// Handle to a local native SQLite repository (`<db_path>` + sibling `.litebucket/<stem>/` catalog).
#[derive(Debug, Clone)]
pub struct LocalBranchRepo {
    main_path: PathBuf,
    catalog_dir: PathBuf,
}

impl LocalBranchRepo {
    /// Compute the canonical `.litebucket/<stem>` catalog directory beside `db_path`.
    pub fn catalog_dir_for(db_path: &Path) -> Result<PathBuf, VfsError> {
        let abs = if db_path.is_absolute() {
            db_path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?
                .join(db_path)
        };
        let parent = abs.parent().ok_or_else(|| {
            VfsError::S3(S3Error::Config(format!(
                "database path '{}' has no parent directory",
                db_path.display()
            )))
        })?;
        let fname = abs
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                VfsError::S3(S3Error::Config(format!(
                    "invalid database file name '{}'",
                    db_path.display()
                )))
            })?;
        Ok(parent.join(".litebucket").join(fname))
    }

    pub fn main_path(&self) -> &Path {
        &self.main_path
    }

    pub fn catalog_dir(&self) -> &Path {
        &self.catalog_dir
    }

    fn catalog_db_path(&self) -> PathBuf {
        self.catalog_dir.join("catalog.sqlite3")
    }

    fn revisions_dir(&self) -> PathBuf {
        self.catalog_dir.join("revisions")
    }

    fn branches_dir(&self) -> PathBuf {
        self.catalog_dir.join("branches")
    }

    /// Never the path in the catalog: that is where the branch was created. If somebody has copied the folder since,
    /// it is the original's file, and if they have moved it, there is none. Only v0.8.1 and older use that one.
    fn branch_file(&self, name: &str) -> PathBuf {
        if name == "main" {
            return self.main_path.clone();
        }
        self.branches_dir().join(format!("{name}.sqlite3"))
    }

    /// Another branch whose file is the same one, because this disk, a Mac's for example, takes `try` and `Try` for one name.
    fn shares_its_file_with(&self, cat: &Connection, name: &str, copy: Option<&Path>) -> Result<Option<String>, VfsError> {
        let other = "SELECT name FROM branches WHERE name = ?1 COLLATE NOCASE AND name NOT IN (?1, 'main') AND status = 'active'";
        let other: Option<String> = cat.query_row(other, params![name], |r| r.get(0)).optional()?;
        // We never write `.SQLITE3`. If one of these files is there under that name, this folder folds capitals. If none of them is
        // there, nobody can lose anything yet, and the look with `copy` decides. Don't compare inode numbers: some shared folders have
        // one for each spelling. A link counts even if nothing is behind it right now.
        Ok(other.filter(|other| {
            let files = [Some(self.branch_file(other)), Some(self.branch_file(name)), copy.map(Path::to_path_buf)];
            files.into_iter().flatten().any(|file| fs::symlink_metadata(file.with_extension("SQLITE3")).is_ok())
        }))
    }

    /// Not the one in the catalog either, see [`Self::branch_file`].
    fn revision_file(&self, rev_id: &str) -> PathBuf {
        self.revisions_dir().join(format!("{rev_id}.sqlite3"))
    }

    fn open_catalog(&self) -> Result<Connection, VfsError> {
        let conn = Connection::open(self.catalog_db_path())?;
        conn.busy_timeout(Duration::from_secs(10))?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA foreign_keys = ON;",
        )?;
        ensure_catalog_schema(&conn)?;
        Ok(conn)
    }

    /// Record a metadata-only audit event (never stores sensitive row payloads).
    #[allow(clippy::too_many_arguments)]
    pub fn record_audit(
        &self,
        actor: &str,
        scope: &str,
        action: &str,
        target: &str,
        rev_id: Option<&str>,
        changeset_id: Option<&str>,
        decision: &str,
        detail: Option<&str>,
    ) {
        if let Ok(cat) = self.open_catalog() {
            let _ = cat.execute(
                "INSERT INTO audit_log (ts_ms, actor, scope, action, target, rev_id, changeset_id, decision, detail)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    Utc::now().timestamp_millis(),
                    actor,
                    scope,
                    action,
                    target,
                    rev_id,
                    changeset_id,
                    decision,
                    detail
                ],
            );
        }
    }

    pub fn list_audit_log(&self, limit: usize) -> Result<Vec<LocalAuditEntry>, VfsError> {
        let cat = self.open_catalog()?;
        let lim = limit.max(1) as i64;
        let mut stmt = cat.prepare(
            "SELECT id, ts_ms, actor, scope, action, target, rev_id, changeset_id, decision, detail
             FROM audit_log ORDER BY id DESC LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![lim], |r| {
            let ts: i64 = r.get(1)?;
            Ok(LocalAuditEntry {
                id: r.get(0)?,
                ts_ms: ts,
                ts_iso: format_ts_iso(ts),
                actor: r.get(2)?,
                scope: r.get(3)?,
                action: r.get(4)?,
                target: r.get(5)?,
                rev_id: r.get(6)?,
                changeset_id: r.get(7)?,
                decision: r.get(8)?,
                detail: r.get(9)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(VfsError::from)
    }

    /// Remove unfinished copies that a crashed process left behind, and only those.
    fn sweep_orphan_tmp_files(&self) {
        for dir in [self.revisions_dir(), self.branches_dir()] {
            crate::wip_copy::sweep(&dir);
        }
    }

    /// Initialize local branching on an existing (or brand-new) native SQLite file.
    /// Zero cloud credentials or custom VFS required!
    pub fn init(db_path: impl AsRef<Path>) -> Result<(Self, LocalRepoInitReport), VfsError> {
        let raw_path = db_path.as_ref();
        let main_path = if raw_path.is_absolute() {
            raw_path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?
                .join(raw_path)
        };
        if let Some(parent) = main_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        }
        // Ensure the SQLite file exists and is initialized cleanly in WAL mode if new.
        if !main_path.exists() {
            let conn = Connection::open(&main_path)?;
            conn.execute_batch(
                "PRAGMA page_size = 4096; PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS _litebucket_init (id INTEGER PRIMARY KEY); DROP TABLE _litebucket_init;",
            )?;
        }
        let catalog_dir = Self::catalog_dir_for(&main_path)?;
        let repo = Self {
            main_path: main_path.clone(),
            catalog_dir: catalog_dir.clone(),
        };

        fs::create_dir_all(repo.revisions_dir())
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        fs::create_dir_all(repo.branches_dir())
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;

        let cat = repo.open_catalog()?;
        repo.sweep_orphan_tmp_files();

        if let Some(existing_db_id) = cat
            .query_row(
                "SELECT value FROM repo_meta WHERE key = 'db_id'",
                [],
                |r| r.get::<_, String>(0),
            )
            .optional()?
        {
            let head_rev: String = cat.query_row(
                "SELECT head_rev_id FROM branches WHERE name = 'main'",
                [],
                |r| r.get(0),
            )?;
            return Ok((
                repo,
                LocalRepoInitReport {
                    db_id: existing_db_id,
                    main_path: main_path.display().to_string(),
                    catalog_dir: catalog_dir.display().to_string(),
                    initial_rev_id: head_rev,
                    strategy: "existing".into(),
                    bytes_copied: 0,
                    already_initialized: true,
                },
            ));
        }

        let db_id = uuid::Uuid::new_v4().to_string();
        let rev_id = new_rev_id();
        let snap_path = repo.revision_file(&rev_id);
        let copy = wip_copy_in(&repo.revisions_dir())?;
        let (strategy, bytes_copied) = capture_consistent_snapshot(&main_path, copy.path())?;
        let sha256 = checksum_and_check(copy.path())?;
        let now_ms = Utc::now().timestamp_millis();

        cat.execute("BEGIN IMMEDIATE", [])?;
        let res: Result<(), VfsError> = (|| {
            cat.execute(
                "INSERT INTO repo_meta (key, value) VALUES ('db_id', ?1), ('main_path', ?2), ('schema_version', '2')",
                params![db_id, main_path.display().to_string()],
            )?;
            cat.execute(
                "INSERT INTO revisions (rev_id, branch_name, snapshot_path, label, parent_rev_id, strategy, bytes_copied, sha256, created_at_ms)
                 VALUES (?1, 'main', ?2, 'initial', NULL, ?3, ?4, ?5, ?6)",
                params![
                    rev_id,
                    snap_path.display().to_string(),
                    strategy.as_str(),
                    bytes_copied as i64,
                    sha256,
                    now_ms
                ],
            )?;
            cat.execute(
                "INSERT INTO branches (name, path, parent_branch, fork_rev_id, head_rev_id, strategy, bytes_copied, ttl_secs, expires_at_ms, created_at_ms, status)
                 VALUES ('main', ?1, NULL, NULL, ?2, ?3, ?4, NULL, NULL, ?5, 'active')",
                params![
                    main_path.display().to_string(),
                    rev_id,
                    strategy.as_str(),
                    bytes_copied as i64,
                    now_ms
                ],
            )?;
            put_in_place(&copy, &snap_path)
        })();
        if let Err(e) = res {
            let _ = cat.execute("ROLLBACK", []);
            let _ = fs::remove_file(&snap_path);
            return Err(e);
        }
        cat.execute("COMMIT", [])?;
        repo.record_audit("local", "repo", "init", "main", Some(&rev_id), None, "allowed", None);

        Ok((
            repo,
            LocalRepoInitReport {
                db_id,
                main_path: main_path.display().to_string(),
                catalog_dir: catalog_dir.display().to_string(),
                initial_rev_id: rev_id,
                strategy: strategy.as_str().to_string(),
                bytes_copied,
                already_initialized: false,
            },
        ))
    }

    /// Open an already-initialized local branching repo (sweeping any stale crash temp files).
    pub fn open(db_path: impl AsRef<Path>) -> Result<Self, VfsError> {
        let raw_path = db_path.as_ref();
        let main_path = if raw_path.is_absolute() {
            raw_path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?
                .join(raw_path)
        };
        let catalog_dir = Self::catalog_dir_for(&main_path)?;
        let repo = Self {
            main_path,
            catalog_dir,
        };
        if !repo.catalog_db_path().exists() {
            if file_is_missing(&repo.main_path) {
                let why = format!("there's no file '{}', so nothing was done. `litebucket init` would make a new, empty database there", repo.main_path.display());
                return Err(VfsError::S3(S3Error::NotFound(why)));
            }
            return Err(VfsError::S3(S3Error::NotFound(format!(
                "local LiteBucket catalog not found for '{}' (run `litebucket init {}` first)",
                repo.main_path.display(),
                raw_path.display()
            ))));
        }
        repo.sweep_orphan_tmp_files();
        Ok(repo)
    }

    /// Open the repo of a database, or make it if this is the first command for it. It never makes the database: a typo would become an empty
    /// one, and a copy of that would look like a copy of the real one.
    pub fn open_or_init(db_path: impl AsRef<Path>) -> Result<Self, VfsError> {
        match Self::open(&db_path) {
            Err(VfsError::S3(S3Error::NotFound(_))) if db_path.as_ref().exists() => Ok(Self::init(db_path)?.0),
            opened => opened,
        }
    }

    /// Resolve the live filesystem path of a branch (`"main"` or any active branch name).
    pub fn branch_path(&self, branch_name: &str) -> Result<PathBuf, VfsError> {
        let cat = self.open_catalog()?;
        let name: Option<String> = cat
            .query_row(
                "SELECT name FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| r.get(0),
            )
            .optional()?;
        name.map(|name| self.branch_file(&name)).ok_or_else(|| {
            VfsError::S3(S3Error::NotFound(format!(
                "local branch '{branch_name}' not found"
            )))
        })
    }

    /// Open a standard native `rusqlite::Connection` to a branch!
    pub fn open_branch_conn(&self, branch_name: &str) -> Result<Connection, VfsError> {
        let p = self.branch_path(branch_name)?;
        self.check_branch_file(&p)?;
        let conn = open_existing(&p)?;
        conn.busy_timeout(Duration::from_secs(10))?;
        Ok(conn)
    }

    /// Capture a named immutable checkpoint revision on `branch_name` (defaults to `"main"`).
    pub fn checkpoint(
        &self,
        branch_name: &str,
        label: Option<&str>,
    ) -> Result<LocalRevisionInfo, VfsError> {
        let cat = self.open_catalog()?;
        let (prev_head, created_at_ms): (String, i64) = cat
            .query_row(
                "SELECT head_rev_id, created_at_ms FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or_else(|| {
                VfsError::S3(S3Error::NotFound(format!(
                    "local branch '{branch_name}' not found"
                )))
            })?;

        let rev_id = new_rev_id();
        let snap_path = self.revision_file(&rev_id);
        let copy = wip_copy_in(&self.revisions_dir())?;
        let (strategy, bytes_copied) =
            self.capture_branch_snapshot(&self.branch_file(branch_name), copy.path(), true)?;
        let sha256 = checksum_and_check(copy.path())?;
        let now_ms = Utc::now().timestamp_millis();

        cat.execute("BEGIN IMMEDIATE", [])?;
        let res: Result<(), VfsError> = (|| {
            check_same_branch(&cat, branch_name, created_at_ms)?;
            cat.execute(
                "INSERT INTO revisions (rev_id, branch_name, snapshot_path, label, parent_rev_id, strategy, bytes_copied, sha256, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    rev_id,
                    branch_name,
                    snap_path.display().to_string(),
                    label,
                    prev_head,
                    strategy.as_str(),
                    bytes_copied as i64,
                    sha256,
                    now_ms
                ],
            )?;
            cat.execute(
                "UPDATE branches SET head_rev_id = ?1 WHERE name = ?2",
                params![rev_id, branch_name],
            )?;
            put_in_place(&copy, &snap_path)
        })();
        if let Err(e) = res {
            let _ = cat.execute("ROLLBACK", []);
            let _ = fs::remove_file(&snap_path);
            return Err(e);
        }
        cat.execute("COMMIT", [])?;
        drop(cat);
        self.record_audit(
            "local",
            "branch",
            "checkpoint",
            branch_name,
            Some(&rev_id),
            None,
            "allowed",
            label,
        );

        Ok(LocalRevisionInfo {
            rev_id,
            branch_name: branch_name.to_string(),
            snapshot_path: snap_path.display().to_string(),
            label: label.map(str::to_string),
            parent_rev_id: Some(prev_head),
            strategy: strategy.as_str().to_string(),
            bytes_copied,
            sha256,
            created_at_ms: now_ms,
            created_at_iso: format_ts_iso(now_ms),
        })
    }

    /// P1-06: Capture a named immutable checkpoint revision using **incremental page-level
    /// Merkle identity** (`O(modified pages)` when a parent Merkle index exists instead of
    /// full-file SHA-256 scanning). Stores the page Merkle index in
    /// `.litebucket/revisions/<rev_id>.merkle.json` and records the deterministic `root_sha256`.
    pub fn checkpoint_with_merkle(
        &self,
        branch_name: &str,
        label: Option<&str>,
    ) -> Result<(LocalRevisionInfo, PageMerkleIndex, PageMerkleStats), VfsError> {
        let cat = self.open_catalog()?;
        let (prev_head, created_at_ms): (String, i64) = cat
            .query_row(
                "SELECT head_rev_id, created_at_ms FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or_else(|| {
                VfsError::S3(S3Error::NotFound(format!(
                    "local branch '{branch_name}' not found"
                )))
            })?;
        let rev_id = new_rev_id();
        let snap_path = self.revision_file(&rev_id);
        let copy = wip_copy_in(&self.revisions_dir())?;
        let (strategy, bytes_copied) =
            self.capture_branch_snapshot(&self.branch_file(branch_name), copy.path(), true)?;

        // raw open: not a database.
        let parent_merkle_path = self.revisions_dir().join(format!("{prev_head}.merkle.json"));
        let parent_snap_path = self.revision_file(&prev_head);
        let (merkle, stats) = if let Ok(raw) = fs::read(&parent_merkle_path)
            && let Ok(parent_idx) = serde_json::from_slice::<PageMerkleIndex>(&raw)
            && parent_snap_path.exists()
        {
            PageMerkleIndex::compute_incremental(&parent_snap_path, copy.path(), &parent_idx)?
        } else {
            PageMerkleIndex::compute_full(copy.path())?
        };
        // On a disk that clones files, only the changed pages have been read.
        check_new_snapshot(copy.path(), false)?;
        let merkle_path = self.revisions_dir().join(format!("{rev_id}.merkle.json"));
        if let Ok(bytes) = serde_json::to_vec(&merkle) {
            // raw open: not a database.
            let _ = fs::write(&merkle_path, bytes);
        }

        let now_ms = Utc::now().timestamp_millis();
        cat.execute("BEGIN IMMEDIATE", [])?;
        let res: Result<(), VfsError> = (|| {
            check_same_branch(&cat, branch_name, created_at_ms)?;
            cat.execute(
                "INSERT INTO revisions (rev_id, branch_name, snapshot_path, label, parent_rev_id, strategy, bytes_copied, sha256, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    rev_id,
                    branch_name,
                    snap_path.display().to_string(),
                    label,
                    prev_head,
                    strategy.as_str(),
                    bytes_copied as i64,
                    merkle.root_sha256,
                    now_ms
                ],
            )?;
            cat.execute(
                "UPDATE branches SET head_rev_id = ?1 WHERE name = ?2",
                params![rev_id, branch_name],
            )?;
            put_in_place(&copy, &snap_path)
        })();
        if let Err(e) = res {
            let _ = cat.execute("ROLLBACK", []);
            let _ = fs::remove_file(&snap_path);
            let _ = fs::remove_file(&merkle_path);
            return Err(e);
        }
        cat.execute("COMMIT", [])?;
        drop(cat);
        self.record_audit(
            "local",
            "branch",
            "checkpoint",
            branch_name,
            Some(&rev_id),
            None,
            "allowed",
            label,
        );
        let rev = LocalRevisionInfo {
            rev_id,
            branch_name: branch_name.to_string(),
            snapshot_path: snap_path.display().to_string(),
            label: label.map(str::to_string),
            parent_rev_id: Some(prev_head),
            strategy: strategy.as_str().to_string(),
            bytes_copied,
            sha256: merkle.root_sha256.clone(),
            created_at_ms: now_ms,
            created_at_iso: format_ts_iso(now_ms),
        };
        Ok((rev, merkle, stats))
    }

    /// Capture a durable revision directly from an ALREADY-OPEN, exclusively-locked connection
    /// (`conn`) — used by P0-04 fenced restoration so zero concurrent writes can interleave!
    fn checkpoint_with_locked_conn(
        &self,
        branch_name: &str,
        br_path: &Path,
        conn: &Connection,
        label: Option<&str>,
    ) -> Result<LocalRevisionInfo, VfsError> {
        let copy = wip_copy_in(&self.revisions_dir())?;
        let (strategy, bytes_copied) =
            capture_consistent_snapshot_with_conn(br_path, conn, copy.path(), true, false)?;
        let sha256 = stream_sha256_file(copy.path())?;
        self.add_revision(branch_name, label, strategy, bytes_copied, sha256, |snap_path| put_in_place(&copy, snap_path))
    }

    /// A revision that `make_file` puts in place is the newest one of its branch.
    fn add_revision(
        &self,
        branch_name: &str,
        label: Option<&str>,
        strategy: SnapshotStrategy,
        bytes_copied: u64,
        sha256: String,
        make_file: impl FnOnce(&Path) -> Result<(), VfsError>,
    ) -> Result<LocalRevisionInfo, VfsError> {
        let cat = self.open_catalog()?;
        let prev_head: String = cat
            .query_row(
                "SELECT head_rev_id FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| {
                VfsError::S3(S3Error::NotFound(format!(
                    "local branch '{branch_name}' not found"
                )))
            })?;
        let rev_id = new_rev_id();
        let snap_path = self.revision_file(&rev_id);
        let now_ms = Utc::now().timestamp_millis();

        cat.execute("BEGIN IMMEDIATE", [])?;
        let res: Result<(), VfsError> = (|| {
            cat.execute(
                "INSERT INTO revisions (rev_id, branch_name, snapshot_path, label, parent_rev_id, strategy, bytes_copied, sha256, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    rev_id,
                    branch_name,
                    snap_path.display().to_string(),
                    label,
                    prev_head,
                    strategy.as_str(),
                    bytes_copied as i64,
                    sha256,
                    now_ms
                ],
            )?;
            cat.execute(
                "UPDATE branches SET head_rev_id = ?1 WHERE name = ?2",
                params![rev_id, branch_name],
            )?;
            make_file(&snap_path)
        })();
        if let Err(e) = res {
            let _ = cat.execute("ROLLBACK", []);
            let _ = fs::remove_file(&snap_path);
            let _ = fs::remove_file(snap_path.with_extension("merkle.json"));
            return Err(e);
        }
        cat.execute("COMMIT", [])?;
        Ok(LocalRevisionInfo {
            rev_id,
            branch_name: branch_name.to_string(),
            snapshot_path: snap_path.display().to_string(),
            label: label.map(str::to_string),
            parent_rev_id: Some(prev_head),
            strategy: strategy.as_str().to_string(),
            bytes_copied,
            sha256,
            created_at_ms: now_ms,
            created_at_iso: format_ts_iso(now_ms),
        })
    }

    /// Fork a new writable native SQLite branch from `from_branch` (or from a specific historical
    /// `from_rev_id`!). Preserves an immutable common-ancestor snapshot in `.litebucket/revisions/`
    /// so 3-way SQL `merge` ALWAYS has an exact untouched `base`.
    pub fn branch(
        &self,
        from_branch: &str,
        new_name: &str,
        from_rev_id: Option<&str>,
        ttl_secs: Option<u64>,
        force: bool,
    ) -> Result<LocalBranchInfo, VfsError> {
        let clean = validate_local_branch_name(new_name)?;
        if clean == "main" {
            return Err(VfsError::S3(S3Error::Config(
                "cannot create or overwrite branch named 'main'".into(),
            )));
        }

        let snapshot;
        let mut from_rev_id = from_rev_id;
        let cat = self.open_catalog()?;
        // Also with `force`: that replaces the branch with this name, not another one.
        if let Some(other) = self.shares_its_file_with(&cat, &clean, None)? {
            return Err(same_file(&clean, &other));
        }
        let exists: bool = cat
            .query_row(
                "SELECT 1 FROM branches WHERE name = ?1 AND status = 'active'",
                params![clean],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);
        if exists {
            if !force {
                return Err(branch_exists(&clean));
            }
            drop(cat);
            if from_branch == clean {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "local branch '{clean}' cannot be replaced by a copy of itself"
                ))));
            }
            // If neither branch has its file, only one of our own says whether this folder folds capitals. And if we can't write here,
            // nothing changes.
            let probe = fs::create_dir_all(self.branches_dir()).and_then(|()| WipCopy::new_in(&self.branches_dir())).and_then(|probe| {
                fs::write(probe.path(), b"").map(|()| probe) // raw open: a file of our own
            });
            let probe = probe.map_err(|e| {
                VfsError::S3(S3Error::Config(format!("cannot write in '{}': {e}", self.branches_dir().display())))
            })?;
            if let Some(other) = self.shares_its_file_with(&self.open_catalog()?, &clean, Some(probe.path()))? {
                return Err(same_file(&clean, &other));
            }
            drop(probe);
            // Take the snapshot before the old branch goes. If the source is missing or damaged, or the
            // disk is full, the old branch is still there.
            snapshot = match from_rev_id {
                Some(rid) => self.get_revision(rid)?,
                None => self.checkpoint(from_branch, Some(&format!("fork:{clean}")))?,
            };
            from_rev_id = Some(&snapshot.rev_id);
            self.shred_branch(&clean)?;
        } else {
            drop(cat);
        }

        self.retry_if_removed(|made| {
            // Capture (or reuse identical clean) immutable base revision snapshot!
            let base_rev = match from_rev_id {
                Some(rid) => self.get_revision(rid)?,
                None => {
                    let rev = match self.try_reuse_unchanged_head_rev(from_branch)? {
                        Some(rev) => rev,
                        None => self.checkpoint(from_branch, Some(&format!("fork:{clean}")))?,
                    };
                    *made = rev.rev_id.clone();
                    rev
                }
            };
            self.fork_from(from_branch, &clean, base_rev, ttl_secs)
        })
    }

    /// Run `attempt`, which stores the id of the revision it made. `gc` and `prune` may remove that
    /// one before anything in the catalog needs it. Then start over with a new one.
    fn retry_if_removed<T>(
        &self,
        mut attempt: impl FnMut(&mut String) -> Result<T, VfsError>,
    ) -> Result<T, VfsError> {
        let mut tries = 0;
        loop {
            let mut made = String::new();
            let res = attempt(&mut made);
            tries += 1;
            if res.is_ok() || made.is_empty() || tries == 5 || self.get_revision(&made).is_ok() {
                return res;
            }
        }
    }

    /// Create the branch `clean` from the revision `base_rev`.
    fn fork_from(
        &self,
        from_branch: &str,
        clean: &str,
        base_rev: LocalRevisionInfo,
        ttl_secs: Option<u64>,
    ) -> Result<LocalBranchInfo, VfsError> {
        // Fork the writable branch file directly from the immutable base snapshot (instant reflink
        // on APFS/Btrfs/XFS with 0 bytes copied, or fast clean copy on ext4!).
        let dst_path = self.branch_file(clean);
        let (copy, strategy, bytes_copied) =
            clone_immutable_snapshot_to_writable(Path::new(&base_rev.snapshot_path), &self.branches_dir())?;
        AT_PLACE_FOR_TEST.get()("branch copied");

        let now_ms = Utc::now().timestamp_millis();
        let ttl = ttl_secs.filter(|&s| s > 0);
        let expires_at_ms = ttl.map(|s| now_ms.saturating_add((s as i64).saturating_mul(1_000)));

        // Several can want the same name at once. Whoever records it here first has it, and nobody touches the
        // file without this lock on the catalog.
        let mut cat = self.open_catalog()?;
        let cat = cat.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if cat.query_row("SELECT EXISTS (SELECT 1 FROM branches WHERE name = ?1 AND status = 'active')", params![clean], |r| r.get(0))? {
            return Err(branch_exists(clean));
        }
        if let Some(other) = self.shares_its_file_with(&cat, clean, Some(copy.path()))? {
            return Err(same_file(clean, &other));
        }
        // One statement, so `gc` and `prune` see the branch or the branch sees them.
        let recorded = cat.execute(
            "INSERT OR REPLACE INTO branches (name, path, parent_branch, fork_rev_id, head_rev_id, strategy, bytes_copied, ttl_secs, expires_at_ms, created_at_ms, status)
             SELECT ?1, ?2, ?3, ?4, ?4, ?5, ?6, ?7, ?8, ?9, 'active' WHERE EXISTS (SELECT 1 FROM revisions WHERE rev_id = ?4)",
            params![
                clean,
                dst_path.display().to_string(),
                from_branch,
                base_rev.rev_id,
                strategy.as_str(),
                bytes_copied as i64,
                ttl.map(|v| v as i64),
                expires_at_ms,
                now_ms
            ],
        )?;
        if recorded == 0 {
            return Err(revision_removed(&[&base_rev.rev_id]));
        }
        remove_sqlite_and_sidecars(&dst_path).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        fs::rename(copy.path(), &dst_path)
            .map_err(|e| VfsError::S3(S3Error::Config(format!("atomic branch rename failed: {e}"))))?;
        sync_parent_dir(&dst_path)?;
        cat.commit()?;

        Ok(LocalBranchInfo {
            name: clean.to_string(),
            path: dst_path.display().to_string(),
            parent_branch: Some(from_branch.to_string()),
            fork_rev_id: Some(base_rev.rev_id.clone()),
            head_rev_id: base_rev.rev_id,
            strategy: strategy.as_str().to_string(),
            bytes_copied,
            ttl_secs: ttl,
            expires_at_ms,
            expires_at_iso: expires_at_ms.map(format_ts_iso),
            created_at_ms: now_ms,
            status: "active".into(),
        })
    }

    pub fn list_branches(&self) -> Result<Vec<LocalBranchInfo>, VfsError> {
        let cat = self.open_catalog()?;
        let mut stmt = cat.prepare(
            "SELECT name, parent_branch, fork_rev_id, head_rev_id, strategy, bytes_copied, ttl_secs, expires_at_ms, created_at_ms, status
             FROM branches WHERE status = 'active' ORDER BY CASE WHEN name = 'main' THEN 0 ELSE 1 END, name",
        )?;
        let rows = stmt.query_map([], |r| {
            let exp: Option<i64> = r.get(7)?;
            Ok(LocalBranchInfo {
                name: r.get(0)?,
                path: self.branch_file(&r.get::<_, String>(0)?).display().to_string(),
                parent_branch: r.get(1)?,
                fork_rev_id: r.get(2)?,
                head_rev_id: r.get(3)?,
                strategy: r.get(4)?,
                bytes_copied: r.get::<_, i64>(5)?.max(0) as u64,
                ttl_secs: r.get::<_, Option<i64>>(6)?.map(|v| v.max(0) as u64),
                expires_at_ms: exp,
                expires_at_iso: exp.map(format_ts_iso),
                created_at_ms: r.get(8)?,
                status: r.get(9)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(VfsError::from)
    }

    fn revision_from(&self, r: &rusqlite::Row<'_>) -> rusqlite::Result<LocalRevisionInfo> {
        let ts: i64 = r.get(7)?;
        Ok(LocalRevisionInfo {
            rev_id: r.get(0)?,
            branch_name: r.get(1)?,
            snapshot_path: self.revision_file(&r.get::<_, String>(0)?).display().to_string(),
            label: r.get(2)?,
            parent_rev_id: r.get(3)?,
            strategy: r.get(4)?,
            bytes_copied: r.get::<_, i64>(5)?.max(0) as u64,
            sha256: r.get(6)?,
            created_at_ms: ts,
            created_at_iso: format_ts_iso(ts),
        })
    }

    pub fn get_revision(&self, rev_id: &str) -> Result<LocalRevisionInfo, VfsError> {
        let cat = self.open_catalog()?;
        cat.query_row(
            "SELECT rev_id, branch_name, label, parent_rev_id, strategy, bytes_copied, COALESCE(sha256, ''), created_at_ms
             FROM revisions WHERE rev_id = ?1",
            params![rev_id],
            |r| self.revision_from(r),
        )
        .optional()?
        .ok_or_else(|| {
            VfsError::S3(S3Error::NotFound(format!(
                "local revision '{rev_id}' not found"
            )))
        })
    }

    pub fn log(&self, branch_name: Option<&str>, limit: usize) -> Result<Vec<LocalRevisionInfo>, VfsError> {
        let cat = self.open_catalog()?;
        let lim = limit.max(1) as i64;
        let mut out = Vec::new();
        if let Some(b) = branch_name {
            let mut stmt = cat.prepare(
                "SELECT rev_id, branch_name, label, parent_rev_id, strategy, bytes_copied, COALESCE(sha256, ''), created_at_ms
                 FROM revisions WHERE branch_name = ?1 ORDER BY created_at_ms DESC, rowid DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![b, lim], |r| self.revision_from(r))?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let mut stmt = cat.prepare(
                "SELECT rev_id, branch_name, label, parent_rev_id, strategy, bytes_copied, COALESCE(sha256, ''), created_at_ms
                 FROM revisions ORDER BY created_at_ms DESC, rowid DESC LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![lim], |r| self.revision_from(r))?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    /// Update or clear (`ttl_secs = None`) the TTL on an active local branch.
    pub fn set_branch_ttl(
        &self,
        branch_name: &str,
        ttl_secs: Option<u64>,
    ) -> Result<LocalBranchInfo, VfsError> {
        let now_ms = Utc::now().timestamp_millis();
        let ttl = ttl_secs.filter(|&s| s > 0);
        let expires_at_ms = ttl.map(|s| now_ms.saturating_add((s as i64).saturating_mul(1_000)));
        let cat = self.open_catalog()?;
        let updated = cat.execute(
            "UPDATE branches SET ttl_secs = ?1, expires_at_ms = ?2 WHERE name = ?3 AND status = 'active'",
            params![ttl.map(|v| v as i64), expires_at_ms, branch_name],
        )?;
        if updated == 0 {
            return Err(VfsError::S3(S3Error::NotFound(format!(
                "local branch '{branch_name}' not found"
            ))));
        }
        self.list_branches()?
            .into_iter()
            .find(|b| b.name == branch_name)
            .ok_or_else(|| VfsError::S3(S3Error::NotFound(branch_name.into())))
    }

    /// Resolve a target reference that may be EITHER a local branch name (e.g. `"main"`,
    /// `"sandbox-1"`) OR an immutable revision ID (e.g. `"rev-..."`).
    fn resolve_ref_path(&self, target: &str) -> Result<PathBuf, VfsError> {
        match self.branch_path(target) {
            Ok(p) => Ok(p),
            Err(branch_err) => self
                .get_revision(target)
                .map(|rev| PathBuf::from(rev.snapshot_path))
                .map_err(|e| if matches!(e, VfsError::S3(S3Error::NotFound(_))) { branch_err } else { e }),
        }
    }

    /// Compare two local branches or immutable revisions (e.g. `"main"` vs `"experiment"`,
    /// or `"rev-..."` vs `"experiment"`) using the shared logical engine AND O(changed tables)
    /// raw-page B-tree spine skipping!
    pub fn diff(
        &self,
        base_branch: &str,
        branch_name: &str,
        include_tables: bool,
        include_rows: bool,
        max_rows_per_table: usize,
    ) -> Result<LocalDiffReport, VfsError> {
        let base_path = self.resolve_ref_path(base_branch)?;
        let branch_path = self.resolve_ref_path(branch_name)?;
        self.check_branch_file(&base_path)?;
        self.check_branch_file(&branch_path)?;
        let cat = self.open_catalog()?;
        let fork_rev_id: Option<String> = cat
            .query_row(
                "SELECT fork_rev_id FROM branches WHERE name = ?1 AND parent_branch = ?2 AND status = 'active'",
                params![branch_name, base_branch],
                |r| r.get(0),
            )
            .optional()?
            .flatten()
            .or_else(|| {
                self.get_revision(base_branch)
                    .ok()
                    .map(|rev| rev.rev_id)
            });

        // Fast zero-copy path: if WAL files are empty on disk (or checkpoint cleanly to 0 bytes),
        // diff directly on the SQLite files without copying 20+ MB on non-reflink filesystems!
        // Fall back to WAL-consistent ephemeral snapshots whenever a WAL file is non-empty.
        let is_wal_empty = |p: &Path, allow_truncate: bool| -> bool {
            let wp = wal_path_for(p);
            if fs::metadata(&wp).map(|m| m.len() == 0).unwrap_or(true) {
                return true;
            }
            if allow_truncate {
                // Fast best-effort non-blocking WAL truncate ONLY on private branch files inside
                // `.litebucket/` — NEVER on the live `main` DB, so external WAL replicators
                // (e.g. Litestream) keep uninterrupted ownership of the live WAL.
                if let Ok(c) = open_existing(p) {
                    let _ = c.busy_timeout(Duration::from_millis(5));
                    let _ = c.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |_| Ok(()));
                }
                return fs::metadata(&wp).map(|m| m.len() == 0).unwrap_or(true);
            }
            false
        };

        // A file that has all of one state, and stays like that until the last row is read. The app can commit at any moment, and half of its transaction would look
        // like a change of the branch.
        let one_state_of = |path: &Path| -> Result<(Option<WipCopy>, Connection), VfsError> {
            if is_wal_empty(path, self.is_private_branch_path(path)) {
                AT_PLACE_FOR_TEST.get()("the WAL was empty");
                let conn = open_existing(path)?;
                read_one_state(&conn)?;
                if wal_is_empty(path) {
                    return Ok((None, conn));
                }
            }
            let copy = wip_copy_in(&self.revisions_dir())?;
            self.capture_branch_snapshot(path, copy.path(), false)?;
            let conn = open_existing(copy.path())?;
            Ok((Some(copy), conn))
        };
        // While we read one state, the app can have to wait: always without a WAL, and with one if somebody truncates it meanwhile. So the pages are read once
        // before that, and come from memory then.
        let _ = compute_changed_pages_scope(&open_existing(&base_path)?, &open_existing(&branch_path)?);
        let (_base_copy, c_base) = one_state_of(&base_path)?;
        let (_branch_copy, c_branch) = one_state_of(&branch_path)?;

        let dirty_scope: Option<DirtyScopeHint> =
            compute_changed_pages_scope(&c_base, &c_branch);
        AT_PLACE_FOR_TEST.get()("pages compared");

        let logical = diff_connections_scoped(
            Some(&c_base),
            Some(&c_branch),
            include_tables,
            include_rows,
            max_rows_per_table,
            dirty_scope.as_ref().map(|s| &s.dirty_tables),
            dirty_scope.as_ref().map(|s| &s.row_scopes),
        )?;

        Ok(LocalDiffReport {
            base_branch: base_branch.to_string(),
            branch: branch_name.to_string(),
            fork_rev_id,
            total_tables_compared: logical.total_tables_compared,
            tables_skipped: logical.tables_skipped,
            changed_tables: logical.changed_tables,
            row_diffs: logical.row_diffs,
            schema_changes: logical.schema_changes,
        })
    }

    /// Logical SQL 3-way merge of `branch_name` into `target_branch` (typically `"main"`).
    ///
    /// - Resolves the immutable common ancestor snapshot from the branch's `fork_rev_id` (or
    ///   `base_rev_override`).
    /// - Applies all non-conflicting inserts, updates, column-level merges, deletes, and additive
    ///   `CREATE TABLE`s atomically inside ONE `BEGIN IMMEDIATE ... COMMIT` transaction on live
    ///   `target_branch` — never replacing the open SQLite file and 100% compatible with live
    ///   `WalReplicator` S3 streaming!
    pub fn merge(
        &self,
        branch_name: &str,
        target_branch: &str,
        base_rev_override: Option<&str>,
        opts: &LogicalMergeOptions,
    ) -> Result<LocalMergeReport, VfsError> {
        self.merge_with_hooks(
            branch_name,
            target_branch,
            base_rev_override,
            opts,
            &MergeBarrierHooks::default(),
        )
    }

    /// Merge `branch_name` into `target_branch` with optional deterministic barrier hooks (used by
    /// P0-02 concurrency schedule tests to prove zero TOCTOU race between snapshot capture and
    /// `BEGIN IMMEDIATE`).
    pub fn merge_with_hooks(
        &self,
        branch_name: &str,
        target_branch: &str,
        base_rev_override: Option<&str>,
        opts: &LogicalMergeOptions,
        hooks: &MergeBarrierHooks<'_>,
    ) -> Result<LocalMergeReport, VfsError> {
        if branch_name == target_branch {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing to merge branch '{branch_name}' onto itself"
            ))));
        }

        let cat = self.open_catalog()?;
        let (br_parent, br_fork_rev, created_at_ms): (
            Option<String>,
            Option<String>,
            i64,
        ) = cat
            .query_row(
                "SELECT parent_branch, fork_rev_id, created_at_ms FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
            .ok_or_else(|| {
                VfsError::S3(S3Error::NotFound(format!(
                    "local branch '{branch_name}' not found"
                )))
            })?;
        drop(cat);

        let base_rev_id = match base_rev_override {
            Some(r) => r.to_string(),
            None => {
                if br_parent.as_deref() == Some(target_branch)
                    && let Some(fr) = br_fork_rev
                {
                    fr
                } else {
                    return Err(VfsError::S3(S3Error::Config(format!(
                        "cannot infer common ancestor revision for '{branch_name}' -> '{target_branch}' (pass --base-rev <rev_id>)"
                    ))));
                }
            }
        };

        // Fast clean-WAL path: if `branch` has an empty/absent WAL (or truncates cleanly right
        // now), diff & plan directly against `br_path` without copying the branch file!
        let br_path = self.branch_file(branch_name);
        self.check_branch_file(&br_path)?;
        let br_wal_empty = {
            let wp = wal_path_for(&br_path);
            if fs::metadata(&wp).map(|m| m.len() == 0).unwrap_or(true) {
                true
            } else if self.is_private_branch_path(&br_path) {
                if let Ok(c) = open_existing(&br_path) {
                    let _ = c.busy_timeout(Duration::from_millis(5));
                    let _ = c.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |_| Ok(()));
                }
                fs::metadata(&wp).map(|m| m.len() == 0).unwrap_or(true)
            } else {
                false
            }
        };

        let branch_copy;
        let snap_branch = if br_wal_empty {
            br_path.as_path()
        } else {
            branch_copy = wip_copy_in(&self.revisions_dir())?;
            self.capture_branch_snapshot(&br_path, branch_copy.path(), false)?;
            branch_copy.path()
        };

        self.merge_from_snapshot_inner(
            branch_name,
            snap_branch,
            target_branch,
            &base_rev_id,
            opts,
            &[],
            None,
            hooks,
            &|| check_same_branch(&self.open_catalog()?, branch_name, created_at_ms),
            true,
        )
    }

    /// Core 3-way merge engine merging directly from a **fixed immutable snapshot file**
    /// (`source_snap_path`) into `target_branch` with:
    /// - **P0-02 zero-TOCTOU fence:** anchors `target_conn` and reads `data_version`,
    ///   `schema_version`, and raw file header change counter *before* target snapshot capture,
    ///   then re-verifies ALL THREE inside `BEGIN IMMEDIATE` (dropping `dirty_tables_hint` to a
    ///   full scan on any concurrent write).
    /// - **P0-04 relational integrity:** enables `PRAGMA foreign_keys = ON` *outside* the
    ///   transaction, sets `PRAGMA defer_foreign_keys = ON` inside `BEGIN IMMEDIATE`, runs
    ///   `PRAGMA foreign_key_check` + `validate_sql` before `COMMIT`, and restores prior FK mode.
    /// - **P0-01 crash-safe idempotency:** when there are `names` for the mark, checks and writes
    ///   `_litebucket_applied_changesets(changeset_id)` inside the SAME `BEGIN IMMEDIATE`
    ///   transaction as the merged rows so crashes between target `COMMIT` and catalog update can
    ///   NEVER double-apply!
    /// - `check_source` runs once `source_snap_path` is open and nothing reads it by path any more,
    ///   before anything is planned or written. It fails if the file may not be what it was.
    /// - `copy_after`: store the target as a revision once the merge is live.
    #[allow(clippy::too_many_arguments)]
    fn merge_from_snapshot_inner(
        &self,
        branch_label: &str,
        source_snap_path: &Path,
        target_branch: &str,
        base_rev_id: &str,
        opts: &LogicalMergeOptions,
        names: &[String],
        exact_target_sha256: Option<&str>,
        hooks: &MergeBarrierHooks<'_>,
        check_source: &dyn Fn() -> Result<(), VfsError>,
        copy_after: bool,
    ) -> Result<LocalMergeReport, VfsError> {
        let cat = self.open_catalog()?;
        let known: bool = cat.query_row(
            "SELECT EXISTS (SELECT 1 FROM branches WHERE name = ?1 AND status = 'active')",
            params![target_branch],
            |r| r.get(0),
        )?;
        if !known {
            return Err(VfsError::S3(S3Error::NotFound(format!(
                "local target branch '{target_branch}' not found"
            ))));
        }
        let target_path = self.branch_file(target_branch);
        drop(cat);

        let base_rev = self.get_revision(base_rev_id)?;
        let base_snap_path = PathBuf::from(&base_rev.snapshot_path);
        if !base_snap_path.exists() {
            return Err(VfsError::S3(S3Error::NotFound(format!(
                "common ancestor snapshot '{}' missing",
                base_snap_path.display()
            ))));
        }

        let c_base = Connection::open_with_flags(&base_snap_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let c_branch =
            Connection::open_with_flags(source_snap_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        // `source_snap_path` can be the live branch file. Read one state of it from here on: a commit
        // between the page comparison and the row reads could otherwise be merged in part. While this
        // transaction is open and the WAL is empty, nothing changes the file itself.
        read_one_state(&c_branch)?;
        let branch_file_is_current = wal_is_empty(source_snap_path);

        let policy_str = opts.policy.as_str().to_string();
        let gran_str = opts.granularity.as_str().to_string();

        // Check virtual tables (FTS5 / R-Tree) between immutable `base` and `branch` BEFORE
        // touching `target` or acquiring `BEGIN IMMEDIATE` so live write locks never scan FTS
        // shadow tables.
        let vt_conflicts = check_virtual_table_changes(&c_base, &c_branch)?;
        if !vt_conflicts.is_empty() {
            return Ok(LocalMergeReport {
                reverted_before_at_ms: None,
                schema_changes: Vec::new(),
                gone_with_tables: Vec::new(),
                schema_not_reverted: Vec::new(),
                branch: branch_label.to_string(),
                target: target_branch.to_string(),
                base_rev_id: base_rev_id.to_string(),
                new_target_rev_id: None,
                mode: "conflict".into(),
                applied: false,
                dry_run: opts.dry_run,
                policy: policy_str,
                granularity: gran_str,
                tables_created: Vec::new(),
                tables_dropped: Vec::new(),
                rows_inserted: 0,
                rows_updated: 0,
                rows_deleted: 0,
                columns_merged: 0,
                tables_skipped: 0,
                conflicts: vt_conflicts,
            });
        }

        // Dry-run path: plan against a read-only WAL snapshot transaction on target without
        // copying the entire database file!
        if opts.dry_run {
            let mut plan_opts = opts.clone();
            if plan_opts.dirty_tables_hint.is_none()
                && branch_file_is_current
                && let Some(scope) = compute_changed_pages_scope(&c_base, &c_branch)
            {
                plan_opts.dirty_tables_hint = Some(scope.dirty_tables);
                plan_opts.dirty_row_scopes_hint = Some(scope.row_scopes);
            }
            check_source()?;
            let c_target = open_existing(&target_path)?;
            c_target.busy_timeout(Duration::from_secs(10))?;
            c_target.execute_batch("BEGIN DEFERRED;")?;
            let plan_res = read_what_differs(&c_base, &c_branch, plan_opts.dirty_tables_hint.as_ref(), plan_opts.dirty_row_scopes_hint.as_ref())
                .and_then(|both_sides| plan_three_way_merge_inner(&c_base, &c_target, &c_branch, &plan_opts, false, Some(both_sides)));
            let _ = c_target.execute_batch("ROLLBACK;");
            let plan = plan_res?;
            let mode = if plan.has_schema_conflict || plan.has_unresolved_conflict {
                "conflict"
            } else {
                "dry_run"
            };
            return Ok(LocalMergeReport {
                reverted_before_at_ms: None,
                schema_changes: plan.schema_changes(),
                gone_with_tables: plan.goes_along.clone(),
                schema_not_reverted: Vec::new(),
                branch: branch_label.to_string(),
                target: target_branch.to_string(),
                base_rev_id: base_rev_id.to_string(),
                new_target_rev_id: None,
                mode: mode.into(),
                applied: false,
                dry_run: true,
                policy: policy_str,
                granularity: gran_str,
                tables_created: plan.tables_created_names(),
                tables_dropped: plan.tables_to_drop,
                rows_inserted: plan.rows_inserted,
                rows_updated: plan.rows_updated,
                rows_deleted: plan.rows_deleted,
                columns_merged: plan.columns_merged,
                tables_skipped: plan.tables_skipped,
                conflicts: plan.conflicts,
            });
        }

        // Real apply path with P0-02 ZERO-TOCTOU FENCE:
        // 1. Open live target_conn and anchor its pager/WAL index BEFORE any pre-lock work.
        //    In SQLite, any commit by another connection after this anchored read bumps
        //    `PRAGMA data_version`, while DDL bumps `PRAGMA schema_version`.
        let target_conn = open_existing(&target_path)?;
        target_conn.busy_timeout(Duration::from_secs(10))?;
        let _: i64 =
            target_conn.query_row("SELECT COUNT(*) FROM sqlite_master;", [], |r| r.get(0))?;
        let pre_data_ver: i64 =
            target_conn.query_row("PRAGMA data_version;", [], |r| r.get(0))?;
        let pre_schema_ver: i64 =
            target_conn.query_row("PRAGMA schema_version;", [], |r| r.get(0))?;

        if let Some(cb) = hooks.on_before_target_snapshot {
            cb();
        }

        // 2. Pre-lock scope & Exact-mode digest:
        //    - Exact mode (`exact_target_sha256.is_some()`): capture `snap_target` and hash it
        //      outside `BEGIN IMMEDIATE`, then enforce `fence_intact` inside `BEGIN IMMEDIATE`.
        //    - Reconcile mode (`exact_target_sha256.is_none()`): skip copying the entire live
        //      database file completely! In a 3-way merge `(base, target, branch)`, any table or
        //      rowid-PK row untouched between `base` and `branch` is mathematically a no-op
        //      (`merge(B, T, B) == T`) regardless of concurrent writes on `target`.
        let mut plan_opts = opts.clone();
        let pre_lock_target_sha: Option<String> = if let Some(expected_tgt_sha) =
            exact_target_sha256
        {
            let snap_target = wip_copy_in(&self.revisions_dir())?;
            capture_consistent_snapshot_ephemeral_with_conn(
                &target_path,
                &target_conn,
                snap_target.path(),
                self.is_private_branch_path(&target_path),
            )?;
            let actual_tgt_sha = hash_as(expected_tgt_sha, snap_target.path())?;
            if actual_tgt_sha != expected_tgt_sha {
                return Err(VfsError::S3(S3Error::PreconditionFailed(self.not_exactly_as_it_was(target_branch, branch_label))));
            }
            if plan_opts.dirty_tables_hint.is_none() && branch_file_is_current {
                let c_tpre =
                    Connection::open_with_flags(snap_target.path(), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                if let Some(scope) =
                    compute_local_three_way_dirty_scope(&c_base, &c_tpre, &c_branch)
                {
                    plan_opts.dirty_tables_hint = Some(scope.dirty_tables);
                    plan_opts.dirty_row_scopes_hint = Some(scope.row_scopes);
                }
            }
            Some(actual_tgt_sha)
        } else {
            if plan_opts.dirty_tables_hint.is_none()
                && branch_file_is_current
                && let Some(scope) = compute_changed_pages_scope(&c_base, &c_branch)
            {
                plan_opts.dirty_tables_hint = Some(scope.dirty_tables);
                plan_opts.dirty_row_scopes_hint = Some(scope.row_scopes);
            }
            None
        };
        // Neither side can change any more. So they are read before anybody has to wait for us. The rows that will be written can change, but with the lock we
        // want to find them in memory.
        let both_sides = read_what_differs(&c_base, &c_branch, plan_opts.dirty_tables_hint.as_ref(), plan_opts.dirty_row_scopes_hint.as_ref())?;
        if plan_opts.dirty_row_scopes_hint.is_some() {
            read_into_the_cache(&target_conn, &both_sides);
        }
        check_source()?;

        if let Some(cb) = hooks.on_after_target_snapshot_before_lock {
            cb();
        }

        // 3. No triggers or cascades, then acquire BEGIN IMMEDIATE.
        let prev_fk: i64 = target_conn
            .query_row("PRAGMA foreign_keys;", [], |r| r.get(0))
            .unwrap_or(0);
        only_write_the_plan(&target_conn)?;
        target_conn.execute_batch("BEGIN IMMEDIATE;")?;

        // Check in-target idempotency table FIRST inside BEGIN IMMEDIATE! Somebody can have made the same change live since we looked, also by
        // its other name: `pr merge` and `changeset apply` know both.
        if let Some(mark) = look_for_mark(&target_conn, names)? {
            let _ = target_conn.execute_batch("ROLLBACK;");
            let _ = target_conn.execute_batch(&format!(
                "PRAGMA foreign_keys = {};",
                if prev_fk != 0 { "ON" } else { "OFF" }
            ));
            return Ok(recovered(branch_label, target_branch, base_rev_id, opts, mark.rev));
        }

        // 4. P0-02 fence verification inside BEGIN IMMEDIATE:
        //    - Exact mode: ANY commit (`data_version` or `schema_version`) fails closed.
        //    - Reconcile mode: which rows are asked for only depends on base and branch. So no write on
        //      `target` ever forces a full scan inside `BEGIN IMMEDIATE`. Only a table that has another key
        //      by now, or none any more, is read as a whole.
        let live_data_ver: i64 =
            target_conn.query_row("PRAGMA data_version;", [], |r| r.get(0))?;
        let live_schema_ver: i64 =
            target_conn.query_row("PRAGMA schema_version;", [], |r| r.get(0))?;
        let fence_intact = live_data_ver == pre_data_ver && live_schema_ver == pre_schema_ver;

        let restore_fk = |c: &Connection| {
            let _ = c.execute_batch(&format!(
                "PRAGMA foreign_keys = {};",
                if prev_fk != 0 { "ON" } else { "OFF" }
            ));
        };

        // P0-03 Exact-mode target drift fence inside BEGIN IMMEDIATE (zero TOCTOU!):
        // When the approved changeset requires `ChangesetApplyMode::Exact`, verify that
        // `target_branch` has NOT advanced by even a single byte/commit since review!
        if let Some(expected_tgt_sha) = exact_target_sha256 {
            let actual_tgt_sha = pre_lock_target_sha.as_deref().unwrap_or_default();
            if !fence_intact || actual_tgt_sha != expected_tgt_sha {
                let _ = target_conn.execute_batch("ROLLBACK;");
                restore_fk(&target_conn);
                return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                    "target branch '{target_branch}' advanced since exact changeset review (expected target sha {expected_tgt_sha}, got {actual_tgt_sha}, fence_intact={fence_intact}); renewed approval required"
                ))));
            }
        }

        let planned = plan_three_way_merge_inner(&c_base, &target_conn, &c_branch, &plan_opts, false, Some(both_sides));
        let plan =
            match planned {
                Ok(p) => p,
                Err(e) => {
                    let _ = target_conn.execute_batch("ROLLBACK;");
                    restore_fk(&target_conn);
                    return Err(e);
                }
            };
        let tables_created = plan.tables_created_names();

        if plan.has_schema_conflict || plan.has_unresolved_conflict {
            let _ = target_conn.execute_batch("ROLLBACK;");
            restore_fk(&target_conn);
            return Ok(LocalMergeReport {
                reverted_before_at_ms: None,
                schema_changes: plan.schema_changes(),
                gone_with_tables: plan.goes_along.clone(),
                schema_not_reverted: Vec::new(),
                branch: branch_label.to_string(),
                target: target_branch.to_string(),
                base_rev_id: base_rev_id.to_string(),
                new_target_rev_id: None,
                mode: "conflict".into(),
                applied: false,
                dry_run: false,
                policy: policy_str,
                granularity: gran_str,
                tables_created,
                tables_dropped: plan.tables_to_drop,
                rows_inserted: plan.rows_inserted,
                rows_updated: plan.rows_updated,
                rows_deleted: plan.rows_deleted,
                columns_merged: plan.columns_merged,
                tables_skipped: plan.tables_skipped,
                conflicts: plan.conflicts,
            });
        }

        if plan.is_noop() {
            let marked = names.iter().try_for_each(|name| record_applied_changeset_marker(&target_conn, name, ""));
            let _ = target_conn.execute_batch(if names.is_empty() || marked.is_err() { "ROLLBACK;" } else { "COMMIT;" });
            restore_fk(&target_conn);
            return Ok(LocalMergeReport {
                reverted_before_at_ms: None,
                schema_changes: Vec::new(),
                gone_with_tables: Vec::new(),
                schema_not_reverted: Vec::new(),
                branch: branch_label.to_string(),
                target: target_branch.to_string(),
                base_rev_id: base_rev_id.to_string(),
                new_target_rev_id: None,
                mode: "noop".into(),
                applied: true,
                dry_run: false,
                policy: policy_str,
                granularity: gran_str,
                tables_created,
                tables_dropped: plan.tables_to_drop,
                rows_inserted: 0,
                rows_updated: 0,
                rows_deleted: 0,
                columns_merged: 0,
                tables_skipped: plan.tables_skipped,
                conflicts: plan.conflicts,
            });
        }

        // 5. Apply planned ops + PRAGMA foreign_key_check + validate_sql inside the ALREADY-LOCKED
        //    transaction, plus record the idempotency marker atomically before COMMIT!
        let apply_res = (|| -> Result<(), VfsError> {
            apply_merge_plan_body_and_validate(&target_conn, &plan, &opts.validate_sql)?;
            names.iter().try_for_each(|name| record_applied_changeset_marker(&target_conn, name, ""))
        })();
        if let Err(e) = apply_res {
            let _ = target_conn.execute_batch("ROLLBACK;");
            restore_fk(&target_conn);
            return Err(e);
        }
        if let Err(e) = target_conn.execute_batch("COMMIT;") {
            let _ = target_conn.execute_batch("ROLLBACK;");
            restore_fk(&target_conn);
            return Err(e.into());
        }
        restore_fk(&target_conn);
        drop(target_conn);
        self.say_that_it_is_live(target_branch, names, copy_after);

        let mut new_rev = None;
        if copy_after {
            let rev = self.checkpoint(target_branch, Some(&format!("merge:{branch_label}"))).map_err(|e| live_but("the change", target_branch, "the copy of the database after it couldn't be stored", e))?;
            if !names.is_empty()
                && let Ok(c) = open_existing(&target_path)
            {
                for name in names {
                    let _ = c.execute(
                        "UPDATE _litebucket_applied_changesets SET applied_rev_id = ?1 WHERE changeset_id = ?2",
                        params![rev.rev_id, name],
                    );
                }
            }
            new_rev = Some(rev.rev_id);
        }
        self.record_audit(
            "local",
            "merge",
            "merge",
            target_branch,
            new_rev.as_deref(),
            names.first().map(String::as_str),
            "allowed",
            Some(branch_label),
        );

        Ok(LocalMergeReport {
            reverted_before_at_ms: None,
            schema_changes: plan.schema_changes(),
            gone_with_tables: plan.goes_along.clone(),
            schema_not_reverted: Vec::new(),
            branch: branch_label.to_string(),
            target: target_branch.to_string(),
            base_rev_id: base_rev_id.to_string(),
            new_target_rev_id: new_rev,
            mode: "three_way".into(),
            applied: true,
            dry_run: false,
            policy: policy_str,
            granularity: gran_str,
            tables_created,
            tables_dropped: plan.tables_to_drop,
            rows_inserted: plan.rows_inserted,
            rows_updated: plan.rows_updated,
            rows_deleted: plan.rows_deleted,
            columns_merged: plan.columns_merged,
            tables_skipped: plan.tables_skipped,
            conflicts: plan.conflicts,
        })
    }

    /// Delete a local branch (refuses to shred `main` or a branch with active child branches) and
    /// reclaims any ancestor revision snapshots no longer referenced by other branches/checkpoints.
    pub fn shred_branch(&self, branch_name: &str) -> Result<(), VfsError> {
        if branch_name == "main" {
            return Err(VfsError::S3(S3Error::Config(
                "refusing to shred 'main' branch".into(),
            )));
        }
        // Until the file is gone, or we would delete that of the next branch with this name.
        let mut cat = self.open_catalog()?;
        let cat = cat.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.shred_in(&cat, branch_name)?;
        cat.commit()?;
        Ok(())
    }

    /// `cat` holds the catalog's write lock.
    fn shred_in(&self, cat: &Connection, branch_name: &str) -> Result<(), VfsError> {
        let live_children: i64 = cat.query_row(
            "SELECT COUNT(*) FROM branches WHERE parent_branch = ?1 AND status = 'active'",
            params![branch_name],
            |r| r.get(0),
        )?;
        if live_children > 0 {
            return Err(VfsError::S3(S3Error::Config(format!(
                "cannot shred local branch '{branch_name}': {live_children} active child branch(es) still depend on it"
            ))));
        }
        if cat.execute("UPDATE branches SET status = 'deleted' WHERE name = ?1 AND status = 'active'", params![branch_name])? == 0 {
            return Err(VfsError::S3(S3Error::NotFound(format!(
                "local branch '{branch_name}' not found"
            ))));
        }
        // Older versions gave two branches the same file. Then it stays until the last one is deleted.
        if self.shares_its_file_with(cat, branch_name, None)?.is_none() {
            let _ = remove_sqlite_and_sidecars(&self.branch_file(branch_name));
        }
        Ok(())
    }

    /// Shred a branch that has expired, if it still has when we get to it: somebody may have created a new one
    /// with its name, or given it more time.
    fn shred_expired(&self, branch: &LocalBranchInfo, now_ms: i64) -> Result<bool, VfsError> {
        let mut cat = self.open_catalog()?;
        let cat = cat.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let still: bool = cat.query_row(
            "SELECT EXISTS (SELECT 1 FROM branches WHERE name = ?1 AND created_at_ms = ?2 AND status = 'active' AND expires_at_ms <= ?3)",
            params![branch.name, branch.created_at_ms, now_ms],
            |r| r.get(0),
        )?;
        if still {
            self.shred_in(&cat, &branch.name)?;
            cat.commit()?;
        }
        Ok(still)
    }

    /// Reap expired TTL branches AND safely garbage-collect unreferenced `fork:*` revision snapshots
    /// while NEVER deleting any ancestor pinned by an active branch or named user checkpoint!
    pub fn gc_branches(
        &self,
        now_ms_override: Option<i64>,
        dry_run: bool,
    ) -> Result<LocalGcReport, VfsError> {
        let now_ms = now_ms_override.unwrap_or_else(|| Utc::now().timestamp_millis());
        let branches = self.list_branches()?;
        let mut expired_branches = 0usize;
        let mut reaped_branches = Vec::new();
        let mut skipped_live_children = Vec::new();

        for b in &branches {
            if b.name == "main" {
                continue;
            }
            let Some(exp) = b.expires_at_ms else {
                continue;
            };
            if exp > now_ms {
                continue;
            }
            expired_branches += 1;
            let has_child = branches
                .iter()
                .any(|other| other.parent_branch.as_deref() == Some(b.name.as_str()));
            if has_child {
                skipped_live_children.push(b.name.clone());
                continue;
            }
            if dry_run {
                reaped_branches.push(b.name.clone());
                continue;
            }
            if self.shred_expired(b, now_ms)? {
                reaped_branches.push(b.name.clone());
            }
        }

        // Reclaim auto-created `fork:*` ancestor snapshots no longer pinned by any active branch or open PR!
        // In one transaction, or a branch recorded after we read the branches would lose its revision.
        let mut cat = self.open_catalog()?;
        let cat = cat.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut pinned_revs: BTreeSet<String> = BTreeSet::new();
        {
            let mut s = cat.prepare(
                "SELECT head_rev_id, fork_rev_id, name FROM branches WHERE status = 'active'",
            )?;
            let rows = s.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, String>(2)?))
            })?;
            for r in rows {
                let (h, f, name) = r?;
                // Without `--dry-run`, these are deleted by now.
                if dry_run && reaped_branches.contains(&name) {
                    continue;
                }
                pinned_revs.insert(h);
                if let Some(fv) = f {
                    pinned_revs.insert(fv);
                }
            }
        }
        {
            let mut s = cat.prepare(
                "SELECT base_rev_id, COALESCE(reviewed_rev_id, '') FROM data_prs WHERE status IN ('open', 'merging')",
            )?;
            let rows = s.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            for r in rows {
                let (b, rev) = r?;
                pinned_revs.insert(b);
                if !rev.is_empty() {
                    pinned_revs.insert(rev);
                }
            }
        }
        {
            let mut s = cat.prepare(
                "SELECT base_rev_id, source_rev_id FROM changesets WHERE status IN ('open', 'applying')",
            )?;
            let rows = s.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            for r in rows {
                let (b, src) = r?;
                pinned_revs.insert(b);
                pinned_revs.insert(src);
            }
        }
        let mut orphan_revs: Vec<String> = Vec::new();
        {
            let mut s = cat.prepare(
                "SELECT rev_id FROM revisions WHERE label LIKE 'fork:%' OR label LIKE 'review:%' OR label LIKE 'changeset:%'",
            )?;
            for rid in s.query_map([], |r| r.get::<_, String>(0))? {
                let rid = rid?;
                if !pinned_revs.contains(&rid) {
                    orphan_revs.push(rid);
                }
            }
        }
        let reclaimed_revisions = orphan_revs.len();
        // An old `pr` has no changeset. If one of its two copies is gone already, there's no way back to lose.
        let without_a_way_back = cat
            .prepare(
                "SELECT id, base, source FROM (SELECT id, base_rev_id AS base, source_rev_id AS source FROM changesets WHERE status = 'applied'
                 UNION ALL SELECT id, base_rev_id, reviewed_rev_id FROM data_prs WHERE status = 'merged' AND changeset_id = '')
                 WHERE base IN (SELECT rev_id FROM revisions) AND source IN (SELECT rev_id FROM revisions)",
            )?
            .query_map([], |r| Ok((r.get(0)?, [r.get(1)?, r.get(2)?])))?
            .filter_map(|change: rusqlite::Result<(String, [String; 2])>| match change {
                Ok((id, copies)) => copies.iter().any(|copy| orphan_revs.contains(copy)).then_some(Ok(id)),
                Err(e) => Some(Err(e)),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if !dry_run {
            for rid in &orphan_revs {
                cat.execute("DELETE FROM revisions WHERE rev_id = ?1", params![rid])?;
            }
            cat.commit()?;
            // Only now. A `gc` that dies before the commit must not have taken any files.
            for rid in &orphan_revs {
                let _ = fs::remove_file(self.revision_file(rid));
            }
            self.sweep_orphan_tmp_files();
            let known: BTreeSet<String> = self.open_catalog()?.prepare("SELECT rev_id FROM revisions")?.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
            crate::wip_copy::say_what_is_left_beside(&self.catalog_dir, &self.revisions_dir(), &self.branches_dir(), |rev_id| known.contains(rev_id));
        }

        reaped_branches.sort();
        skipped_live_children.sort();
        Ok(LocalGcReport {
            expired_branches,
            reaped_branches,
            skipped_live_children,
            reclaimed_revisions,
            without_a_way_back,
            dry_run,
        })
    }

    /// Safely prune superseded checkpoint revisions on `branch` (optionally restricted to
    /// `labels`) while keeping the newest `keep` matching revisions and NEVER pruning any
    /// revision pinned by an active/non-deleted branch, changeset, data PR, or `protected_rev_ids`.
    pub fn prune_revisions(
        &self,
        branch: &str,
        labels: &[String],
        keep: usize,
        protected_rev_ids: &[String],
        dry_run: bool,
    ) -> Result<LocalPruneReport, VfsError> {
        if keep < 1 {
            return Err(VfsError::S3(S3Error::Config(format!(
                "prune keep must be >= 1 (got {keep})"
            ))));
        }
        let branch_name = validate_local_branch_name(branch)?;
        let label_filter: BTreeSet<String> = labels
            .iter()
            .map(|l| l.trim().to_string())
            .filter(|l| !l.is_empty())
            .collect();

        let revisions_dir = self.catalog_dir.join("revisions");
        if let Ok(meta) = fs::symlink_metadata(&revisions_dir)
            && meta.file_type().is_symlink()
        {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing to prune symlinked revisions directory at {}",
                revisions_dir.display()
            ))));
        }
        let canonical_revisions_dir = if revisions_dir.is_dir() {
            fs::canonicalize(&revisions_dir)
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?
        } else {
            revisions_dir.clone()
        };

        let mut cat = self.open_catalog()?;
        let tx = cat.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;

        let mut pinned_revs: BTreeSet<String> = protected_rev_ids
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        {
            let mut s = tx.prepare(
                "SELECT head_rev_id, fork_rev_id FROM branches WHERE status != 'deleted'",
            )?;
            let rows = s.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
            })?;
            for r in rows {
                let (h, f) = r?;
                if !h.is_empty() {
                    pinned_revs.insert(h);
                }
                if let Some(fv) = f
                    && !fv.is_empty()
                {
                    pinned_revs.insert(fv);
                }
            }
        }
        {
            let mut s = tx.prepare(
                "SELECT base_rev_id, COALESCE(reviewed_rev_id, '') FROM data_prs",
            )?;
            let rows = s.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            for r in rows {
                let (b, rev) = r?;
                if !b.is_empty() {
                    pinned_revs.insert(b);
                }
                if !rev.is_empty() {
                    pinned_revs.insert(rev);
                }
            }
        }
        {
            let mut s = tx.prepare(
                "SELECT base_rev_id, source_rev_id FROM changesets",
            )?;
            let rows = s.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            for r in rows {
                let (b, src) = r?;
                if !b.is_empty() {
                    pinned_revs.insert(b);
                }
                if !src.is_empty() {
                    pinned_revs.insert(src);
                }
            }
        }

        let mut all_rows: Vec<(String, String, String, String, u64)> = Vec::new();
        {
            let mut s = tx.prepare(
                "SELECT rev_id, branch_name, COALESCE(label, ''), COALESCE(bytes_copied, 0)
                 FROM revisions ORDER BY created_at_ms ASC, rowid ASC",
            )?;
            let rows = s.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    self.revision_file(&r.get::<_, String>(0)?).display().to_string(),
                    r.get::<_, i64>(3)?.max(0) as u64,
                ))
            })?;
            for r in rows {
                all_rows.push(r?);
            }
        }

        // Protect the newest `keep` matching revisions on `branch_name`.
        let matching_rev_ids: Vec<String> = all_rows
            .iter()
            .filter(|(_, b, l, _, _)| {
                b == &branch_name && (label_filter.is_empty() || label_filter.contains(l))
            })
            .map(|(rid, _, _, _, _)| rid.clone())
            .collect();
        for rid in matching_rev_ids.iter().rev().take(keep) {
            pinned_revs.insert(rid.clone());
        }

        let mut retained_paths: BTreeSet<PathBuf> = BTreeSet::new();
        let mut provisional: Vec<(String, PathBuf, u64)> = Vec::new();
        let mut kept_count = 0usize;

        let canonical_or_raw = |raw: &str| -> Option<PathBuf> {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return None;
            }
            let p = PathBuf::from(trimmed);
            Some(fs::canonicalize(&p).unwrap_or(p))
        };

        let safe_snapshot_path = |raw: &str, rev_id: &str| -> Option<PathBuf> {
            if raw.trim().is_empty() || rev_id.contains('/') || rev_id.contains('\\') || rev_id == "." || rev_id == ".." {
                return None;
            }
            let expected_name = format!("{rev_id}.sqlite3");
            let expected_path = canonical_revisions_dir.join(&expected_name);
            let p = PathBuf::from(raw.trim());
            if let Ok(meta) = fs::symlink_metadata(&p)
                && meta.file_type().is_symlink()
            {
                return None;
            }
            let resolved = if p.exists() {
                fs::canonicalize(&p).ok()?
            } else {
                p
            };
            if resolved != expected_path {
                return None;
            }
            Some(resolved)
        };

        for (rid, b, l, sp, bytes_copied) in &all_rows {
            let matches_target =
                b == &branch_name && (label_filter.is_empty() || label_filter.contains(l));
            if !matches_target || pinned_revs.contains(rid) {
                if matches_target {
                    kept_count += 1;
                }
                if let Some(rp) = canonical_or_raw(sp) {
                    retained_paths.insert(rp);
                }
                continue;
            }
            match safe_snapshot_path(sp, rid) {
                Some(safe_p) => provisional.push((rid.clone(), safe_p, *bytes_copied)),
                None => {
                    kept_count += 1;
                    if let Some(rp) = canonical_or_raw(sp) {
                        retained_paths.insert(rp);
                    }
                }
            }
        }

        let mut candidates: Vec<(String, PathBuf, u64)> = Vec::new();
        for (rid, safe_p, bytes_copied) in provisional {
            if retained_paths.contains(&safe_p) {
                kept_count += 1;
            } else {
                candidates.push((rid, safe_p, bytes_copied));
            }
        }

        if !dry_run && !candidates.is_empty() {
            for (rid, _, _) in &candidates {
                tx.execute(
                    "UPDATE revisions SET parent_rev_id = NULL WHERE parent_rev_id = ?1",
                    params![rid],
                )?;
                tx.execute("DELETE FROM revisions WHERE rev_id = ?1", params![rid])?;
            }
            tx.commit()?;
            let _ = cat.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
        } else {
            tx.rollback()?;
        }

        let mut reclaimed_bytes = 0u64;
        let mut pruned_rev_ids = Vec::with_capacity(candidates.len());
        let mut unlink_errors = Vec::new();

        for (rid, safe_p, bytes_copied) in candidates {
            pruned_rev_ids.push(rid.clone());
            // After a restore, two revisions have the same file, and only the last one of them gives its bytes back.
            let disk_size = fs::metadata(&safe_p).map_or(bytes_copied, |m| match names_of(&m) {
                0 | 1 => m.len(),
                names if dry_run => m.len() / names,
                _ => 0,
            });
            if dry_run {
                reclaimed_bytes = reclaimed_bytes.saturating_add(disk_size);
                continue;
            }
            match fs::remove_file(&safe_p) {
                Ok(()) => {
                    reclaimed_bytes = reclaimed_bytes.saturating_add(disk_size);
                    let _ = remove_sqlite_and_sidecars(&safe_p);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    let _ = remove_sqlite_and_sidecars(&safe_p);
                }
                Err(e) => {
                    unlink_errors.push(format!("{rid}: {e}"));
                }
            }
        }

        if !dry_run {
            self.sweep_orphan_tmp_files();
        }

        Ok(LocalPruneReport {
            branch: branch_name,
            keep,
            pruned_count: pruned_rev_ids.len(),
            kept_count,
            reclaimed_bytes,
            pruned_rev_ids,
            unlink_errors,
            dry_run,
        })
    }

    // -----------------------------------------------------------------------
    // First-Class Immutable Changesets (RFC §2, §4 — P0-01 + P1-05)
    // -----------------------------------------------------------------------

    /// Capture an immutable, content-addressed [`LocalChangesetRecord`] comparing `branch_name`
    /// against its common ancestor (`base_rev_override` or `fork_rev_id` on `target_branch`).
    ///
    /// Persists an immutable snapshot revision (`source_rev_id`) with streaming SHA-256 so later
    /// writes to `branch_name` can NEVER mutate the reviewed changeset!
    pub fn create_changeset(
        &self,
        branch_name: &str,
        target_branch: &str,
        base_rev_override: Option<&str>,
    ) -> Result<LocalChangesetRecord, VfsError> {
        self.create_changeset_with_binding(
            branch_name,
            target_branch,
            base_rev_override,
            ChangesetApplyMode::Reconcile,
            &LogicalMergeOptions::default(),
            None,
        )
    }

    /// Create an immutable, content-addressed [`LogicalChangeset`] whose SHA-256 digest
    /// cryptographically binds `target_branch`, live target state hash (`target_head_sha256`, only for `Exact`),
    /// `apply_mode` (`Exact` vs `Reconcile`), conflict `policy`, `granularity`, `allowed_tables`,
    /// `validate_sql`, and permitted `conflict_overrides` (P0-03).
    pub fn create_changeset_with_binding(
        &self,
        branch_name: &str,
        target_branch: &str,
        base_rev_override: Option<&str>,
        apply_mode: ChangesetApplyMode,
        bound_opts: &LogicalMergeOptions,
        allowed_tables: Option<BTreeSet<String>>,
    ) -> Result<LocalChangesetRecord, VfsError> {
        self.create_changeset_for(branch_name, target_branch, base_rev_override, apply_mode, bound_opts, allowed_tables, false)
    }

    /// `pr` merges from the reviewed revision and names what else has changed, a changeset only has rows.
    #[allow(clippy::too_many_arguments)]
    fn create_changeset_for(
        &self,
        branch_name: &str,
        target_branch: &str,
        base_rev_override: Option<&str>,
        apply_mode: ChangesetApplyMode,
        bound_opts: &LogicalMergeOptions,
        allowed_tables: Option<BTreeSet<String>>,
        pr: bool,
    ) -> Result<LocalChangesetRecord, VfsError> {
        self.retry_if_removed(|made| {
            self.try_create_changeset(
                branch_name,
                target_branch,
                base_rev_override,
                apply_mode,
                bound_opts,
                allowed_tables.clone(),
                pr,
                made,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn try_create_changeset(
        &self,
        branch_name: &str,
        target_branch: &str,
        base_rev_override: Option<&str>,
        apply_mode: ChangesetApplyMode,
        bound_opts: &LogicalMergeOptions,
        allowed_tables: Option<BTreeSet<String>>,
        pr: bool,
        made: &mut String,
    ) -> Result<LocalChangesetRecord, VfsError> {
        let cat = self.open_catalog()?;
        let (br_parent, br_fork_rev, br_created_at_ms): (Option<String>, Option<String>, i64) = cat
            .query_row(
                "SELECT parent_branch, fork_rev_id, created_at_ms FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
            .ok_or_else(|| {
                VfsError::S3(S3Error::NotFound(format!(
                    "local branch '{branch_name}' not found"
                )))
            })?;
        let target_head_rev_id: String = cat
            .query_row(
                "SELECT head_rev_id FROM branches WHERE name = ?1 AND status = 'active'",
                params![target_branch],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| {
                VfsError::S3(S3Error::NotFound(format!(
                    "local target branch '{target_branch}' not found"
                )))
            })?;
        drop(cat);

        let base_rev_id = match base_rev_override {
            Some(r) => r.to_string(),
            None => {
                if br_parent.as_deref() == Some(target_branch)
                    && let Some(fr) = br_fork_rev
                {
                    fr
                } else {
                    return Err(VfsError::S3(S3Error::Config(format!(
                        "cannot infer base revision for changeset '{branch_name}' -> '{target_branch}'"
                    ))));
                }
            }
        };
        let base_rev = self.get_revision(&base_rev_id)?;
        let id = format!("cs-{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
        let source_rev = self.checkpoint(branch_name, Some(&format!("changeset:{id}")))?;
        *made = source_rev.rev_id.clone();
        let base_path = PathBuf::from(&base_rev.snapshot_path);
        let source_path = PathBuf::from(&source_rev.snapshot_path);

        // Only `Exact` mode compares the target with what it was. The hash needs a copy of the whole database, so nobody else pays for it.
        let target_head_sha256 = match apply_mode {
            ChangesetApplyMode::Exact => state_hash(self.copy_of(target_branch)?.path())?,
            ChangesetApplyMode::Reconcile => {
                self.check_branch_file(&self.branch_path(target_branch)?)?;
                String::new()
            }
        };

        let c_base = Connection::open_with_flags(&base_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let c_src = Connection::open_with_flags(&source_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        if !pr {
            let target = open_existing(&self.branch_path(target_branch)?)?;
            read_one_state(&target)?;
            refuse_schema_changes(&c_base, &target, &c_src)?;
        }
        let dirty_scope = compute_changed_pages_scope(&c_base, &c_src);
        let mut cs = build_logical_changeset(
            &c_base,
            &c_src,
            &base_rev.rev_id,
            &source_rev.rev_id,
            &source_rev.sha256,
            dirty_scope.as_ref(),
        )?;
        // Enforce allowed_tables scope immediately at creation time as well as apply time!
        if let Some(ref allowed) = allowed_tables {
            verify_changeset_tables_within_scope(&cs, allowed)?;
        }
        cs.binding = Some(ChangesetApprovalBinding {
            target_branch: target_branch.to_string(),
            target_head_rev_id,
            target_head_sha256,
            apply_mode,
            policy: bound_opts.policy,
            granularity: bound_opts.granularity,
            allowed_tables,
            validator_sqls: bound_opts.validate_sql.clone(),
            conflict_overrides: bound_opts.conflict_overrides.clone(),
        });
        cs.changeset_sha256 = cs.compute_digest();
        let payload_json = serde_json::to_string(&cs)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        let now_ms = Utc::now().timestamp_millis();
        AT_PLACE_FOR_TEST.get()("changeset computed");

        let mut cat = self.open_catalog()?;
        let tx = cat.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Its base, its content and its name must all have come from one and the same branch.
        check_same_branch(&tx, branch_name, br_created_at_ms)?;
        let recorded = tx.execute(
            "INSERT INTO changesets (id, branch_name, target_branch, base_rev_id, source_rev_id, source_sha256, changeset_sha256, status, invertible, rows_inserted, rows_updated, rows_deleted, payload_json, created_at_ms, applied_at_ms)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, 'open', ?8, ?9, ?10, ?11, ?12, ?13, NULL
             WHERE EXISTS (SELECT 1 FROM revisions WHERE rev_id = ?4) AND EXISTS (SELECT 1 FROM revisions WHERE rev_id = ?5)",
            params![
                id,
                branch_name,
                target_branch,
                base_rev.rev_id,
                source_rev.rev_id,
                source_rev.sha256,
                cs.changeset_sha256,
                i64::from(cs.invertible),
                cs.rows_inserted as i64,
                cs.rows_updated as i64,
                cs.rows_deleted as i64,
                payload_json,
                now_ms
            ],
        )?;
        tx.commit()?;
        drop(cat);
        if recorded == 0 {
            return Err(revision_removed(&[&base_rev.rev_id, &source_rev.rev_id]));
        }

        self.record_audit(
            "local",
            "changeset",
            "create_changeset",
            target_branch,
            Some(&source_rev.rev_id),
            Some(&id),
            "allowed",
            Some(branch_name),
        );

        Ok(LocalChangesetRecord {
            id,
            branch_name: branch_name.to_string(),
            target_branch: target_branch.to_string(),
            base_rev_id: base_rev.rev_id,
            source_rev_id: source_rev.rev_id,
            source_sha256: source_rev.sha256,
            changeset_sha256: cs.changeset_sha256.clone(),
            status: "open".into(),
            status_from: CATALOG.into(),
            invertible: cs.invertible,
            rows_inserted: cs.rows_inserted,
            rows_updated: cs.rows_updated,
            rows_deleted: cs.rows_deleted,
            changeset: cs,
            created_at_ms: now_ms,
            created_at_iso: format_ts_iso(now_ms),
            applied_at_ms: None,
        })
    }

    /// The changeset, and whether it's live. The catalog only hears of that when `apply` is all done, so the live database is asked.
    /// Fails if that can't be read: then nobody knows. [`Self::inspect_changeset`] gives the rest of it all the same.
    pub fn get_changeset(&self, changeset_id: &str) -> Result<LocalChangesetRecord, VfsError> {
        let rec = self.inspect_changeset(changeset_id)?;
        if rec.status == UNKNOWN_STATUS {
            return Err(VfsError::S3(S3Error::PreconditionFailed(rec.status_from)));
        }
        Ok(rec)
    }

    /// As [`Self::get_changeset`]. If nobody knows whether it's live, the status is `unknown`, and `status_from` says why.
    pub fn inspect_changeset(&self, changeset_id: &str) -> Result<LocalChangesetRecord, VfsError> {
        let mut rec = self.stored_changeset(changeset_id)?;
        self.look_up(&mut rec, &mut Asked::within(PATIENCE))?;
        self.look_up_closed(std::slice::from_mut(&mut rec))?;
        Ok(rec)
    }

    /// Those that are closed were certainly not live then. Only a version before 0.9.0 that was at one at that very moment can have made it live
    /// since. That's one look at the live database for all of them, and it waits for nobody.
    fn look_up_closed(&self, records: &mut [LocalChangesetRecord]) -> Result<(), VfsError> {
        let mut closed: BTreeMap<String, Vec<&mut LocalChangesetRecord>> = BTreeMap::new();
        for rec in records.iter_mut().filter(|rec| rec.status == "closed") {
            closed.entry(rec.target_branch.clone()).or_default().push(rec);
        }
        if closed.is_empty() {
            return Ok(());
        }
        let prs: BTreeMap<String, String> = {
            let cat = self.open_catalog()?;
            let mut prs = cat.prepare("SELECT 'pr:' || id, changeset_id FROM data_prs WHERE changeset_id <> ''")?;
            prs.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<_, _>>()?
        };
        for (target, records) in closed {
            match self.all_marks(&target).map_err(reason) {
                Ok(marks) => {
                    let live: BTreeMap<&str, i64> = marks.iter().map(|(name, since)| (prs.get(name).unwrap_or(name).as_str(), *since)).collect();
                    for rec in records {
                        if let Some(since) = live.get(rec.id.as_str()) {
                            (rec.status, rec.status_from, rec.applied_at_ms) = ("applied".into(), LIVE.into(), Some(*since));
                        }
                    }
                }
                Err(why) => records.into_iter().for_each(|rec| rec.status_from = format!("{CATALOG}. The live database can't be asked: {why}")),
            }
        }
        Ok(())
    }

    /// Every change that ever went live in this target, and since when.
    fn all_marks(&self, target: &str) -> Result<Vec<(String, i64)>, VfsError> {
        let known: bool = self.open_catalog()?.query_row("SELECT EXISTS (SELECT 1 FROM branches WHERE name = ?1 AND status = 'active')", [target], |r| r.get(0))?;
        if !known {
            return Ok(Vec::new());
        }
        let conn = open_existing(&self.branch_file(target))?;
        conn.busy_timeout(Duration::ZERO)?;
        if !conn.query_row("SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = '_litebucket_applied_changesets')", [], |r| r.get(0))? {
            return Ok(Vec::new());
        }
        let mut marks = conn.prepare("SELECT changeset_id, applied_at_ms FROM _litebucket_applied_changesets")?;
        Ok(marks.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<_, _>>()?)
    }

    /// Puts the truth into a record from the catalog. What that calls applied needs no question, and [`Self::look_up_closed`] does the closed ones.
    fn look_up(&self, rec: &mut LocalChangesetRecord, asked: &mut Asked) -> Result<(), VfsError> {
        if rec.status == "applied" || rec.status == "closed" {
            return Ok(());
        }
        let known = self.is_live(&rec.id, None, &rec.target_branch, asked)?;
        match self.unless_another_database(known, rec, asked)? {
            Ok(Some(mark)) => (rec.status, rec.status_from, rec.applied_at_ms) = ("applied".into(), LIVE.into(), Some(mark.since)),
            // An `apply` can have ended in the meantime.
            Ok(None) => rec.status = self.open_catalog()?.query_row("SELECT status FROM changesets WHERE id = ?1", [&rec.id], |r| r.get(0))?,
            Err(why) => (rec.status, rec.status_from) = (UNKNOWN_STATUS.into(), nobody_knows(&rec.target_branch, &why)),
        }
        Ok(())
    }

    fn unless_another_database(&self, known: Known, rec: &LocalChangesetRecord, asked: &Asked) -> Result<Known, VfsError> {
        Ok(match known {
            Ok(None) if !self.is_the_same_database(rec, asked)? => Err("it has none of the tables of this change, so that may be another database".into()),
            known => known,
        })
    }

    /// Somebody can have put another database in the place of the target. That one has no mark of any change, and none of the tables of this one.
    /// But a migration can also have renamed those, or dropped them. Then all the others that were there before are still there.
    fn is_the_same_database(&self, rec: &LocalChangesetRecord, asked: &Asked) -> Result<bool, VfsError> {
        let Some(Ok(target)) = asked.targets.get(&rec.target_branch) else { return Ok(true) };
        let tables = |conn: &Connection| -> rusqlite::Result<BTreeSet<String>> {
            conn.prepare("SELECT lower(name) FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")?.query_map([], |r| r.get(0))?.collect()
        };
        let there = tables(target)?;
        // Those that the change makes itself aren't there yet.
        let new: BTreeSet<&str> = rec.changeset.tables_to_create.iter().map(|(name, _)| name.as_str()).collect();
        let changed: BTreeSet<String> = rec.changeset.table_changes.iter().map(|t| t.table.as_str()).filter(|t| !new.contains(t)).map(str::to_lowercase).collect();
        if changed.is_empty() || there.contains("_litebucket_applied_changesets") || !there.is_disjoint(&changed) {
            return Ok(true);
        }
        // The copy of the state before can have been cleared away.
        let before = self.get_revision(&rec.base_rev_id).and_then(|base| Ok(tables(&Connection::open_with_flags(base.snapshot_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?)?));
        let others: BTreeSet<String> = before.unwrap_or_default().difference(&changed).cloned().collect();
        Ok(!others.is_empty() && others.is_subset(&there))
    }

    /// Is this change live? `Err` says why nobody knows. A `pr` merges its changeset, so both have the same answer.
    ///
    /// The mark is in the live database since the same transaction as the change, so it's the truth. Without one, the change isn't live, but it
    /// can go live at any moment as long as an `apply` or a `pr merge` is running. One that was killed also counts until the system has let go of
    /// its lock: the disk can still be busy with its COMMIT. So that's waited for.
    fn is_live(&self, changeset_id: &str, pr_id: Option<&str>, target: &str, asked: &mut Asked) -> Result<Known, VfsError> {
        loop {
            // Before looking: one that ends after that has left its mark by then.
            let running = self.is_claimed(changeset_id, pr_id);
            let (names, begun) = self.names_of(changeset_id, pr_id)?;
            let mark = self.find_mark(target, &names, begun, asked)?;
            if matches!(mark, Ok(Some(_))) {
                return Ok(mark);
            }
            match running {
                Ok(true) if Instant::now() < asked.until => std::thread::sleep(Duration::from_millis(50)),
                Ok(true) => return Ok(Err("an `apply` or `pr merge` of it is still running".into())),
                Err(why) => return Ok(Err(format!("nobody can tell whether an `apply` of it is running, because its lock can't be opened ({why}). Ask as the user who has run it"))),
                Ok(false) => return Ok(mark),
            }
        }
    }

    fn say_that_it_is_live(&self, target: &str, names: &[String], copies: bool) {
        if !SAY_WHEN_LIVE.load(Ordering::Relaxed) {
            return;
        }
        let db = in_quotes(&self.main_path.display().to_string());
        let what_is_left = if copies { ". Only the copy of the database after it is still being written" } else { "" };
        let how_to_ask = match names.iter().find(|name| !name.starts_with("pr:")) {
            Some(id) => format!(". Ask at any time: litebucket changeset inspect {db} --id {id}"),
            // An old `pr` has no changeset.
            None if !names.is_empty() => format!(". Ask at any time: litebucket pr list {db}"),
            None => String::new(),
        };
        crate::vfs::say_on_stderr(&format!("It's live in '{target}'{what_is_left}{how_to_ask}"), Instant::now() + Duration::from_secs(1));
    }

    /// The names of a change in the live database, and whether anybody has begun to make it live. It has its own, and one of each `pr` for it.
    fn names_of(&self, changeset_id: &str, pr_id: Option<&str>) -> Result<(Vec<String>, bool), VfsError> {
        let cat = self.open_catalog()?;
        let begun: Option<bool> = cat.query_row("SELECT status <> 'open' FROM changesets WHERE id = ?1", [changeset_id], |r| r.get(0)).optional()?;
        let (mut names, mut begun) = (Vec::from_iter(begun.map(|_| changeset_id.to_string())), begun.unwrap_or(false));
        // An old `pr` has no changeset.
        let mut prs = cat.prepare("SELECT 'pr:' || id, status <> 'open' FROM data_prs WHERE id = ?2 OR changeset_id = ?1 AND ?1 <> ''")?;
        for pr in prs.query_map(params![changeset_id, pr_id], |r| Ok((r.get(0)?, r.get::<_, bool>(1)?)))? {
            let (name, has_begun) = pr?;
            names.push(name);
            begun |= has_begun;
        }
        Ok((names, begun))
    }

    fn claim_path(&self, changeset_id: &str, pr_id: Option<&str>) -> PathBuf {
        let name = if changeset_id.is_empty() { pr_id.unwrap_or_default() } else { changeset_id };
        self.catalog_dir.join(format!("apply-{}.lock", hex::encode(Sha256::digest(name))))
    }

    /// Is an `apply` or a `pr merge` of this change running? The system lets go of its lock when the process has really ended.
    fn is_claimed(&self, changeset_id: &str, pr_id: Option<&str>) -> Result<bool, String> {
        // raw open: a lock file.
        let claim = match File::open(self.claim_path(changeset_id, pr_id)) {
            Ok(claim) => claim,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.to_string()),
        };
        match claim.try_lock_shared() {
            Ok(()) => Ok(false),
            Err(std::fs::TryLockError::WouldBlock) => Ok(true),
            Err(std::fs::TryLockError::Error(e)) => Err(e.to_string()),
        }
    }

    /// The catalog and the target are separate SQLite transactions. Whoever makes a change live holds an OS claim through the final catalog
    /// update, so another caller cannot mistake a live writer in the COMMIT-to-catalog window for a crash. Process exit releases the lock,
    /// allowing genuine marker recovery.
    fn claim(&self, changeset_id: &str, pr_id: Option<&str>) -> Result<File, VfsError> {
        let claim = crate::disk_cache::open_private_file(&self.claim_path(changeset_id, pr_id), false, false).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        // Somebody who only asks holds it for a blink of an eye.
        let patience = Instant::now() + Duration::from_millis(500);
        while let Err(e) = claim.try_lock() {
            if Instant::now() > patience {
                let what = pr_id.map_or(format!("changeset '{changeset_id}'"), |pr| format!("Data PR '{pr}'"));
                return Err(VfsError::S3(S3Error::PreconditionFailed(format!("cannot claim {what}, because somebody else is making it live: {e}"))));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(claim)
    }

    /// Is it live before we begin? Whoever can't be asked can't be written to either.
    fn live_already(&self, target: &str, names: &[String]) -> Result<Option<Mark>, VfsError> {
        if names.is_empty() {
            return Ok(None);
        }
        let mark = self.find_mark(target, names, false, &mut Asked::within(APPLY_PATIENCE))?;
        mark.map_err(|why| VfsError::S3(S3Error::PreconditionFailed(nobody_knows(target, &why))))
    }

    /// The catalog hears that a change is live: its changeset, and each `pr` for it.
    fn note_live(&self, changeset_id: &str, pr_id: Option<&str>, at_ms: i64) -> Result<(), VfsError> {
        let mut cat = self.open_catalog()?;
        let cat = cat.transaction_with_behavior(TransactionBehavior::Immediate)?;
        cat.execute("UPDATE changesets SET status = 'applied', applied_at_ms = ?1 WHERE id = ?2 AND status <> 'applied'", params![at_ms, changeset_id])?;
        cat.execute(
            "UPDATE data_prs SET status = 'merged', merged_at_ms = ?1 WHERE status IN ('open', 'merging') AND (id = ?3 OR changeset_id = ?2 AND ?2 <> '')",
            params![at_ms, changeset_id, pr_id],
        )?;
        Ok(cat.commit()?)
    }

    /// The end of an `apply` or a `pr merge`: the catalog hears what is true now. If it can't, the error says that the change is live.
    fn note_the_end(&self, done: Result<LocalMergeReport, VfsError>, changeset_id: &str, pr_id: Option<&str>, target: &str) -> Result<LocalMergeReport, VfsError> {
        let noted = (|| match &done {
            Ok(report) if report.applied => self.note_live(changeset_id, pr_id, Utc::now().timestamp_millis()),
            _ => match self.find_mark(target, &self.names_of(changeset_id, pr_id)?.0, true, &mut Asked::within(APPLY_PATIENCE))? {
                // It went live, and something failed after that: its copy, on a full disk for example.
                Ok(Some(mark)) => self.note_live(changeset_id, pr_id, mark.since),
                // A conflict, or a validation that said no. It can be tried again.
                Ok(None) => {
                    let cat = self.open_catalog()?;
                    cat.execute("UPDATE changesets SET status = 'open' WHERE id = ?1 AND status = 'applying'", [changeset_id])?;
                    cat.execute("UPDATE data_prs SET status = 'open' WHERE status = 'merging' AND (id = ?2 OR changeset_id = ?1 AND ?1 <> '')", params![changeset_id, pr_id])?;
                    Ok(())
                }
                // Nobody knows. It stays as it is, and whoever asks looks again.
                Err(_) => Ok(()),
            },
        })();
        match (done, noted) {
            (Ok(report), Err(e)) if report.applied => Err(live_but("the change", target, "the catalog couldn't be told", e)),
            (done, _) => done,
        }
    }

    /// For whoever wants to try it or make it live.
    fn changeset_to_apply(&self, changeset_id: &str) -> Result<LocalChangesetRecord, VfsError> {
        let rec = self.stored_changeset(changeset_id)?;
        if rec.status == "closed" {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!("changeset '{changeset_id}' was closed, so it can't be applied any more. Create a new one"))));
        }
        Ok(rec)
    }

    /// As the catalog has it.
    fn stored_changeset(&self, changeset_id: &str) -> Result<LocalChangesetRecord, VfsError> {
        let cat = self.open_catalog()?;
        cat.query_row(
            "SELECT id, branch_name, target_branch, base_rev_id, source_rev_id, source_sha256, changeset_sha256, status, invertible, rows_inserted, rows_updated, rows_deleted, payload_json, created_at_ms, applied_at_ms
             FROM changesets WHERE id = ?1",
            params![changeset_id],
            map_changeset_row,
        )
        .optional()?
        .ok_or_else(|| {
            VfsError::S3(S3Error::NotFound(format!(
                "changeset '{changeset_id}' not found"
            )))
        })
    }

    /// The changesets, newest first, with the status that [`Self::inspect_changeset`] would give.
    pub fn list_changesets(
        &self,
        status_filter: Option<&str>,
    ) -> Result<Vec<LocalChangesetRecord>, VfsError> {
        Ok(self.list_changesets_and_unknown(status_filter)?.0)
    }

    /// The same, and those besides that aren't in the list, because nobody knows their status. They could belong there.
    pub fn list_changesets_and_unknown(&self, status_filter: Option<&str>) -> Result<(Vec<LocalChangesetRecord>, Vec<LocalChangesetRecord>), VfsError> {
        let cat = self.open_catalog()?;
        // What the catalog doesn't call applied can be, so the filter comes at the end.
        let mut stmt = cat.prepare(
            "SELECT id, branch_name, target_branch, base_rev_id, source_rev_id, source_sha256, changeset_sha256, status, invertible, rows_inserted, rows_updated, rows_deleted, payload_json, created_at_ms, applied_at_ms
             FROM changesets WHERE ?1 IS NULL OR status = ?1 OR status <> 'applied' ORDER BY created_at_ms DESC",
        )?;
        let mut all = stmt.query_map([status_filter], map_changeset_row)?.collect::<Result<Vec<_>, _>>()?;
        let mut asked = Asked::within(PATIENCE);
        for rec in &mut all {
            self.look_up(rec, &mut asked)?;
        }
        self.look_up_closed(&mut all)?;
        let (listed, others): (Vec<_>, Vec<_>) = all.into_iter().partition(|rec| status_filter.is_none_or(|wanted| rec.status == wanted));
        Ok((listed, others.into_iter().filter(|rec| rec.status == UNKNOWN_STATUS).collect()))
    }

    /// Looks for the mark with one of these `names` in the target.
    ///
    /// With `begun`, an `apply` can have been killed in the middle of its COMMIT. Then the change can be complete in the WAL although nobody
    /// sees it. It's lost with the next write, and live if there's none before all programs have ended. So nobody knows that either.
    fn find_mark(&self, target: &str, names: &[String], begun: bool, asked: &mut Asked) -> Result<Known, VfsError> {
        if !asked.targets.contains_key(target) {
            let known: bool = self.open_catalog()?.query_row("SELECT EXISTS (SELECT 1 FROM branches WHERE name = ?1 AND status = 'active')", [target], |r| r.get(0))?;
            if !known {
                // The branch was deleted, and the change with it.
                return Ok(Ok(None));
            }
            let path = self.branch_file(target);
            asked.targets.insert(target.into(), self.check_branch_file(&path).and_then(|()| open_existing(&path)).map_err(reason));
        }
        let path = self.branch_file(target);
        let left = asked.until.saturating_duration_since(Instant::now());
        let found = asked.targets[target].as_ref().map_err(String::clone).and_then(|conn| {
            let look = || -> Result<Known, VfsError> {
                conn.busy_timeout(left)?;
                let mark = look_for_mark(conn, names)?;
                if mark.is_none() && begun {
                    let encoding: String = conn.query_row("PRAGMA encoding", [], |r| r.get(0))?;
                    let names: Vec<Vec<u8>> = names.iter().map(|name| text_in(&encoding, name)).collect();
                    let counted = committed_wal_frames(&path)?;
                    if has_uncounted_commit(&wal_path_for(&path), counted, &names).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))? {
                        return Ok(Err("an `apply` or `pr merge` of it was stopped in the middle of its COMMIT. The next write to this database settles that".into()));
                    }
                }
                Ok(Ok(mark))
            };
            look().map_err(reason)
        });
        // Whoever can't be asked once isn't asked again for the next change.
        Ok(found.unwrap_or_else(|why| {
            asked.targets.insert(target.into(), Err(why.clone()));
            Err(why)
        }))
    }

    /// Evaluate a persisted changeset against `target_branch` on an **isolated ephemeral copy**
    /// (checking content digest, conflicts, `PRAGMA foreign_key_check`, and `validate_sql`)
    /// without ever mutating `target_branch`!
    pub fn validate_changeset(
        &self,
        changeset_id: &str,
        opts: &LogicalMergeOptions,
    ) -> Result<ChangesetValidationReport, VfsError> {
        let rec = self.changeset_to_apply(changeset_id)?;
        let digest_ok = rec.changeset.verify_digest()
            && rec.changeset.changeset_sha256 == rec.changeset_sha256;
        if !digest_ok {
            return Ok(ChangesetValidationReport {
                changeset_id: rec.id,
                target_branch: rec.target_branch,
                valid: false,
                digest_verified: false,
                foreign_keys_ok: false,
                invariants_ok: false,
                conflicts: Vec::new(),
                error: Some("changeset content digest mismatch".into()),
            });
        }
        let source_rev = self.get_revision(&rec.source_rev_id)?;
        let source_path = PathBuf::from(&source_rev.snapshot_path);
        let actual_src_sha = stream_sha256_file(&source_path)?;
        if actual_src_sha != rec.source_sha256 {
            return Ok(ChangesetValidationReport {
                changeset_id: rec.id,
                target_branch: rec.target_branch,
                valid: false,
                digest_verified: false,
                foreign_keys_ok: false,
                invariants_ok: false,
                conflicts: Vec::new(),
                error: Some("immutable source snapshot SHA-256 mismatch".into()),
            });
        }

        let target_path = self.branch_path(&rec.target_branch)?;
        let base_rev = self.get_revision(&rec.base_rev_id)?;

        // P0-03: Enforce bound approval contract consistently during validation AND apply!
        if let Err(e) = verify_opts_against_binding(&rec.changeset, &rec.target_branch, opts) {
            return Ok(ChangesetValidationReport {
                changeset_id: rec.id,
                target_branch: rec.target_branch,
                valid: false,
                digest_verified: true,
                foreign_keys_ok: false,
                invariants_ok: false,
                conflicts: Vec::new(),
                error: Some(e.to_string()),
            });
        }

        let sim_target = wip_copy_in(&self.revisions_dir())?;
        self.capture_branch_snapshot(&target_path, sim_target.path(), false)?;

        if let Some(ref binding) = rec.changeset.binding
            && binding.apply_mode == ChangesetApplyMode::Exact
        {
            let actual_tgt_sha = hash_as(&binding.target_head_sha256, sim_target.path())?;
            if actual_tgt_sha != binding.target_head_sha256 {
                let err_msg = self.not_exactly_as_it_was(&rec.target_branch, &rec.branch_name);
                return Ok(ChangesetValidationReport {
                    changeset_id: rec.id,
                    target_branch: rec.target_branch,
                    valid: false,
                    digest_verified: true,
                    foreign_keys_ok: true,
                    invariants_ok: true,
                    conflicts: Vec::new(),
                    error: Some(err_msg),
                });
            }
        }

        let base_snap_path = PathBuf::from(&base_rev.snapshot_path);
        let c_base = Connection::open_with_flags(&base_snap_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let c_src = Connection::open_with_flags(&source_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let c_sim = open_existing(sim_target.path())?;
        let mut val_opts = opts.clone();
        if val_opts.dirty_tables_hint.is_none()
            && let Some(scope) = compute_changed_pages_scope(&c_base, &c_src)
        {
            val_opts.dirty_tables_hint = Some(scope.dirty_tables);
            val_opts.dirty_row_scopes_hint = Some(scope.row_scopes);
        }
        let both_sides = read_what_differs(&c_base, &c_src, val_opts.dirty_tables_hint.as_ref(), val_opts.dirty_row_scopes_hint.as_ref())?;
        let plan = plan_three_way_merge_inner(&c_base, &c_sim, &c_src, &val_opts, true, Some(both_sides))?;
        if plan.has_schema_conflict || plan.has_unresolved_conflict {
            return Ok(ChangesetValidationReport {
                changeset_id: rec.id,
                target_branch: rec.target_branch,
                valid: false,
                digest_verified: true,
                foreign_keys_ok: true,
                invariants_ok: true,
                conflicts: plan.conflicts,
                error: Some("unresolved merge conflicts against current target".into()),
            });
        }

        only_write_the_plan(&c_sim)?;
        c_sim.execute_batch("BEGIN IMMEDIATE;")?;
        let res = apply_merge_plan_body_and_validate(&c_sim, &plan, &opts.validate_sql);
        let _ = c_sim.execute_batch("ROLLBACK;");

        match res {
            Ok(()) => Ok(ChangesetValidationReport {
                changeset_id: rec.id,
                target_branch: rec.target_branch,
                valid: true,
                digest_verified: true,
                foreign_keys_ok: true,
                invariants_ok: true,
                conflicts: plan.conflicts,
                error: None,
            }),
            Err(e) => {
                let msg = e.to_string();
                let fk_err = msg.contains("foreign key");
                Ok(ChangesetValidationReport {
                    changeset_id: rec.id,
                    target_branch: rec.target_branch,
                    valid: false,
                    digest_verified: true,
                    foreign_keys_ok: !fk_err,
                    invariants_ok: fk_err,
                    conflicts: plan.conflicts,
                    error: Some(msg),
                })
            }
        }
    }

    /// Close a changeset that isn't meant to go live any more, and each `pr` for it. Nobody can apply or merge it then. Its copies of the
    /// database go, except for those that a branch or another changeset still needs, and for checkpoints of the user's own.
    ///
    /// One that is live stays `applied`, and it's an error. So is one that could be live.
    pub fn close_changeset(&self, changeset_id: &str) -> Result<ChangesetCloseReport, VfsError> {
        self.stored_changeset(changeset_id)?;
        let _claim = self.claim(changeset_id, None)?;
        let rec = self.stored_changeset(changeset_id)?;
        let is_live = || VfsError::S3(S3Error::PreconditionFailed(format!("changeset '{changeset_id}' went live in '{}', so it can't be closed. It's `applied`, and `revert` needs its copies", rec.target_branch)));
        if rec.status == "applied" {
            return Err(is_live());
        }
        // One that is closed already may have copies that nobody else needs any more.
        let mut was_begun = false;
        if rec.status != "closed" {
            let (names, mut asked);
            (names, was_begun) = self.names_of(changeset_id, None)?;
            asked = Asked::within(APPLY_PATIENCE);
            let known = self.find_mark(&rec.target_branch, &names, false, &mut asked)?;
            let mut known = self.unless_another_database(known, &rec, &asked)?;
            // If its branch was deleted, there's nobody to ask.
            if matches!(known, Ok(None)) && let Some(Ok(target)) = asked.targets.get(&rec.target_branch) {
                known = look_for_the_last_time(target, &names).map_err(|e| e.to_string());
            }
            match known {
                Ok(None) => {}
                Ok(Some(mark)) => {
                    self.note_live(changeset_id, None, mark.since)?;
                    return Err(is_live());
                }
                Err(why) => return Err(VfsError::S3(S3Error::PreconditionFailed(nobody_knows(&rec.target_branch, &why)))),
            }
        }

        let own = params![rec.base_rev_id, rec.source_rev_id];
        let mut cat = self.open_catalog()?;
        let cat = cat.transaction_with_behavior(TransactionBehavior::Immediate)?;
        cat.execute("UPDATE changesets SET status = 'closed' WHERE id = ?1", [changeset_id])?;
        cat.execute("UPDATE data_prs SET status = 'closed' WHERE changeset_id = ?1 AND status IN ('open', 'merging')", [changeset_id])?;
        // An applied changeset needs its copies for a `revert`.
        let removed_rev_ids = cat
            .prepare(
                "SELECT rev_id FROM revisions WHERE rev_id IN (?1, ?2) AND (label LIKE 'fork:%' OR label LIKE 'review:%' OR label LIKE 'changeset:%')
                 AND NOT EXISTS (SELECT 1 FROM branches WHERE status = 'active' AND rev_id IN (head_rev_id, fork_rev_id))
                 AND NOT EXISTS (SELECT 1 FROM changesets WHERE status <> 'closed' AND rev_id IN (base_rev_id, source_rev_id))
                 AND NOT EXISTS (SELECT 1 FROM data_prs WHERE status <> 'closed' AND rev_id IN (base_rev_id, reviewed_rev_id))",
            )?
            .query_map(own, |r| r.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        for rev_id in &removed_rev_ids {
            cat.execute("DELETE FROM revisions WHERE rev_id = ?1", [rev_id])?;
        }
        let kept_rev_ids = cat.prepare("SELECT rev_id FROM revisions WHERE rev_id IN (?1, ?2)")?.query_map(own, |r| r.get(0))?.collect::<Result<_, _>>()?;
        cat.commit()?;
        self.record_audit("local", "changeset", "close_changeset", &rec.target_branch, None, Some(changeset_id), "allowed", None);

        // Only now, as in `gc_branches`.
        let mut reclaimed_bytes = 0;
        for rev_id in &removed_rev_ids {
            let file = self.revision_file(rev_id);
            let size = fs::metadata(&file).map_or(0, |m| m.len());
            match fs::remove_file(&file) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(VfsError::S3(S3Error::Config(format!("changeset '{changeset_id}' is closed. Only its copy '{}' couldn't be removed: {e}", file.display()))));
                }
                _ => reclaimed_bytes += size,
            }
        }
        Ok(ChangesetCloseReport { changeset_id: changeset_id.into(), status: "closed".into(), was_begun, reclaimed_bytes, removed_rev_ids, kept_rev_ids })
    }

    /// Produce the logical inverse of a persisted changeset (for selective logical undo / revert).
    pub fn invert_changeset(&self, changeset_id: &str) -> Result<LogicalChangeset, VfsError> {
        let rec = self.stored_changeset(changeset_id)?;
        invert_logical_changeset(&rec.changeset)
    }

    /// Apply an immutable, reviewed changeset directly from its verified immutable snapshot
    /// (`source_rev_id`), NEVER re-reading the mutable branch!
    ///
    /// Guarantees (P0-01):
    /// - Verifies `changeset.verify_digest()` and streaming `stream_sha256_file(&source_snap) == source_sha256`.
    /// - Atomically claims the changeset (`open -> applying`) so concurrent callers CANNOT apply twice.
    /// - Writes `_litebucket_applied_changesets(changeset_id)` inside the SAME `BEGIN IMMEDIATE`
    ///   transaction as the merged rows so crash recovery between target `COMMIT` and catalog
    ///   `'applied'` update is 100% idempotent!
    pub fn apply_changeset(
        &self,
        changeset_id: &str,
        opts: &LogicalMergeOptions,
    ) -> Result<LocalMergeReport, VfsError> {
        self.apply_changeset_with_hooks(changeset_id, opts, &MergeBarrierHooks::default())
    }

    /// The same, but without storing the target as a revision afterwards. That copy takes most of the time and the space. Without it,
    /// `new_target_rev_id` is `None`, and nobody can go back to the moment right after this change.
    pub fn apply_changeset_without_copy(&self, changeset_id: &str, opts: &LogicalMergeOptions) -> Result<LocalMergeReport, VfsError> {
        self.apply_changeset_inner(changeset_id, opts, &MergeBarrierHooks::default(), false)
    }

    /// Apply a changeset directly using its own cryptographically bound [`ChangesetApprovalBinding`]
    /// (`policy`, `granularity`, `validator_sqls`, `conflict_overrides`, and `apply_mode`).
    pub fn apply_changeset_bound(
        &self,
        changeset_id: &str,
        dry_run: bool,
    ) -> Result<LocalMergeReport, VfsError> {
        self.apply_changeset(changeset_id, &self.bound_options(changeset_id, dry_run)?)
    }

    /// The options that a changeset is bound to.
    pub fn bound_options(&self, changeset_id: &str, dry_run: bool) -> Result<LogicalMergeOptions, VfsError> {
        let rec = self.stored_changeset(changeset_id)?;
        Ok(match rec.changeset.binding {
            Some(ref b) => LogicalMergeOptions {
                policy: b.policy,
                granularity: b.granularity,
                dry_run,
                conflict_overrides: b.conflict_overrides.clone(),
                validate_sql: b.validator_sqls.clone(),
                dirty_tables_hint: None,
                dirty_row_scopes_hint: None,
            },
            None => LogicalMergeOptions {
                dry_run,
                ..Default::default()
            },
        })
    }

    pub fn apply_changeset_with_hooks(
        &self,
        changeset_id: &str,
        opts: &LogicalMergeOptions,
        hooks: &MergeBarrierHooks<'_>,
    ) -> Result<LocalMergeReport, VfsError> {
        self.apply_changeset_inner(changeset_id, opts, hooks, true)
    }

    fn apply_changeset_inner(
        &self,
        changeset_id: &str,
        opts: &LogicalMergeOptions,
        hooks: &MergeBarrierHooks<'_>,
        copy_after: bool,
    ) -> Result<LocalMergeReport, VfsError> {
        let rec = self.changeset_to_apply(changeset_id)?;
        if !rec.changeset.verify_digest()
            || rec.changeset.changeset_sha256 != rec.changeset_sha256
        {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "changeset '{changeset_id}' digest verification failed"
            ))));
        }
        // P0-03: Enforce immutable approval binding (policy, granularity, validators, overrides,
        // allowed_tables, and Exact vs Reconcile mode) BEFORE claiming or mutating target!
        verify_opts_against_binding(&rec.changeset, &rec.target_branch, opts)?;

        let exact_target_sha: Option<String> = rec.changeset.binding.as_ref().and_then(|b| {
            if b.apply_mode == ChangesetApplyMode::Exact {
                Some(b.target_head_sha256.clone())
            } else {
                None
            }
        });

        let (mut _claim, mut status, mut names) = (None, String::new(), Vec::new());
        if !opts.dry_run {
            _claim = Some(self.claim(changeset_id, None)?);
            status = self.open_catalog()?.query_row(
                "SELECT status FROM changesets WHERE id = ?1",
                [changeset_id],
                |row| row.get(0),
            )?;
            if status == "applied" {
                return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                    "changeset '{changeset_id}' is already applied"
                ))));
            }
            if status != "open" && status != "applying" {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "changeset '{changeset_id}' has status '{status}' (expected 'open')"
                ))));
            }
            names = self.names_of(changeset_id, None)?.0;
            // An earlier one was stopped after the change went live, or a `pr merge` has done it. Nothing of what follows is needed then: the
            // copies can be gone, and in `exact` mode the target is another one, because of this very change.
            if let Some(mark) = self.live_already(&rec.target_branch, &names)? {
                self.note_live(changeset_id, None, mark.since)?;
                return Ok(recovered(&rec.branch_name, &rec.target_branch, &rec.base_rev_id, opts, mark.rev));
            }
        }

        let source_rev = self.get_revision(&rec.source_rev_id)?;
        let source_path = PathBuf::from(&source_rev.snapshot_path);
        let actual_src_sha = stream_sha256_file(&source_path)?;
        if actual_src_sha != rec.source_sha256 {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "changeset '{changeset_id}' immutable snapshot tampered or corrupted (expected {}, got {})",
                rec.source_sha256, actual_src_sha
            ))));
        }

        // One that an older version has stored, or that a `pr` has made.
        let base_rev = self.get_revision(&rec.base_rev_id)?;
        let read = |path: &str| Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY);
        let target = open_existing(&self.branch_path(&rec.target_branch)?)?;
        read_one_state(&target)?;
        refuse_schema_changes(&read(&base_rev.snapshot_path)?, &target, &read(&source_rev.snapshot_path)?)?;
        drop(target);

        if !opts.dry_run && status == "open" {
            self.open_catalog()?.execute("UPDATE changesets SET status = 'applying' WHERE id = ?1 AND status = 'open'", params![changeset_id])?;
        }

        let res = self.merge_from_snapshot_inner(
            &rec.branch_name,
            &source_path,
            &rec.target_branch,
            &rec.base_rev_id,
            opts,
            &names,
            exact_target_sha.as_deref(),
            hooks,
            &|| Ok(()),
            copy_after,
        );
        if opts.dry_run { res } else { self.note_the_end(res, changeset_id, None, &rec.target_branch) }
    }

    // -----------------------------------------------------------------------
    // Data Pull Requests (Workflow Adapter built on Immutable Changesets — P0-01)
    // -----------------------------------------------------------------------

    /// Create a **Data Pull Request** capturing an immutable reviewed snapshot revision +
    /// content-addressed [`LogicalChangeset`] + streaming SHA-256 digest.
    pub fn create_pr(
        &self,
        branch_name: &str,
        target_branch: &str,
        title: &str,
        author: &str,
    ) -> Result<DataPullRequest, VfsError> {
        self.create_pr_with_policy(
            branch_name,
            target_branch,
            title,
            author,
            &LogicalMergeOptions::default(),
        )
    }

    /// Create a Data Pull Request explicitly binding `policy`, `granularity`, and `validate_sql`
    /// alongside the immutable reviewed snapshot and changeset (P0-01).
    pub fn create_pr_with_policy(
        &self,
        branch_name: &str,
        target_branch: &str,
        title: &str,
        author: &str,
        bound_opts: &LogicalMergeOptions,
    ) -> Result<DataPullRequest, VfsError> {
        // Only for show. First, so that nothing is left behind if it fails.
        let diff = self.diff(target_branch, branch_name, true, true, 50)?;
        let cs_rec =
            self.create_changeset_for(branch_name, target_branch, None, ChangesetApplyMode::Reconcile, bound_opts, None, true)?;
        let id = format!("pr-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let now_ms = Utc::now().timestamp_millis();
        let summary_val = serde_json::to_value(&diff).unwrap_or_else(|_| serde_json::json!({}));
        let summary_json = summary_val.to_string();
        let policy_str = bound_opts.policy.as_str().to_string();
        let gran_str = bound_opts.granularity.as_str().to_string();
        let validate_json = serde_json::to_string(&bound_opts.validate_sql)
            .unwrap_or_else(|_| "[]".into());

        let cat = self.open_catalog()?;
        cat.execute(
            "INSERT INTO data_prs (id, title, author, branch_name, target_branch, base_rev_id, reviewed_rev_id, changeset_id, expected_branch_fingerprint, policy, granularity, validate_sql_json, status, diff_summary_json, review_note, created_at_ms, merged_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 'open', ?13, NULL, ?14, NULL)",
            params![
                id,
                title,
                author,
                branch_name,
                target_branch,
                cs_rec.base_rev_id,
                cs_rec.source_rev_id,
                cs_rec.id,
                cs_rec.source_sha256,
                policy_str,
                gran_str,
                validate_json,
                summary_json,
                now_ms
            ],
        )?;
        drop(cat);

        self.record_audit(
            author,
            "pr",
            "create_pr",
            target_branch,
            Some(&cs_rec.source_rev_id),
            Some(&cs_rec.id),
            "allowed",
            Some(&id),
        );

        Ok(DataPullRequest {
            id,
            title: title.to_string(),
            author: author.to_string(),
            branch_name: branch_name.to_string(),
            target_branch: target_branch.to_string(),
            base_rev_id: cs_rec.base_rev_id,
            reviewed_rev_id: cs_rec.source_rev_id,
            changeset_id: cs_rec.id,
            expected_branch_fingerprint: cs_rec.source_sha256,
            policy: policy_str,
            granularity: gran_str,
            validate_sql: bound_opts.validate_sql.clone(),
            status: "open".into(),
            status_from: CATALOG.into(),
            diff_summary: summary_val,
            review_note: None,
            created_at_ms: now_ms,
            created_at_iso: format_ts_iso(now_ms),
            merged_at_ms: None,
        })
    }

    /// The Data PRs, newest first. One that is live is `merged`, also if the catalog doesn't know yet: see [`Self::inspect_changeset`].
    pub fn list_prs(&self, status_filter: Option<&str>) -> Result<Vec<DataPullRequest>, VfsError> {
        Ok(self.list_prs_and_unknown(status_filter)?.0)
    }

    /// The same, and those besides that aren't in the list, because nobody knows their status. They could belong there.
    pub fn list_prs_and_unknown(&self, status_filter: Option<&str>) -> Result<(Vec<DataPullRequest>, Vec<DataPullRequest>), VfsError> {
        let (mut all, mut asked) = (self.stored_prs()?, Asked::within(PATIENCE));
        for pr in all.iter_mut().filter(|pr| pr.status == "open" || pr.status == "merging") {
            match self.is_live(&pr.changeset_id, Some(&pr.id), &pr.target_branch, &mut asked)? {
                Ok(Some(mark)) => (pr.status, pr.status_from, pr.merged_at_ms) = ("merged".into(), LIVE.into(), Some(mark.since)),
                Ok(None) => pr.status = self.open_catalog()?.query_row("SELECT status FROM data_prs WHERE id = ?1", [&pr.id], |r| r.get(0))?,
                Err(why) => (pr.status, pr.status_from) = (UNKNOWN_STATUS.into(), nobody_knows(&pr.target_branch, &why)),
            }
        }
        let (listed, others): (Vec<_>, Vec<_>) = all.into_iter().partition(|pr| status_filter.is_none_or(|wanted| pr.status == wanted));
        Ok((listed, others.into_iter().filter(|pr| pr.status == UNKNOWN_STATUS).collect()))
    }

    /// As the catalog has them.
    fn stored_prs(&self) -> Result<Vec<DataPullRequest>, VfsError> {
        let cat = self.open_catalog()?;
        let sql = "SELECT id, title, author, branch_name, target_branch, base_rev_id, COALESCE(reviewed_rev_id, ''), COALESCE(changeset_id, ''), expected_branch_fingerprint, COALESCE(policy, 'fail'), COALESCE(granularity, 'column'), COALESCE(validate_sql_json, '[]'), status, diff_summary_json, review_note, created_at_ms, merged_at_ms
             FROM data_prs ORDER BY created_at_ms DESC";
        let mut stmt = cat.prepare(sql)?;
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<DataPullRequest> {
            let val_str: String = r.get(11)?;
            let diff_str: String = r.get(13)?;
            let ts: i64 = r.get(15)?;
            Ok(DataPullRequest {
                id: r.get(0)?,
                title: r.get(1)?,
                author: r.get(2)?,
                branch_name: r.get(3)?,
                target_branch: r.get(4)?,
                base_rev_id: r.get(5)?,
                reviewed_rev_id: r.get(6)?,
                changeset_id: r.get(7)?,
                expected_branch_fingerprint: r.get(8)?,
                policy: r.get(9)?,
                granularity: r.get(10)?,
                validate_sql: serde_json::from_str(&val_str).unwrap_or_default(),
                status: r.get(12)?,
                status_from: CATALOG.into(),
                diff_summary: serde_json::from_str(&diff_str)
                    .unwrap_or_else(|_| serde_json::json!({})),
                review_note: r.get(14)?,
                created_at_ms: ts,
                created_at_iso: format_ts_iso(ts),
                merged_at_ms: r.get(16)?,
            })
        };
        Ok(stmt.query_map([], map_row)?.collect::<Result<_, _>>()?)
    }

    /// Merge an open Data Pull Request (P0-01 hardened):
    /// 1. Checks live branch fingerprint (failing closed if unreviewed edits landed before merge).
    /// 2. Atomically claims PR (`open -> merging`) so concurrent `merge_pr` calls CANNOT apply twice.
    /// 3. Merges **directly from the immutable `reviewed_rev_id` snapshot** (verified via streaming
    ///    SHA-256), NEVER recapturing the mutable branch — so even a writer mutating the branch
    ///    *after* step 1 can NEVER inject unapproved rows into `target`!
    /// 4. Records in-target idempotency markers (`pr:<id>` and its changeset's id) inside the same `BEGIN IMMEDIATE`
    ///    transaction for crash-safe recovery between target commit and catalog status update. If one of them is there
    ///    already, also from `changeset apply`, nothing is done twice.
    pub fn merge_pr(
        &self,
        pr_id: &str,
        opts: &LogicalMergeOptions,
        shred_after: bool,
    ) -> Result<LocalMergeReport, VfsError> {
        self.merge_pr_with_hook(pr_id, opts, shred_after, None)
    }

    /// Same as [`Self::merge_pr`], with an optional deterministic hook fired immediately AFTER
    /// checking the live branch fingerprint and BEFORE merging (used by P0-01 barrier tests to
    /// prove unapproved concurrent writes to the branch NEVER reach `target`!).
    pub fn merge_pr_with_hook(
        &self,
        pr_id: &str,
        opts: &LogicalMergeOptions,
        shred_after: bool,
        after_fingerprint_check_hook: Option<&dyn Fn()>,
    ) -> Result<LocalMergeReport, VfsError> {
        let stored = || -> Result<DataPullRequest, VfsError> {
            self.stored_prs()?.into_iter().find(|p| p.id == pr_id).ok_or_else(|| VfsError::S3(S3Error::NotFound(format!("Data PR '{pr_id}' not found"))))
        };
        let mut pr = stored()?;
        let mut _claim = None;
        if !opts.dry_run {
            _claim = Some(self.claim(&pr.changeset_id, Some(pr_id))?);
            // Somebody can have merged it until now.
            pr = stored()?;
        }
        if pr.status != "open" && pr.status != "merging" {
            return Err(VfsError::S3(S3Error::Config(format!(
                "Data PR '{pr_id}' is '{}' (expected 'open')",
                pr.status
            ))));
        }

        let is_merged = |report: &LocalMergeReport| {
            if shred_after {
                let _ = self.shred_branch(&pr.branch_name);
            }
            self.record_audit(
                &pr.author,
                "pr",
                "merge_pr",
                &pr.target_branch,
                report.new_target_rev_id.as_deref(),
                Some(&pr.changeset_id),
                "allowed",
                Some(pr_id),
            );
        };
        // As in `apply_changeset`: an earlier one was stopped after the change went live, or somebody has applied its changeset.
        let names = if opts.dry_run { Vec::new() } else { self.names_of(&pr.changeset_id, Some(pr_id))?.0 };
        if let Some(mark) = self.live_already(&pr.target_branch, &names)? {
            self.note_live(&pr.changeset_id, Some(pr_id), mark.since)?;
            let report = recovered(&pr.branch_name, &pr.target_branch, &pr.base_rev_id, opts, mark.rev);
            is_merged(&report);
            return Ok(report);
        }

        // Reject if live branch was already modified after review (only for fresh 'open' PRs).
        if pr.status == "open" {
            let live = self.copy_of(&pr.branch_name)?;
            let live_fp = stream_sha256_file(live.path())?;
            // The same state can have been copied in another way.
            if live_fp != pr.expected_branch_fingerprint
                && !pr.reviewed_rev_id.is_empty()
                && state_hash(live.path())? != state_hash(&self.revision_file(&pr.reviewed_rev_id))?
            {
                return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                    "the branch '{}' isn't what was reviewed in '{pr_id}': it was modified after review, or the reviewed copy lacks something. Look at the changes again and create a new one, with the options that it had: litebucket pr create {} --from {}{} --title {}",
                    pr.branch_name, quoted_path(&self.main_path), in_quotes(&pr.branch_name), to_target(&pr.target_branch), in_quotes(&pr.title)
                ))));
            }
        }

        if let Some(hook) = after_fingerprint_check_hook {
            hook();
        }

        // Resolve immutable reviewed snapshot and verify its streaming SHA-256 digest!
        let reviewed_rev = self.get_revision(&pr.reviewed_rev_id)?;
        let reviewed_snap_path = PathBuf::from(&reviewed_rev.snapshot_path);
        let actual_snap_sha = stream_sha256_file(&reviewed_snap_path)?;
        if actual_snap_sha != pr.expected_branch_fingerprint {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "Data PR '{pr_id}' immutable reviewed snapshot digest mismatch (expected {}, got {})",
                pr.expected_branch_fingerprint, actual_snap_sha
            ))));
        }

        // Enforce bound validators from PR creation in addition to any caller-supplied validators.
        let mut effective_opts = opts.clone();
        for v in &pr.validate_sql {
            if !effective_opts.validate_sql.contains(v) {
                effective_opts.validate_sql.push(v.clone());
            }
        }

        if !opts.dry_run && pr.status == "open" {
            let cat = self.open_catalog()?;
            let claimed = cat.execute(
                "UPDATE data_prs SET status = 'merging' WHERE id = ?1 AND status = 'open'",
                params![pr_id],
            )?;
            if claimed == 0 {
                return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                    "Data PR '{pr_id}' is already claimed by a concurrent merge"
                ))));
            }
        }

        let res = self.merge_from_snapshot_inner(
            &pr.branch_name,
            &reviewed_snap_path,
            &pr.target_branch,
            &pr.base_rev_id,
            &effective_opts,
            &names,
            None,
            &MergeBarrierHooks::default(),
            &|| Ok(()),
            true,
        );
        if opts.dry_run {
            return res;
        }
        let report = self.note_the_end(res, &pr.changeset_id, Some(pr_id), &pr.target_branch)?;
        if report.applied {
            is_merged(&report);
        }
        Ok(report)
    }

    fn is_private_branch_path(&self, path: &Path) -> bool {
        path != self.main_path && path.starts_with(&self.catalog_dir)
    }

    fn capture_branch_snapshot(
        &self,
        src: &Path,
        dst: &Path,
        durable: bool,
    ) -> Result<(SnapshotStrategy, u64), VfsError> {
        self.check_branch_file(src)?;
        capture_consistent_snapshot_inner(src, dst, durable, self.is_private_branch_path(src))
    }

    /// Fail if a branch has lost its file, or if the file has zero bytes although the branch was
    /// forked from a database with content. SQLite takes both for an empty database, and a merge of
    /// that would drop every table of the target. Dropping all tables on purpose never looks like
    /// this: SQLite keeps at least one page.
    fn check_branch_file(&self, path: &Path) -> Result<(), VfsError> {
        if file_is_missing(path) {
            return Err(missing_file_error(path));
        }
        if !path.starts_with(self.branches_dir()) || fs::metadata(path).is_ok_and(|m| m.len() > 0) {
            return Ok(());
        }
        let fork: Option<Option<String>> = self
            .open_catalog()?
            .query_row(
                "SELECT fork_rev_id FROM branches WHERE name = ?1 AND status = 'active'",
                params![path.file_stem().and_then(|name| name.to_str())],
                |r| r.get(0),
            )
            .optional()?;
        if fork.flatten().is_some_and(|rev| fs::metadata(self.revision_file(&rev)).is_ok_and(|m| m.len() == 0)) {
            return Ok(()); // a branch of a database that was still empty
        }
        Err(VfsError::S3(S3Error::PreconditionFailed(format!(
            "branch file '{}' has zero bytes: its content is gone",
            path.display()
        ))))
    }

    /// An older version hashed every byte, and where it cloned the file and we can't, that hash never fits. Nobody can tell that from a change.
    fn not_exactly_as_it_was(&self, target: &str, branch: &str) -> String {
        format!(
            "renewed approval required: '{target}' isn't exactly as it was when this changeset was made. Somebody has written since, or an older version of LiteBucket made it. Look at the changes again and create a new one, with the options that it had: litebucket changeset create {} --from {}{} --mode exact",
            quoted_path(&self.main_path), in_quotes(branch), to_target(target)
        )
    }

    fn copy_of(&self, branch_name: &str) -> Result<WipCopy, VfsError> {
        let p = self.branch_path(branch_name)?;
        let snap = wip_copy_in(&self.revisions_dir())?;
        self.capture_branch_snapshot(&p, snap.path(), false)?;
        AT_PLACE_FOR_TEST.get()("target copied");
        Ok(snap)
    }

    // -----------------------------------------------------------------------
    // Verified Backup, Read-Only Historical Query, Selective Recovery & Revert (P1-07)
    // -----------------------------------------------------------------------

    /// Verify integrity (`PRAGMA integrity_check`), foreign keys (`PRAGMA foreign_key_check`),
    /// and streaming SHA-256 digest of either a branch name (`"main"`, etc.) or an immutable
    /// `rev_id`. Never mutates the inspected file!
    pub fn verify(&self, target_or_rev: &str) -> Result<LocalVerifyReport, VfsError> {
        let t0 = Instant::now();
        let (path, expected_sha, rev_created_ms) = if let Ok(rev) = self.get_revision(target_or_rev)
        {
            (
                PathBuf::from(rev.snapshot_path),
                if rev.sha256.is_empty() {
                    None
                } else {
                    Some(rev.sha256)
                },
                Some(rev.created_at_ms),
            )
        } else {
            let p = self.branch_path(target_or_rev)?;
            (p, None, None)
        };

        if !path.exists() {
            return Err(VfsError::S3(S3Error::NotFound(format!(
                "verify target '{}' file '{}' not found",
                target_or_rev,
                path.display()
            ))));
        }

        // Snapshot live branches ephemerally so we never hold locks or miss WAL frames; read
        // immutable revisions directly read-only!
        let copy;
        let inspect_path = if rev_created_ms.is_none() {
            copy = wip_copy_in(&self.revisions_dir())?;
            self.capture_branch_snapshot(&path, copy.path(), false)?;
            copy.path()
        } else {
            path.as_path()
        };

        let size_bytes = fs::metadata(inspect_path).map(|m| m.len()).unwrap_or(0);
        let merkle_sidecar = self
            .revisions_dir()
            .join(format!("{target_or_rev}.merkle.json"));
        let sha256 = if merkle_sidecar.exists() {
            PageMerkleIndex::compute_full(inspect_path)?.0.root_sha256
        } else {
            stream_sha256_file(inspect_path)?
        };
        let digest_matches = expected_sha
            .as_deref()
            .map(|exp| exp == sha256)
            .unwrap_or(true);

        let mut conn =
            Connection::open_with_flags(inspect_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        read_large_pieces(&conn)?;
        install_sqlite_authorizer(&mut conn, SqliteSandboxMode::ReadOnly)?;
        let integrity: String = conn
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap_or_else(|e| format!("error: {e}"));
        let mut fk_stmt = conn.prepare("PRAGMA foreign_key_check;")?;
        let fk_violations = fk_stmt.query_map([], |_| Ok(()))?.count();
        drop(fk_stmt);

        let ok = integrity == "ok" && fk_violations == 0 && digest_matches;
        let now_ms = Utc::now().timestamp_millis();
        let rpo_seconds = rev_created_ms.map(|ts| ((now_ms - ts).max(0)) / 1000);

        Ok(LocalVerifyReport {
            target: target_or_rev.to_string(),
            path: path.display().to_string(),
            ok,
            integrity_check: integrity,
            foreign_key_violations: fk_violations,
            sha256,
            expected_sha256: expected_sha,
            digest_matches,
            size_bytes,
            revision_created_at_iso: rev_created_ms.map(format_ts_iso),
            rpo_seconds,
            elapsed_ms: t0.elapsed().as_millis() as u64,
        })
    }

    /// Execute a strictly **read-only**, authorizer-enforced, time-bounded SQL query against any
    /// immutable historical revision (`rev_id`) or active branch (`branch_name`).
    /// Blocks all writes, DDL, `ATTACH`, `DETACH`, unsafe `PRAGMA`s, and extensions at SQLite's C
    /// authorizer boundary!
    pub fn query_readonly(
        &self,
        rev_or_branch: &str,
        sql: &str,
        max_rows: usize,
        timeout_ms: u64,
    ) -> Result<ReadOnlyQueryResult, VfsError> {
        self.query_readonly_with_policy(
            rev_or_branch,
            sql,
            max_rows,
            timeout_ms,
            &SqliteTableAccessPolicy::default(),
        )
    }

    /// Same as [`Self::query_readonly`], additionally enforcing a fine-grained
    /// [`SqliteTableAccessPolicy`] (`allowed_tables` / `denied_tables`) directly inside SQLite's
    /// C authorizer (P1-05).
    pub fn query_readonly_with_policy(
        &self,
        rev_or_branch: &str,
        sql: &str,
        max_rows: usize,
        timeout_ms: u64,
        policy: &SqliteTableAccessPolicy,
    ) -> Result<ReadOnlyQueryResult, VfsError> {
        let t0 = Instant::now();
        let path = if let Ok(rev) = self.get_revision(rev_or_branch) {
            PathBuf::from(rev.snapshot_path)
        } else {
            self.branch_path(rev_or_branch)?
        };
        let mut conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        install_sqlite_authorizer_with_policy(&mut conn, SqliteSandboxMode::ReadOnly, policy)?;
        let timed_out = install_query_budget(&mut conn, Duration::from_millis(timeout_ms.max(100)));

        let mut stmt = conn.prepare(sql).map_err(|e| {
            VfsError::S3(S3Error::PreconditionFailed(format!(
                "read-only query rejected: {e}"
            )))
        })?;
        let columns: Vec<String> = stmt
            .column_names()
            .map(str::to_string)
            .collect();
        let col_count = columns.len();
        let mut qrows = stmt.query([])?;
        let mut rows = Vec::new();
        let mut truncated = false;
        let limit = max_rows.max(1);
        loop {
            match qrows.next() {
                Ok(Some(r)) => {
                    if rows.len() >= limit {
                        truncated = true;
                        break;
                    }
                    let mut vals = Vec::with_capacity(col_count);
                    for i in 0..col_count {
                        let v: rusqlite::types::Value = r.get(i)?;
                        vals.push(rusqlite_val_to_json(v));
                    }
                    rows.push(vals);
                }
                Ok(None) => break,
                Err(e) => {
                    if timed_out.load(Ordering::Relaxed) {
                        return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                            "query exceeded {timeout_ms} ms budget"
                        ))));
                    }
                    return Err(VfsError::from(e));
                }
            }
        }
        Ok(ReadOnlyQueryResult {
            columns,
            rows,
            truncated,
            elapsed_ms: t0.elapsed().as_millis() as u64,
        })
    }

    /// **Selective Surgical Historical Recovery (P1-07):**
    /// Recovers accidentally deleted (or optionally modified) records — plus any missing transitive
    /// foreign-key parent rows needed for referential integrity — from an immutable historical
    /// revision (`from_rev_id`) into an isolated **repair branch** forked from live `target_branch`,
    /// preserving ALL unrelated subsequent live transactions!
    ///
    /// Never overwrites live production automatically: validates `PRAGMA foreign_key_check` +
    /// `validate_sql` and returns an immutable reviewable `changeset_id` for explicit approval via
    /// `apply_changeset`!
    pub fn recover_selective(
        &self,
        req: &RecoverSelectiveRequest,
    ) -> Result<RecoverSelectiveReport, VfsError> {
        // 1. Verify historical snapshot integrity & digest before trusting it.
        let source_verify = self.verify(&req.from_rev_id)?;
        if !source_verify.ok {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "historical revision '{}' failed verification: integrity={} fk_violations={} digest_matches={}",
                req.from_rev_id,
                source_verify.integrity_check,
                source_verify.foreign_key_violations,
                source_verify.digest_matches
            ))));
        }
        let hist_rev = self.get_revision(&req.from_rev_id)?;
        let hist_conn = Connection::open_with_flags(
            &hist_rev.snapshot_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;

        // 2. Fork an isolated repair branch from CURRENT live target_branch!
        let repair_branch = req.repair_branch_name.clone().unwrap_or_else(|| {
            format!(
                "repair-{}",
                &uuid::Uuid::new_v4().simple().to_string()[..8]
            )
        });
        let br_info = self.branch(&req.target_branch, &repair_branch, None, req.ttl_secs, false)?;
        let repair_conn = open_existing(Path::new(&br_info.path))?;
        repair_conn.busy_timeout(Duration::from_secs(10))?;

        let hist_snaps = crate::logical::read_table_snapshots_from_conn(&hist_conn, None)?;
        let live_snaps = crate::logical::read_table_snapshots_from_conn(&repair_conn, None)?;

        // Determine candidate tables to inspect.
        let target_tables: Vec<String> = if req.tables.is_empty() {
            if req.row_pks.is_empty() {
                hist_snaps.keys().cloned().collect()
            } else {
                req.row_pks.keys().cloned().collect()
            }
        } else {
            req.tables.clone()
        };

        // 3. Collect primary target rows to recover (`(table, pk_vals)`).
        let mut to_restore: BTreeSet<(String, Vec<crate::logical::SqlVal>)> = BTreeSet::new();
        let mut primary_count = 0usize;
        let mut rows_overwritten = 0usize;
        for tbl in &target_tables {
            let Some(h_snap) = hist_snaps.get(tbl) else {
                continue;
            };
            let Some(l_snap) = live_snaps.get(tbl) else {
                continue;
            };
            let explicit_pks = req.row_pks.get(tbl);
            for (pk_vals, h_vals) in &h_snap.rows {
                if let Some(filter_pks) = explicit_pks {
                    let matches_pk = filter_pks.iter().any(|wanted| {
                        if h_snap.pk_columns.len() == 1 {
                            &pk_vals[0].to_json() == wanted
                        } else if let Some(obj) = wanted.as_object() {
                            h_snap
                                .pk_columns
                                .iter()
                                .zip(pk_vals.iter())
                                .all(|(c, v)| obj.get(c) == Some(&v.to_json()))
                        } else {
                            false
                        }
                    });
                    if !matches_pk {
                        continue;
                    }
                }
                match l_snap.rows.get(pk_vals) {
                    None if to_restore.insert((tbl.clone(), pk_vals.clone())) => {
                        primary_count += 1;
                    }
                    Some(l_vals)
                        if req.include_modified
                            && l_vals != h_vals
                            && to_restore.insert((tbl.clone(), pk_vals.clone())) =>
                    {
                        primary_count += 1;
                        rows_overwritten += 1;
                    }
                    _ => {}
                }
            }
        }

        // 4. Transitively resolve missing FK parent rows from `hist_conn` if requested!
        let mut fk_deps_recovered = 0usize;
        if req.include_fk_dependencies {
            type FkEdge = (String, Vec<String>, Vec<String>);
            let mut fk_map: BTreeMap<String, Vec<FkEdge>> = BTreeMap::new();
            for tbl in hist_snaps.keys() {
                let q = quote_sql_ident(tbl);
                if let Ok(mut stmt) = hist_conn.prepare(&format!("PRAGMA foreign_key_list({q})"))
                    && let Ok(rows) = stmt.query_map([], |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, Option<String>>(4)?,
                        ))
                    })
                {
                    let mut grouped: BTreeMap<i64, (String, Vec<String>, Vec<String>)> =
                        BTreeMap::new();
                    for row in rows.flatten() {
                        let (fkid, parent_tbl, from_col, to_col) = row;
                        let entry = grouped.entry(fkid).or_insert_with(|| {
                            (parent_tbl.clone(), Vec::new(), Vec::new())
                        });
                        entry.1.push(from_col);
                        entry.2.push(to_col.unwrap_or_default());
                    }
                    fk_map.insert(tbl.clone(), grouped.into_values().collect());
                }
            }

            let mut queue: VecDeque<(String, Vec<crate::logical::SqlVal>)> =
                to_restore.iter().cloned().collect();
            while let Some((tbl, pk_vals)) = queue.pop_front() {
                let Some(h_snap) = hist_snaps.get(&tbl) else {
                    continue;
                };
                let Some(row_vals) = h_snap.rows.get(&pk_vals) else {
                    continue;
                };
                let Some(fks) = fk_map.get(&tbl) else {
                    continue;
                };
                for (parent_tbl, from_cols, to_cols) in fks {
                    let Some(p_hist) = hist_snaps.get(parent_tbl) else {
                        continue;
                    };
                    let Some(p_live) = live_snaps.get(parent_tbl) else {
                        continue;
                    };
                    let mut fk_vals = Vec::with_capacity(from_cols.len());
                    let mut has_null = false;
                    for fc in from_cols {
                        if let Some(pos) = h_snap.columns.iter().position(|c| c == fc) {
                            let v = &row_vals[pos];
                            if *v == crate::logical::SqlVal::Null {
                                has_null = true;
                                break;
                            }
                            fk_vals.push(v.clone());
                        } else {
                            has_null = true;
                            break;
                        }
                    }
                    if has_null || fk_vals.is_empty() {
                        continue;
                    }
                    // Match against parent PK (or referenced columns) in historical snapshot.
                    let target_cols: Vec<String> = if to_cols.iter().all(|c| c.is_empty()) {
                        p_hist.pk_columns.clone()
                    } else {
                        to_cols.clone()
                    };
                    for (p_pk, p_vals) in &p_hist.rows {
                        let matches = target_cols.iter().zip(fk_vals.iter()).all(|(tc, fv)| {
                            p_hist
                                .columns
                                .iter()
                                .position(|c| c == tc)
                                .map(|idx| &p_vals[idx] == fv)
                                .unwrap_or(false)
                        });
                        if matches && !p_live.rows.contains_key(p_pk)
                            && to_restore.insert((parent_tbl.clone(), p_pk.clone()))
                        {
                            fk_deps_recovered += 1;
                            queue.push_back((parent_tbl.clone(), p_pk.clone()));
                        }
                    }
                }
            }
        }

        // 5. Write the rows into the isolated repair branch. A row that is still there is updated, never
        //    replaced: that would delete it first, with everything that refers to it.
        let mut tables_touched_set: BTreeSet<String> = BTreeSet::new();
        let mut plan = LogicalMergePlan::default();
        for (tbl, pk_vals) in &to_restore {
            let (Some(h_snap), Some(l_snap)) = (hist_snaps.get(tbl), live_snaps.get(tbl)) else {
                continue;
            };
            let Some(row_vals) = h_snap.rows.get(pk_vals) else {
                continue;
            };
            tables_touched_set.insert(tbl.clone());
            plan.ops.push(if l_snap.rows.contains_key(pk_vals) {
                MergeRowOp::Update {
                    table: tbl.clone(),
                    columns: h_snap.columns.clone(),
                    pk_columns: h_snap.pk_columns.clone(),
                    uses_rowid: h_snap.uses_rowid,
                    pk_values: pk_vals.clone(),
                    values: row_vals.clone(),
                }
            } else {
                MergeRowOp::Insert {
                    table: tbl.clone(),
                    columns: h_snap.columns.clone(),
                    uses_rowid: h_snap.uses_rowid,
                    rowid: pk_vals.first().cloned(),
                    values: row_vals.clone(),
                }
            });
        }
        only_write_the_plan(&repair_conn)?;
        repair_conn.execute_batch("BEGIN IMMEDIATE;")?;
        let apply_res = apply_merge_plan_body_and_validate(&repair_conn, &plan, &req.validate_sql);
        if let Err(e) = apply_res {
            let _ = repair_conn.execute_batch("ROLLBACK;");
            drop(repair_conn);
            let _ = self.shred_branch(&repair_branch);
            return Err(e);
        }
        repair_conn.execute_batch("COMMIT;")?;
        drop(repair_conn);

        // 6. Capture immutable repair changeset ready for human/app approval!
        let cs = self.create_changeset(&repair_branch, &req.target_branch, None)?;
        self.record_audit(
            req.actor.as_deref().unwrap_or("local"),
            "recovery",
            "recover_selective",
            &req.target_branch,
            Some(&req.from_rev_id),
            Some(&cs.id),
            "allowed",
            Some(&format!(
                "repair_branch={repair_branch} rows={} fk_deps={fk_deps_recovered}",
                primary_count
            )),
        );

        Ok(RecoverSelectiveReport {
            from_rev_id: req.from_rev_id.clone(),
            target_branch: req.target_branch.clone(),
            repair_branch,
            changeset_id: cs.id,
            changeset_sha256: cs.changeset_sha256,
            rows_recovered: primary_count,
            rows_overwritten,
            fk_dependencies_recovered: fk_deps_recovered,
            tables_touched: tables_touched_set.into_iter().collect(),
            foreign_keys_ok: true,
            invariants_ok: true,
            source_verify,
        })
    }

    /// A migration has run between a branch and its merge, so it's between the two revisions in the merge's answer, too. `revert` can't take that
    /// back, but it can take back what the branch did: from the same revision to one of the branch.
    fn take_back_the_branch(&self, c_from: &Connection, from: &str, to: &LocalRevisionInfo) -> Result<Option<String>, VfsError> {
        let Some(branch) = to.label.as_deref().and_then(|label| label.strip_prefix("merge:")) else { return Ok(None) };
        let source: Option<String> = self
            .open_catalog()?
            .query_row(
                "SELECT source_rev_id FROM changesets WHERE branch_name = ?1 AND base_rev_id = ?2 AND status = 'applied' ORDER BY applied_at_ms DESC LIMIT 1",
                [branch, from],
                |r| r.get(0),
            )
            .optional()?;
        let of_the_branch = match &source {
            Some(rev) => PathBuf::from(self.get_revision(rev)?.snapshot_path),
            None => self.branch_path(branch)?,
        };
        // If the branch has changed a table itself, that can't be taken back either.
        let tables = |conn: &Connection| -> rusqlite::Result<BTreeMap<String, String>> {
            conn.prepare("SELECT name, sql FROM sqlite_schema WHERE type = 'table' AND sql IS NOT NULL")?.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect()
        };
        let before = tables(c_from)?;
        if tables(&Connection::open_with_flags(of_the_branch, OpenFlags::SQLITE_OPEN_READ_ONLY)?)?.iter().any(|(name, sql)| before.get(name).is_some_and(|was| was != sql)) {
            return Ok(None);
        }
        let db = crate::ops::in_quotes(&self.main_path.display().to_string());
        let revert = |to: &str| format!("litebucket revert {db} --from-rev {from} --to-rev {to}");
        let why = "A migration has changed the table between these two revisions, and `revert` only takes back rows. Nothing was changed. This takes back only what the branch did";
        Ok(Some(match source {
            Some(rev) => format!("{why}: {}", revert(&rev)),
            None => format!("{why}. First: litebucket checkpoint {db} --branch {}\nThen, with the rev_id that it prints: {}", crate::ops::in_quotes(branch), revert("<rev_id>")),
        }))
    }

    /// **Selective Logical Revert (RFC §2, §4):**
    /// Computes the logical changeset between `from_rev_id` -> `to_rev_id`, inverts it, and plans
    /// and applies the inverse against live `target_branch` (detecting conflicts if `target_branch`
    /// diverged and enforcing `PRAGMA foreign_keys = ON` + `validate_sql`).
    pub fn revert_revisions(
        &self,
        from_rev_id: &str,
        to_rev_id: &str,
        target_branch: &str,
        opts: &LogicalMergeOptions,
    ) -> Result<LocalMergeReport, VfsError> {
        self.revert_with(from_rev_id, to_rev_id, target_branch, opts, false)
    }

    /// The same, also if this change was taken back before and somebody has set rows to it again since.
    pub fn revert_revisions_again(&self, from_rev_id: &str, to_rev_id: &str, target_branch: &str, opts: &LogicalMergeOptions) -> Result<LocalMergeReport, VfsError> {
        self.revert_with(from_rev_id, to_rev_id, target_branch, opts, true)
    }

    fn revert_with(&self, from_rev_id: &str, to_rev_id: &str, target_branch: &str, opts: &LogicalMergeOptions, again: bool) -> Result<LocalMergeReport, VfsError> {
        let from_rev = self.get_revision(from_rev_id)?;
        let to_rev = self.get_revision(to_rev_id)?;
        let c_from =
            Connection::open_with_flags(&from_rev.snapshot_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let c_to =
            Connection::open_with_flags(&to_rev.snapshot_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let forward = build_logical_changeset(
            &c_from,
            &c_to,
            from_rev_id,
            to_rev_id,
            &to_rev.sha256,
            compute_changed_pages_scope(&c_from, &c_to).as_ref(),
        )?;
        let inv = invert_logical_changeset(&forward).map_err(|e| match (e, self.take_back_the_branch(&c_from, from_rev_id, &to_rev)) {
            (VfsError::S3(S3Error::PreconditionFailed(why)), Ok(Some(way))) => VfsError::S3(S3Error::PreconditionFailed(format!("{why}. {way}"))),
            (e, _) => e,
        })?;
        let target_path = self.branch_path(target_branch)?;
        let policy_str = opts.policy.as_str().to_string();
        let gran_str = opts.granularity.as_str().to_string();

        let target_conn = open_existing(&target_path)?;
        target_conn.busy_timeout(Duration::from_secs(10))?;
        let schema_not_reverted = schema_left(&c_to, &target_conn, &c_from)?;
        if !schema_not_reverted.is_empty() {
            let line = format!(
                "revert takes back rows, not indexes, views, triggers or user_version. To undo those too, run this on '{target_branch}': {}",
                schema_not_reverted.join(" ")
            );
            crate::vfs::say_on_stderr(&line, std::time::Instant::now() + Duration::from_secs(1));
        }

        let plan_it = |target: &Connection| {
            let mut plan = plan_changeset_since(target, Some(&c_to), &inv, opts)?;
            let db = crate::ops::in_quotes(&self.main_path.display().to_string());
            for conflict in &mut plan.conflicts {
                let another_table = conflict.kind == "schema_conflict" && !inv.tables_to_drop.contains(&conflict.table);
                let Some(detail) = conflict.detail.as_mut().filter(|detail| another_table || detail.ends_with(NO_SIDE)) else { continue };
                detail.push_str(&format!(". Nothing was changed. This shows what the rows had before, so that you can write it back yourself: litebucket diff {db} --from {from_rev_id} --to {to_rev_id} --rows"));
            }
            Ok::<_, VfsError>(plan)
        };
        if opts.dry_run {
            read_one_state(&target_conn)?;
            let plan = plan_it(&target_conn)?;
            let mode = if plan.has_schema_conflict || plan.has_unresolved_conflict {
                "conflict"
            } else {
                "dry_run"
            };
            return Ok(LocalMergeReport {
                reverted_before_at_ms: when_reverted(&target_conn, from_rev_id, to_rev_id)?,
                schema_changes: plan.schema_changes(),
                gone_with_tables: plan.goes_along.clone(),
                schema_not_reverted: schema_not_reverted.clone(),
                branch: format!("revert:{to_rev_id}..{from_rev_id}"),
                target: target_branch.to_string(),
                base_rev_id: to_rev_id.to_string(),
                new_target_rev_id: None,
                mode: mode.into(),
                applied: false,
                dry_run: true,
                policy: policy_str,
                granularity: gran_str,
                tables_created: plan.tables_created_names(),
                tables_dropped: plan.tables_to_drop,
                rows_inserted: plan.rows_inserted,
                rows_updated: plan.rows_updated,
                rows_deleted: plan.rows_deleted,
                columns_merged: plan.columns_merged,
                tables_skipped: 0,
                conflicts: plan.conflicts,
            });
        }

        let prev_fk: i64 = target_conn
            .query_row("PRAGMA foreign_keys;", [], |r| r.get(0))
            .unwrap_or(0);
        only_write_the_plan(&target_conn)?;
        // Once without the lock: then the rows are in memory, and nobody waits while the disk reads them.
        let _ = plan_it(&target_conn);
        AT_PLACE_FOR_TEST.get()("planned without the lock");
        target_conn.execute_batch("BEGIN IMMEDIATE;")?;
        let plan = match plan_it(&target_conn) {
            Ok(p) => p,
            Err(e) => {
                let _ = target_conn.execute_batch("ROLLBACK;");
                let _ = target_conn.execute_batch(&format!(
                    "PRAGMA foreign_keys = {};",
                    if prev_fk != 0 { "ON" } else { "OFF" }
                ));
                return Err(e);
            }
        };
        let tables_created = plan.tables_created_names();
        let is_conflict = plan.has_schema_conflict || plan.has_unresolved_conflict;
        let before = when_reverted(&target_conn, from_rev_id, to_rev_id)?;
        // Taken back already. If nothing of it is there, that's all. If somebody has set rows to it again since, they have meant it, so only `again` takes those back.
        let is_done = before.is_some() && plan.is_noop();
        if is_conflict || is_done || before.is_some() && !again {
            let _ = target_conn.execute_batch("ROLLBACK;");
            let _ = target_conn.execute_batch(&format!(
                "PRAGMA foreign_keys = {};",
                if prev_fk != 0 { "ON" } else { "OFF" }
            ));
            return Ok(LocalMergeReport {
                reverted_before_at_ms: before,
                schema_changes: plan.schema_changes(),
                gone_with_tables: plan.goes_along.clone(),
                schema_not_reverted: schema_not_reverted.clone(),
                branch: format!("revert:{to_rev_id}..{from_rev_id}"),
                target: target_branch.to_string(),
                base_rev_id: to_rev_id.to_string(),
                new_target_rev_id: None,
                mode: if is_conflict { "conflict" } else if is_done { "already_reverted" } else { "set_again" }.into(),
                applied: is_done && !is_conflict,
                dry_run: false,
                policy: policy_str,
                granularity: gran_str,
                tables_created,
                tables_dropped: plan.tables_to_drop,
                rows_inserted: plan.rows_inserted,
                rows_updated: plan.rows_updated,
                rows_deleted: plan.rows_deleted,
                columns_merged: plan.columns_merged,
                tables_skipped: 0,
                conflicts: plan.conflicts,
            });
        }
        // A change that isn't live has not been taken back. It can still go live, and be taken back then.
        let written = apply_merge_plan_body_and_validate(&target_conn, &plan, &opts.validate_sql)
            .and_then(|()| if plan.is_noop() { Ok(()) } else { self.note_the_revert(&target_conn, from_rev_id, to_rev_id) });
        if let Err(e) = written {
            let _ = target_conn.execute_batch("ROLLBACK;");
            let _ = target_conn.execute_batch(&format!(
                "PRAGMA foreign_keys = {};",
                if prev_fk != 0 { "ON" } else { "OFF" }
            ));
            return Err(e);
        }
        target_conn.execute_batch("COMMIT;")?;
        let _ = target_conn.execute_batch(&format!(
            "PRAGMA foreign_keys = {};",
            if prev_fk != 0 { "ON" } else { "OFF" }
        ));
        drop(target_conn);
        self.say_that_it_is_live(target_branch, &[], true);

        let new_rev = self.checkpoint(
            target_branch,
            Some(&format!("revert:{to_rev_id}..{from_rev_id}")),
        )
        .map_err(|e| live_but("the revert", target_branch, "the copy of the database after it couldn't be stored", e))?;
        self.record_audit(
            "local",
            "recovery",
            "revert",
            target_branch,
            Some(&new_rev.rev_id),
            None,
            "allowed",
            Some(&format!("{to_rev_id}->{from_rev_id}")),
        );

        Ok(LocalMergeReport {
            reverted_before_at_ms: before,
            schema_changes: plan.schema_changes(),
            gone_with_tables: plan.goes_along.clone(),
            schema_not_reverted: schema_not_reverted.clone(),
            branch: format!("revert:{to_rev_id}..{from_rev_id}"),
            target: target_branch.to_string(),
            base_rev_id: to_rev_id.to_string(),
            new_target_rev_id: Some(new_rev.rev_id),
            mode: "revert".into(),
            applied: true,
            dry_run: false,
            policy: policy_str,
            granularity: gran_str,
            tables_created,
            tables_dropped: plan.tables_to_drop,
            rows_inserted: plan.rows_inserted,
            rows_updated: plan.rows_updated,
            rows_deleted: plan.rows_deleted,
            columns_merged: plan.columns_merged,
            tables_skipped: 0,
            conflicts: plan.conflicts,
        })
    }

    /// In the transaction that takes the change back. A table of its own: apps read a row in `_litebucket_applied_changesets` as "this change is live", and that
    /// one stays, because it went live once.
    fn note_the_revert(&self, target: &Connection, from_rev_id: &str, to_rev_id: &str) -> Result<(), VfsError> {
        let of = "SELECT id FROM changesets WHERE base_rev_id = ?1 AND source_rev_id = ?2 ORDER BY created_at_ms DESC LIMIT 1";
        let changeset_id: String = self.open_catalog()?.query_row(of, [from_rev_id, to_rev_id], |r| r.get(0)).optional()?.unwrap_or_default();
        target.execute_batch(
            "CREATE TABLE IF NOT EXISTS _litebucket_reverted_changes (
                from_rev_id TEXT NOT NULL,
                to_rev_id TEXT NOT NULL,
                changeset_id TEXT NOT NULL,
                reverted_at_ms INTEGER NOT NULL,
                PRIMARY KEY (from_rev_id, to_rev_id)
             );",
        )?;
        // By name: Rails 8.1.0 to 8.1.3 sort the columns in `schema.rb`, so a database made from that has them in another order.
        let note = "INSERT OR REPLACE INTO _litebucket_reverted_changes (from_rev_id, to_rev_id, changeset_id, reverted_at_ms) VALUES (?1, ?2, ?3, ?4)";
        target.execute(note, params![from_rev_id, to_rev_id, changeset_id, Utc::now().timestamp_millis()])?;
        Ok(())
    }

    /// Explicit destructive point-in-time restoration of `target_branch` to an immutable
    /// historical revision (`rev_id`), taking a fenced pre-restore safety checkpoint first (P0-04).
    pub fn restore_revision(
        &self,
        rev_id: &str,
        target_branch: &str,
    ) -> Result<LocalRevisionInfo, VfsError> {
        let rep = self.restore_revision_with_options(
            rev_id,
            target_branch,
            &RestoreOptions::default(),
            &RestoreBarrierHooks::default(),
        )?;
        Ok(rep.restored_rev)
    }

    /// **P0-04 Fenced, Linearizable Production Restoration:**
    /// 1. Verifies `rev_id` (`PRAGMA integrity_check`, `foreign_key_check`, SHA-256 digest).
    /// 2. Acquires an exclusive OS restore lock (`.litebucket/restore.lock`) to serialize
    ///    concurrent restores across threads & processes.
    /// 3. Pins an unbroken SQLite `PRAGMA locking_mode = EXCLUSIVE` lock on `target_branch`
    ///    BEFORE taking the pre-restore safety checkpoint — eliminating the TOCTOU window where a
    ///    concurrent writer could commit between pre-restore checkpoint and backup!
    /// 4. Optionally enforces `opts.expected_head_rev_id` CAS fence.
    /// 5. Captures `pre-restore:<rev_id>` directly from the exclusively-locked `dst_conn`.
    /// 6. Overwrites `dst_conn` atomically via single-step `Backup::step(-1)` + `wal_checkpoint(TRUNCATE)`.
    /// 7. Captures `restore:<rev_id>` directly from `dst_conn` BEFORE releasing the exclusive lock!
    ///
    /// **Linearization guarantee:** Every concurrent writer's committed transaction either lands
    /// strictly BEFORE the exclusive lock (and is 100% preserved inside `pre_restore_rev`) OR
    /// blocks until after the restore finishes (applying cleanly on top of the restored state).
    pub fn restore_revision_with_options(
        &self,
        rev_id: &str,
        target_branch: &str,
        opts: &RestoreOptions,
        hooks: &RestoreBarrierHooks<'_>,
    ) -> Result<LocalRestoreReport, VfsError> {
        let ver = self.verify(rev_id)?;
        if !ver.ok {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "refusing to restore corrupt revision '{rev_id}': integrity={} fk_violations={} digest_matches={}",
                ver.integrity_check, ver.foreign_key_violations, ver.digest_matches
            ))));
        }

        // 1. Serialize concurrent restore callers via OS-level advisory flock.
        let _restore_lock = ExclusiveFileLock::acquire(&self.catalog_dir.join("restore.lock"))?;

        let src_rev = self.get_revision(rev_id)?;
        let dst_path = self.branch_path(target_branch)?;
        let src_conn =
            Connection::open_with_flags(&src_rev.snapshot_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;

        // 2. Open `dst_conn` and pin an unbroken OS-level SQLite EXCLUSIVE lock! This one may create
        //    the file: restoring is how a deleted database comes back.
        let mut dst_conn = Connection::open(&dst_path)?;
        let try_for = |secs| {
            dst_conn.busy_timeout(Duration::from_secs(secs))?;
            let cur_user_ver: i64 = dst_conn.query_row("PRAGMA user_version;", [], |r| r.get(0))?;
            dst_conn.execute_batch(&format!(
                "PRAGMA locking_mode = EXCLUSIVE;
                 BEGIN EXCLUSIVE;
                 PRAGMA user_version = {cur_user_ver};
                 COMMIT;"
            ))
        };
        let is_open = |e: &rusqlite::Error| matches!(e.sqlite_error_code(), Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked));
        let who = "Stop the app, also if it's idle, and Litestream or `litebucket replicate`";
        let file = in_quotes(&dst_path.display().to_string());
        // In WAL mode, one connection that does nothing is enough to keep us out. After a second it's more than a write that takes its time.
        let mut locked = try_for(1);
        if locked.as_ref().is_err_and(is_open) {
            let _ = dst_conn.execute_batch("ROLLBACK;");
            crate::vfs::say_on_stderr(&format!("somebody has {file} open, and `restore` needs it for itself. It waits for 9 more seconds. {who}"), Instant::now());
            locked = try_for(9);
        }
        locked.map_err(|e| if is_open(&e) {
            VfsError::S3(S3Error::Config(format!(
                "somebody still has {file} open, so it was not restored, and nothing has changed. {who}, then run this again. \
                 To take back a single change while everything runs: litebucket revert {} --from-rev <base_rev_id> --to-rev <source_rev_id>",
                in_quotes(&self.main_path.display().to_string())
            )))
        } else {
            e.into()
        })?;
        dst_conn.busy_timeout(Duration::from_secs(10))?;

        // 3. Optional optimistic head CAS fence (verified while holding exclusive lock!).
        if let Some(ref expected_head) = opts.expected_head_rev_id {
            let cat = self.open_catalog()?;
            let current_head: String = cat.query_row(
                "SELECT head_rev_id FROM branches WHERE name = ?1 AND status = 'active'",
                params![target_branch],
                |r| r.get(0),
            )?;
            if &current_head != expected_head {
                let _ = dst_conn.execute_batch("PRAGMA locking_mode = NORMAL;");
                return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                    "restore CAS fence failed on '{target_branch}': expected head '{expected_head}', current head is '{current_head}'"
                ))));
            }
        }

        if let Some(cb) = hooks.on_after_exclusive_lock {
            cb();
        }

        // 4. Capture pre-restore safety checkpoint directly from exclusively-locked `dst_conn`!
        let pre_restore_rev = self.checkpoint_with_locked_conn(
            target_branch,
            &dst_path,
            &dst_conn,
            Some(&format!("pre-restore:{rev_id}")),
        )?;

        if let Some(cb) = hooks.on_after_pre_checkpoint {
            cb();
        }

        // 5. Overwrite target atomically inside the already-held exclusive lock + truncate WAL.
        {
            let backup = rusqlite::backup::Backup::new(&src_conn, &mut dst_conn)?;
            backup.step(-1)?;
        }
        let _ = dst_conn.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |_| Ok(()));

        if let Some(cb) = hooks.on_after_backup_before_release {
            cb();
        }

        // 6. The revision after it, still under the lock. The database is what `src_rev` was now, and the file of a revision never changes. So this one
        //    is a second name for it: nothing is read or written, and the app doesn't wait for a whole copy. Not every disk can do that.
        let label = format!("restore:{rev_id}");
        let src_merkle = self.revisions_dir().join(format!("{rev_id}.merkle.json"));
        let link = |snap_path: &Path| {
            fs::hard_link(&src_rev.snapshot_path, snap_path).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
            if src_merkle.exists() {
                fs::hard_link(&src_merkle, snap_path.with_extension("merkle.json"))
                    .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
            }
            sync_parent_dir(snap_path)
        };
        // The header also says whether a database is in WAL mode, and SQLite keeps that of the target. Only the counters in it may be different.
        let is_wal = |conn: &Connection| conn.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0)).map(|mode| mode == "wal");
        let same_header = matches!((is_wal(&src_conn), is_wal(&dst_conn)), (Ok(was), Ok(is)) if was == is);
        let linked = (same_header && !src_rev.sha256.is_empty())
            .then(|| self.add_revision(target_branch, Some(&label), SnapshotStrategy::Link, 0, src_rev.sha256.clone(), link).ok())
            .flatten();
        let restored_rev = linked
            .map_or_else(|| self.checkpoint_with_locked_conn(target_branch, &dst_path, &dst_conn, Some(&label)), Ok)
            .map_err(|e| live_but("the restore", target_branch, "the copy of the database after it couldn't be stored", e))?;

        if let Some(cb) = hooks.on_before_release {
            cb();
        }

        let _ = dst_conn.execute_batch("PRAGMA locking_mode = NORMAL;");
        drop(dst_conn);

        self.record_audit(
            "local",
            "recovery",
            "restore",
            target_branch,
            Some(&restored_rev.rev_id),
            None,
            "allowed",
            Some(&format!(
                "restored_from={rev_id} pre_restore={}",
                pre_restore_rev.rev_id
            )),
        );
        Ok(LocalRestoreReport {
            target_branch: target_branch.to_string(),
            restored_from_rev_id: rev_id.to_string(),
            pre_restore_rev,
            restored_rev,
        })
    }

    /// What a restore has taken away, brought back and changed. SQLite counts it, one row after the other: [`Self::diff`] has all of them in memory,
    /// and somebody restores when a machine is in trouble. After `limit` it's an error: if a table has another key since, each row looks through the
    /// whole other table.
    pub fn count_changes(&self, before: &str, after: &str, limit: Duration) -> Result<RowsOverwritten, VfsError> {
        let mut conn = Connection::open_with_flags(self.get_revision(before)?.snapshot_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.execute("ATTACH ?1 AS after", [self.get_revision(after)?.snapshot_path])?;
        install_query_budget(&mut conn, limit);
        let columns = |schema: &str| -> rusqlite::Result<BTreeMap<String, Vec<(String, bool)>>> {
            let mut tables: BTreeMap<String, Vec<(String, bool)>> = BTreeMap::new();
            let mut all = conn.prepare(&format!(
                "SELECT t.name, c.name, c.pk > 0 FROM {schema}.sqlite_schema AS t, pragma_table_info(t.name, '{schema}') AS c
                 WHERE t.type = 'table' AND t.sql NOT LIKE 'CREATE VIRTUAL%' AND t.name NOT LIKE 'sqlite\\_%' ESCAPE '\\' AND t.name NOT LIKE '\\_litebucket%' ESCAPE '\\'"
            ))?;
            for row in all.query_map([], |r| Ok((r.get::<_, String>(0)?, (r.get(1)?, r.get(2)?))))? {
                let (table, column) = row?;
                tables.entry(table).or_default().push(column);
            }
            Ok(tables)
        };
        let (old, new) = (columns("main")?, columns("after")?);
        let count = |sql: String| conn.query_row(&sql, [], |r| r.get::<_, i64>(0));
        let mut rows = RowsOverwritten::default();
        for table in old.keys().chain(new.keys().filter(|table| !old.contains_key(*table))) {
            let name = quote_sql_ident(table);
            let (Some(was), Some(is)) = (old.get(table), new.get(table)) else {
                let all = count(format!("SELECT count(*) FROM {}.{name}", if old.contains_key(table) { "main" } else { "after" }))?;
                *if old.contains_key(table) { &mut rows.rows_gone } else { &mut rows.rows_back } += all;
                continue;
            };
            // Without a key, the number of the row is the key.
            let mut key: Vec<String> = was.iter().filter(|(_, in_key)| *in_key).map(|(c, _)| quote_sql_ident(c)).collect();
            if key.is_empty() {
                key.push("_rowid_".into());
            }
            let same_key = key.iter().map(|c| format!("a.{c} IS b.{c}")).collect::<Vec<_>>().join(" AND ");
            let in_both = was.iter().filter(|(c, _)| is.iter().any(|(other, _)| other == c)).map(|(c, _)| quote_sql_ident(c));
            let other = in_both.map(|c| format!("a.{c} IS NOT b.{c} COLLATE BINARY")).collect::<Vec<_>>().join(" OR ");
            rows.rows_gone += count(format!("SELECT count(*) FROM main.{name} AS a WHERE NOT EXISTS (SELECT 1 FROM after.{name} AS b WHERE {same_key})"))?;
            rows.rows_back += count(format!("SELECT count(*) FROM after.{name} AS b WHERE NOT EXISTS (SELECT 1 FROM main.{name} AS a WHERE {same_key})"))?;
            rows.rows_changed += count(format!("SELECT count(*) FROM main.{name} AS a JOIN after.{name} AS b ON {same_key} WHERE {}", if other.is_empty() { "0" } else { &other }))?;
        }
        Ok(rows)
    }

    /// Dispatch pending `_litebucket_outbox` side effects ONLY from an authorized `target_branch`
    /// (defaults to `"main"`), using atomic `BEGIN IMMEDIATE` claims, expiring leases, backoff,
    /// and dead-lettering (P0-01).
    ///
    /// **Delivery semantics:** Explicit **at-least-once** delivery. Receivers MUST deduplicate
    /// irreversible external effects using [`OutboxEffect::idempotency_key`].
    pub fn dispatch_outbox<F>(
        &self,
        target_branch: &str,
        handler: F,
    ) -> Result<OutboxDispatchReport, VfsError>
    where
        F: FnMut(&OutboxEffect) -> Result<(), String>,
    {
        self.dispatch_outbox_with_options(target_branch, &OutboxDispatchOptions::default(), handler)
    }

    /// Configurable atomic-claim, lease-fenced outbox dispatcher (P0-01).
    pub fn dispatch_outbox_with_options<F>(
        &self,
        target_branch: &str,
        opts: &OutboxDispatchOptions,
        mut handler: F,
    ) -> Result<OutboxDispatchReport, VfsError>
    where
        F: FnMut(&OutboxEffect) -> Result<(), String>,
    {
        if std::env::var("LITEBUCKET_SPECULATIVE").is_ok_and(|v| crate::vfs::is_truthy_flag(&v)) {
            return Err(VfsError::S3(S3Error::PreconditionFailed(
                "outbox dispatch is disabled during speculative execution".into(),
            )));
        }
        if !opts.authorized_branches.contains(target_branch) {
            let msg = format!(
                "outbox dispatch denied: branch '{target_branch}' is not in authorized_branches"
            );
            self.record_audit(
                &opts.worker_id,
                "outbox",
                "dispatch_outbox",
                target_branch,
                None,
                None,
                "denied",
                Some(&msg),
            );
            return Err(VfsError::S3(S3Error::PreconditionFailed(msg)));
        }

        let conn = self.open_branch_conn(target_branch)?;
        let has_outbox: bool = conn
            .query_row(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_litebucket_outbox'",
                [],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);
        if !has_outbox {
            return Ok(OutboxDispatchReport {
                target_branch: target_branch.to_string(),
                dispatched: 0,
                failed: 0,
                dead_lettered: 0,
                reclaimed_expired: 0,
                skipped_already_dispatched: 0,
            });
        }
        ensure_outbox_columns(&conn)?;

        let now_ms = opts
            .now_ms_override
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        let lease_until = now_ms.saturating_add(opts.lease_ms.max(1));
        let max_attempts = opts.max_attempts.max(1) as i64;
        let batch_limit = opts.batch_size.max(1) as i64;

        // 1. ATOMIC CLAIM PHASE inside `BEGIN IMMEDIATE ... COMMIT`:
        //    Only ONE concurrent dispatcher can claim a given row; expired leases (`lease_until_ms
        //    <= now_ms`) are safely reclaimed for at-least-once crash recovery!
        conn.execute_batch("BEGIN IMMEDIATE;")?;
        let claim_res: Result<(i64, Vec<OutboxEffect>, usize), VfsError> = (|| {
            let skipped: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM _litebucket_outbox WHERE status = 'dispatched'",
                    [],
                    |r| r.get(0),
                )
                .unwrap_or(0);

            let mut stmt = conn.prepare(
                "SELECT rowid, COALESCE(branch, ''), kind, payload_json, COALESCE(idempotency_key, id), status, COALESCE(attempts, 0), created_at_ms
                 FROM _litebucket_outbox
                 WHERE COALESCE(attempts, 0) < ?1
                   AND (
                        (status IN ('pending', 'failed') AND COALESCE(next_retry_at_ms, 0) <= ?2)
                     OR (status = 'claimed' AND COALESCE(lease_until_ms, 0) <= ?2)
                   )
                 ORDER BY created_at_ms ASC, rowid ASC
                 LIMIT ?3",
            )?;
            let candidates: Vec<OutboxEffect> = stmt
                .query_map(params![max_attempts, now_ms, batch_limit], |r| {
                    Ok(OutboxEffect {
                        id: r.get(0)?,
                        branch: r.get(1)?,
                        kind: r.get(2)?,
                        payload_json: r.get(3)?,
                        idempotency_key: r.get(4)?,
                        status: r.get(5)?,
                        attempts: r.get(6)?,
                        created_at_ms: r.get(7)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            drop(stmt);

            let mut claimed = Vec::with_capacity(candidates.len());
            let mut reclaimed_expired = 0usize;
            for mut eff in candidates {
                let was_expired_claim = eff.status == "claimed";
                let updated = conn.execute(
                    "UPDATE _litebucket_outbox
                     SET status = 'claimed',
                         claimed_by = ?1,
                         lease_until_ms = ?2,
                         attempts = COALESCE(attempts, 0) + 1
                     WHERE rowid = ?3
                       AND COALESCE(attempts, 0) < ?4
                       AND (
                            (status IN ('pending', 'failed') AND COALESCE(next_retry_at_ms, 0) <= ?5)
                         OR (status = 'claimed' AND COALESCE(lease_until_ms, 0) <= ?5)
                       )",
                    params![opts.worker_id, lease_until, eff.id, max_attempts, now_ms],
                )?;
                if updated == 1 {
                    if was_expired_claim {
                        reclaimed_expired += 1;
                    }
                    eff.status = "claimed".into();
                    eff.attempts += 1;
                    claimed.push(eff);
                }
            }
            Ok((skipped, claimed, reclaimed_expired))
        })();

        let (skipped, claimed, reclaimed_expired) = match claim_res {
            Ok(v) => {
                conn.execute_batch("COMMIT;")?;
                v
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK;");
                return Err(e);
            }
        };

        // 2. EXECUTE HANDLER OUTSIDE WRITE LOCK (concurrent dispatchers cannot touch claimed rows
        //    while lease is active) + FENCED COMPLETION (`claimed_by = opts.worker_id`).
        let mut dispatched = 0usize;
        let mut failed = 0usize;
        let mut dead_lettered = 0usize;
        for eff in &claimed {
            match handler(eff) {
                Ok(()) => {
                    let done_ts = opts
                        .now_ms_override
                        .unwrap_or_else(|| Utc::now().timestamp_millis());
                    let acked = conn.execute(
                        "UPDATE _litebucket_outbox
                         SET status = 'dispatched',
                             dispatched_at_ms = ?1,
                             lease_until_ms = NULL,
                             last_error = NULL
                         WHERE rowid = ?2 AND status = 'claimed' AND claimed_by = ?3",
                        params![done_ts, eff.id, opts.worker_id],
                    )?;
                    if acked == 1 {
                        dispatched += 1;
                    }
                }
                Err(err_msg) => {
                    let fail_ts = opts
                        .now_ms_override
                        .unwrap_or_else(|| Utc::now().timestamp_millis());
                    if eff.attempts >= max_attempts {
                        conn.execute(
                            "UPDATE _litebucket_outbox
                             SET status = 'dead_letter',
                                 lease_until_ms = NULL,
                                 last_error = ?1
                             WHERE rowid = ?2 AND status = 'claimed' AND claimed_by = ?3",
                            params![err_msg, eff.id, opts.worker_id],
                        )?;
                        dead_lettered += 1;
                    } else {
                        let shift = (eff.attempts.saturating_sub(1)).min(20) as u32;
                        let backoff = opts
                            .base_backoff_ms
                            .saturating_mul(1i64 << shift)
                            .min(opts.max_backoff_ms.max(opts.base_backoff_ms));
                        let next_retry = fail_ts.saturating_add(backoff.max(0));
                        conn.execute(
                            "UPDATE _litebucket_outbox
                             SET status = 'failed',
                                 lease_until_ms = NULL,
                                 next_retry_at_ms = ?1,
                                 last_error = ?2
                             WHERE rowid = ?3 AND status = 'claimed' AND claimed_by = ?4",
                            params![next_retry, err_msg, eff.id, opts.worker_id],
                        )?;
                    }
                    failed += 1;
                }
            }
        }
        self.record_audit(
            &opts.worker_id,
            "outbox",
            "dispatch_outbox",
            target_branch,
            None,
            None,
            "allowed",
            Some(&format!(
                "dispatched={dispatched} failed={failed} dead_lettered={dead_lettered} reclaimed={reclaimed_expired}"
            )),
        );
        Ok(OutboxDispatchReport {
            target_branch: target_branch.to_string(),
            dispatched,
            failed,
            dead_lettered,
            reclaimed_expired,
            skipped_already_dispatched: skipped.max(0) as usize,
        })
    }

    fn try_reuse_unchanged_head_rev(
        &self,
        branch_name: &str,
    ) -> Result<Option<LocalRevisionInfo>, VfsError> {
        let cat = self.open_catalog()?;
        let row: Option<String> = cat
            .query_row(
                "SELECT head_rev_id FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| r.get(0),
            )
            .optional()?;
        drop(cat);
        let Some(head_rev_id) = row else {
            return Ok(None);
        };
        let Ok(rev) = self.get_revision(&head_rev_id) else {
            return Ok(None);
        };
        if rev.branch_name != branch_name {
            return Ok(None);
        }
        let br_path = &self.branch_file(branch_name);
        let snap_path = Path::new(&rev.snapshot_path);
        if sqlite_files_identical_clean_wal(br_path, snap_path) {
            Ok(Some(rev))
        } else {
            Ok(None)
        }
    }
}

fn sqlite_files_identical_clean_wal(live: &Path, snap: &Path) -> bool {
    let wal_path = wal_path_for(live);
    if fs::metadata(&wal_path).map(|m| m.len() > 0).unwrap_or(false) {
        return false;
    }
    let Ok(ml) = fs::metadata(live) else { return false };
    let Ok(ms) = fs::metadata(snap) else { return false };
    if ml.len() != ms.len() || ml.len() < 100 {
        return false;
    }
    // raw open: a revision. The live file is read through SQLite's own descriptor.
    let (Ok(conn), Ok(fs_)) = (open_existing(live), File::open(snap)) else {
        return false;
    };
    let Some(fl) = borrow_main_file(&conn) else { return false };
    let header = read_sqlite_header(&fl);
    if header.is_none() || header != read_sqlite_header(&fs_) {
        return false;
    }
    // P0 soundness: in SQLite WAL mode, `file_change_counter` (bytes 24..28 of the 100-byte
    // header) is NOT incremented on writes! A checkpoint + WAL truncation can leave the file
    // length and 100-byte header byte-for-byte identical while pages 2..N changed. Verify full
    // page-level equality (O(extents) via FIEMAP on reflinked FS; stops early on first diff)
    // and re-check that no WAL frames landed concurrently.
    let pages_equal = diff_open_sqlite_files(&fl, &fs_).is_some_and(|(p, _)| p.is_empty());
    if !pages_equal {
        return false;
    }
    !fs::metadata(&wal_path).map(|m| m.len() > 0).unwrap_or(false)
}

/// How many names this file has.
fn names_of(file: &fs::Metadata) -> u64 {
    #[cfg(unix)]
    return std::os::unix::fs::MetadataExt::nlink(file);
    #[cfg(not(unix))]
    return u64::from(file.is_file());
}

fn new_rev_id() -> String {
    let ts = Utc::now().timestamp_millis().max(0) as u64;
    let rand = &uuid::Uuid::new_v4().simple().to_string()[..8];
    format!("rev-{ts:013x}-{rand}")
}

/// Which file is at `path` now, if any.
fn file_identity(path: &Path) -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

fn file_is_missing(path: &Path) -> bool {
    path.try_exists().is_ok_and(|exists| !exists)
}

fn revision_removed(rev_ids: &[&str]) -> VfsError {
    VfsError::S3(S3Error::NotFound(format!(
        "gc or prune has just removed a revision this command needs ({}); try again",
        rev_ids.join(" or ")
    )))
}

fn missing_file_error(path: &Path) -> VfsError {
    VfsError::S3(S3Error::NotFound(format!("database file '{}' is missing", path.display())))
}

/// Open a database that must already be there. `Connection::open` would create a missing one, and an
/// empty database looks as if every table had been dropped.
fn open_existing(path: &Path) -> Result<Connection, VfsError> {
    if file_is_missing(path) {
        return Err(missing_file_error(path));
    }
    let flags = OpenFlags::default().difference(OpenFlags::SQLITE_OPEN_CREATE);
    Ok(Connection::open_with_flags(path, flags)?)
}

/// Fail if `branch_name` was deleted, or replaced by a new branch, since its row was read. Deleting a
/// branch marks the row BEFORE it removes a file. So if this passes, everything read from the
/// branch's files until now was complete and belonged to this branch.
fn check_same_branch(
    cat: &Connection,
    branch_name: &str,
    created_at_ms: i64,
) -> Result<(), VfsError> {
    let same = cat
        .query_row(
            "SELECT 1 FROM branches WHERE name = ?1 AND created_at_ms = ?2 AND status = 'active'",
            params![branch_name, created_at_ms],
            |_| Ok(()),
        )
        .optional()?;
    same.ok_or_else(|| {
        VfsError::S3(S3Error::PreconditionFailed(format!(
            "local branch '{branch_name}' was deleted or replaced while it was being read"
        )))
    })
}

fn branch_exists(name: &str) -> VfsError {
    VfsError::S3(S3Error::Config(format!("local branch '{name}' already exists (pass --force to overwrite)")))
}

fn same_file(name: &str, other: &str) -> VfsError {
    VfsError::S3(S3Error::Config(format!(
        "local branch '{name}' would have the same file as '{other}', because this disk doesn't tell capitals from small \
         letters. Take another name"
    )))
}

fn remove_sqlite_and_sidecars(path: &Path) -> std::io::Result<()> {
    // SQLite takes a `-wal` or `-journal` that stays for one of the next file with this name.
    for suffix in ["", "-wal", "-journal", "-shm"] {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        match fs::remove_file(PathBuf::from(name)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

/// What the pages say that differ between two open databases. The files may be live ones, so they are
/// read through the descriptors of the connections.
fn compute_changed_pages_scope(c_base: &Connection, c_other: &Connection) -> Option<DirtyScopeHint> {
    let (f_base, f_other) = (borrow_main_file(c_base)?, borrow_main_file(c_other)?);
    let (pages, _) = diff_open_sqlite_files(&f_base, &f_other)?;
    changed_places(c_base, c_other, &pages, |pg| read_sqlite_file_page(&f_base, pg), |pg| read_sqlite_file_page(&f_other, pg), |_, _, _| false)
}

/// From here on, this connection reads one and the same state of its database. In WAL mode, only a checkpoint waits for that. Otherwise writers wait until it's closed.
fn read_one_state(conn: &Connection) -> Result<(), VfsError> {
    conn.busy_timeout(Duration::from_secs(10))?;
    conn.execute_batch("BEGIN;")?;
    let _: i64 = conn.query_row("SELECT COUNT(*) FROM sqlite_master;", [], |r| r.get(0))?;
    Ok(())
}

/// True when every committed page of `db` is in the database file itself.
fn wal_is_empty(db: &Path) -> bool {
    fs::metadata(wal_path_for(db)).map_or(true, |m| m.len() == 0)
}

fn compute_local_three_way_dirty_scope(
    c_base: &Connection,
    c_target: &Connection,
    c_branch: &Connection,
) -> Option<DirtyScopeHint> {
    let s1 = compute_changed_pages_scope(c_base, c_target)?;
    let s2 = compute_changed_pages_scope(c_base, c_branch)?;
    Some(both_scopes(s1, s2))
}

/// Stream-hash any file on disk using a fixed 64 KiB buffer (P1-05 — O(1) RAM regardless of
/// multi-GB database size!). Returns full 64-hex-char SHA-256 digest.
///
/// Not for a database that may be open in SQLite: closing the file drops this process's locks on it.
pub fn stream_sha256_file(path: &Path) -> Result<String, VfsError> {
    sha256_of(path, |_| ())
}

/// The hash of what is in a database, whoever has copied it: of every byte, except for those that count commits. A clone of the file and a copy that
/// SQLite made differ only in these. They are in the header, the first 100 bytes, which are the same for every page size and encoding
/// (<https://www.sqlite.org/fileformat2.html#the_database_header>):
/// - 24, 4 bytes: the file change counter
/// - 40, 4 bytes: the schema cookie. A changed schema is also in the pages, in `sqlite_schema`
/// - 92, 8 bytes: the version number of the SQLite that wrote last, and before it the change counter that it's valid for
///
/// `user_version` (60) and the application id (68) count. This is what the database is, not whether somebody has written: whoever changes a row and
/// changes it back can leave the same state behind.
fn state_hash(path: &Path) -> Result<String, VfsError> {
    sha256_of(path, |start| {
        for counter in [24..28, 40..44, 92..100] {
            if let Some(bytes) = start.get_mut(counter) {
                bytes.fill(0);
            }
        }
    })
}

/// For a command that is to be typed. Without it, the target is `main`.
fn to_target(target: &str) -> String {
    if target == "main" { String::new() } else { format!(" --to {}", in_quotes(target)) }
}

/// The hash of this copy, made as `expected` was: older versions hashed every byte.
fn hash_as(expected: &str, copy: &Path) -> Result<String, VfsError> {
    let hash = state_hash(copy)?;
    if hash != expected && stream_sha256_file(copy)? == expected {
        return Ok(expected.into());
    }
    Ok(hash)
}

/// `edit` gets the first 64 KB before they are hashed.
fn sha256_of(path: &Path, edit: impl Fn(&mut [u8])) -> Result<String, VfsError> {
    // raw open: a revision, or a private copy.
    let mut f = File::open(path).map_err(|e| {
        VfsError::S3(S3Error::Config(format!(
            "open '{}' for SHA-256 failed: {e}",
            path.display()
        )))
    })?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut edit = Some(edit);
    loop {
        let n = f.read(&mut buf).map_err(|e| {
            VfsError::S3(S3Error::Config(format!(
                "read '{}' for SHA-256 failed: {e}",
                path.display()
            )))
        })?;
        if n == 0 {
            break;
        }
        if let Some(edit) = edit.take() {
            edit(&mut buf[..n]);
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn ensure_catalog_schema(cat: &Connection) -> Result<(), VfsError> {
    cat.execute_batch(
        "CREATE TABLE IF NOT EXISTS repo_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS revisions (
            rev_id TEXT PRIMARY KEY,
            branch_name TEXT NOT NULL,
            snapshot_path TEXT NOT NULL,
            label TEXT,
            parent_rev_id TEXT,
            strategy TEXT NOT NULL,
            bytes_copied INTEGER NOT NULL,
            sha256 TEXT NOT NULL DEFAULT '',
            created_at_ms INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS branches (
            name TEXT PRIMARY KEY,
            path TEXT NOT NULL,
            parent_branch TEXT,
            fork_rev_id TEXT,
            head_rev_id TEXT NOT NULL,
            strategy TEXT NOT NULL,
            bytes_copied INTEGER NOT NULL,
            ttl_secs INTEGER,
            expires_at_ms INTEGER,
            created_at_ms INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'active'
         );
         CREATE TABLE IF NOT EXISTS data_prs (
            id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            author TEXT NOT NULL,
            branch_name TEXT NOT NULL,
            target_branch TEXT NOT NULL,
            base_rev_id TEXT NOT NULL,
            reviewed_rev_id TEXT NOT NULL DEFAULT '',
            changeset_id TEXT NOT NULL DEFAULT '',
            expected_branch_fingerprint TEXT NOT NULL,
            policy TEXT NOT NULL DEFAULT 'fail',
            granularity TEXT NOT NULL DEFAULT 'column',
            validate_sql_json TEXT NOT NULL DEFAULT '[]',
            status TEXT NOT NULL DEFAULT 'open',
            diff_summary_json TEXT NOT NULL,
            review_note TEXT,
            created_at_ms INTEGER NOT NULL,
            merged_at_ms INTEGER
         );
         CREATE TABLE IF NOT EXISTS changesets (
            id TEXT PRIMARY KEY,
            branch_name TEXT NOT NULL,
            target_branch TEXT NOT NULL,
            base_rev_id TEXT NOT NULL,
            source_rev_id TEXT NOT NULL,
            source_sha256 TEXT NOT NULL,
            changeset_sha256 TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'open',
            invertible INTEGER NOT NULL DEFAULT 1,
            rows_inserted INTEGER NOT NULL DEFAULT 0,
            rows_updated INTEGER NOT NULL DEFAULT 0,
            rows_deleted INTEGER NOT NULL DEFAULT 0,
            payload_json TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL,
            applied_at_ms INTEGER
         );
         CREATE TABLE IF NOT EXISTS audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_ms INTEGER NOT NULL,
            actor TEXT NOT NULL,
            scope TEXT NOT NULL,
            action TEXT NOT NULL,
            target TEXT NOT NULL,
            rev_id TEXT,
            changeset_id TEXT,
            decision TEXT NOT NULL,
            detail TEXT
         );",
    )?;
    // Additive columns for pre-PR#14 catalogs (silently ignored when already present).
    for alter in [
        "ALTER TABLE revisions ADD COLUMN sha256 TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE data_prs ADD COLUMN reviewed_rev_id TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE data_prs ADD COLUMN changeset_id TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE data_prs ADD COLUMN policy TEXT NOT NULL DEFAULT 'fail'",
        "ALTER TABLE data_prs ADD COLUMN granularity TEXT NOT NULL DEFAULT 'column'",
        "ALTER TABLE data_prs ADD COLUMN validate_sql_json TEXT NOT NULL DEFAULT '[]'",
    ] {
        let _ = cat.execute(alter, []);
    }
    Ok(())
}

fn map_changeset_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<LocalChangesetRecord> {
    let payload: String = r.get(12)?;
    let ts: i64 = r.get(13)?;
    let changeset: LogicalChangeset = serde_json::from_str(&payload).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(12, rusqlite::types::Type::Text, Box::new(e))
    })?;
    Ok(LocalChangesetRecord {
        id: r.get(0)?,
        branch_name: r.get(1)?,
        target_branch: r.get(2)?,
        base_rev_id: r.get(3)?,
        source_rev_id: r.get(4)?,
        source_sha256: r.get(5)?,
        changeset_sha256: r.get(6)?,
        status: r.get(7)?,
        status_from: CATALOG.into(),
        invertible: r.get::<_, i64>(8)? != 0,
        rows_inserted: r.get::<_, i64>(9)?.max(0) as usize,
        rows_updated: r.get::<_, i64>(10)?.max(0) as usize,
        rows_deleted: r.get::<_, i64>(11)?.max(0) as usize,
        changeset,
        created_at_ms: ts,
        created_at_iso: format_ts_iso(ts),
        applied_at_ms: r.get(14)?,
    })
}

/// A change in the live database. `rev` is the copy that `apply` made after it, or empty if it didn't get there.
struct Mark {
    since: i64,
    rev: String,
}

/// Whether a change is live, or why nobody knows.
type Known = Result<Option<Mark>, String>;

/// How long somebody waits who only asks, for the whole command.
const PATIENCE: Duration = Duration::from_secs(2);
/// How long an `apply` waits for a database that somebody has locked.
const APPLY_PATIENCE: Duration = Duration::from_secs(10);

/// The live databases that one command has asked, or why one can't be, and until when it waits for answers.
struct Asked {
    until: Instant,
    targets: BTreeMap<String, Result<Connection, String>>,
}

impl Asked {
    fn within(patience: Duration) -> Self {
        Self { until: Instant::now() + patience, targets: BTreeMap::new() }
    }
}

/// The mark of a change under one of these names.
fn look_for_mark(conn: &Connection, names: &[String]) -> rusqlite::Result<Option<Mark>> {
    if names.is_empty() || !conn.query_row("SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = '_litebucket_applied_changesets')", [], |r| r.get(0))? {
        return Ok(None);
    }
    let mut mark = conn.prepare("SELECT applied_at_ms, applied_rev_id FROM _litebucket_applied_changesets WHERE changeset_id = ?1")?;
    for name in names {
        let found = mark.query_row([name], |r| Ok(Mark { since: r.get(0)?, rev: r.get(1)? })).optional()?;
        if found.is_some() {
            return Ok(found);
        }
    }
    Ok(None)
}

/// If this finds no mark, there will never be one. An `apply` that was killed in the middle of its COMMIT can have left the change complete in the
/// WAL, where nobody sees it until all programs have ended. A write in the same transaction as the look takes its place.
fn look_for_the_last_time(target: &Connection, names: &[String]) -> rusqlite::Result<Option<Mark>> {
    target.busy_timeout(APPLY_PATIENCE)?;
    target.pragma_update(None, "synchronous", "FULL")?;
    let tx = rusqlite::Transaction::new_unchecked(target, TransactionBehavior::Immediate)?;
    let mark = look_for_mark(&tx, names)?;
    let version: i32 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    tx.pragma_update(None, "user_version", version)?;
    tx.commit()?;
    Ok(mark)
}

/// The bytes of a text as a database with this `PRAGMA encoding` stores it.
fn text_in(encoding: &str, text: &str) -> Vec<u8> {
    match encoding {
        "UTF-16le" => text.encode_utf16().flat_map(u16::to_le_bytes).collect(),
        "UTF-16be" => text.encode_utf16().flat_map(u16::to_be_bytes).collect(),
        _ => text.into(),
    }
}

fn nobody_knows(target: &str, why: &str) -> String {
    format!("nobody knows whether this change is live in '{target}': {why}. It may be. Ask again when that has changed, or look at the rows, before you discard it or propose it again")
}

/// Something failed after the COMMIT, on a full disk for example. Whoever reads only "failed" does it once more.
fn live_but(what: &str, target: &str, failed: &str, error: VfsError) -> VfsError {
    VfsError::S3(S3Error::Config(format!("{what} is live in '{target}'. Only {failed}: {}", reason(error))))
}

/// An error of ours as a person should read it: nothing here is about S3.
fn reason(error: VfsError) -> String {
    match error {
        VfsError::S3(S3Error::PreconditionFailed(why) | S3Error::NotFound(why) | S3Error::Config(why)) => why,
        other => other.to_string(),
    }
}

const CATALOG: &str = "catalog";
const LIVE: &str = "live database";
const UNKNOWN_STATUS: &str = "unknown";

/// The answer of an `apply` that finds its change live already.
fn recovered(branch: &str, target: &str, base_rev_id: &str, opts: &LogicalMergeOptions, rev: String) -> LocalMergeReport {
    LocalMergeReport {
        reverted_before_at_ms: None,
        schema_changes: Vec::new(),
        gone_with_tables: Vec::new(),
        schema_not_reverted: Vec::new(),
        branch: branch.into(),
        target: target.into(),
        base_rev_id: base_rev_id.into(),
        new_target_rev_id: Some(rev).filter(|rev| !rev.is_empty()),
        mode: "idempotent_recovered".into(),
        applied: true,
        dry_run: false,
        policy: opts.policy.as_str().into(),
        granularity: opts.granularity.as_str().into(),
        tables_created: Vec::new(),
        tables_dropped: Vec::new(),
        rows_inserted: 0,
        rows_updated: 0,
        rows_deleted: 0,
        columns_merged: 0,
        tables_skipped: 0,
        conflicts: Vec::new(),
    }
}

/// When `revert` has taken back what changed from one revision to the other, if it has. An older version doesn't write that down.
fn when_reverted(target: &Connection, from_rev_id: &str, to_rev_id: &str) -> rusqlite::Result<Option<i64>> {
    if !target.query_row("SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = '_litebucket_reverted_changes')", [], |r| r.get(0))? {
        return Ok(None);
    }
    target.query_row("SELECT reverted_at_ms FROM _litebucket_reverted_changes WHERE from_rev_id = ?1 AND to_rev_id = ?2", [from_rev_id, to_rev_id], |r| r.get(0)).optional()
}

pub(crate) fn record_applied_changeset_marker(
    conn: &Connection,
    changeset_id: &str,
    applied_rev_id: &str,
) -> Result<(), VfsError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS _litebucket_applied_changesets (
            changeset_id TEXT PRIMARY KEY,
            applied_rev_id TEXT NOT NULL,
            applied_at_ms INTEGER NOT NULL
         );",
    )?;
    conn.execute(
        "INSERT OR IGNORE INTO _litebucket_applied_changesets (changeset_id, applied_rev_id, applied_at_ms)
         VALUES (?1, ?2, ?3)",
        params![changeset_id, applied_rev_id, Utc::now().timestamp_millis()],
    )?;
    Ok(())
}

fn rusqlite_val_to_json(v: rusqlite::types::Value) -> serde_json::Value {
    match v {
        rusqlite::types::Value::Null => serde_json::Value::Null,
        rusqlite::types::Value::Integer(i) => serde_json::Value::from(i),
        rusqlite::types::Value::Real(f) => serde_json::Number::from_f64(f)
            .map(serde_json::Value::Number)
            .unwrap_or_else(|| serde_json::Value::String(f.to_string())),
        rusqlite::types::Value::Text(s) => serde_json::Value::String(s),
        rusqlite::types::Value::Blob(b) => {
            use base64::Engine as _;
            serde_json::json!({ "$blob_b64": base64::engine::general_purpose::STANDARD.encode(b) })
        }
    }
}

/// Fail-closed `fsync` on a regular file (P0-03). Never ignores sync errors on durable paths!
fn sync_file(path: &Path) -> Result<(), VfsError> {
    if should_fail_durable_sync_for_test() {
        return Err(VfsError::S3(S3Error::Config(format!(
            "injected durable fsync failure on '{}'",
            path.display()
        ))));
    }
    // raw open: a private copy that was just written, before it gets its name.
    let f = File::open(path).map_err(|e| {
        VfsError::S3(S3Error::Config(format!(
            "open '{}' for durable fsync failed: {e}",
            path.display()
        )))
    })?;
    f.sync_all().map_err(|e| {
        VfsError::S3(S3Error::Config(format!(
            "durable fsync failed on '{}': {e}",
            path.display()
        )))
    })
}

/// Fail-closed `fsync` on the parent directory after atomic rename (P0-03).
fn sync_parent_dir(path: &Path) -> Result<(), VfsError> {
    if should_fail_durable_sync_for_test() {
        return Err(VfsError::S3(S3Error::Config(format!(
            "injected durable parent-dir fsync failure for '{}'",
            path.display()
        ))));
    }
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    // raw open: a directory.
    let dir = File::open(parent).map_err(|e| {
        VfsError::S3(S3Error::Config(format!(
            "open parent dir '{}' for durable fsync failed: {e}",
            parent.display()
        )))
    })?;
    dir.sync_all().map_err(|e| {
        VfsError::S3(S3Error::Config(format!(
            "durable parent-dir fsync failed on '{}': {e}",
            parent.display()
        )))
    })
}

/// Attempt OS-native Copy-on-Write filesystem reflink (`FICLONE` on Linux Btrfs/XFS, `clonefile`
/// on macOS APFS). Returns `Ok(true)` if zero-copy reflink succeeded, `Ok(false)` if unsupported
/// on the underlying filesystem (e.g. ext4, tmpfs, overlayfs).
/// Note: durable `fsync` is performed explicitly by the caller so sync errors are NEVER swallowed!
///
/// `live` is the connection that has `src` open. Without one, nobody may have it open in SQLite.
fn try_fs_reflink(src: &Path, dst: &Path, live: Option<&Connection>) -> std::io::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        const FICLONE: libc::c_ulong = 0x4004_9409;
        let (borrowed, opened);
        let src_fd = if let Some(conn) = live {
            borrowed = borrow_main_file(conn);
            let Some(file) = &borrowed else { return Ok(false) };
            file.as_raw_fd()
        } else {
            // raw open: a revision.
            opened = File::open(src)?;
            opened.as_raw_fd()
        };
        // raw open: a private copy.
        let dst_f = File::options().read(true).write(true).create(true).truncate(true).open(dst)?;
        if crate::wip_copy::clones_can_lack_pages(&dst_f) {
            // SAFETY: as below. It's still empty, so cloning it onto itself only says whether this file system can clone.
            if unsafe { libc::ioctl(dst_f.as_raw_fd(), FICLONE as _, dst_f.as_raw_fd()) } == 0 {
                crate::wip_copy::say_that_it_copies(&dst_f);
            }
            return Ok(false);
        }
        AT_PLACE_FOR_TEST.get()("cloning");
        // SAFETY: Valid file descriptors; FICLONE is a standard Linux ioctl taking src_fd by value.
        let rc = unsafe { libc::ioctl(dst_f.as_raw_fd(), FICLONE as _, src_fd) };
        if rc == 0 {
            return Ok(true);
        }
        let _ = fs::remove_file(dst);
        Ok(false)
    }
    #[cfg(target_os = "macos")]
    {
        // Takes a path, and opens no descriptor that would have to be closed.
        let _ = live;
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        unsafe extern "C" {
            fn clonefile(
                src: *const libc::c_char,
                dst: *const libc::c_char,
                flags: u32,
            ) -> libc::c_int;
        }
        let _ = fs::remove_file(dst);
        let c_src = CString::new(src.as_os_str().as_bytes())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL in src"))?;
        let c_dst = CString::new(dst.as_os_str().as_bytes())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL in dst"))?;
        // SAFETY: Valid NUL-terminated paths; flags=0 uses default APFS CoW clonefile semantics.
        let rc = unsafe { clonefile(c_src.as_ptr(), c_dst.as_ptr(), 0) };
        if rc == 0 {
            return Ok(true);
        }
        let _ = fs::remove_file(dst);
        Ok(false)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (src, dst, live);
        Ok(false)
    }
}

/// Capture a **100% WAL-consistent, fail-closed durable** snapshot of `src` into `dst` (P0-03).
/// Never runs `PRAGMA wal_checkpoint(TRUNCATE)` on `src` so live DB writers and external WAL
/// replicators (such as Litestream) are never blocked or interfered with.
pub fn capture_consistent_snapshot(
    src: &Path,
    dst: &Path,
) -> Result<(SnapshotStrategy, u64), VfsError> {
    capture_consistent_snapshot_inner(src, dst, true, false)
}

/// Same as ephemeral snapshot capture, reusing an already-open `src_conn` so
/// snapshot capture does not falsely bump `src_conn`'s `PRAGMA data_version` fence.
fn capture_consistent_snapshot_ephemeral_with_conn(
    src: &Path,
    src_conn: &Connection,
    dst: &Path,
    allow_wal_truncate: bool,
) -> Result<(SnapshotStrategy, u64), VfsError> {
    capture_consistent_snapshot_with_conn(src, src_conn, dst, false, allow_wal_truncate)
}

fn capture_consistent_snapshot_inner(
    src: &Path,
    dst: &Path,
    durable: bool,
    allow_wal_truncate: bool,
) -> Result<(SnapshotStrategy, u64), VfsError> {
    let src_conn = open_existing(src)?;
    src_conn.busy_timeout(Duration::from_secs(10))?;
    capture_consistent_snapshot_with_conn(src, &src_conn, dst, durable, allow_wal_truncate)
}

fn capture_consistent_snapshot_with_conn(
    src: &Path,
    src_conn: &Connection,
    dst: &Path,
    durable: bool,
    allow_wal_truncate: bool,
) -> Result<(SnapshotStrategy, u64), VfsError> {
    let parent = dst.parent().ok_or_else(|| {
        VfsError::S3(S3Error::Config(format!(
            "snapshot destination '{}' has no parent dir",
            dst.display()
        )))
    })?;
    fs::create_dir_all(parent).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    // Keeps other processes from sweeping `tmp`, and removes it if we return early.
    let wip = wip_copy_in(parent)?;
    let tmp = wip.path().to_path_buf();

    // Fast zero-copy OS reflink (`FICLONE` / `clonefile`) path:
    //
    // NEVER run `PRAGMA wal_checkpoint(TRUNCATE)` on live `main` or external DBs
    // (`allow_wal_truncate == false`): SQLite's `TRUNCATE` checkpoint acquires
    // `WAL_WRITE_LOCK` FIRST and holds it for the entire `busy_timeout` while waiting
    // for active WAL readers (such as Litestream) to release their read-marks, starving
    // concurrent writers for seconds and interfering with external WAL replicators.
    //
    // Even for private branch files (`allow_wal_truncate == true`) or already-clean WALs,
    // bound the fast-path lock wait to 5 ms and skip completely if `src_conn` already has
    // an open transaction (e.g. fenced restore's `BEGIN EXCLUSIVE`).
    let mut reflink_ok = false;
    let wal_path = wal_path_for(src);
    if src_conn.is_autocommit() {
        let already_clean_wal = fs::metadata(&wal_path).map(|m| m.len() == 0).unwrap_or(true);
        let prev_busy_ms: i64 = src_conn
            .query_row("PRAGMA busy_timeout;", [], |r| r.get(0))
            .unwrap_or(10_000);
        let wal_ckpt_ok = if already_clean_wal {
            true
        } else if allow_wal_truncate {
            let _ = src_conn.busy_timeout(Duration::from_millis(5));
            let ok = src_conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                    let busy: i64 = r.get(0)?;
                    let log: i64 = r.get(1)?;
                    let ckpt: i64 = r.get(2)?;
                    Ok(busy == 0 && (log <= 0 || log == ckpt))
                })
                .unwrap_or(false);
            let _ = src_conn.busy_timeout(Duration::from_millis(prev_busy_ms.max(0) as u64));
            ok
        } else {
            false
        };
        if wal_ckpt_ok {
            let _ = src_conn.busy_timeout(Duration::from_millis(5));
            let locked = src_conn.execute_batch("BEGIN IMMEDIATE;").is_ok();
            let _ = src_conn.busy_timeout(Duration::from_millis(prev_busy_ms.max(0) as u64));
            if locked {
                let wal_empty = fs::metadata(&wal_path).map(|m| m.len() == 0).unwrap_or(true);
                if wal_empty && try_fs_reflink(src, &tmp, Some(src_conn)).unwrap_or(false) {
                    reflink_ok = true;
                }
                let _ = src_conn.execute_batch("ROLLBACK;");
            }
        }
    }

    let (strategy, bytes_copied) = if reflink_ok {
        if durable && let Err(e) = sync_file(&tmp) {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        (SnapshotStrategy::Reflink, 0u64)
    } else {
        // Verified WAL-consistent online backup fallback (works under concurrent writers & readers!).
        let _ = fs::remove_file(&tmp);
        let is_wal_mode = src_conn
            .query_row("PRAGMA journal_mode;", [], |r| r.get::<_, String>(0))
            .map(|m| m.eq_ignore_ascii_case("wal"))
            .unwrap_or(false);
        let wal_before = file_identity(&wal_path);
        let mut dst_conn = Connection::open(&tmp)?;
        dst_conn.execute_batch("PRAGMA synchronous = OFF; PRAGMA journal_mode = DELETE;")?;
        {
            let backup = rusqlite::backup::Backup::new(src_conn, &mut dst_conn)?;
            if is_wal_mode {
                // In WAL mode, `Backup::step(-1)` holds ONLY a WAL read snapshot (never
                // blocks writers!), finishes in a single pass with zero restarts under
                // concurrent writers, and avoids multi-second per-chunk sleep delays.
                let deadline = Instant::now() + Duration::from_secs(10);
                loop {
                    match backup.step(-1)? {
                        rusqlite::backup::StepResult::Done => break,
                        rusqlite::backup::StepResult::More => continue,
                        rusqlite::backup::StepResult::Busy
                        | rusqlite::backup::StepResult::Locked => {
                            if Instant::now() >= deadline {
                                return Err(VfsError::S3(S3Error::Config(format!(
                                    "WAL backup snapshot timed out on '{}'",
                                    src.display()
                                ))));
                            }
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        _ => break,
                    }
                }
            } else {
                let say = |line: &str| crate::vfs::say_on_stderr(line, Instant::now());
                copy_beside_writers(src_conn, &backup, WAIT_FOR_ALL_OF, Duration::from_secs(10), say)?;
            }
        }
        dst_conn.execute_batch("PRAGMA synchronous = FULL;")?;
        drop(dst_conn);
        // `src_conn` has read, so its lock keeps the WAL where it is until it closes. If the WAL went
        // away all the same, the lock was lost, and others wrote to the file while we copied it.
        if file_identity(&wal_path) != wal_before {
            return Err(VfsError::S3(S3Error::Config(format!(
                "'{}' was changed while it was being copied, so no snapshot was stored. Try again",
                src.display()
            ))));
        }
        if durable && let Err(e) = sync_file(&tmp) {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        let sz = fs::metadata(&tmp).map(|m| m.len()).unwrap_or(0);
        (SnapshotStrategy::Backup, sz)
    };

    fs::rename(&tmp, dst).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        VfsError::S3(S3Error::Config(format!("atomic snapshot rename failed: {e}")))
    })?;
    if durable {
        sync_parent_dir(dst)?;
    }
    AT_PLACE_FOR_TEST.get()("copied");
    Ok((strategy, bytes_copied))
}

/// A name for a copy that nobody else needs. The copy goes with this value, and if the process is killed, with the next command.
fn wip_copy_in(dir: &Path) -> Result<WipCopy, VfsError> {
    WipCopy::new_in(dir).map_err(|e| VfsError::S3(S3Error::Config(format!("cannot write in '{}': {e}", dir.display()))))
}

/// The last step before the catalog's COMMIT that makes a copy a revision. Until then, it's cleared away if the process is killed.
fn put_in_place(copy: &WipCopy, snap_path: &Path) -> Result<(), VfsError> {
    fs::rename(copy.path(), snap_path).map_err(|e| VfsError::S3(S3Error::Config(format!("atomic snapshot rename failed: {e}"))))?;
    sync_parent_dir(snap_path)
}

/// For a database that isn't in WAL mode: up to this size, a busy app has to wait once until all of it is copied. At 1 GB, that took 0.5 to 2 s. Rails,
/// Python and better-sqlite3 give up after 5 s.
const WAIT_FOR_ALL_OF: u64 = 1024 * 1024 * 1024;

/// Copy a database that isn't in WAL mode, a megabyte at a time, so that its writers hardly wait. But SQLite starts over whenever somebody has written
/// in between, and beside a busy app that may never end. So after three times, up to the size `wait_for`, everything is copied in one step. A larger
/// one goes on until there's a gap, and says so after `patience`.
fn copy_beside_writers(
    src: &Connection,
    backup: &rusqlite::backup::Backup<'_, '_>,
    wait_for: u64,
    patience: Duration,
    mut say: impl FnMut(&str) -> bool,
) -> Result<(), VfsError> {
    use rusqlite::backup::StepResult;
    let (began, mut started_over, mut left, mut pages, mut said) = (Instant::now(), 0, i32::MAX, 256, false);
    loop {
        match backup.step(pages)? {
            StepResult::Done => return Ok(()),
            StepResult::More => {
                let now = backup.progress().remaining;
                started_over += u32::from(now >= left);
                left = now;
            }
            _ => {} // somebody is writing
        }
        if started_over >= 3 && pages > 0 {
            if main_file_len(src)? <= wait_for {
                // Or writers would also wait for the disk. If it can't be read, the copy says so.
                let _ = read_into_memory(src);
                pages = -1;
                continue;
            }
            if !said && began.elapsed() >= patience {
                said = say(&format!(
                    "'{}' is still being copied. An app keeps writing to it, and SQLite has started over {started_over} times because of that. The app isn't held up. The copy ends as soon as nobody writes for a moment. In WAL mode (PRAGMA journal_mode = WAL), nobody has to wait",
                    src.path().unwrap_or_default()
                ));
            }
        }
        AT_PLACE_FOR_TEST.get()("between two steps");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// The checksum of a new copy, and then whether it's a whole database. In this order: the check follows the tables through the file, 4 KB at a time. If the
/// copy isn't in memory any more, that's 270,000 reads per GB, and many a cloud disk allows 3,000 in a second. The checksum reads it from the beginning
/// to the end, in large pieces, and then it's in memory for the check.
fn checksum_and_check(copy: &Path) -> Result<String, VfsError> {
    let sha256 = stream_sha256_file(copy)?;
    AT_PLACE_FOR_TEST.get()("revision hashed");
    check_new_snapshot(copy, true)?;
    Ok(sha256)
}

/// A check goes through the tables, and asks for 4 KB at a time. On a server with little memory, a large copy isn't in memory any more by then, and a cloud
/// disk answers 1,500 such questions in a second: that's 3 minutes per GB. With `mmap`, the system reads 128 KB around each place.
///
/// If the disk can't read one of them, there's no error: the process ends with SIGBUS. So this is only for a file that was read as a whole just before, and that
/// nobody makes shorter, never for the app's. And never in the app's process: that would be the one that ends. What is mapped also counts as the process's memory,
/// by which others decide whether to restart it.
fn read_large_pieces(conn: &Connection) -> rusqlite::Result<()> {
    if CHECKS_MAY_MAP.load(Ordering::Relaxed) { conn.execute_batch("PRAGMA mmap_size = 1099511627776;") } else { Ok(()) }
}

/// A snapshot that is kept has to be a whole database, whatever may have gone wrong. This takes about
/// a second per GB, and does not notice rows that are wrong but well-formed. `verify` also compares
/// the indexes, which takes ten times as long.
///
/// `restore` does not ask: it must work on a damaged database too, and keeps what was there.
fn check_new_snapshot(snap: &Path, was_just_read: bool) -> Result<(), VfsError> {
    let check = Connection::open_with_flags(snap, OpenFlags::SQLITE_OPEN_READ_ONLY).and_then(|conn| {
        conn.execute_batch("PRAGMA cache_size = -65536;")?;
        if was_just_read {
            read_large_pieces(&conn)?;
        }
        conn.query_row("PRAGMA quick_check(1);", [], |r| r.get::<_, String>(0))
    });
    let problem = match check {
        Ok(ok) if ok == "ok" => return Ok(()),
        Ok(problem) => Ok(problem),
        Err(e) if matches!(e.sqlite_error_code(), Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase)) => Ok(e.to_string()),
        Err(e) => Err(e),
    };
    let _ = fs::remove_file(snap);
    Err(VfsError::S3(S3Error::Config(match problem {
        Ok(problem) => format!("the snapshot is damaged, so it was not stored ({problem}). If this happens again, the database itself is damaged: see `litebucket verify`"),
        // On a full disk, SQLite can't even open it.
        Err(e) => format!("nobody could check the snapshot, so it was not stored ({e})"),
    })))
}

/// Copy a revision. Not with `fs::copy` or `io::copy`: they clone where they can, see `clones_can_lack_pages`.
fn copy_by_reading(src: &Path, dst: &Path) -> std::io::Result<u64> {
    // raw open: a revision, and a private copy.
    let (mut src, mut dst) = (File::open(src)?, File::create(dst)?);
    dst.set_permissions(src.metadata()?.permissions())?;
    let (mut buf, mut copied) = (vec![0; 1024 * 1024], 0);
    loop {
        let n = read_full_or_eof(&mut src, &mut buf)?;
        if n == 0 {
            return Ok(copied);
        }
        dst.write_all(&buf[..n])?;
        copied += n as u64;
    }
}

fn clone_immutable_snapshot_to_writable(
    src_snap: &Path,
    parent: &Path,
) -> Result<(WipCopy, SnapshotStrategy, u64), VfsError> {
    fs::create_dir_all(parent).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    // Keeps other processes from sweeping `tmp`, and removes it if we return early.
    let wip = wip_copy_in(parent)?;
    let tmp = wip.path().to_path_buf();

    let (strategy, bytes_copied) = if try_fs_reflink(src_snap, &tmp, None).unwrap_or(false) {
        if let Err(e) = sync_file(&tmp) {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        (SnapshotStrategy::Reflink, 0u64)
    } else {
        let copied = copy_by_reading(src_snap, &tmp).map_err(|e| {
            let _ = fs::remove_file(&tmp);
            VfsError::S3(S3Error::Config(format!("branch copy failed: {e}")))
        })?;
        if let Err(e) = sync_file(&tmp) {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        (SnapshotStrategy::Backup, copied)
    };

    Ok((wip, strategy, bytes_copied))
}

fn ensure_outbox_columns(conn: &Connection) -> Result<(), VfsError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS _litebucket_outbox (
            id TEXT PRIMARY KEY,
            branch TEXT NOT NULL DEFAULT '',
            kind TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            idempotency_key TEXT UNIQUE,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            claimed_by TEXT,
            lease_until_ms INTEGER,
            next_retry_at_ms INTEGER NOT NULL DEFAULT 0,
            created_at_ms INTEGER NOT NULL,
            dispatched_at_ms INTEGER
         );",
    )?;
    for alter in [
        "ALTER TABLE _litebucket_outbox ADD COLUMN branch TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE _litebucket_outbox ADD COLUMN idempotency_key TEXT",
        "ALTER TABLE _litebucket_outbox ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE _litebucket_outbox ADD COLUMN last_error TEXT",
        "ALTER TABLE _litebucket_outbox ADD COLUMN claimed_by TEXT",
        "ALTER TABLE _litebucket_outbox ADD COLUMN lease_until_ms INTEGER",
        "ALTER TABLE _litebucket_outbox ADD COLUMN next_retry_at_ms INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE _litebucket_outbox ADD COLUMN dispatched_at_ms INTEGER",
    ] {
        let _ = conn.execute(alter, []);
    }
    Ok(())
}

/// P0-03 helper: verify every table touched by `cs` falls inside `allowed_tables`.
fn verify_changeset_tables_within_scope(
    cs: &LogicalChangeset,
    allowed_tables: &BTreeSet<String>,
) -> Result<(), VfsError> {
    let mut touched: BTreeSet<&str> = BTreeSet::new();
    for (tbl, _) in &cs.tables_to_create {
        touched.insert(tbl.as_str());
    }
    for tbl in &cs.tables_to_drop {
        touched.insert(tbl.as_str());
    }
    for tc in &cs.table_changes {
        touched.insert(tc.table.as_str());
    }
    for tbl in touched {
        if !allowed_tables.contains(tbl) {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "changeset touches table '{tbl}' outside approved allowed_tables scope"
            ))));
        }
    }
    Ok(())
}

/// P0-03 helper: verify that apply/validate `opts` do not weaken or diverge from the changeset's
/// cryptographically signed [`ChangesetApprovalBinding`].
fn verify_opts_against_binding(
    cs: &LogicalChangeset,
    target_branch: &str,
    opts: &LogicalMergeOptions,
) -> Result<(), VfsError> {
    let Some(ref b) = cs.binding else {
        return Ok(());
    };
    if b.target_branch != target_branch {
        return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
            "changeset target '{target_branch}' does not match bound target '{}'",
            b.target_branch
        ))));
    }
    if let Some(ref allowed) = b.allowed_tables {
        verify_changeset_tables_within_scope(cs, allowed)?;
    }
    if opts.policy != b.policy {
        return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
            "apply policy '{}' diverges from approved changeset binding '{}'",
            opts.policy.as_str(),
            b.policy.as_str()
        ))));
    }
    if opts.granularity != b.granularity {
        return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
            "apply granularity '{}' diverges from approved changeset binding '{}'",
            opts.granularity.as_str(),
            b.granularity.as_str()
        ))));
    }
    for required_sql in &b.validator_sqls {
        if !opts.validate_sql.contains(required_sql) {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "apply options omitted bound validator SQL '{required_sql}'"
            ))));
        }
    }
    for (k, v) in &opts.conflict_overrides {
        if b.conflict_overrides.get(k) != Some(v) {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "apply options supplied unapproved conflict override for '{k}'"
            ))));
        }
    }
    Ok(())
}

/// Cross-thread & cross-process exclusive advisory file lock (`flock(LOCK_EX)` on Unix) used by
/// P0-04 fenced restoration.
struct ExclusiveFileLock {
    _file: File,
}

impl ExclusiveFileLock {
    fn acquire(lock_path: &Path) -> Result<Self, VfsError> {
        if let Some(parent) = lock_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        }
        // raw open: not a database.
        let file = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)
            .map_err(|e| {
                VfsError::S3(S3Error::Config(format!(
                    "open restore lock '{}' failed: {e}",
                    lock_path.display()
                )))
            })?;
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: Valid open file descriptor passed to standard POSIX/BSD flock(LOCK_EX).
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
            if rc != 0 {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "acquire exclusive restore lock '{}' failed: {}",
                    lock_path.display(),
                    std::io::Error::last_os_error()
                ))));
            }
        }
        Ok(Self { _file: file })
    }
}

impl Drop for ExclusiveFileLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: Valid open file descriptor still owned by `self._file`.
            unsafe {
                libc::flock(self._file.as_raw_fd(), libc::LOCK_UN);
            }
        }
    }
}

/// Helper to create a branch-scoped transactional side-effect outbox table (`_litebucket_outbox`)
/// so external actions (emails, webhooks, payments, railcar releases) triggered inside a
/// speculative branch are recorded relationally and reviewed/dispatched ONLY after approved merge!
pub fn record_deferred_side_effect(
    conn: &Connection,
    kind: &str,
    payload_json: &str,
) -> Result<i64, VfsError> {
    let key = uuid::Uuid::new_v4().to_string();
    record_deferred_side_effect_with_key(conn, "", kind, payload_json, &key)
}

/// Idempotent variant of [`record_deferred_side_effect`] binding an explicit `branch` and
/// `idempotency_key` (P1-08). Duplicate `idempotency_key` inserts are ignored cleanly.
pub fn record_deferred_side_effect_with_key(
    conn: &Connection,
    branch: &str,
    kind: &str,
    payload_json: &str,
    idempotency_key: &str,
) -> Result<i64, VfsError> {
    ensure_outbox_columns(conn)?;
    let id = uuid::Uuid::new_v4().to_string();
    let now_ms = Utc::now().timestamp_millis();
    conn.execute(
        "INSERT OR IGNORE INTO _litebucket_outbox (id, branch, kind, payload_json, idempotency_key, status, attempts, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, 'pending', 0, ?6)",
        params![id, branch, kind, payload_json, idempotency_key, now_ms],
    )?;
    Ok(conn.last_insert_rowid())
}

// Re-export helpers + universal vocabulary aliases (RFC §5) for ergonomic use
pub use LocalBranchRepo as BranchRepository;
pub use crate::logical::{
    MergeConflictPolicy as LocalMergeConflictPolicy, RowChange as LocalRowChange,
    TableDiffEntry as LocalTableDiffEntry, TableRowDiff as LocalTableRowDiff,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    /// The check is the last one that looks at a new copy, see [`checksum_and_check`]. Nothing of a damaged one stays, and its checksum isn't written down.
    #[test]
    fn a_copy_is_checked_after_its_checksum() {
        thread_local! {
            static COPIES: RefCell<(PathBuf, &'static str)> = const { RefCell::new((PathBuf::new(), "")) };
        }
        let dir = std::env::temp_dir().join(format!("checksum-first-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(&dir).unwrap();
        let open = |name: &str| {
            let db = dir.join(name);
            Connection::open(&db).unwrap().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, x); WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100) INSERT INTO t SELECT i, zeroblob(500) FROM n").unwrap();
            db
        };
        let (new, old) = (open("new.sqlite3"), open("old.sqlite3"));
        let (repo, _) = LocalBranchRepo::init(&old).unwrap();
        for (way, db, damaged_when) in [("init", &new, "revision hashed"), ("checkpoint", &old, "revision hashed"), ("merkle", &old, "copied")] {
            let copies = dir.join(".litebucket").join(db.file_name().unwrap()).join("revisions");
            let files = || fs::read_dir(&copies).map_or(Vec::new(), |dir| dir.map(|f| f.unwrap().path()).collect::<Vec<_>>());
            let before = (files().len(), repo.log(None, 100).unwrap().len());
            COPIES.set((copies.clone(), damaged_when));
            AT_PLACE_FOR_TEST.set(|place| {
                COPIES.with_borrow(|(dir, when)| {
                    if place == *when {
                        let copy = fs::read_dir(dir).unwrap().map(|f| f.unwrap().path()).max_by_key(|f| (f.file_name().unwrap().to_str().unwrap().starts_with(".wip-"), f.metadata().unwrap().len())).unwrap();
                        let mut bytes = fs::read(&copy).unwrap();
                        bytes[3 * 4096..4 * 4096].fill(0xA5);
                        fs::write(&copy, bytes).unwrap();
                    }
                });
            });
            let make = || match way {
                "init" => LocalBranchRepo::init(db).map(|_| ()),
                "checkpoint" => repo.checkpoint("main", None).map(|_| ()),
                _ => repo.checkpoint_with_merkle("main", None).map(|_| ()),
            };
            let error = make().expect_err(way).to_string();
            AT_PLACE_FOR_TEST.set(|_| ());
            assert!(error.contains("the snapshot is damaged, so it was not stored"), "{way}: {error}");
            assert_eq!((files().len(), repo.log(None, 100).unwrap().len()), before, "{way} has left something");
            make().unwrap_or_else(|e| panic!("{way}, without damage: {e}"));
        }
        let (repo, first) = LocalBranchRepo::init(&new).unwrap();
        assert!(repo.verify(&first.initial_rev_id).unwrap().ok);
        fs::remove_dir_all(&dir).unwrap();
    }

    /// On a full disk, SQLite can't open a copy, and the catalog can't be read. Neither says anything about the database or the revision.
    #[test]
    fn a_step_that_fails_is_no_damage_and_no_missing_revision() {
        let dir = std::env::temp_dir().join(format!("no-damage-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(&dir).unwrap();
        let (gone, damaged) = (dir.join("gone"), dir.join("damaged"));
        fs::write(&damaged, "not a database".repeat(100)).unwrap();
        for (copy, is_damage) in [(gone, false), (damaged, true)] {
            let error = check_new_snapshot(&copy, true).unwrap_err().to_string();
            assert_eq!((error.contains("is damaged"), error.contains("nobody could check")), (is_damage, !is_damage), "{error}");
        }

        let db = dir.join("app.sqlite3");
        Connection::open(&db).unwrap().execute_batch("CREATE TABLE t (x)").unwrap();
        let (repo, first) = LocalBranchRepo::init(&db).unwrap();
        let compare = || repo.diff("main", &first.initial_rev_id, true, false, 1).map(|_| ()).map_err(|e| e.to_string());
        assert_eq!(compare(), Ok(()));
        repo.open_catalog().unwrap().execute("UPDATE revisions SET bytes_copied = 'unreadable'", []).unwrap();
        let error = compare().unwrap_err();
        assert!(!error.contains("not found"), "{error}");
        repo.open_catalog().unwrap().execute("DELETE FROM revisions", []).unwrap();
        let error = compare().unwrap_err();
        assert!(error.contains("not found"), "{error}");
        fs::remove_dir_all(&dir).unwrap();
    }

    /// An app that writes without a pause. A small database is copied in one step, and a larger one only when the app stops: until then it's never held up.
    /// It writes from inside the copy, between two steps. On a thread it could wait for a core for so long that a copy fits in, and that's a pause.
    #[test]
    fn a_copy_beside_an_app_that_never_pauses() {
        struct App {
            conn: Connection,
            writes: u32,
            lines: u32,
            since_the_line: u32,
            stopped: bool,
        }
        thread_local! {
            static APP: RefCell<Option<App>> = const { RefCell::new(None) };
        }
        AT_PLACE_FOR_TEST.set(|place| {
            APP.with_borrow_mut(|app| {
                let Some(app) = app.as_mut().filter(|app| place == "between two steps" && !app.stopped) else { return };
                // Another value each time: SQLite doesn't write a row that stays the same.
                app.conn.execute_batch("UPDATE t SET v = v + 1 WHERE id = 1").unwrap();
                app.writes += 1;
                app.since_the_line += app.lines.min(1);
                // Without a line it would go on for good.
                app.stopped = app.since_the_line == 20 || app.writes == 5000;
            });
        });
        const NEVER: Duration = Duration::from_secs(3600);
        for (wait_for, patience, comes_first) in [(u64::MAX, NEVER, "the copy"), (0, Duration::from_millis(200), "the app's end")] {
            let dir = std::env::temp_dir().join(format!("never-pauses-{}", uuid::Uuid::new_v4().simple()));
            fs::create_dir_all(&dir).unwrap();
            let open = |name: &str| {
                let conn = Connection::open(dir.join(name)).unwrap();
                conn.execute_batch("PRAGMA synchronous = OFF").unwrap();
                conn
            };
            let conn = open("app.sqlite3");
            conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v); WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000) INSERT INTO t SELECT i, zeroblob(1000) FROM n").unwrap();
            APP.set(Some(App { conn, writes: 0, lines: 0, since_the_line: 0, stopped: false }));
            let (src, mut dst) = (open("app.sqlite3"), open("copy.sqlite3"));
            let backup = rusqlite::backup::Backup::new(&src, &mut dst).unwrap();
            copy_beside_writers(&src, &backup, wait_for, patience, |line| {
                assert!(line.contains("app.sqlite3"), "{line}");
                APP.with_borrow_mut(|app| app.as_mut().unwrap().lines += 1);
                true
            })
            .unwrap();
            let app = APP.take().unwrap();
            let first = if app.stopped { "the app's end" } else { "the copy" };
            assert_eq!((first, app.lines), (comes_first, u32::from(wait_for == 0)), "after {} writes", app.writes);
            drop(backup);
            let copied = dst.query_row("SELECT count(*), (SELECT v FROM t WHERE id = 1) FROM t", [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, u32>(1)?))).unwrap();
            assert_eq!(copied, (20000, app.writes), "all rows, and the app's last write");
            drop((app, src, dst));
            fs::remove_dir_all(&dir).unwrap();
        }
        AT_PLACE_FOR_TEST.set(|_| ());
    }

    /// Neither the app's file nor a revision, and not even as a try: where that works, pages can be missing.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_kernel_that_can_leave_out_pages_is_never_asked_for_a_clone() {
        thread_local! {
            static ASKED: Cell<u32> = const { Cell::new(0) };
        }
        const BTRFS: u32 = 0x9123_683E;
        AT_PLACE_FOR_TEST.set(|place| ASKED.set(ASKED.get() + u32::from(place == "cloning")));
        for (kernel, clones) in [("7.3.7", false), ("7.3.8", true)] {
            crate::wip_copy::AS_IF_ON.set(Some((BTRFS, kernel)));
            let dir = std::env::temp_dir().join(format!("never-asked-{}", uuid::Uuid::new_v4().simple()));
            fs::create_dir_all(&dir).unwrap();
            let db = dir.join("app.sqlite3");
            Connection::open(&db).and_then(|c| c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")).unwrap();
            let (repo, _) = LocalBranchRepo::init(&db).unwrap();
            assert_eq!(ASKED.replace(0) > 0, clones, "init, {kernel}");
            repo.branch("main", "b", None, None, false).unwrap();
            assert_eq!(ASKED.replace(0) > 0, clones, "branch, {kernel}");
            fs::remove_dir_all(&dir).unwrap();
        }
        crate::wip_copy::AS_IF_ON.set(None);
        AT_PLACE_FOR_TEST.set(|_| ());
    }

    #[test]
    fn a_clone_and_a_copy_by_sqlite_have_the_same_state() {
        for page_size in [512, 1024, 4096, 32768, 65536] {
            for encoding in ["UTF-8", "UTF-16le", "UTF-16be"] {
                for auto_vacuum in ["NONE", "FULL"] {
                    the_same_state(&format!("PRAGMA page_size = {page_size}; PRAGMA encoding = '{encoding}'; PRAGMA auto_vacuum = {auto_vacuum};"));
                }
            }
        }
    }

    fn the_same_state(kind: &str) {
        let dir = std::env::temp_dir().join(format!("lb-state-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.sqlite3");
        let app = Connection::open(&db).unwrap();
        app.execute_batch(&format!("{kind} PRAGMA synchronous = OFF; PRAGMA journal_mode = WAL;")).unwrap();
        app.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER); INSERT INTO t VALUES (1, 1), (2, 2); CREATE INDEX i ON t (n); PRAGMA user_version = 3;")
            .unwrap();
        // Something is in the WAL, so SQLite has to copy it.
        let copy = dir.join("copy");
        assert_eq!(capture_consistent_snapshot(&db, &copy).unwrap().0, SnapshotStrategy::Backup);
        // Once it's empty, the disk can clone the file: byte for byte.
        drop(app);
        let clone = dir.join("clone");
        fs::copy(&db, &clone).unwrap();

        let bytes = |path: &Path| stream_sha256_file(path).unwrap();
        assert_ne!(bytes(&clone), bytes(&copy), "{kind} then this test shows nothing");
        assert_eq!(state_hash(&clone).unwrap(), state_hash(&copy).unwrap(), "{kind}");
        // What an older version has stored.
        for expected in [bytes(&copy), state_hash(&clone).unwrap()] {
            assert_eq!(hash_as(&expected, &copy).unwrap(), expected, "{kind}");
        }
        // Everything else counts.
        for change in ["UPDATE t SET n = 3 WHERE id = 2", "PRAGMA user_version = 4", "PRAGMA application_id = 1", "DROP INDEX i", "CREATE TABLE u (id INTEGER)", "PRAGMA writable_schema = ON; UPDATE sqlite_schema SET sql = sql || ' ' WHERE name = 't'"] {
            let other = dir.join("other");
            fs::copy(&clone, &other).unwrap();
            Connection::open(&other).unwrap().execute_batch(change).unwrap();
            assert_ne!(state_hash(&other).unwrap(), state_hash(&clone).unwrap(), "{kind} {change}");
            assert_ne!(hash_as(&bytes(&clone), &other).unwrap(), bytes(&clone), "{kind} {change}");
        }
        // Changed and changed back: that's what it was.
        Connection::open(&clone).unwrap().execute_batch("UPDATE t SET n = 3 WHERE id = 2; UPDATE t SET n = 2 WHERE id = 2").unwrap();
        assert_eq!(state_hash(&clone).unwrap(), state_hash(&copy).unwrap(), "{kind}");
        let _ = fs::remove_dir_all(&dir);
    }
}
