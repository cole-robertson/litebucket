//! SQLite catalog schema, revision row helpers, in-DB idempotency markers, and changeset
//! approval binding verification for [`crate::local_branch::LocalBranchRepo`].

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{Duration, Instant};

use chrono::Utc;
use litebucket_cas::S3Error;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::local_branch::{LocalChangesetRecord, LocalMergeReport, LocalRevisionInfo, SnapshotStrategy};
use crate::logical::{LogicalChangeset, LogicalMergeOptions};
use crate::ops::format_ts_iso;
use crate::vfs::VfsError;

pub(super) const CATALOG: &str = "catalog";
pub(super) const LIVE: &str = "live database";
pub(super) const UNKNOWN_STATUS: &str = "unknown";

/// How long somebody waits who only asks, for the whole command.
pub(super) const PATIENCE: Duration = Duration::from_secs(2);
/// How long an `apply` waits for a database that somebody has locked.
pub(super) const APPLY_PATIENCE: Duration = Duration::from_secs(10);

/// A change in the live database. `rev` is the copy that `apply` made after it, or empty if it
/// didn't get there.
pub(super) struct Mark {
    pub(super) since: i64,
    pub(super) rev: String,
}

/// Whether a change is live, or why nobody knows.
pub(super) type Known = Result<Option<Mark>, String>;

/// The live databases that one command has asked, or why one can't be, and until when it waits for
/// answers.
pub(super) struct Asked {
    pub(super) until: Instant,
    pub(super) targets: BTreeMap<String, Result<Connection, String>>,
}

impl Asked {
    pub(super) fn within(patience: Duration) -> Self {
        Self { until: Instant::now() + patience, targets: BTreeMap::new() }
    }
}

/// Arguments for inserting a single row into the catalog `revisions` table.
pub(super) struct NewRevision<'a> {
    pub(super) rev_id: &'a str,
    pub(super) branch_name: &'a str,
    pub(super) snap_path: &'a Path,
    pub(super) label: Option<&'a str>,
    pub(super) parent_rev_id: Option<&'a str>,
    pub(super) strategy: SnapshotStrategy,
    pub(super) bytes_copied: u64,
    pub(super) sha256: &'a str,
    pub(super) created_at_ms: i64,
}

impl<'a> NewRevision<'a> {
    pub(super) fn insert(&self, cat: &Connection) -> Result<(), VfsError> {
        cat.execute(
            "INSERT INTO revisions (rev_id, branch_name, snapshot_path, label, parent_rev_id, strategy, bytes_copied, sha256, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                self.rev_id,
                self.branch_name,
                self.snap_path.display().to_string(),
                self.label,
                self.parent_rev_id,
                self.strategy.as_str(),
                self.bytes_copied as i64,
                self.sha256,
                self.created_at_ms,
            ],
        )?;
        Ok(())
    }

    pub(super) fn into_info(self) -> LocalRevisionInfo {
        LocalRevisionInfo {
            rev_id: self.rev_id.to_string(),
            branch_name: self.branch_name.to_string(),
            snapshot_path: self.snap_path.display().to_string(),
            label: self.label.map(str::to_string),
            parent_rev_id: self.parent_rev_id.map(str::to_string),
            strategy: self.strategy.as_str().to_string(),
            bytes_copied: self.bytes_copied,
            sha256: self.sha256.to_string(),
            created_at_ms: self.created_at_ms,
            created_at_iso: format_ts_iso(self.created_at_ms),
        }
    }
}

pub(super) fn ensure_catalog_schema(cat: &Connection) -> Result<(), VfsError> {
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

pub(super) fn map_changeset_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<LocalChangesetRecord> {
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

/// The mark of a change under one of these names.
pub(super) fn look_for_mark(conn: &Connection, names: &[String]) -> rusqlite::Result<Option<Mark>> {
    if names.is_empty()
        || !conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = '_litebucket_applied_changesets')",
            [],
            |r| r.get(0),
        )?
    {
        return Ok(None);
    }
    let mut mark = conn.prepare(
        "SELECT applied_at_ms, applied_rev_id FROM _litebucket_applied_changesets WHERE changeset_id = ?1",
    )?;
    for name in names {
        let found = mark
            .query_row([name], |r| Ok(Mark { since: r.get(0)?, rev: r.get(1)? }))
            .optional()?;
        if found.is_some() {
            return Ok(found);
        }
    }
    Ok(None)
}

/// If this finds no mark, there will never be one. An `apply` that was killed in the middle of its
/// COMMIT can have left the change complete in the WAL, where nobody sees it until all programs
/// have ended. A write in the same transaction as the look takes its place.
pub(super) fn look_for_the_last_time(
    target: &Connection,
    names: &[String],
) -> rusqlite::Result<Option<Mark>> {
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
pub(super) fn text_in(encoding: &str, text: &str) -> Vec<u8> {
    match encoding {
        "UTF-16le" => text.encode_utf16().flat_map(u16::to_le_bytes).collect(),
        "UTF-16be" => text.encode_utf16().flat_map(u16::to_be_bytes).collect(),
        _ => text.into(),
    }
}

pub(super) fn nobody_knows(target: &str, why: &str) -> String {
    format!(
        "nobody knows whether this change is live in '{target}': {why}. It may be. Ask again when that has changed, or look at the rows, before you discard it or propose it again"
    )
}

/// Something failed after the COMMIT, on a full disk for example. Whoever reads only "failed" does
/// it once more.
pub(super) fn live_but(what: &str, target: &str, failed: &str, error: VfsError) -> VfsError {
    VfsError::S3(S3Error::Config(format!(
        "{what} is live in '{target}'. Only {failed}: {}",
        reason(error)
    )))
}

/// An error of ours as a person should read it: nothing here is about S3.
pub(super) fn reason(error: VfsError) -> String {
    match error {
        VfsError::S3(
            S3Error::PreconditionFailed(why) | S3Error::NotFound(why) | S3Error::Config(why),
        ) => why,
        other => other.to_string(),
    }
}

/// The answer of an `apply` that finds its change live already.
pub(super) fn recovered(
    branch: &str,
    target: &str,
    base_rev_id: &str,
    opts: &LogicalMergeOptions,
    rev: String,
) -> LocalMergeReport {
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

/// When `revert` has taken back what changed from one revision to the other, if it has. An older
/// version doesn't write that down.
pub(super) fn when_reverted(
    target: &Connection,
    from_rev_id: &str,
    to_rev_id: &str,
) -> rusqlite::Result<Option<i64>> {
    if !target.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = '_litebucket_reverted_changes')",
        [],
        |r| r.get(0),
    )? {
        return Ok(None);
    }
    target
        .query_row(
            "SELECT reverted_at_ms FROM _litebucket_reverted_changes WHERE from_rev_id = ?1 AND to_rev_id = ?2",
            [from_rev_id, to_rev_id],
            |r| r.get(0),
        )
        .optional()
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

pub(super) fn rusqlite_val_to_json(v: rusqlite::types::Value) -> serde_json::Value {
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

pub(super) fn ensure_outbox_columns(conn: &Connection) -> Result<(), VfsError> {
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
pub(super) fn verify_changeset_tables_within_scope(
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
/// cryptographically signed [`crate::logical::ChangesetApprovalBinding`].
pub(super) fn verify_opts_against_binding(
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
