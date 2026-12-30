//! Translate committed page overlays into the same typed changesets used by local branches.
//! A digest binds the review artifact. It is not a signature, so authorize a trusted
//! digest before applying an external artifact.

use crate::local_branch::record_applied_changeset_marker;
use crate::logical::{
    SqlVal, TableSnapshot, changeset_from_snapshots, check_virtual_table_changes,
    diff_table_snapshots, is_internal_engine_table, plan_changeset_against_target, quote_sql_ident,
    read_table_snapshots_from_conn_scoped, validate_invariants,
};
use crate::{
    ChangesetApplyMode, ChangesetApprovalBinding, EncryptionKey, LogicalChangeset,
    LogicalDiffResult, LogicalMergeOptions, OverlaySession, S3SqliteDb, S3VfsOptions, SyncMode,
    VfsError, apply_merge_plan_body_and_validate, compute_dirty_scope_from_modified_pages,
    invalidate_prefetched_prefix, list_user_tables_meta, parse_litebucket_url,
};
use litebucket_cas::{BlockingObjectStore, BlockingS3Client, S3Config, S3Error};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, config::DbConfig};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

const OUTBOX: &str = "_litebucket_outbox";

fn reject(message: impl Into<String>) -> VfsError {
    VfsError::S3(S3Error::PreconditionFailed(message.into()))
}

fn sha256(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn digest(value: &impl Serialize) -> Result<String, VfsError> {
    serde_json::to_vec(value)
        .map(sha256)
        .map_err(|e| reject(e.to_string()))
}

/// Scope an approval to the bucket and endpoint without disclosing credentials.
pub fn overlay_store_identity(store: &dyn BlockingObjectStore) -> Result<String, VfsError> {
    let scope = store
        .bucket_scope()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| reject("an overlay needs a stable bucket scope"))?;
    Ok(sha256(scope))
}

/// Bind to a database identity that survives ordinary writes, including WAL checkpointing.
pub fn overlay_target_identity(source: &str) -> Result<String, VfsError> {
    if source.starts_with("litebucket://") {
        return overlay_store_identity(&BlockingS3Client::new(S3Config::from_env()?)?);
    }
    let path = Path::new(source);
    let meta = path.metadata().map_err(|e| reject(e.to_string()))?;
    if !meta.is_file() {
        return Err(reject("overlay target must be a regular file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(sha256(format!("{}:{}", meta.dev(), meta.ino())))
    }
    #[cfg(not(unix))]
    {
        Ok(sha256(format!(
            "{}:{:?}",
            path.display(),
            meta.created().map_err(|e| reject(e.to_string()))?
        )))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaDelta {
    pub kind: String,
    pub name: String,
    pub table: String,
    pub before: Option<String>,
    pub after: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverlayDiff {
    pub logical: LogicalDiffResult,
    pub schema: Vec<SchemaDelta>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationResult {
    pub sql: String,
    pub passed: bool,
    pub error: Option<String>,
}

/// Versioned .lbcs payload containing the exact review and portable mutation plan.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OverlayChangeset {
    pub format_version: u32,
    pub base_source: String,
    pub base_txid: u64,
    pub base_db_checksum: u64,
    pub target_identity: String,
    pub base_schema_sha256: String,
    pub result_schema_sha256: String,
    pub changeset: LogicalChangeset,
    pub diff: OverlayDiff,
    pub validations: Vec<ValidationResult>,
    pub outbox: Vec<serde_json::Value>,
    pub apply_blockers: Vec<String>,
    pub sha256: String,
}

impl OverlayChangeset {
    fn binding(&self) -> Result<ChangesetApprovalBinding, VfsError> {
        Ok(ChangesetApprovalBinding {
            target_branch: self.base_source.clone(),
            target_head_rev_id: format!("{}:{:016x}", self.base_txid, self.base_db_checksum),
            target_head_sha256: digest(&(
                &self.base_source,
                &self.target_identity,
                self.base_txid,
                self.base_db_checksum,
            ))?,
            apply_mode: ChangesetApplyMode::Reconcile,
            policy: Default::default(),
            granularity: Default::default(),
            allowed_tables: None,
            validator_sqls: self.validations.iter().map(|v| v.sql.clone()).collect(),
            conflict_overrides: BTreeMap::new(),
        })
    }

    fn compute_digest(&self) -> Result<String, VfsError> {
        let mut copy = self.clone();
        copy.sha256.clear();
        digest(&copy)
    }

    pub fn verify_digest(&self) -> bool {
        self.format_version == 1
            && self.changeset.format_version == 1
            && self.binding().is_ok_and(|b| {
                self.changeset.binding.as_ref() == Some(&b)
                    && self.changeset.base_rev_id == b.target_head_rev_id
            })
            && self.changeset.verify_digest()
            && self.compute_digest().is_ok_and(|d| d == self.sha256)
    }

    pub fn is_clean(&self) -> bool {
        self.apply_blockers.is_empty() && self.validations.iter().all(|v| v.passed)
    }

    fn check_target(&self, source: &str, identity: &str) -> Result<(), VfsError> {
        if !self.verify_digest() {
            return Err(reject("overlay changeset digest or version mismatch"));
        }
        if self.base_source != source || self.target_identity != identity {
            return Err(reject("overlay changeset target identity mismatch"));
        }
        if !self.is_clean() {
            return Err(reject(format!(
                "unapproved changeset: failed validation or unsafe changes {:?}",
                self.apply_blockers
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverlayApplyReport {
    pub applied: bool,
    pub sha256: String,
    pub rows_inserted: usize,
    pub rows_updated: usize,
    pub rows_deleted: usize,
    pub columns_merged: usize,
    pub outbox_released: usize,
}

type Schema = BTreeMap<(String, String, String), String>;

fn schema(conn: &Connection) -> Result<Schema, VfsError> {
    let mut stmt = conn.prepare(
        "SELECT type, name, tbl_name, sql FROM main.sqlite_schema
         WHERE sql IS NOT NULL AND name NOT GLOB 'sqlite_*'",
    )?;
    let mut result = BTreeMap::new();
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let table: String = row.get(2)?;
        if !is_internal_engine_table(&table) {
            result.insert((row.get(0)?, row.get(1)?, table), row.get(3)?);
        }
    }
    Ok(result)
}

fn user_version(conn: &Connection) -> Result<i32, VfsError> {
    Ok(conn.query_row("PRAGMA user_version", [], |r| r.get(0))?)
}

fn schema_digest(schema: &Schema) -> Result<String, VfsError> {
    digest(&schema.iter().collect::<Vec<_>>())
}

struct Analysis {
    before: BTreeMap<String, TableSnapshot>,
    after: BTreeMap<String, TableSnapshot>,
    base_schema: String,
    result_schema: String,
    diff: OverlayDiff,
}

fn analyze(session: &OverlaySession) -> Result<Analysis, VfsError> {
    let base = session.base_conn();
    let current = session.conn();
    if !current.is_autocommit() {
        return Err(reject(
            "commit or roll back the overlay transaction before diffing",
        ));
    }
    if !check_virtual_table_changes(base, current)?.is_empty() {
        return Err(reject("cannot represent virtual-table changes losslessly"));
    }
    let pages = session.dirty_pages();
    let scope = compute_dirty_scope_from_modified_pages(
        base,
        current,
        &pages,
        |pg| session.read_page(pg, true).ok(),
        |pg| session.read_page(pg, false).ok(),
    );
    let tables = scope.as_ref().map(|s| &s.dirty_tables);
    let ranges = scope.as_ref().map(|s| &s.row_scopes);
    let before = read_table_snapshots_from_conn_scoped(base, tables, ranges)?;
    let after = read_table_snapshots_from_conn_scoped(current, tables, ranges)?;
    let (changed_tables, row_diffs) =
        diff_table_snapshots(&before, &after, ranges, usize::MAX, Some(current), None)?;
    let mut all = list_user_tables_meta(base)?;
    all.extend(list_user_tables_meta(current)?);
    let logical = LogicalDiffResult {
        schema_changes: Vec::new(), // see `OverlayDiff::schema`
        total_tables_compared: all.len(),
        tables_skipped: tables.map_or(0, |filter| {
            all.keys().filter(|t| !filter.contains(*t)).count()
        }),
        changed_tables,
        row_diffs,
    };
    let old = schema(base)?;
    let new = schema(current)?;
    let mut schema = Vec::new();
    for key in old.keys().chain(new.keys()).collect::<BTreeSet<_>>() {
        if old.get(key) != new.get(key) {
            schema.push(SchemaDelta {
                kind: key.0.clone(),
                name: key.1.clone(),
                table: key.2.clone(),
                before: old.get(key).cloned(),
                after: new.get(key).cloned(),
            });
        }
    }
    let versions = (user_version(base)?, user_version(current)?);
    if versions.0 != versions.1 {
        schema.push(SchemaDelta {
            kind: "user_version".into(),
            name: "user_version".into(),
            table: String::new(),
            before: Some(versions.0.to_string()),
            after: Some(versions.1.to_string()),
        });
    }
    Ok(Analysis {
        before,
        after,
        base_schema: schema_digest(&old)?,
        result_schema: schema_digest(&new)?,
        diff: OverlayDiff { logical, schema },
    })
}

/// Read the overlay's committed page set and required SQLite B-tree paths.
/// Narrowed tables report exact row deltas with unknown absolute counts.
pub fn diff_overlay(session: &OverlaySession) -> Result<OverlayDiff, VfsError> {
    Ok(analyze(session)?.diff)
}

// SQLite preserves the original table definition verbatim for a simple ADD COLUMN,
// appending the new definition before the closing parenthesis. Reject anything else.
fn added_column(delta: &SchemaDelta) -> Option<&str> {
    let (prefix, tail) = delta.before.as_ref()?.rsplit_once(')')?;
    delta
        .after
        .as_ref()?
        .strip_prefix(prefix)?
        .strip_prefix(", ")?
        .strip_suffix(tail)?
        .strip_suffix(')')
}

fn project_add_column(
    analysis: &mut Analysis,
    conn: &Connection,
    delta: &SchemaDelta,
) -> Result<bool, VfsError> {
    let Some(base) = analysis.before.get_mut(&delta.table) else {
        return Ok(false);
    };
    let Some(next) = analysis.after.get(&delta.table) else {
        return Ok(false);
    };
    if added_column(delta).is_none()
        || next.columns.len() != base.columns.len() + 1
        || !next.columns.starts_with(&base.columns)
        || next.pk_columns != base.pk_columns
    {
        return Ok(false);
    }
    let last = next.columns.last().expect("one new column");
    let default: Option<String> = conn.query_row(
        "SELECT dflt_value FROM pragma_table_info(?1) WHERE name=?2",
        [&delta.table, last],
        |row| row.get(0),
    )?;
    let value = if let Some(expr) = default {
        SqlVal::from_rusqlite(conn.query_row(&format!("SELECT ({expr})"), [], |r| r.get(0))?)
    } else {
        SqlVal::Null
    };
    for row in base.rows.values_mut() {
        row.push(value.clone());
    }
    base.columns.clone_from(&next.columns);
    base.ddl.clone_from(&next.ddl);
    Ok(true)
}

/// Freeze changes and validation outcomes. Failed checks remain visible
/// in the returned report and make it ineligible for apply.
pub fn freeze_overlay(
    session: &OverlaySession,
    validate_sql: &[String],
) -> Result<OverlayChangeset, VfsError> {
    let header = session.header();
    let mut analysis = analyze(session)?;
    let mut blockers = Vec::new();
    for delta in analysis.diff.schema.clone() {
        match delta.kind.as_str() {
            "index" | "user_version" => {}
            "table" if delta.before.is_none() || delta.after.is_none() => {}
            "table" if project_add_column(&mut analysis, session.conn(), &delta)? => {}
            _ => blockers.push(format!(
                "unsupported {} change on {}",
                delta.kind, delta.name
            )),
        }
    }
    let base_rev_id = format!("{}:{:016x}", header.base_txid, header.base_db_checksum);
    let source_sha = digest(&analysis.diff)?;
    let mut changeset = changeset_from_snapshots(
        &analysis.before,
        &analysis.after,
        session.conn(),
        &base_rev_id,
        &source_sha,
        &source_sha,
    )?;
    changeset.indexes_to_create = analysis
        .diff
        .schema
        .iter()
        .filter(|d| d.kind == "index")
        .filter_map(|d| d.after.clone())
        .collect();
    let outbox = changeset
        .table_changes
        .iter()
        .filter(|t| t.table.eq_ignore_ascii_case(OUTBOX))
        .flat_map(|t| {
            if !t.deletes.is_empty()
                || !t.updates.is_empty()
                || t.inserts
                    .iter()
                    .any(|row| row.get("status").and_then(|v| v.as_str()) != Some("pending"))
            {
                blockers.push("the outbox may only append pending effects".into());
            }
            t.inserts.iter().cloned().map(serde_json::Value::Object)
        })
        .collect();
    if analysis
        .diff
        .schema
        .iter()
        .any(|d| d.table.eq_ignore_ascii_case(OUTBOX) && d.before.is_some() && d.kind == "table")
    {
        blockers.push("cannot alter or drop the live outbox".into());
    }
    let validations = validate_sql
        .iter()
        .map(|sql| {
            let error = validate_invariants(session.conn(), std::slice::from_ref(sql))
                .err()
                .map(|e| e.to_string());
            ValidationResult {
                sql: sql.clone(),
                passed: error.is_none(),
                error,
            }
        })
        .collect();
    let target_identity = header
        .metadata
        .get("target_identity")
        .cloned()
        .ok_or_else(|| reject("overlay is missing target identity"))?;
    if analysis
        .diff
        .schema
        .iter()
        .any(|d| d.before.is_some() || d.kind != "table")
    {
        changeset.invertible = false;
        changeset.non_invertible_reason =
            Some("schema changes require a new reviewed migration".into());
    }
    let mut artifact = OverlayChangeset {
        format_version: 1,
        base_source: header.source.clone(),
        base_txid: header.base_txid,
        base_db_checksum: header.base_db_checksum,
        target_identity,
        base_schema_sha256: analysis.base_schema,
        result_schema_sha256: analysis.result_schema,
        changeset,
        diff: analysis.diff,
        validations,
        outbox,
        apply_blockers: blockers,
        sha256: String::new(),
    };
    artifact.changeset.binding = Some(artifact.binding()?);
    artifact.changeset.changeset_sha256 = artifact.changeset.compute_digest();
    artifact.sha256 = artifact.compute_digest()?;
    Ok(artifact)
}

/// Reconcile against a live WAL database or a strict, fenced Cloud VFS primary.
/// No new local database is created on a miss.
pub fn apply_overlay_changeset(
    target: &str,
    artifact: &OverlayChangeset,
) -> Result<OverlayApplyReport, VfsError> {
    if artifact.base_source.starts_with("litebucket://") {
        let store = Arc::new(BlockingS3Client::new(S3Config::from_env()?)?);
        let prefix = target.strip_prefix("litebucket://").unwrap_or(target);
        return apply_overlay_changeset_with_store(
            store,
            prefix,
            crate::vfs::overlay::key()?,
            artifact,
        );
    }
    let path = Path::new(target)
        .canonicalize()
        .map_err(|e| reject(e.to_string()))?;
    let source = path
        .to_str()
        .ok_or_else(|| reject("non-UTF8 database path"))?;
    artifact.check_target(source, &overlay_target_identity(source)?)?;
    // Stay on the local filesystem even in processes that registered
    // LiteBucket as the default VFS. Never let a local path route to S3.
    let mut conn = Connection::open_with_flags_and_vfs(
        &path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        if cfg!(windows) { "win32" } else { "unix" },
    )?;
    if overlay_target_identity(source)? != artifact.target_identity {
        return Err(reject("target replaced during open"));
    }
    apply_to_connection(&mut conn, artifact, Some(&|| Ok(())))
}

/// Inject the same scoped object store and effective tenant key used at creation.
pub fn apply_overlay_changeset_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    key: Option<EncryptionKey>,
    artifact: &OverlayChangeset,
) -> Result<OverlayApplyReport, VfsError> {
    let source = format!("litebucket://{prefix}");
    if parse_litebucket_url(&source).is_none_or(|(p, args)| p != prefix || !args.is_empty()) {
        return Err(reject("expected a canonical target prefix"));
    }
    artifact.check_target(&source, &overlay_store_identity(store.as_ref())?)?;
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Strict;
    opts.encryption_key = key;
    opts.auto_refresh_on_lock = true;
    opts.hotlist = false;
    let target = Arc::clone(&store);
    let mut db = S3SqliteDb::open_with_store(store, opts)?;
    if db.current_txid() == 0 || db.current_txid() < artifact.base_txid {
        return Err(reject("target is missing or older than the reviewed base"));
    }
    // First without writing anything: for a conflict, the app doesn't have to wait.
    apply_to_connection(db.conn_mut(), artifact, None)?;
    let ps = format!("{prefix}/");
    let result = crate::vfs::with_kept_lease(&target, &ps, "apply", |lease| {
        lease.covers(&db);
        let before = db.current_txid();
        let done = apply_to_connection(db.conn_mut(), artifact, Some(&|| lease.is_still_ours(&[])))?;
        lease.has_landed(before, db.current_txid());
        Ok(done)
    });
    invalidate_prefetched_prefix(prefix);
    result
}

fn prepare_schema(conn: &Connection, artifact: &OverlayChangeset) -> Result<(), VfsError> {
    let cs = &artifact.changeset;
    if schema_digest(&schema(conn)?)? != artifact.base_schema_sha256 {
        return Err(reject(
            "schema conflict: live DDL changed since the overlay was pinned",
        ));
    }
    // Do not let a malformed artifact smuggle transaction control or an ATTACH
    // into the plan. SQLite prepares exactly one canonical CREATE per object.
    if cs
        .tables_to_create
        .iter()
        .any(|(_, sql)| !sql.starts_with("CREATE TABLE "))
        || cs.indexes_to_create.iter().any(|sql| {
            !(sql.starts_with("CREATE INDEX ") || sql.starts_with("CREATE UNIQUE INDEX "))
        })
    {
        return Err(reject("unexpected SQL in schema delta"));
    }
    if !cs.tables_to_drop.is_empty() {
        // Dropping a table must never discard a concurrent insert or edit.
        let dropped = cs.tables_to_drop.iter().cloned().collect::<BTreeSet<_>>();
        let live = read_table_snapshots_from_conn_scoped(conn, Some(&dropped), None)?;
        let (_, deletes) = diff_table_snapshots(&live, &BTreeMap::new(), None, usize::MAX, None, None)?;
        let expected = artifact
            .diff
            .logical
            .row_diffs
            .iter()
            .filter(|t| dropped.contains(&t.table));
        if deletes.iter().ne(expected) {
            return Err(reject(
                "schema conflict: rows changed in a table scheduled for deletion",
            ));
        }
    }
    for delta in &artifact.diff.schema {
        match delta.kind.as_str() {
            "index" if delta.before.is_some() => {
                conn.execute(&format!("DROP INDEX {}", quote_sql_ident(&delta.name)), [])?;
            }
            "table" if delta.before.is_some() && delta.after.is_some() => {
                let suffix =
                    added_column(delta).ok_or_else(|| reject("unsupported table change"))?;
                conn.execute(
                    &format!(
                        "ALTER TABLE {} ADD COLUMN {suffix}",
                        quote_sql_ident(&delta.table)
                    ),
                    [],
                )?;
            }
            "user_version" => {
                if Some(user_version(conn)?.to_string()) != delta.before {
                    return Err(reject("schema conflict: user_version changed since the overlay was pinned"));
                }
                let after: i32 = delta.after.as_ref().and_then(|v| v.parse().ok()).ok_or_else(|| reject("unexpected user_version"))?;
                conn.pragma_update(None, "user_version", after)?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// `commit`: or only find out whether it would work.
fn apply_to_connection(
    conn: &mut Connection,
    artifact: &OverlayChangeset,
    may_commit: Option<&dyn Fn() -> Result<(), VfsError>>,
) -> Result<OverlayApplyReport, VfsError> {
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA, false)?;
    conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL;")?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch("PRAGMA defer_foreign_keys = ON;")?;
    prepare_schema(&tx, artifact)?;
    let cs = &artifact.changeset;
    let plan = plan_changeset_against_target(&tx, cs, &LogicalMergeOptions::default())?;
    if plan.has_schema_conflict || plan.has_unresolved_conflict {
        let first = &plan.conflicts[0];
        return Err(reject(format!(
            "{} conflict on {} {:?}",
            first.kind, first.table, first.conflicting_columns
        )));
    }
    let start = tx.total_changes();
    record_applied_changeset_marker(&tx, &artifact.sha256, &cs.source_rev_id)?;
    if tx.changes() != 1 {
        return Err(reject("changeset already applied"));
    }
    let binding = cs
        .binding
        .as_ref()
        .ok_or_else(|| reject("missing approval binding"))?;
    apply_merge_plan_body_and_validate(&tx, &plan, &binding.validator_sqls)?;
    // The reviewed delta already contains trigger/cascade effects. Reject
    // extra live writes (including changes to concurrently inserted children).
    if tx.total_changes() - start
        != (1 + plan.rows_inserted + plan.rows_updated + plan.rows_deleted) as u64
    {
        return Err(reject(
            "unreviewed trigger, cascade or skipped row during apply",
        ));
    }
    if !artifact.diff.schema.is_empty() {
        crate::verify_foreign_keys_in_tx(&tx)?;
    }
    if schema_digest(&schema(&tx)?)? != artifact.result_schema_sha256 {
        return Err(reject("applied schema does not match reviewed DDL"));
    }
    match may_commit {
        Some(may_commit) => {
            may_commit()?;
            tx.commit()?;
        }
        None => tx.rollback()?,
    }
    Ok(OverlayApplyReport {
        applied: true,
        sha256: artifact.sha256.clone(),
        rows_inserted: plan.rows_inserted,
        rows_updated: plan.rows_updated,
        rows_deleted: plan.rows_deleted,
        columns_merged: plan.columns_merged,
        outbox_released: artifact.outbox.len(),
    })
}
