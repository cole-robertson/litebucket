//! Backend-agnostic logical SQLite versioning engine:
//! - Lossless SQLite value & table snapshot model (composite PKs, `_rowid_`, NULL, REAL bits, BLOB)
//! - Sound B-tree interior-spine dirty-table skipping (`O(changed tables)` instead of full-DB scan)
//! - Row-level diffs (`+ inserted`, `~ modified` with changed columns, `- deleted`)
//! - **Column-level** and row-level logical SQL 3-way merge planner
//! - Per-conflict resolution overrides (`branch-wins` / `target-wins` per `(table, pk)`)
//! - Atomic `BEGIN IMMEDIATE ... COMMIT` apply with `PRAGMA defer_foreign_keys = ON` and custom
//!   post-merge SQL invariant validators (rolls back atomically if any business invariant fails!)
//!
//! Completely storage-independent: works identically on local native SQLite files, local chunk
//! stores, or Cloud VFS databases on S3 / Cloudflare R2.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use litebucket_cas::S3Error;
use rusqlite::{Connection, OptionalExtension};
use rusqlite::config::DbConfig;
use rusqlite::ffi;
use rusqlite::hooks::{Action, AuthAction, AuthContext, Authorization};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::vfs::VfsError;

/// Per-table schema & row-count delta returned by diff operations.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableDiffEntry {
    pub table: String,
    /// `"added"`, `"removed"`, `"modified"`, or `"schema_changed"`.
    pub status: String,
    pub base_rows: Option<i64>,
    pub branch_rows: Option<i64>,
    pub row_delta: i64,
    pub schema_changed: bool,
}

/// A single row-level change returned when `include_rows` is enabled (`diff --rows`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RowChange {
    /// `"inserted"`, `"modified"`, or `"deleted"`.
    pub kind: String,
    /// Primary-key (or `_rowid_`) values identifying the row.
    pub pk: serde_json::Map<String, serde_json::Value>,
    /// Previous row values (`None` for `"inserted"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<serde_json::Map<String, serde_json::Value>>,
    /// New row values (`None` for `"deleted"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<serde_json::Map<String, serde_json::Value>>,
    /// Column names whose values changed (populated for `"modified"`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_columns: Vec<String>,
}

/// Per-table row-level diff summary returned when `include_rows` is `true`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TableRowDiff {
    pub table: String,
    pub pk_columns: Vec<String>,
    pub inserted: usize,
    pub modified: usize,
    pub deleted: usize,
    pub truncated: bool,
    pub changes: Vec<RowChange>,
}

/// Conflict resolution policy for logical SQL 3-way branch merges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum MergeConflictPolicy {
    /// Fail closed without mutating `target` when any row/column or schema conflict is detected.
    #[default]
    Fail,
    /// Resolve row/column conflicts in favor of the incoming branch (`--from`).
    BranchWins,
    /// Resolve row/column conflicts in favor of the target (`--to`).
    TargetWins,
}

impl MergeConflictPolicy {
    pub fn parse(raw: &str) -> Result<Self, VfsError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "fail" | "abort" | "strict" => Ok(Self::Fail),
            "branch-wins" | "branch_wins" | "branch" | "theirs" => Ok(Self::BranchWins),
            "target-wins" | "target_wins" | "target" | "ours" => Ok(Self::TargetWins),
            other => Err(VfsError::S3(S3Error::Config(format!(
                "invalid merge conflict policy {other:?} (expected fail, branch-wins, or target-wins)"
            )))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fail => "fail",
            Self::BranchWins => "branch-wins",
            Self::TargetWins => "target-wins",
        }
    }
}

/// Merge granularity when both `target` and `branch` updated the same primary key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum MergeGranularity {
    /// Compare each non-PK column independently against `base`: disjoint column edits on the
    /// same row merge cleanly; same-column edits with different values conflict.
    #[default]
    Column,
    /// Treat any concurrent edit to the same primary key as a conflict, even on disjoint columns.
    /// One in a column that the branch doesn't know, because a migration on the target has added it
    /// since, isn't one as long as the branch only edits the row: it stays there.
    Row,
}

impl MergeGranularity {
    pub fn parse(raw: &str) -> Result<Self, VfsError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "column" | "col" | "cell" => Ok(Self::Column),
            "row" => Ok(Self::Row),
            other => Err(VfsError::S3(S3Error::Config(format!(
                "invalid merge granularity {other:?} (expected column or row)"
            )))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Column => "column",
            Self::Row => "row",
        }
    }
}

/// A single row, column, or schema conflict detected during logical SQL 3-way merge.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MergeConflict {
    pub table: String,
    /// `"column_update_update"`, `"row_update_update"`, `"row_update_delete"`,
    /// `"row_delete_update"`, `"row_insert_insert"`, or `"schema_conflict"`.
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pk: Option<serde_json::Map<String, serde_json::Value>>,
    /// Stable conflict key (`"<table>:<pk_json>"`) usable in `MergeOptions::conflict_overrides`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict_key: Option<String>,
    /// Columns where both target and branch wrote different values (for `"column_update_update"`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicting_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_row: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_row: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_row: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Resolution applied (`"unresolved"`, `"branch_wins"`, or `"target_wins"`).
    pub resolution: String,
}

/// Narrowed row-level scan scope for a dirty table computed from SQLite B-tree interior spines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableRowScope {
    /// Scan the entire table (e.g. DDL changed, `WITHOUT ROWID`, single-page table, or bulk edit).
    Full,
    /// Scan ONLY rows whose `_rowid_` falls inside one of these sorted, merged inclusive
    /// `(lo, hi)` intervals (derived soundly from modified/split/deleted `0x0D` leaf pages). Without an interval, no row at all.
    RowidRanges(Vec<(i64, i64)>),
}

/// Combined table-level + leaf-page `rowid`-range narrowing hint derived from modified pages.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DirtyScopeHint {
    pub dirty_tables: BTreeSet<String>,
    pub row_scopes: BTreeMap<String, TableRowScope>,
}

/// Telemetry returned by [`diff_sqlite_file_pages_with_stats`] showing `FIEMAP` zero-read savings.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PageDiffStats {
    pub fiemap_used: bool,
    pub bytes_skipped_via_fiemap: u64,
    pub bytes_read: u64,
    pub pages_modified: usize,
}

/// Options controlling logical 3-way merge planning and execution.
#[derive(Debug, Clone, Default)]
pub struct LogicalMergeOptions {
    pub policy: MergeConflictPolicy,
    pub granularity: MergeGranularity,
    pub dry_run: bool,
    /// Optional per-conflict policy overrides keyed by `MergeConflict::conflict_key`
    /// (`"<table>:<canonical_pk_json>"`), enabling interactive Data PR resolution.
    pub conflict_overrides: BTreeMap<String, MergeConflictPolicy>,
    /// Optional SQL invariant queries executed inside `BEGIN IMMEDIATE` AFTER applying merged rows
    /// and BEFORE `COMMIT`. If any query returns a row whose first column is a non-null, non-empty
    /// string (or non-zero integer), the entire merge rolls back atomically.
    pub validate_sql: Vec<String>,
    /// Optional set of table names known to have been modified on either side (from B-tree page
    /// delta inspection). Tables outside this set are skipped in O(1) without scanning rows.
    pub dirty_tables_hint: Option<BTreeSet<String>>,
    /// Optional per-table `_rowid_` range narrowing derived from modified B-tree leaf pages so
    /// sparse edits inside a huge dirty table scan only the modified leaf ranges (`O(delta)`).
    pub dirty_row_scopes_hint: Option<BTreeMap<String, TableRowScope>>,
}

/// Result of a backend-agnostic logical diff between two SQLite connections.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogicalDiffResult {
    /// The statements for everything that has changed beside tables and rows: indexes, views, triggers and `user_version`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schema_changes: Vec<String>,
    pub total_tables_compared: usize,
    pub tables_skipped: usize,
    pub changed_tables: Vec<TableDiffEntry>,
    pub row_diffs: Vec<TableRowDiff>,
}

#[derive(Debug, Clone)]
pub(crate) enum SqlVal {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl PartialEq for SqlVal {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Integer(a), Self::Integer(b)) => a == b,
            (Self::Real(a), Self::Real(b)) => a.to_bits() == b.to_bits(),
            (Self::Text(a), Self::Text(b)) => a == b,
            (Self::Blob(a), Self::Blob(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for SqlVal {}

impl PartialOrd for SqlVal {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SqlVal {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        fn tag(v: &SqlVal) -> u8 {
            match v {
                SqlVal::Null => 0,
                SqlVal::Integer(_) => 1,
                SqlVal::Real(_) => 2,
                SqlVal::Text(_) => 3,
                SqlVal::Blob(_) => 4,
            }
        }
        tag(self).cmp(&tag(other)).then_with(|| match (self, other) {
            (SqlVal::Null, SqlVal::Null) => std::cmp::Ordering::Equal,
            (SqlVal::Integer(a), SqlVal::Integer(b)) => a.cmp(b),
            (SqlVal::Real(a), SqlVal::Real(b)) => a.to_bits().cmp(&b.to_bits()),
            (SqlVal::Text(a), SqlVal::Text(b)) => a.cmp(b),
            (SqlVal::Blob(a), SqlVal::Blob(b)) => a.cmp(b),
            _ => std::cmp::Ordering::Equal,
        })
    }
}

impl SqlVal {
    pub(crate) fn from_rusqlite(v: rusqlite::types::Value) -> Self {
        match v {
            rusqlite::types::Value::Null => Self::Null,
            rusqlite::types::Value::Integer(i) => Self::Integer(i),
            rusqlite::types::Value::Real(f) => Self::Real(f),
            rusqlite::types::Value::Text(s) => Self::Text(s),
            rusqlite::types::Value::Blob(b) => Self::Blob(b),
        }
    }

    pub(crate) fn to_rusqlite(&self) -> rusqlite::types::Value {
        match self {
            Self::Null => rusqlite::types::Value::Null,
            Self::Integer(i) => rusqlite::types::Value::Integer(*i),
            Self::Real(f) => rusqlite::types::Value::Real(*f),
            Self::Text(s) => rusqlite::types::Value::Text(s.clone()),
            Self::Blob(b) => rusqlite::types::Value::Blob(b.clone()),
        }
    }

    pub(crate) fn to_json(&self) -> serde_json::Value {
        match self {
            Self::Null => serde_json::Value::Null,
            Self::Integer(i) => serde_json::Value::from(*i),
            Self::Real(f) => serde_json::Number::from_f64(*f)
                .map(serde_json::Value::Number)
                .unwrap_or_else(|| serde_json::json!({"$real_bits": f.to_bits()})),
            Self::Text(s) => serde_json::Value::String(s.clone()),
            Self::Blob(b) => {
                let mut m = serde_json::Map::new();
                m.insert(
                    "$blob_b64".into(),
                    serde_json::Value::String(base64::engine::general_purpose::STANDARD.encode(b)),
                );
                serde_json::Value::Object(m)
            }
        }
    }

    pub(crate) fn from_json(v: &serde_json::Value) -> Result<Self, VfsError> {
        match v {
            serde_json::Value::Null => Ok(Self::Null),
            serde_json::Value::Bool(b) => Ok(Self::Integer(i64::from(*b))),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Self::Integer(i))
                } else if let Some(f) = n.as_f64() {
                    Ok(Self::Real(f))
                } else {
                    Err(VfsError::S3(S3Error::Config(format!(
                        "unsupported JSON number in changeset: {n}"
                    ))))
                }
            }
            serde_json::Value::String(s) => Ok(Self::Text(s.clone())),
            serde_json::Value::Object(m) => {
                if let Some(bits) = m.get("$real_bits").and_then(|x| x.as_u64()) {
                    Ok(Self::Real(f64::from_bits(bits)))
                } else if let Some(b64) = m.get("$blob_b64").and_then(|x| x.as_str()) {
                    let bytes = base64::engine::general_purpose::STANDARD
                        .decode(b64)
                        .map_err(|e| {
                            VfsError::S3(S3Error::Config(format!("invalid $blob_b64: {e}")))
                        })?;
                    Ok(Self::Blob(bytes))
                } else {
                    Ok(Self::Text(v.to_string()))
                }
            }
            serde_json::Value::Array(_) => Ok(Self::Text(v.to_string())),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TableSnapshot {
    pub ddl: String,
    pub columns: Vec<String>,
    pub pk_columns: Vec<String>,
    pub uses_rowid: bool,
    pub rows: BTreeMap<Vec<SqlVal>, Vec<SqlVal>>,
}

pub(crate) fn quote_sql_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn row_to_json_map(
    columns: &[String],
    vals: &[SqlVal],
) -> serde_json::Map<String, serde_json::Value> {
    let mut m = serde_json::Map::with_capacity(columns.len());
    for (col, val) in columns.iter().zip(vals.iter()) {
        m.insert(col.clone(), val.to_json());
    }
    m
}

fn pk_to_json_map(
    pk_cols: &[String],
    pk_vals: &[SqlVal],
) -> serde_json::Map<String, serde_json::Value> {
    let mut m = serde_json::Map::with_capacity(pk_cols.len());
    for (col, val) in pk_cols.iter().zip(pk_vals.iter()) {
        m.insert(col.clone(), val.to_json());
    }
    m
}

pub fn make_conflict_key(
    table: &str,
    pk: &serde_json::Map<String, serde_json::Value>,
) -> String {
    format!(
        "{table}:{}",
        serde_json::to_string(pk).unwrap_or_else(|_| "{}".into())
    )
}

/// Internal engine & replication metadata tables that must never appear in user logical
/// diffs, merges, reverts, recoveries, or parity comparisons.
/// Note: `_litebucket_outbox` IS intentionally included in merges so deferred side effects recorded
/// on an approved branch commit atomically into the target database!
pub(crate) fn is_internal_engine_table(name: &str) -> bool {
    matches!(name, "_litebucket_applied_changesets" | "_litebucket_reverted_changes") || name.starts_with("_litestream_")
}

fn is_virtual_table_ddl(ddl: &str) -> bool {
    let up = ddl.trim_start().to_ascii_uppercase();
    up.starts_with("CREATE VIRTUAL TABLE")
}

/// Detect virtual tables (e.g. FTS5, R-Tree) and their backing shadow tables (`<vtable>_*`)
/// so the logical engine never corrupts virtual-table shadow structures and instead fails closed
/// when a virtual table is added, removed, or mutated in a merge.
pub(crate) fn list_virtual_tables_and_shadows(
    conn: &Connection,
) -> Result<(BTreeMap<String, String>, BTreeSet<String>), VfsError> {
    let mut stmt = conn.prepare(
        "SELECT name, COALESCE(sql, '') FROM sqlite_master \
         WHERE type = 'table' AND name NOT GLOB 'sqlite_*' ORDER BY name",
    )?;
    let all: Vec<(String, String)> = stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut vtables: BTreeMap<String, String> = BTreeMap::new();
    for (name, ddl) in &all {
        if is_virtual_table_ddl(ddl) {
            vtables.insert(name.clone(), ddl.clone());
        }
    }
    let mut shadows = BTreeSet::new();
    if !vtables.is_empty() {
        let shadow_suffixes = [
            "_data", "_idx", "_content", "_docsize", "_config", "_rowid", "_node", "_parent",
            "_segdir", "_segments", "_stat",
        ];
        for (name, _) in &all {
            if vtables.contains_key(name) {
                continue;
            }
            for vt in vtables.keys() {
                for suf in shadow_suffixes {
                    if name.len() == vt.len() + suf.len()
                        && name.starts_with(vt.as_str())
                        && name.ends_with(suf)
                    {
                        shadows.insert(name.clone());
                        break;
                    }
                }
            }
        }
    }
    Ok((vtables, shadows))
}

/// Enumerate user table names, DDL, and `rootpage` from `sqlite_master` (excluding SQLite internal
/// tables, LiteBucket's idempotency marker table, and virtual/shadow tables).
pub fn list_user_tables_meta(conn: &Connection) -> Result<BTreeMap<String, (String, u32)>, VfsError> {
    let (vtables, shadows) = list_virtual_tables_and_shadows(conn)?;
    let mut stmt = conn.prepare(
        "SELECT name, COALESCE(sql, ''), COALESCE(rootpage, 0) FROM sqlite_master \
         WHERE type = 'table' AND name NOT GLOB 'sqlite_*' ORDER BY name",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, i64>(2)?.max(0) as u32,
        ))
    })?;
    let mut out = BTreeMap::new();
    for r in rows {
        let (name, ddl, rp) = r?;
        if is_internal_engine_table(&name)
            || vtables.contains_key(&name)
            || shadows.contains(&name)
        {
            continue;
        }
        out.insert(name, (ddl, rp));
    }
    Ok(out)
}

/// Enumerate secondary non-auto indexes (`CREATE INDEX ...`) for a newly created table so
/// branch-created tables preserve their indexes when merged.
fn list_indexes_for_table(conn: &Connection, table: &str) -> Result<Vec<String>, VfsError> {
    let mut stmt = conn.prepare(
        "SELECT sql FROM sqlite_master \
         WHERE type = 'index' AND tbl_name = ?1 AND sql IS NOT NULL ORDER BY name",
    )?;
    let rows = stmt.query_map([table], |r| r.get::<_, String>(0))?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

/// Enumerate user table names -> `(ddl, row_count)` without loading row payloads.
pub fn read_table_summary_from_conn(
    conn: &Connection,
) -> Result<BTreeMap<String, (String, i64)>, VfsError> {
    let meta = list_user_tables_meta(conn)?;
    let mut out = BTreeMap::new();
    for (name, (ddl, _)) in meta {
        let q = quote_sql_ident(&name);
        let count: i64 = conn.query_row(&format!("SELECT COUNT(*) FROM {q}"), [], |r| r.get(0))?;
        out.insert(name, (ddl, count));
    }
    Ok(out)
}

/// Sound SQLite B-tree interior-spine walker to determine the exact set of user tables that have
/// ANY table B-tree page overlapping `modified_pages` (or whose DDL/`rootpage` changed between
/// `base_conn` and `other_conn`).
///
/// Why this is 100% sound (zero false negatives):
/// - Every SQLite `INSERT`, `UPDATE`, or `DELETE` modifies a leaf table B-tree page (`0x0D`)
///   (and possibly interior pages `0x05`).
/// - Walking ONLY interior `0x05` pages from `rootpage` collects every child page number in the
///   table B-tree (typically reading <0.5% of the database!).
/// - Any table whose `rootpage` or `ddl` changed, or whose page set intersects `modified_pages`
///   in EITHER `base` or `other` (handling page splits/frees), is included in the returned set.
/// - Returns `None` (safe full-scan fallback) if `page_size` changed, a B-tree page cannot be
///   read, or a WITHOUT ROWID table (`0x02`/`0x0A`) uses an index B-tree spine.
pub fn compute_dirty_tables_from_modified_pages<F1, F2>(
    base_conn: &Connection,
    other_conn: &Connection,
    modified_pages: &BTreeSet<u32>,
    read_base_page: F1,
    read_other_page: F2,
) -> Option<BTreeSet<String>>
where
    F1: Fn(u32) -> Option<Vec<u8>>,
    F2: Fn(u32) -> Option<Vec<u8>>,
{
    let base_meta = list_user_tables_meta(base_conn).ok()?;
    let other_meta = list_user_tables_meta(other_conn).ok()?;
    let mut all_names: BTreeSet<String> = BTreeSet::new();
    all_names.extend(base_meta.keys().cloned());
    all_names.extend(other_meta.keys().cloned());

    if modified_pages.is_empty() && base_meta == other_meta {
        return Some(BTreeSet::new());
    }

    let mut dirty = BTreeSet::new();
    for name in all_names {
        match (base_meta.get(&name), other_meta.get(&name)) {
            (Some((b_ddl, b_rp)), Some((o_ddl, o_rp))) => {
                if b_ddl != o_ddl || b_rp != o_rp || *b_rp == 0 {
                    dirty.insert(name);
                    continue;
                }
                let b_hit = table_btree_intersects_modified(*b_rp, modified_pages, &read_base_page)?;
                if b_hit {
                    dirty.insert(name);
                    continue;
                }
                let o_hit =
                    table_btree_intersects_modified(*o_rp, modified_pages, &read_other_page)?;
                if o_hit {
                    dirty.insert(name);
                }
            }
            _ => {
                dirty.insert(name);
            }
        }
    }
    Some(dirty)
}

/// Walk ONLY interior B-tree pages starting at `rootpage` to check if ANY page belonging to this
/// table B-tree appears in `modified_pages`. Supports both regular rowid tables (`0x05`/`0x0D`)
/// and WITHOUT ROWID tables (`0x02`/`0x0A`). Returns `None` on unexpected/corrupt B-tree layout
/// so caller falls back safely to full scan.
fn table_btree_intersects_modified<F>(
    rootpage: u32,
    modified_pages: &BTreeSet<u32>,
    read_page: &F,
) -> Option<bool>
where
    F: Fn(u32) -> Option<Vec<u8>>,
{
    if modified_pages.contains(&rootpage) {
        return Some(true);
    }
    let mut stack = vec![(rootpage, 0u32)];
    let mut leaf_depth = None;
    let mut visited = BTreeSet::new();
    while let Some((pgno, depth)) = stack.pop() {
        if !visited.insert(pgno) {
            continue;
        }
        if modified_pages.contains(&pgno) {
            return Some(true);
        }
        if Some(depth) == leaf_depth {
            continue;
        }
        let page = read_page(pgno)?;
        let hdr_off = if pgno == 1 { 100usize } else { 0usize };
        if page.len() < hdr_off + 12 {
            return None;
        }
        let page_type = page[hdr_off];
        match page_type {
            // Leaf table (0x0D) or leaf index / WITHOUT ROWID leaf (0x0A): no child pages!
            0x0D | 0x0A => leaf_depth = Some(depth),
            // Interior table (0x05) or interior index / WITHOUT ROWID interior (0x02):
            0x05 | 0x02 => {
                let cell_count =
                    u16::from_be_bytes([page[hdr_off + 3], page[hdr_off + 4]]) as usize;
                let right_child = u32::from_be_bytes([
                    page[hdr_off + 8],
                    page[hdr_off + 9],
                    page[hdr_off + 10],
                    page[hdr_off + 11],
                ]);
                if right_child > 0 {
                    if modified_pages.contains(&right_child) {
                        return Some(true);
                    }
                    stack.push((right_child, depth + 1));
                }
                let ptr_base = hdr_off + 12;
                if ptr_base + cell_count * 2 > page.len() {
                    return None;
                }
                for i in 0..cell_count {
                    let cell_off = u16::from_be_bytes([
                        page[ptr_base + i * 2],
                        page[ptr_base + i * 2 + 1],
                    ]) as usize;
                    if cell_off + 4 > page.len() {
                        return None;
                    }
                    let left_child = u32::from_be_bytes([
                        page[cell_off],
                        page[cell_off + 1],
                        page[cell_off + 2],
                        page[cell_off + 3],
                    ]);
                    if left_child > 0 {
                        if modified_pages.contains(&left_child) {
                            return Some(true);
                        }
                        stack.push((left_child, depth + 1));
                    }
                }
            }
            _ => return None,
        }
    }
    Some(false)
}

/// Decode a SQLite big-endian Huffman varint (1..=9 bytes) per SQLite file format §2.1.
fn decode_sqlite_varint(buf: &[u8]) -> Option<(i64, usize)> {
    let mut val: u64 = 0;
    for (i, &b) in buf.iter().take(9).enumerate() {
        if i == 8 {
            val = (val << 8) | (b as u64);
            return Some((val as i64, 9));
        }
        val = (val << 7) | ((b & 0x7f) as u64);
        if (b & 0x80) == 0 {
            return Some((val as i64, i + 1));
        }
    }
    None
}

/// Sparse fast path. Each changed page must be a rowid leaf in BOTH versions.
/// A leaf-like prefix alone proves nothing (it could be an overflow payload).
/// Follow the first key down the interior spine and verify the actual page number.
/// Any split, non-table page or unprovable ownership uses full accounting below.
fn sparse_rowid_scope(
    meta: &BTreeMap<String, (String, u32)>,
    modified: &BTreeSet<u32>,
    base: &impl Fn(u32) -> Option<Vec<u8>>,
    other: &impl Fn(u32) -> Option<Vec<u8>>,
) -> Option<DirtyScopeHint> {
    fn leaf_key(page: &[u8]) -> Option<i64> {
        if *page.first()? != 0x0d || page.get(3..5)? == [0, 0] {
            return None;
        }
        let off = usize::from(u16::from_be_bytes(page.get(8..10)?.try_into().ok()?));
        let (_, len) = decode_sqlite_varint(page.get(off..)?)?;
        Some(decode_sqlite_varint(page.get(off + len..)?)?.0)
    }

    fn path(
        mut page: u32,
        leaf: u32,
        key: i64,
        read: &impl Fn(u32) -> Option<Vec<u8>>,
    ) -> Option<(i64, i64)> {
        let (mut lo, mut hi) = (i64::MIN, i64::MAX);
        // SQLite's B-tree depth limit is 20. Bound even a malformed cycle.
        for _ in 0..=20 {
            if page == leaf {
                return Some((lo, hi));
            }
            let bytes = read(page)?;
            if *bytes.first()? != 0x05 {
                return None;
            }
            let n = usize::from(u16::from_be_bytes(bytes.get(3..5)?.try_into().ok()?));
            page = u32::from_be_bytes(bytes.get(8..12)?.try_into().ok()?);
            for &raw in bytes.get(12..12 + 2 * n)?.as_chunks::<2>().0 {
                let off = usize::from(u16::from_be_bytes(raw));
                let boundary = decode_sqlite_varint(bytes.get(off + 4..)?)?.0;
                if key <= boundary {
                    page = u32::from_be_bytes(bytes.get(off..off + 4)?.try_into().ok()?);
                    hi = boundary;
                    break;
                }
                lo = boundary.checked_add(1)?;
            }
        }
        None
    }

    let mut ranges: BTreeMap<String, Vec<(i64, i64)>> = BTreeMap::new();
    for &pg in modified.range(2..) {
        let b = leaf_key(&base(pg)?)?;
        let o = leaf_key(&other(pg)?)?;
        let (name, span) = meta.iter().find_map(|(name, (_, root))| {
            let span = path(*root, pg, b, base)?;
            (path(*root, pg, o, other)? == span).then_some((name, span))
        })?;
        ranges.entry(name.clone()).or_default().push(span);
    }
    let mut hint = DirtyScopeHint::default();
    for (name, rows) in ranges {
        let rows = merge_rowid_ranges(rows);
        let scope = if rows == [(i64::MIN, i64::MAX)] {
            TableRowScope::Full
        } else {
            TableRowScope::RowidRanges(rows)
        };
        hint.dirty_tables.insert(name.clone());
        hint.row_scopes.insert(name, scope);
    }
    Some(hint)
}

/// Merge overlapping or adjacent inclusive `(lo, hi)` rowid intervals into a minimal sorted list.
pub fn merge_rowid_ranges(mut ranges: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    if ranges.len() <= 1 {
        return ranges;
    }
    ranges.sort_unstable();
    let mut out: Vec<(i64, i64)> = Vec::with_capacity(ranges.len());
    for (lo, hi) in ranges {
        if let Some(last) = out.last_mut()
            && lo <= last.1.saturating_add(1)
        {
            if hi > last.1 {
                last.1 = hi;
            }
            continue;
        }
        out.push((lo, hi));
    }
    out
}

/// Walk ONLY `0x05` interior pages of a rowid table B-tree and map every child `0x0D` leaf page
/// number to its exact inclusive `(lo, hi)` rowid key interval, while also recording every
/// visited `0x05` interior page number (for P0-02 page-accounting soundness).
///
/// Returns:
/// - `Ok(Some((leaves, interiors)))` when the table is a multi-page rowid B-tree (`0x05` root).
/// - `Ok(None)` when the table is a single-page leaf (`0x0D`) or a `WITHOUT ROWID` (`0x02`/`0x0A`)
///   table (caller handles those cleanly via `TableRowScope::Full` / `table_btree_intersects_modified`).
/// - `Err(())` on unexpected/corrupt B-tree layout (caller falls back to full scan).
type LeafRowidMap = BTreeMap<u32, (i64, i64)>;

fn collect_rowid_btree_leaves<F>(
    rootpage: u32,
    read_page: &F,
) -> Result<Option<(LeafRowidMap, BTreeSet<u32>)>, ()>
where
    F: Fn(u32) -> Option<Vec<u8>>,
{
    let root = read_page(rootpage).ok_or(())?;
    let root_hdr = if rootpage == 1 { 100usize } else { 0usize };
    if root.len() < root_hdr + 8 {
        return Err(());
    }
    match root[root_hdr] {
        0x0D | 0x02 | 0x0A => return Ok(None),
        0x05 => {}
        _ => return Err(()),
    }

    let mut leaves: LeafRowidMap = BTreeMap::new();
    let mut interiors: BTreeSet<u32> = BTreeSet::new();
    // All leaves of a SQLite B-tree are at the same depth. Once the
    // first path reaches a leaf, sibling leaves need no payload reads.
    let mut leaf_depth = None;
    let mut stack = vec![(rootpage, i64::MIN, i64::MAX, 0u32)];
    let mut visited = BTreeSet::new();

    while let Some((pgno, lo, hi, depth)) = stack.pop() {
        if !visited.insert(pgno) || depth > 20 {
            return Err(());
        }
        if Some(depth) == leaf_depth {
            leaves.insert(pgno, (lo, hi));
            continue;
        }
        let page = if pgno == rootpage {
            root.clone()
        } else {
            read_page(pgno).ok_or(())?
        };
        let hdr_off = if pgno == 1 { 100usize } else { 0usize };
        if page.len() < hdr_off + 8 {
            return Err(());
        }
        match page[hdr_off] {
            0x0D => {
                leaf_depth = Some(depth);
                leaves.insert(pgno, (lo, hi));
            }
            0x05 => {
                interiors.insert(pgno);
                if page.len() < hdr_off + 12 {
                    return Err(());
                }
                let cell_count =
                    u16::from_be_bytes([page[hdr_off + 3], page[hdr_off + 4]]) as usize;
                let right_child = u32::from_be_bytes([
                    page[hdr_off + 8],
                    page[hdr_off + 9],
                    page[hdr_off + 10],
                    page[hdr_off + 11],
                ]);
                let ptr_base = hdr_off + 12;
                if ptr_base + cell_count * 2 > page.len() {
                    return Err(());
                }
                let mut cur_lo = lo;
                for i in 0..cell_count {
                    let cell_off = u16::from_be_bytes([
                        page[ptr_base + i * 2],
                        page[ptr_base + i * 2 + 1],
                    ]) as usize;
                    if cell_off + 5 > page.len() {
                        return Err(());
                    }
                    let left_child = u32::from_be_bytes([
                        page[cell_off],
                        page[cell_off + 1],
                        page[cell_off + 2],
                        page[cell_off + 3],
                    ]);
                    let (key, _) = decode_sqlite_varint(&page[cell_off + 4..]).ok_or(())?;
                    if left_child > 0 {
                        let child_hi = key.min(hi);
                        stack.push((left_child, cur_lo, child_hi, depth + 1));
                    }
                    cur_lo = key.saturating_add(1).max(lo);
                }
                if right_child > 0 {
                    stack.push((right_child, cur_lo, hi, depth + 1));
                }
            }
            _ => return Err(()),
        }
    }
    Ok(Some((leaves, interiors)))
}

#[derive(Debug, Clone, Copy)]
struct SqliteHeaderLayout {
    usable_size: usize,
    first_freelist_trunk: u32,
    has_ptrmap: bool,
}

fn parse_sqlite_header_layout(page1: &[u8]) -> Option<SqliteHeaderLayout> {
    if page1.len() < 100 || &page1[0..16] != b"SQLite format 3\0" {
        return None;
    }
    let raw_ps = u16::from_be_bytes([page1[16], page1[17]]) as usize;
    let page_size = if raw_ps == 1 { 65_536 } else { raw_ps };
    let reserved = page1[20] as usize;
    if page_size < 512 || !page_size.is_power_of_two() || reserved >= page_size {
        return None;
    }
    // LiteBucket's pages, with an app that has chosen another size for SQLite's. What has number 5 here isn't SQLite's page 5.
    if page_size != page1.len() {
        return None;
    }
    let usable_size = page_size - reserved;
    if usable_size < 480 {
        return None;
    }
    let first_freelist_trunk = u32::from_be_bytes([page1[32], page1[33], page1[34], page1[35]]);
    let largest_root_btree = u32::from_be_bytes([page1[52], page1[53], page1[54], page1[55]]);
    Some(SqliteHeaderLayout {
        usable_size,
        first_freelist_trunk,
        has_ptrmap: largest_root_btree > 0,
    })
}

fn is_ptrmap_page(pgno: u32, layout: SqliteHeaderLayout) -> bool {
    if !layout.has_ptrmap || pgno < 2 {
        return false;
    }
    let ptrs_per_page = layout.usable_size / 5;
    if ptrs_per_page == 0 {
        return false;
    }
    let step = ptrs_per_page + 1;
    ((pgno - 2) as usize).is_multiple_of(step)
}

fn collect_freelist_pages<F>(
    first_trunk: u32,
    read_page: &F,
    out: &mut BTreeSet<u32>,
) -> Result<(), ()>
where
    F: Fn(u32) -> Option<Vec<u8>>,
{
    let mut trunk = first_trunk;
    let mut visited = BTreeSet::new();
    while trunk > 0 {
        if !visited.insert(trunk) {
            return Err(());
        }
        out.insert(trunk);
        let page = read_page(trunk).ok_or(())?;
        if page.len() < 8 {
            return Err(());
        }
        let next_trunk = u32::from_be_bytes([page[0], page[1], page[2], page[3]]);
        let leaf_count = u32::from_be_bytes([page[4], page[5], page[6], page[7]]) as usize;
        if 8usize
            .checked_add(leaf_count.checked_mul(4).ok_or(())?)
            .is_none_or(|end| end > page.len())
        {
            return Err(());
        }
        for i in 0..leaf_count {
            let off = 8 + i * 4;
            let leaf = u32::from_be_bytes([page[off], page[off + 1], page[off + 2], page[off + 3]]);
            if leaf > 0 {
                out.insert(leaf);
            }
        }
        trunk = next_trunk;
    }
    Ok(())
}

/// Trace all overflow-page chains referenced by cells on a single B-tree page (`0x0D`, `0x02`, or
/// `0x0A`) per SQLite file format §2.3.1, inserting every visited overflow page into `out`.
fn collect_page_overflow_chains<F>(
    pgno: u32,
    usable_size: usize,
    read_page: &F,
    out: &mut BTreeSet<u32>,
) -> Result<(), ()>
where
    F: Fn(u32) -> Option<Vec<u8>>,
{
    let page = read_page(pgno).ok_or(())?;
    let hdr_off = if pgno == 1 { 100usize } else { 0usize };
    if page.len() < hdr_off + 8 {
        return Err(());
    }
    let ptype = page[hdr_off];
    let (hdr_len, is_table_leaf, has_left_child) = match ptype {
        0x0D => (8usize, true, false),
        0x0A => (8usize, false, false),
        0x02 => (12usize, false, true),
        0x05 => return Ok(()), // Table interior cells have no payload / overflow pages.
        _ => return Err(()),
    };
    if page.len() < hdr_off + hdr_len {
        return Err(());
    }
    let cell_count = u16::from_be_bytes([page[hdr_off + 3], page[hdr_off + 4]]) as usize;
    let ptr_base = hdr_off + hdr_len;
    if ptr_base + cell_count * 2 > page.len() {
        return Err(());
    }

    let u = usable_size as u64;
    let x = if is_table_leaf {
        u.checked_sub(35).ok_or(())?
    } else {
        ((u.checked_sub(12).ok_or(())?) * 64 / 255)
            .checked_sub(23)
            .ok_or(())?
    };
    let m = ((u.checked_sub(12).ok_or(())?) * 32 / 255)
        .checked_sub(23)
        .ok_or(())?;
    let u_minus_4 = u.checked_sub(4).ok_or(())?;
    if u_minus_4 == 0 {
        return Err(());
    }

    let mut visited_ov = BTreeSet::new();
    for i in 0..cell_count {
        let cell_off =
            u16::from_be_bytes([page[ptr_base + i * 2], page[ptr_base + i * 2 + 1]]) as usize;
        if cell_off >= page.len() {
            return Err(());
        }
        let mut cursor = cell_off;
        if has_left_child {
            cursor = cursor.checked_add(4).ok_or(())?;
            if cursor >= page.len() {
                return Err(());
            }
        }
        let (p_raw, n1) = decode_sqlite_varint(&page[cursor..]).ok_or(())?;
        let p = p_raw as u64;
        cursor = cursor.checked_add(n1).ok_or(())?;
        if is_table_leaf {
            let (_, n2) = decode_sqlite_varint(page.get(cursor..).ok_or(())?).ok_or(())?;
            cursor = cursor.checked_add(n2).ok_or(())?;
        }
        if p > x {
            let k = m + ((p - m) % u_minus_4);
            let local = if k <= x { k } else { m } as usize;
            let ov_off = cursor.checked_add(local).ok_or(())?;
            if ov_off + 4 > page.len() {
                return Err(());
            }
            let mut ov = u32::from_be_bytes([
                page[ov_off],
                page[ov_off + 1],
                page[ov_off + 2],
                page[ov_off + 3],
            ]);
            while ov > 0 {
                if !visited_ov.insert(ov) {
                    return Err(());
                }
                out.insert(ov);
                let ov_page = read_page(ov).ok_or(())?;
                if ov_page.len() < 4 {
                    return Err(());
                }
                ov = u32::from_be_bytes([ov_page[0], ov_page[1], ov_page[2], ov_page[3]]);
            }
        }
    }
    Ok(())
}

/// Walk all B-tree pages reachable from `rootpage`, adding every visited page to `out` and
/// tracing overflow chains for any page that intersects `modified_pages` (or for all pages when
/// `trace_all_overflows` is true).
fn collect_all_btree_pages_and_dirty_overflows<F>(
    rootpage: u32,
    usable_size: usize,
    modified_pages: &BTreeSet<u32>,
    trace_all_overflows: bool,
    read_page: &F,
    out: &mut BTreeSet<u32>,
) -> Result<(), ()>
where
    F: Fn(u32) -> Option<Vec<u8>>,
{
    if rootpage == 0 {
        return Ok(());
    }
    let mut stack = vec![(rootpage, 0u32)];
    let mut leaf_depth = None;
    let mut visited = BTreeSet::new();
    while let Some((pgno, depth)) = stack.pop() {
        if !visited.insert(pgno) {
            return Err(());
        }
        out.insert(pgno);
        if Some(depth) == leaf_depth && !trace_all_overflows && !modified_pages.contains(&pgno) {
            continue;
        }
        let page = read_page(pgno).ok_or(())?;
        let hdr_off = if pgno == 1 { 100usize } else { 0usize };
        if page.len() < hdr_off + 8 {
            return Err(());
        }
        let ptype = page[hdr_off];
        if (trace_all_overflows || modified_pages.contains(&pgno))
            && matches!(ptype, 0x0D | 0x0A | 0x02)
        {
            collect_page_overflow_chains(pgno, usable_size, read_page, out)?;
        }
        match ptype {
            0x0D | 0x0A => leaf_depth = Some(depth),
            0x05 | 0x02 => {
                if page.len() < hdr_off + 12 {
                    return Err(());
                }
                let cell_count =
                    u16::from_be_bytes([page[hdr_off + 3], page[hdr_off + 4]]) as usize;
                let right_child = u32::from_be_bytes([
                    page[hdr_off + 8],
                    page[hdr_off + 9],
                    page[hdr_off + 10],
                    page[hdr_off + 11],
                ]);
                if right_child > 0 {
                    stack.push((right_child, depth + 1));
                }
                let ptr_base = hdr_off + 12;
                if ptr_base + cell_count * 2 > page.len() {
                    return Err(());
                }
                for i in 0..cell_count {
                    let cell_off = u16::from_be_bytes([
                        page[ptr_base + i * 2],
                        page[ptr_base + i * 2 + 1],
                    ]) as usize;
                    if cell_off + 4 > page.len() {
                        return Err(());
                    }
                    let left_child = u32::from_be_bytes([
                        page[cell_off],
                        page[cell_off + 1],
                        page[cell_off + 2],
                        page[cell_off + 3],
                    ]);
                    if left_child > 0 {
                        stack.push((left_child, depth + 1));
                    }
                }
            }
            _ => return Err(()),
        }
    }
    Ok(())
}

/// Indexes, and `sqlite_sequence`: every insert into an `AUTOINCREMENT` table changes it, and SQLite itself
/// writes it again when the row gets into the other database.
fn list_index_and_sequence_rootpages(conn: &Connection) -> Result<Vec<u32>, VfsError> {
    let mut stmt = conn.prepare(
        "SELECT rootpage FROM sqlite_master WHERE (type = 'index' OR name = 'sqlite_sequence') AND rootpage > 0",
    )?;
    let mut out = Vec::new();
    let rows = stmt.query_map([], |r| r.get::<_, i64>(0))?;
    for r in rows {
        let rp = r?;
        if rp > 0 {
            out.push(rp as u32);
        }
    }
    Ok(out)
}

/// Sound B-tree interior-spine + **leaf-page `rowid` range narrowing** analyzer with **P0-02
/// strict overflow-page & page-accounting soundness**.
///
/// For every user table:
/// - Skips completely untouched tables in O(1).
/// - For multi-page rowid tables where only a sparse subset of `0x0D` leaf pages changed (or
///   split/merged/deleted between `base` and `other`), computes the exact merged inclusive
///   `[lo, hi]` `_rowid_` intervals covering EVERY modified, split, or deleted leaf page!
/// - Enforces a strict **page-accounting soundness invariant**: every page in `modified_pages`
///   must be proven to belong to page 1 / `sqlite_master`, a dirty table's B-tree or traced
///   overflow chain, an index or `sqlite_sequence` B-tree/overflow chain, a freelist page, or a pointer-map page.
///   If ANY modified page remains unaccounted for (for instance, an in-place `sqlite3_blob_write`
///   or freelist-reused overflow-page edit whose owning leaf page stayed byte-identical), returns
///   `None` so callers fall back safely to full scans with zero false negatives!
/// - Also returns `None` if the pages on either side aren't as large as SQLite's.
///
/// A table that has changed in many places is read as a whole: in a bucket, each place is a request, and a whole table comes with fewer.
pub fn compute_dirty_scope_from_modified_pages<F1, F2>(
    base_conn: &Connection,
    other_conn: &Connection,
    modified_pages: &BTreeSet<u32>,
    read_base_page: F1,
    read_other_page: F2,
) -> Option<DirtyScopeHint>
where
    F1: Fn(u32) -> Option<Vec<u8>>,
    F2: Fn(u32) -> Option<Vec<u8>>,
{
    changed_places(base_conn, other_conn, modified_pages, read_base_page, read_other_page, |places, changed, leaves| places > MANY_PLACES || changed * 3 >= leaves)
}

/// With more places than this, a table in the bucket is read as a whole.
const MANY_PLACES: usize = 64;

/// The same, and `as_a_whole` says when a table is read as a whole: it gets the number of places, of changed leaves, and of all leaves. In local files a place
/// costs next to nothing, however many there are.
pub(crate) fn changed_places<F1, F2>(
    base_conn: &Connection,
    other_conn: &Connection,
    modified_pages: &BTreeSet<u32>,
    read_base_page: F1,
    read_other_page: F2,
    as_a_whole: fn(usize, usize, usize) -> bool,
) -> Option<DirtyScopeHint>
where
    F1: Fn(u32) -> Option<Vec<u8>>,
    F2: Fn(u32) -> Option<Vec<u8>>,
{
    let base_meta = list_user_tables_meta(base_conn).ok()?;
    let other_meta = list_user_tables_meta(other_conn).ok()?;
    let mut all_names: BTreeSet<String> = BTreeSet::new();
    all_names.extend(base_meta.keys().cloned());
    all_names.extend(other_meta.keys().cloned());

    if modified_pages.is_empty() && base_meta == other_meta {
        return Some(DirtyScopeHint::default());
    }

    let base_layout = parse_sqlite_header_layout(&read_base_page(1)?)?;
    let other_layout = parse_sqlite_header_layout(&read_other_page(1)?)?;

    if base_meta == other_meta
        && modified_pages.len() <= 64
        && let Some(hint) = sparse_rowid_scope(
            &base_meta,
            modified_pages,
            &read_base_page,
            &read_other_page,
        )
    {
        return Some(hint);
    }

    let mut accounted_pages: BTreeSet<u32> = BTreeSet::new();
    accounted_pages.insert(1);
    let mut full_scope_base_roots: Vec<u32> = Vec::new();
    let mut full_scope_other_roots: Vec<u32> = Vec::new();

    let mut hint = DirtyScopeHint::default();
    for name in all_names {
        match (base_meta.get(&name), other_meta.get(&name)) {
            (Some((b_ddl, b_rp)), Some((o_ddl, o_rp))) => {
                if b_ddl != o_ddl || b_rp != o_rp || *b_rp == 0 {
                    hint.dirty_tables.insert(name.clone());
                    hint.row_scopes.insert(name, TableRowScope::Full);
                    if *b_rp > 0 {
                        full_scope_base_roots.push(*b_rp);
                    }
                    if *o_rp > 0 {
                        full_scope_other_roots.push(*o_rp);
                    }
                    continue;
                }
                let base_leaves = collect_rowid_btree_leaves(*b_rp, &read_base_page).ok()?;
                let other_leaves = collect_rowid_btree_leaves(*o_rp, &read_other_page).ok()?;
                match (base_leaves, other_leaves) {
                    (Some((b_map, b_interiors)), Some((o_map, o_interiors))) => {
                        accounted_pages.extend(b_interiors);
                        accounted_pages.extend(o_interiors);
                        let mut ranges: Vec<(i64, i64)> = Vec::new();
                        let mut dirty_leaf_count = 0usize;
                        let mut dirty_base_leaves: Vec<u32> = Vec::new();
                        let mut dirty_other_leaves: Vec<u32> = Vec::new();
                        for (&pg, &b_rng) in &b_map {
                            if modified_pages.contains(&pg) || o_map.get(&pg) != Some(&b_rng) {
                                ranges.push(b_rng);
                                dirty_leaf_count += 1;
                                accounted_pages.insert(pg);
                                dirty_base_leaves.push(pg);
                            }
                        }
                        for (&pg, &o_rng) in &o_map {
                            if modified_pages.contains(&pg) || b_map.get(&pg) != Some(&o_rng) {
                                ranges.push(o_rng);
                                accounted_pages.insert(pg);
                                dirty_other_leaves.push(pg);
                                if !b_map.contains_key(&pg) {
                                    dirty_leaf_count += 1;
                                }
                            }
                        }
                        if ranges.is_empty() {
                            // Tentatively untouched; final page-accounting check below will catch
                            // any in-place overflow-page edit whose owning leaf page didn't change!
                            continue;
                        }
                        // Trace overflow chains of the dirty leaf pages (fast: only dirty leaves!).
                        for pg in dirty_base_leaves {
                            collect_page_overflow_chains(
                                pg,
                                base_layout.usable_size,
                                &read_base_page,
                                &mut accounted_pages,
                            )
                            .ok()?;
                        }
                        for pg in dirty_other_leaves {
                            collect_page_overflow_chains(
                                pg,
                                other_layout.usable_size,
                                &read_other_page,
                                &mut accounted_pages,
                            )
                            .ok()?;
                        }
                        let merged = merge_rowid_ranges(ranges);
                        let total_leaves = b_map.len().max(o_map.len()).max(1);
                        let scope = if as_a_whole(merged.len(), dirty_leaf_count, total_leaves) {
                            TableRowScope::Full
                        } else {
                            TableRowScope::RowidRanges(merged)
                        };
                        hint.dirty_tables.insert(name.clone());
                        hint.row_scopes.insert(name, scope);
                    }
                    _ => {
                        // Single-page table, root split from single->multi, or WITHOUT ROWID.
                        let b_hit =
                            table_btree_intersects_modified(*b_rp, modified_pages, &read_base_page)?;
                        let o_hit = if b_hit {
                            true
                        } else {
                            table_btree_intersects_modified(
                                *o_rp,
                                modified_pages,
                                &read_other_page,
                            )?
                        };
                        if b_hit || o_hit {
                            hint.dirty_tables.insert(name.clone());
                            hint.row_scopes.insert(name, TableRowScope::Full);
                            full_scope_base_roots.push(*b_rp);
                            full_scope_other_roots.push(*o_rp);
                        }
                    }
                }
            }
            (Some((_, b_rp)), None) => {
                hint.dirty_tables.insert(name.clone());
                hint.row_scopes.insert(name, TableRowScope::Full);
                if *b_rp > 0 {
                    full_scope_base_roots.push(*b_rp);
                }
            }
            (None, Some((_, o_rp))) => {
                hint.dirty_tables.insert(name.clone());
                hint.row_scopes.insert(name, TableRowScope::Full);
                if *o_rp > 0 {
                    full_scope_other_roots.push(*o_rp);
                }
            }
            (None, None) => {}
        }
    }

    // P0-02 Soundness Invariant: verify EVERY page in `modified_pages` is accounted for!
    // Fast path: if all modified pages are already accounted for by dirty table B-trees/overflows,
    // skip freelist/index/ptrmap walks completely (zero overhead on common sparse edits!).
    let has_unaccounted = |acct: &BTreeSet<u32>| modified_pages.iter().any(|p| !acct.contains(p));
    if has_unaccounted(&accounted_pages) {
        // 1. Account for pointer-map pages (`auto_vacuum != 0`).
        for &pg in modified_pages {
            if is_ptrmap_page(pg, base_layout) || is_ptrmap_page(pg, other_layout) {
                accounted_pages.insert(pg);
            }
        }
        // 2. Account for `sqlite_master` (rootpage 1) and all Full-scope tables (incl. overflows).
        if has_unaccounted(&accounted_pages) {
            collect_all_btree_pages_and_dirty_overflows(
                1,
                base_layout.usable_size,
                modified_pages,
                true,
                &read_base_page,
                &mut accounted_pages,
            )
            .ok()?;
            collect_all_btree_pages_and_dirty_overflows(
                1,
                other_layout.usable_size,
                modified_pages,
                true,
                &read_other_page,
                &mut accounted_pages,
            )
            .ok()?;
            for rp in full_scope_base_roots {
                collect_all_btree_pages_and_dirty_overflows(
                    rp,
                    base_layout.usable_size,
                    modified_pages,
                    true,
                    &read_base_page,
                    &mut accounted_pages,
                )
                .ok()?;
            }
            for rp in full_scope_other_roots {
                collect_all_btree_pages_and_dirty_overflows(
                    rp,
                    other_layout.usable_size,
                    modified_pages,
                    true,
                    &read_other_page,
                    &mut accounted_pages,
                )
                .ok()?;
            }
        }
        // 3. Account for freelist trunk & leaf pages in `base` and `other`.
        if has_unaccounted(&accounted_pages) {
            collect_freelist_pages(
                base_layout.first_freelist_trunk,
                &read_base_page,
                &mut accounted_pages,
            )
            .ok()?;
            collect_freelist_pages(
                other_layout.first_freelist_trunk,
                &read_other_page,
                &mut accounted_pages,
            )
            .ok()?;
        }
        // 4. Account for all index B-trees and `sqlite_sequence` (and overflow chains of their modified pages).
        if has_unaccounted(&accounted_pages) {
            let base_idxs = list_index_and_sequence_rootpages(base_conn).ok()?;
            for rp in base_idxs {
                collect_all_btree_pages_and_dirty_overflows(
                    rp,
                    base_layout.usable_size,
                    modified_pages,
                    false,
                    &read_base_page,
                    &mut accounted_pages,
                )
                .ok()?;
            }
            let other_idxs = list_index_and_sequence_rootpages(other_conn).ok()?;
            for rp in other_idxs {
                collect_all_btree_pages_and_dirty_overflows(
                    rp,
                    other_layout.usable_size,
                    modified_pages,
                    false,
                    &read_other_page,
                    &mut accounted_pages,
                )
                .ok()?;
            }
        }
        // 5. Final fail-closed gate: if ANY modified page is still unaccounted (e.g. an in-place
        //    `sqlite3_blob_write` overflow edit on an otherwise-unmodified leaf page!), fall back
        //    conservatively to full scan (`None`) so zero changes can ever be missed!
        if has_unaccounted(&accounted_pages) {
            return None;
        }
    }

    Some(hint)
}

/// Union two [`DirtyScopeHint`]s (used for 3-way merge: `base↔target ∪ base↔branch`). As in [`compute_dirty_scope_from_modified_pages`], many places are the whole
/// table.
pub fn merge_dirty_scopes(a: DirtyScopeHint, b: DirtyScopeHint) -> DirtyScopeHint {
    let mut both = both_scopes(a, b);
    for scope in both.row_scopes.values_mut() {
        if matches!(scope, TableRowScope::RowidRanges(ranges) if ranges.len() > MANY_PLACES) {
            *scope = TableRowScope::Full;
        }
    }
    both
}

/// The same with every place, for local files.
pub(crate) fn both_scopes(mut a: DirtyScopeHint, b: DirtyScopeHint) -> DirtyScopeHint {
    for tbl in b.dirty_tables {
        a.dirty_tables.insert(tbl);
    }
    for (tbl, b_scope) in b.row_scopes {
        match (a.row_scopes.remove(&tbl), b_scope) {
            (None, s) => {
                a.row_scopes.insert(tbl, s);
            }
            (Some(TableRowScope::Full), _) | (_, TableRowScope::Full) => {
                a.row_scopes.insert(tbl, TableRowScope::Full);
            }
            (Some(TableRowScope::RowidRanges(mut r1)), TableRowScope::RowidRanges(r2)) => {
                r1.extend(r2);
                a.row_scopes.insert(tbl, TableRowScope::RowidRanges(merge_rowid_ranges(r1)));
            }
        }
    }
    a
}

/// Read logical table snapshots from `conn`. If `only_tables` is `Some(set)`, ONLY tables in `set`
/// are scanned (enabling O(changed tables) diffs and merges!).
pub(crate) fn read_table_snapshots_from_conn(
    conn: &Connection,
    only_tables: Option<&BTreeSet<String>>,
) -> Result<BTreeMap<String, TableSnapshot>, VfsError> {
    read_table_snapshots_from_conn_scoped(conn, only_tables, None)
}

/// Same as [`read_table_snapshots_from_conn`], additionally supporting B-tree leaf-page `_rowid_`
/// range narrowing (`row_scopes`) so sparse edits inside huge tables scan ONLY the modified leaf
/// ranges via `WHERE _rowid_ BETWEEN ?1 AND ?2` (`O(delta rows)` instead of full-table scan!).
pub(crate) fn read_table_snapshots_from_conn_scoped(
    conn: &Connection,
    only_tables: Option<&BTreeSet<String>>,
    row_scopes: Option<&BTreeMap<String, TableRowScope>>,
) -> Result<BTreeMap<String, TableSnapshot>, VfsError> {
    read_table_snapshots(conn, only_tables, row_scopes, None, &BTreeMap::new())
}

/// Whether each row of this table has a rowid that we can ask for.
fn has_rowids(ddl: &str, columns: &[String]) -> bool {
    !ddl.to_ascii_uppercase().contains("WITHOUT ROWID") && !columns.iter().any(|c| c.eq_ignore_ascii_case("_rowid_"))
}

/// Add a row that begins at column `first`. Without `pk` columns, its key is the rowid in column 0.
fn add_row(table: &str, columns: &[String], pk: Option<&Vec<usize>>, r: &rusqlite::Row<'_>, first: usize, rows: &mut BTreeMap<Vec<SqlVal>, Vec<SqlVal>>) -> Result<(), VfsError> {
    let values = (0..columns.len()).map(|i| Ok(SqlVal::from_rusqlite(r.get(i + first)?))).collect::<rusqlite::Result<Vec<_>>>()?;
    let pk = match pk {
        Some(pk) => pk.iter().map(|&i| values[i].clone()).collect(),
        None => vec![SqlVal::from_rusqlite(r.get(0)?)],
    };
    // SQLite permits NULLs in ordinary PRIMARY KEY columns, including
    // multiple indistinguishable keys. Never collapse them in the map.
    if pk.contains(&SqlVal::Null) || rows.insert(pk, values).is_some() {
        return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
            "cannot safely address NULL or duplicate primary key in {table:?}"
        ))));
    }
    Ok(())
}

pub(crate) type TableSnapshots = BTreeMap<String, TableSnapshot>;

/// Both sides of a comparison. Where the changed pages say which rows can have changed, only those that have: nobody needs the others, and a table of 1 GB
/// took 4 GB of memory as soon as rows in more than 64 places had changed.
pub(crate) fn read_what_differs(
    base: &Connection,
    other: &Connection,
    only_tables: Option<&BTreeSet<String>>,
    row_scopes: Option<&BTreeMap<String, TableRowScope>>,
) -> Result<(TableSnapshots, TableSnapshots), VfsError> {
    let mut without_rows = row_scopes.cloned().unwrap_or_default();
    without_rows.values_mut().for_each(|scope| if let TableRowScope::RowidRanges(ranges) = scope { ranges.clear() });
    let read = |conn| read_table_snapshots_from_conn_scoped(conn, only_tables, Some(&without_rows));
    let (mut base_snaps, mut other_snaps) = (read(base)?, read(other)?);
    for (name, scope) in row_scopes.into_iter().flatten() {
        let TableRowScope::RowidRanges(ranges) = scope else { continue };
        match (base_snaps.get_mut(name), other_snaps.get_mut(name)) {
            (Some(b), Some(o)) if b.ddl == o.ddl && b.columns == o.columns => {
                if has_rowids(&b.ddl, &b.columns) {
                    rows_that_differ((base, other), name, ranges, (b, o))?;
                }
            }
            _ => {
                let only = BTreeSet::from([name.clone()]);
                for (conn, snaps) in [(base, &mut base_snaps), (other, &mut other_snaps)] {
                    snaps.extend(read_table_snapshots_from_conn_scoped(conn, Some(&only), row_scopes)?);
                }
            }
        }
    }
    Ok((base_snaps, other_snaps))
}

/// Go through the same rows on both sides, in their order, and keep those that aren't the same. A row that only has another rowid is kept on both.
fn rows_that_differ(conns: (&Connection, &Connection), table: &str, ranges: &[(i64, i64)], sides: (&mut TableSnapshot, &mut TableSnapshot)) -> Result<(), VfsError> {
    let (b, o) = sides;
    let columns = b.columns.clone();
    let list = columns.iter().map(|c| quote_sql_ident(c)).collect::<Vec<_>>().join(", ");
    let query = format!("SELECT _rowid_, {list} FROM {} WHERE _rowid_ BETWEEN ?1 AND ?2 ORDER BY _rowid_", quote_sql_ident(table));
    let pk: Vec<usize> = b.pk_columns.iter().filter_map(|pk| columns.iter().position(|c| c == pk)).collect();
    let pk = (!b.uses_rowid).then_some(&pk);
    let is_same = |x: &rusqlite::Row<'_>, y: &rusqlite::Row<'_>| -> rusqlite::Result<bool> {
        use rusqlite::types::ValueRef::Real;
        for i in 1..=columns.len() {
            // As `SqlVal` compares: -0.0 isn't 0.0.
            if !match (x.get_ref(i)?, y.get_ref(i)?) {
                (Real(x), Real(y)) => x.to_bits() == y.to_bits(),
                (x, y) => x == y,
            } {
                return Ok(false);
            }
        }
        Ok(true)
    };
    let (mut on_base, mut on_other) = (conns.0.prepare(&query)?, conns.1.prepare(&query)?);
    for range in ranges {
        let (mut from_base, mut from_other) = (on_base.query(*range)?, on_other.query(*range)?);
        let (mut x, mut y) = (from_base.next()?, from_other.next()?);
        loop {
            let id = |row: Option<&rusqlite::Row<'_>>| row.map(|r| r.get::<_, i64>(0)).transpose();
            let (i, j) = (id(x)?, id(y)?);
            let (take_x, take_y) = (i.is_some() && j.is_none_or(|j| i <= Some(j)), j.is_some() && i.is_none_or(|i| j <= Some(i)));
            let same = match (x, y) {
                (Some(x), Some(y)) if take_x && take_y => is_same(x, y)?,
                _ => false,
            };
            if let Some(x) = x.filter(|_| take_x && !same) {
                add_row(table, &columns, pk, x, 1, &mut b.rows)?;
            }
            if let Some(y) = y.filter(|_| take_y && !same) {
                add_row(table, &columns, pk, y, 1, &mut o.rows)?;
            }
            if take_x {
                x = from_base.next()?;
            }
            if take_y {
                y = from_other.next()?;
            }
            if !take_x && !take_y {
                break;
            }
        }
    }
    Ok(())
}

/// The rows that somebody asks for by their key.
struct Wanted {
    pk_columns: Vec<String>,
    uses_rowid: bool,
    keys: BTreeSet<Vec<SqlVal>>,
}

/// The rows in which base and branch differ: a plan needs exactly these of the target. By their key, never by the rowid that they have in base or branch.
/// `id INT PRIMARY KEY` isn't the rowid, and there the target has the row somewhere else. Where only one side has the table, or its schema has changed, a plan
/// needs all of it, so it isn't in here.
fn keys_that_differ(base: &TableSnapshots, branch: &TableSnapshots) -> BTreeMap<String, Wanted> {
    let both = base.iter().filter_map(|(name, b)| branch.get(name).map(|o| (name, b, o)));
    let differ = |b: &TableSnapshot, o: &TableSnapshot| b.rows.keys().chain(o.rows.keys()).filter(|pk| b.rows.get(*pk) != o.rows.get(*pk)).cloned().collect();
    both.filter(|(_, b, o)| b.ddl == o.ddl && b.columns == o.columns)
        .map(|(name, b, o)| (name.clone(), Wanted { pk_columns: b.pk_columns.clone(), uses_rowid: b.uses_rowid, keys: differ(b, o) }))
        .collect()
}

/// Look at the target's rows that a plan will ask for, only so that the system has them in memory. If something is wrong with them, the plan says so.
pub(crate) fn read_into_the_cache(target: &Connection, (base, branch): &(TableSnapshots, TableSnapshots)) {
    let wanted = keys_that_differ(base, branch);
    let tables = wanted.keys().cloned().collect();
    let _ = read_table_snapshots(target, Some(&tables), None, None, &wanted);
}

// When applying an immutable changeset, look up its actual primary keys under
// the write fence, including composite and WITHOUT ROWID keys. Physical page
// numbers from the reviewed database have no meaning on an advancing target.
fn read_table_snapshots(
    conn: &Connection,
    only_tables: Option<&BTreeSet<String>>,
    row_scopes: Option<&BTreeMap<String, TableRowScope>>,
    changeset: Option<&LogicalChangeset>,
    wanted: &BTreeMap<String, Wanted>,
) -> Result<BTreeMap<String, TableSnapshot>, VfsError> {
    let meta = list_user_tables_meta(conn)?;
    let mut out = BTreeMap::new();

    for (name, (ddl, _)) in meta {
        if let Some(filter) = only_tables
            && !filter.contains(&name)
        {
            continue;
        }
        let qname = quote_sql_ident(&name);
        let mut info_stmt = conn.prepare(&format!("PRAGMA table_info({qname})"))?;
        let col_meta: Vec<(String, i64)> = info_stmt
            .query_map([], |r| Ok((r.get::<_, String>(1)?, r.get::<_, i64>(5)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        drop(info_stmt);

        let columns: Vec<String> = col_meta.iter().map(|(c, _)| c.clone()).collect();
        let mut pk_pairs: Vec<(i64, String)> = col_meta
            .iter()
            .filter(|(_, pk)| *pk > 0)
            .map(|(c, pk)| (*pk, c.clone()))
            .collect();
        pk_pairs.sort_by_key(|(pk, _)| *pk);
        let uses_rowid = pk_pairs.is_empty();
        let pk_columns: Vec<String> = if uses_rowid {
            vec!["_rowid_".to_string()]
        } else {
            pk_pairs.into_iter().map(|(_, c)| c).collect()
        };
        let pk_col_indices: Vec<usize> = if uses_rowid {
            Vec::new()
        } else {
            pk_columns
                .iter()
                .filter_map(|pkc| columns.iter().position(|c| c == pkc))
                .collect()
        };

        let has_literal_rowid_col = columns
            .iter()
            .any(|c| c.eq_ignore_ascii_case("_rowid_"));
        let narrowed_ranges: Option<&[(i64, i64)]> = match row_scopes.and_then(|m| m.get(&name)) {
            Some(TableRowScope::RowidRanges(r)) if has_rowids(&ddl, &columns) => Some(r.as_slice()),
            _ => None,
        };

        let select_cols = columns
            .iter()
            .map(|c| quote_sql_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let mut rows = BTreeMap::new();

        if uses_rowid && has_literal_rowid_col {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "cannot safely address rows of {name:?}: _rowid_ is shadowed"
            ))));
        }
        let projection = if uses_rowid {
            format!("_rowid_, {select_cols}")
        } else {
            select_cols
        };
        // With another key than the one that is asked for, it's read as a whole.
        let wanted = wanted.get(&name).filter(|w| (&w.pk_columns, w.uses_rowid) == (&pk_columns, uses_rowid));
        let mut query = format!("SELECT {projection} FROM {qname}");
        if changeset.is_some() || wanted.is_some() {
            let predicates = pk_columns
                .iter()
                .map(|c| format!("{} = ?", quote_sql_ident(c)))
                .collect::<Vec<_>>();
            query.push_str(" WHERE ");
            query.push_str(&predicates.join(" AND "));
        } else if narrowed_ranges.is_some() {
            query.push_str(" WHERE _rowid_ BETWEEN ?1 AND ?2");
        }
        let mut row_stmt = conn.prepare(&query)?;
        let pk = (!uses_rowid).then_some(&pk_col_indices);
        let mut collect = |mut records: rusqlite::Rows<'_>, by_key: bool| -> Result<(), VfsError> {
            while let Some(r) = records.next()? {
                let mut row = BTreeMap::new();
                add_row(&name, &columns, pk, r, usize::from(uses_rowid), if by_key { &mut row } else { &mut rows })?;
                // In a column with `NOCASE`, `key` and `KEY` find the same row. That's not a key that is there twice.
                rows.extend(row);
            }
            Ok(())
        };
        if let Some(cs) = changeset {
            for ops in cs.table_changes.iter().filter(|t| t.table == name) {
                let images = ops
                    .inserts
                    .iter()
                    .chain(&ops.deletes)
                    .chain(ops.updates.iter().map(|u| &u.before));
                for image in images {
                    let mut key = Vec::with_capacity(pk_columns.len());
                    for col in &pk_columns {
                        let value = image.get(col).filter(|v| !v.is_null()).ok_or_else(|| {
                            VfsError::S3(S3Error::PreconditionFailed(format!(
                                "missing primary key value {name:?}.{col:?} in changeset"
                            )))
                        })?;
                        key.push(SqlVal::from_json(value)?);
                    }
                    collect(row_stmt.query(rusqlite::params_from_iter(key.iter().map(SqlVal::to_rusqlite)))?, true)?;
                }
            }
        } else if let Some(wanted) = wanted {
            for key in &wanted.keys {
                collect(row_stmt.query(rusqlite::params_from_iter(key.iter().map(SqlVal::to_rusqlite)))?, true)?;
            }
        } else if let Some(ranges) = narrowed_ranges {
            for &(lo, hi) in ranges {
                collect(row_stmt.query(rusqlite::params![lo, hi])?, false)?;
            }
        } else {
            collect(row_stmt.query([])?, false)?;
        }

        out.insert(
            name,
            TableSnapshot {
                ddl,
                columns,
                pk_columns,
                uses_rowid,
                rows,
            },
        );
    }
    Ok(out)
}

fn compute_table_row_diff(
    table: &str,
    base_tbl: Option<&TableSnapshot>,
    branch_tbl: Option<&TableSnapshot>,
    max_rows: usize,
    has_default: impl Fn(&str) -> bool,
) -> Option<TableRowDiff> {
    // A migration isn't a change to every row: `schema_changed` tells about the table. A column that's only new, and has nothing in it,
    // isn't one either. If it has a default, or an old column is gone, it can be somebody's change.
    let only_new: Vec<bool> = base_tbl.zip(branch_tbl).map_or(Vec::new(), |(b, br)| {
        let gone = b.columns.iter().any(|c| !br.columns.contains(c));
        br.columns.iter().map(|c| !gone && !b.columns.contains(c) && !has_default(c)).collect()
    });
    let pk_columns = branch_tbl
        .or(base_tbl)
        .map(|t| t.pk_columns.clone())
        .unwrap_or_default();
    let mut all_pks: BTreeSet<&Vec<SqlVal>> = BTreeSet::new();
    if let Some(b) = base_tbl {
        all_pks.extend(b.rows.keys());
    }
    if let Some(br) = branch_tbl {
        all_pks.extend(br.rows.keys());
    }

    let mut inserted = 0usize;
    let mut modified = 0usize;
    let mut deleted = 0usize;
    let mut truncated = false;
    let mut changes = Vec::new();

    for pk in all_pks {
        let b_row = base_tbl.and_then(|t| t.rows.get(pk));
        let br_row = branch_tbl.and_then(|t| t.rows.get(pk));
        match (b_row, br_row) {
            (None, Some(after_vals)) => {
                inserted += 1;
                if changes.len() < max_rows {
                    let cols = &branch_tbl.unwrap().columns;
                    changes.push(RowChange {
                        kind: "inserted".into(),
                        pk: pk_to_json_map(&pk_columns, pk),
                        before: None,
                        after: Some(row_to_json_map(cols, after_vals)),
                        changed_columns: Vec::new(),
                    });
                } else {
                    truncated = true;
                }
            }
            (Some(before_vals), None) => {
                deleted += 1;
                if changes.len() < max_rows {
                    let cols = &base_tbl.unwrap().columns;
                    changes.push(RowChange {
                        kind: "deleted".into(),
                        pk: pk_to_json_map(&pk_columns, pk),
                        before: Some(row_to_json_map(cols, before_vals)),
                        after: None,
                        changed_columns: Vec::new(),
                    });
                } else {
                    truncated = true;
                }
            }
            (Some(before_vals), Some(after_vals)) => {
                let b_cols = &base_tbl.unwrap().columns;
                let br_cols = &branch_tbl.unwrap().columns;
                let changed = |i: usize| match b_cols.iter().position(|c| *c == br_cols[i]) {
                    Some(before) => before_vals[before] != after_vals[i],
                    None => !only_new[i] || after_vals[i] != SqlVal::Null,
                };
                if (0..br_cols.len()).any(changed) {
                    modified += 1;
                    if changes.len() < max_rows {
                        let before_map = row_to_json_map(b_cols, before_vals);
                        let after_map = row_to_json_map(br_cols, after_vals);
                        let mut changed_columns: Vec<String> = (0..br_cols.len()).filter(|i| changed(*i)).map(|i| br_cols[i].clone()).collect();
                        changed_columns.sort();
                        changes.push(RowChange {
                            kind: "modified".into(),
                            pk: pk_to_json_map(&pk_columns, pk),
                            before: Some(before_map),
                            after: Some(after_map),
                            changed_columns,
                        });
                    } else {
                        truncated = true;
                    }
                }
            }
            (None, None) => {}
        }
    }

    if inserted == 0 && modified == 0 && deleted == 0 {
        return None;
    }
    Some(TableRowDiff {
        table: table.to_string(),
        pk_columns,
        inserted,
        modified,
        deleted,
        truncated,
        changes,
    })
}

/// Compare two SQLite connections logically (backend-agnostic). Supports optional
/// `dirty_tables_hint` to skip untouched tables in O(1).
pub fn diff_connections(
    base_conn: Option<&Connection>,
    branch_conn: Option<&Connection>,
    include_tables: bool,
    include_rows: bool,
    max_rows_per_table: usize,
    dirty_tables_hint: Option<&BTreeSet<String>>,
) -> Result<LogicalDiffResult, VfsError> {
    diff_connections_scoped(
        base_conn,
        branch_conn,
        include_tables,
        include_rows,
        max_rows_per_table,
        dirty_tables_hint,
        None,
    )
}

/// Same as [`diff_connections`], also accepting B-tree leaf-page `_rowid_` narrowing scopes
/// (`dirty_row_scopes_hint`) so sparse diffs on huge tables run in `O(delta rows)`!
pub fn diff_connections_scoped(
    base_conn: Option<&Connection>,
    branch_conn: Option<&Connection>,
    include_tables: bool,
    include_rows: bool,
    max_rows_per_table: usize,
    dirty_tables_hint: Option<&BTreeSet<String>>,
    dirty_row_scopes_hint: Option<&BTreeMap<String, TableRowScope>>,
) -> Result<LogicalDiffResult, VfsError> {
    if !include_tables && !include_rows {
        return Ok(LogicalDiffResult {
            schema_changes: Vec::new(),
            total_tables_compared: 0,
            tables_skipped: 0,
            changed_tables: Vec::new(),
            row_diffs: Vec::new(),
        });
    }

    let base_meta = match base_conn {
        Some(c) => list_user_tables_meta(c)?,
        None => BTreeMap::new(),
    };
    let branch_meta = match branch_conn {
        Some(c) => list_user_tables_meta(c)?,
        None => BTreeMap::new(),
    };
    let mut all_names: BTreeSet<String> = BTreeSet::new();
    all_names.extend(base_meta.keys().cloned());
    all_names.extend(branch_meta.keys().cloned());
    let total_tables_compared = all_names.len();

    let mut changed_tables = Vec::new();
    let mut row_diffs = Vec::new();
    let tables_skipped = if let Some(hint) = dirty_tables_hint {
        all_names.iter().filter(|n| !hint.contains(*n)).count()
    } else {
        0
    };

    if include_rows {
        let cap = max_rows_per_table.max(1);
        let one = |conn: Option<&Connection>| conn.map_or_else(|| Ok(BTreeMap::new()), |c| read_table_snapshots_from_conn_scoped(c, dirty_tables_hint, dirty_row_scopes_hint));
        let (base_snaps, branch_snaps) = match (base_conn, branch_conn) {
            (Some(base), Some(branch)) => read_what_differs(base, branch, dirty_tables_hint, dirty_row_scopes_hint)?,
            _ => (one(base_conn)?, one(branch_conn)?),
        };
        (changed_tables, row_diffs) = diff_table_snapshots(
            &base_snaps,
            &branch_snaps,
            dirty_row_scopes_hint,
            cap,
            branch_conn,
            base_conn.zip(branch_conn),
        )?;
    } else {
        let base_tables = match base_conn {
            Some(c) => read_table_summary_from_conn(c)?,
            None => BTreeMap::new(),
        };
        let branch_tables = match branch_conn {
            Some(c) => read_table_summary_from_conn(c)?,
            None => BTreeMap::new(),
        };
        for name in all_names {
            if let Some(hint) = dirty_tables_hint
                && !hint.contains(&name)
            {
                continue;
            }
            match (base_tables.get(&name), branch_tables.get(&name)) {
                (None, Some((_, br_rows))) => {
                    changed_tables.push(TableDiffEntry {
                        table: name,
                        status: "added".into(),
                        base_rows: None,
                        branch_rows: Some(*br_rows),
                        row_delta: *br_rows,
                        schema_changed: true,
                    });
                }
                (Some((_, b_rows)), None) => {
                    changed_tables.push(TableDiffEntry {
                        table: name,
                        status: "removed".into(),
                        base_rows: Some(*b_rows),
                        branch_rows: None,
                        row_delta: -*b_rows,
                        schema_changed: true,
                    });
                }
                (Some((b_ddl, b_rows)), Some((br_ddl, br_rows))) => {
                    let schema_changed = b_ddl != br_ddl;
                    let row_delta = br_rows - b_rows;
                    if schema_changed || row_delta != 0 {
                        changed_tables.push(TableDiffEntry {
                            table: name,
                            status: if schema_changed && row_delta == 0 {
                                "schema_changed".into()
                            } else {
                                "modified".into()
                            },
                            base_rows: Some(*b_rows),
                            branch_rows: Some(*br_rows),
                            row_delta,
                            schema_changed,
                        });
                    }
                }
                (None, None) => {}
            }
        }
    }

    let schema_changes = match (base_conn, branch_conn) {
        (Some(base), Some(branch)) => schema_changes(base, branch)?,
        _ => Vec::new(),
    };
    Ok(LogicalDiffResult {
        schema_changes,
        total_tables_compared,
        tables_skipped,
        changed_tables,
        row_diffs,
    })
}

pub(crate) fn diff_table_snapshots(
    base_snaps: &BTreeMap<String, TableSnapshot>,
    branch_snaps: &BTreeMap<String, TableSnapshot>,
    dirty_row_scopes_hint: Option<&BTreeMap<String, TableRowScope>>,
    cap: usize,
    branch_conn: Option<&Connection>,
    count_on: Option<(&Connection, &Connection)>,
) -> Result<(Vec<TableDiffEntry>, Vec<TableRowDiff>), VfsError> {
    let mut changed_tables = Vec::new();
    let mut row_diffs = Vec::new();
    let mut scan_names: BTreeSet<String> = BTreeSet::new();
    scan_names.extend(base_snaps.keys().cloned());
    scan_names.extend(branch_snaps.keys().cloned());

    for name in scan_names {
        let b_opt = base_snaps.get(&name);
        let br_opt = branch_snaps.get(&name);
        let has_default = |column: &str| {
            let sql = "SELECT dflt_value IS NOT NULL FROM pragma_table_info(?1) WHERE name = ?2";
            branch_conn.is_none_or(|c| c.query_row(sql, [name.as_str(), column], |r| r.get(0)).unwrap_or(true))
        };
        let rdiff = compute_table_row_diff(&name, b_opt, br_opt, cap, has_default);
        let has_row_changes = rdiff.is_some();
        if let Some(rd) = rdiff {
            row_diffs.push(rd);
        }
        let is_narrowed = matches!(
            dirty_row_scopes_hint.and_then(|m| m.get(&name)),
            Some(TableRowScope::RowidRanges(_))
        );
        match (b_opt, br_opt) {
            (None, Some(br)) => {
                let br_rows = br.rows.len() as i64;
                changed_tables.push(TableDiffEntry {
                    table: name,
                    status: "added".into(),
                    base_rows: None,
                    branch_rows: Some(br_rows),
                    row_delta: br_rows,
                    schema_changed: true,
                });
            }
            (Some(b), None) => {
                let b_rows = b.rows.len() as i64;
                changed_tables.push(TableDiffEntry {
                    table: name,
                    status: "removed".into(),
                    base_rows: Some(b_rows),
                    branch_rows: None,
                    row_delta: -b_rows,
                    schema_changed: true,
                });
            }
            (Some(b), Some(br)) => {
                // The union of all changed leaf intervals gives the exact delta.
                // Counting total rows is optional: SQLite's COUNT(*) fetches every
                // leaf over the network even when one row changed.
                let row_delta = br.rows.len() as i64 - b.rows.len() as i64;
                let (base_rows, branch_rows) = if !is_narrowed {
                    (Some(b.rows.len() as i64), Some(br.rows.len() as i64))
                } else if let Some((base, branch)) = count_on {
                    let sql = format!("SELECT COUNT(*) FROM {}", quote_sql_ident(&name));
                    (
                        Some(base.query_row(&sql, [], |r| r.get(0))?),
                        Some(branch.query_row(&sql, [], |r| r.get(0))?),
                    )
                } else {
                    (None, None)
                };
                let schema_changed = b.ddl != br.ddl;
                if schema_changed || row_delta != 0 || has_row_changes {
                    changed_tables.push(TableDiffEntry {
                        table: name,
                        status: if schema_changed && !has_row_changes {
                            "schema_changed".into()
                        } else {
                            "modified".into()
                        },
                        base_rows,
                        branch_rows,
                        row_delta,
                        schema_changed,
                    });
                }
            }
            (None, None) => {}
        }
    }
    Ok((changed_tables, row_diffs))
}

pub(crate) enum MergeRowOp {
    Insert {
        table: String,
        columns: Vec<String>,
        uses_rowid: bool,
        rowid: Option<SqlVal>,
        values: Vec<SqlVal>,
    },
    Update {
        table: String,
        columns: Vec<String>,
        pk_columns: Vec<String>,
        uses_rowid: bool,
        pk_values: Vec<SqlVal>,
        values: Vec<SqlVal>,
    },
    Delete {
        table: String,
        pk_columns: Vec<String>,
        uses_rowid: bool,
        pk_values: Vec<SqlVal>,
    },
}

impl MergeRowOp {
    fn table(&self) -> &str {
        match self {
            Self::Insert { table, .. } | Self::Update { table, .. } | Self::Delete { table, .. } => table,
        }
    }
}

/// Pure, inspectable logical 3-way merge plan computed from `(base, target, branch)` connections.
#[derive(Default)]
pub struct LogicalMergePlan {
    pub tables_to_create: Vec<(String, String)>,
    pub indexes_to_create: Vec<String>,
    pub tables_to_drop: Vec<String>,
    pub(crate) ops: Vec<MergeRowOp>,
    /// What the branch has changed beside tables and rows: see [`plan_schema_parts`].
    pub(crate) schema_parts: Vec<SchemaPart>,
    /// From [`higher_sequences`].
    pub(crate) sequences: Vec<(String, i64)>,
    /// The other way round: the branch has dropped a table and made it again, and begins at 1 there.
    pub(crate) higher_on_target: Vec<(String, i64)>,
    /// From [`goes_along`].
    pub(crate) goes_along: Vec<String>,
    pub conflicts: Vec<MergeConflict>,
    pub has_schema_conflict: bool,
    pub has_unresolved_conflict: bool,
    pub rows_inserted: usize,
    pub rows_updated: usize,
    pub rows_deleted: usize,
    pub columns_merged: usize,
    pub tables_skipped: usize,
}

impl LogicalMergePlan {
    pub fn is_noop(&self) -> bool {
        self.tables_to_create.is_empty()
            && self.tables_to_drop.is_empty()
            && self.ops.is_empty()
            && self.schema_parts.is_empty()
            && self.sequences.is_empty()
    }

    /// The statements that the merge runs on the target, for everything beside tables and rows.
    pub fn schema_changes(&self) -> Vec<String> {
        in_order(&self.schema_parts)
    }

    pub fn tables_created_names(&self) -> Vec<String> {
        self.tables_to_create.iter().map(|(n, _)| n.clone()).collect()
    }
}

/// An index, a view, a trigger or `user_version` that the branch has changed: what makes it on the target what it is on the branch.
#[derive(Debug, Clone)]
pub(crate) struct SchemaPart {
    kind: String,
    table: String,
    /// Before the rows are written, or an index that's gone on the branch could refuse one.
    drop: Option<String>,
    /// After them, and one by one: SQLite takes only one statement at a time here.
    make: Vec<String>,
}

/// The statements for `parts`, one after the other as they can be run: a view takes its triggers with it.
fn in_order(parts: &[SchemaPart]) -> Vec<String> {
    let drops = parts.iter().rev().filter_map(|part| part.drop.as_ref());
    // The semicolon must not be in a comment at the end.
    let ended = |sql: &String| format!("{sql}{};", if sql.contains("--") { "\n" } else { "" });
    drops.chain(parts.iter().flat_map(|part| &part.make)).map(ended).collect()
}

/// For somebody to run. If one of them fails, nothing is lost.
fn advice(parts: &[SchemaPart]) -> String {
    let all = in_order(parts);
    if all.len() > 1 { format!("BEGIN; {} COMMIT;", all.join(" ")) } else { all.concat() }
}

/// (kind, name), with the table and the statement that makes it.
type SchemaParts = BTreeMap<(String, String), (String, String)>;

/// Indexes, views, triggers and `user_version`. Not the ones that SQLite has made itself.
fn read_schema_parts(conn: &Connection) -> Result<SchemaParts, VfsError> {
    // Bytes that aren't UTF-8 can stand in any of them. Such a statement is only compared, see [`NOT_UTF8`].
    let text = |r: &rusqlite::Row<'_>, i: usize| -> rusqlite::Result<String> {
        let bytes = r.get_ref(i)?.as_bytes()?;
        Ok(std::str::from_utf8(bytes).map_or_else(|_| format!("{NOT_UTF8}{}", bytes.escape_ascii()), Into::into))
    };
    let mut stmt = conn.prepare("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE type <> 'table' AND sql IS NOT NULL")?;
    let rows = stmt.query_map([], |r| Ok(((text(r, 0)?, text(r, 1)?), (text(r, 2)?, text(r, 3)?))))?;
    let mut parts: SchemaParts = rows.collect::<Result<_, _>>()?;
    let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    parts.insert(("user_version".into(), String::new()), (String::new(), format!("PRAGMA user_version = {version}")));
    Ok(parts)
}

/// What a statement begins with here if it isn't UTF-8. SQLite knows no such statement.
const NOT_UTF8: &str = "not UTF-8: ";

/// The same statement, whatever its spaces and capitals. With a quote or a comment in it, only if it's the same to the letter.
fn same_statement(a: &str, b: &str) -> bool {
    let words = |sql: &str| -> Option<Vec<String>> {
        let special = sql.contains(['\'', '"', '`', '[']) || sql.contains("--") || sql.contains("/*");
        let in_word = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
        let spaced: String = sql.chars().map(|c| if in_word(c) { c.to_string() } else { format!(" {c} ") }).collect();
        (!special).then(|| spaced.split_whitespace().map(str::to_lowercase).collect())
    };
    a == b || words(a).is_some_and(|a| Some(a) == words(b))
}

/// Everything that `branch` has changed beside tables and rows, unless `target` has it like that already. What only the target has
/// changed stays as it is, and what both have changed is a conflict.
fn plan_schema_parts(
    base_conn: &Connection,
    target_conn: &Connection,
    branch_conn: &Connection,
) -> Result<(Vec<SchemaPart>, Vec<MergeConflict>), VfsError> {
    let (base, target, branch) = (read_schema_parts(base_conn)?, read_schema_parts(target_conn)?, read_schema_parts(branch_conn)?);
    let same = |a: Option<&(String, String)>, b: Option<&(String, String)>| match (a, b) {
        (Some(a), Some(b)) => same_statement(&a.1, &b.1),
        (a, b) => a.is_none() && b.is_none(),
    };
    // From what `on` has to what `other` has.
    let change = |key @ (kind, name): &(String, String), on: &SchemaParts, other: &SchemaParts| {
        let made = other.get(key).map(|(_, sql)| sql.clone());
        // A view takes its triggers with it.
        let its_triggers = on.iter().filter(|((k, _), (view, _))| kind == "view" && made.is_some() && k == "trigger" && view.eq_ignore_ascii_case(name));
        let stay = its_triggers.filter(|(trigger, there)| same(base.get(trigger), other.get(trigger)) || same(Some(there), other.get(trigger)));
        SchemaPart {
            kind: kind.clone(),
            table: other.get(key).or(on.get(key)).map(|(table, _)| table.clone()).unwrap_or_default(),
            // A trigger may have gone with its view already.
            drop: on.get(key).filter(|_| kind != "user_version").map(|_| format!("DROP {} IF EXISTS {}", kind.to_uppercase(), quote_sql_ident(name))),
            make: made.iter().cloned().chain(stay.map(|(_, (_, sql))| sql.clone())).collect(),
        }
    };
    let (base_tables, branch_tables) = (list_user_tables_meta(base_conn)?, list_user_tables_meta(branch_conn)?);
    let (mut parts, mut conflicts) = (Vec::new(), Vec::new());
    let mut keys: Vec<_> = base.keys().chain(branch.keys().filter(|key| !base.contains_key(*key))).collect();
    // A view first: a trigger can be for one. Dropped the other way round.
    keys.sort_by_key(|(kind, _)| ["index", "view", "trigger", "user_version"].iter().position(|k| k == kind));
    for key @ (kind, name) in keys {
        let (on_base, on_target, on_branch) = (base.get(key), target.get(key), branch.get(key));
        // What belongs to a table goes with it.
        let gone = on_branch.is_none() && on_base.is_some_and(|(table, _)| base_tables.contains_key(table) && !branch_tables.contains_key(table));
        if same(on_base, on_branch) || same(on_target, on_branch) || gone {
            continue;
        }
        let part = change(key, &target, &branch);
        // So does a trigger of a view, but the branch knows nothing of one that only the target has.
        let unknown = kind == "view"
            && on_branch.is_none()
            && target.iter().any(|(key, there)| key.0 == "trigger" && there.0.eq_ignore_ascii_case(name) && !same(base.get(key), Some(there)));
        if same(on_base, on_target) && !unknown {
            parts.push(part);
            continue;
        }
        let what = if name.is_empty() { kind.clone() } else { format!("{kind} '{name}'") };
        conflicts.push(MergeConflict {
            table: part.table.clone(),
            kind: "schema_conflict".into(),
            pk: None,
            conflict_key: Some(format!("{}:__schema__", if name.is_empty() { kind } else { name })),
            conflicting_columns: Vec::new(),
            base_row: None,
            target_row: None,
            branch_row: None,
            detail: Some(format!(
                "both sides have changed the {what}. To take the branch's, run this on the target: {} To keep the target's, run this on the branch: {}",
                advice(&[part]),
                advice(&[change(key, &branch, &target)])
            )),
            resolution: "unresolved".into(),
        });
    }
    Ok((parts, conflicts))
}

/// The statements that make `branch` what it is, beside its tables and rows. For a preview.
pub(crate) fn schema_changes(base_conn: &Connection, branch_conn: &Connection) -> Result<Vec<String>, VfsError> {
    schema_left(base_conn, base_conn, branch_conn)
}

/// The statements that take `target` from what `base` has to what `branch` has, beside its tables and rows. Not for what the target
/// has changed itself.
pub(crate) fn schema_left(base_conn: &Connection, target_conn: &Connection, branch_conn: &Connection) -> Result<Vec<String>, VfsError> {
    let (parts, _) = plan_schema_parts(base_conn, target_conn, branch_conn)?;
    Ok(in_order(&parts))
}

/// A changeset is approved for its rows. It can't have a change to an index, a view, a trigger or `user_version`, so it says so.
pub(crate) fn refuse_schema_changes(base_conn: &Connection, target_conn: &Connection, source_conn: &Connection) -> Result<(), VfsError> {
    let (mut parts, conflicts) = plan_schema_parts(base_conn, target_conn, source_conn)?;
    // It has the indexes of a new table.
    let tables = list_user_tables_meta(base_conn)?;
    parts.retain(|part| part.kind != "index" || tables.contains_key(&part.table));
    if parts.is_empty() && conflicts.is_empty() {
        return Ok(());
    }
    let statements: Vec<String> = [advice(&parts)].into_iter().chain(conflicts.into_iter().filter_map(|c| c.detail)).collect();
    Err(VfsError::S3(S3Error::PreconditionFailed(format!(
        "a changeset can't bring a change to an index, a view, a trigger or user_version. Use `merge` or `pr`, or run this on the target first: {}",
        statements.join(" ")
    ))))
}

fn table_snapshots_equal(a: &TableSnapshot, b: &TableSnapshot) -> bool {
    a.ddl == b.ddl && a.columns == b.columns && a.rows == b.rows
}

/// Extract virtual-table DDL and shadow-table modification checks strictly between immutable
/// `base_conn` and `branch_conn`. Callable outside `BEGIN IMMEDIATE` so live target write locks
/// never scan FTS5 / R-Tree shadow tables.
pub(crate) fn check_virtual_table_changes(
    base_conn: &Connection,
    branch_conn: &Connection,
) -> Result<Vec<MergeConflict>, VfsError> {
    let mut conflicts = Vec::new();
    let (base_vt, base_sh) = list_virtual_tables_and_shadows(base_conn)?;
    let (branch_vt, branch_sh) = list_virtual_tables_and_shadows(branch_conn)?;
    let mut all_vt: BTreeSet<String> = BTreeSet::new();
    all_vt.extend(base_vt.keys().cloned());
    all_vt.extend(branch_vt.keys().cloned());
    for vt in all_vt {
        let ddl_changed = base_vt.get(&vt) != branch_vt.get(&vt);
        let shadow_changed = if !ddl_changed {
            let mut changed = false;
            for sh in base_sh.union(&branch_sh) {
                if !sh.starts_with(&format!("{vt}_")) {
                    continue;
                }
                let q = quote_sql_ident(sh);
                let b_cnt: Option<i64> = base_conn
                    .query_row(&format!("SELECT COUNT(*) FROM {q}"), [], |r| r.get(0))
                    .ok();
                let br_cnt: Option<i64> = branch_conn
                    .query_row(&format!("SELECT COUNT(*) FROM {q}"), [], |r| r.get(0))
                    .ok();
                if b_cnt != br_cnt {
                    changed = true;
                    break;
                }
                let b_dump = dump_raw_table_hash(base_conn, sh).ok();
                let br_dump = dump_raw_table_hash(branch_conn, sh).ok();
                if b_dump != br_dump {
                    changed = true;
                    break;
                }
            }
            changed
        } else {
            false
        };
        if ddl_changed || shadow_changed {
            conflicts.push(MergeConflict {
                table: vt.clone(),
                kind: "virtual_table_unsupported".into(),
                pk: None,
                conflict_key: Some(format!("{vt}:__virtual_table__")),
                conflicting_columns: Vec::new(),
                base_row: None,
                target_row: None,
                branch_row: None,
                detail: Some(format!(
                    "virtual table '{vt}' was added, altered, or modified on branch; logical 3-way merge fails closed for virtual tables to prevent shadow-table corruption"
                )),
                resolution: "unresolved".into(),
            });
        }
    }
    Ok(conflicts)
}

/// Not known. SQLite stores no NaN, so this is different from every value in a row.
const UNKNOWN: SqlVal = SqlVal::Real(f64::NAN);

fn is_unknown(value: &SqlVal) -> bool {
    matches!(value, SqlVal::Real(f) if f.is_nan())
}

/// How many of the first columns are still what they were before a migration. `None`: it can't be said, and the table isn't merged.
///
/// Nobody has written down the statements of a migration, and the names alone say little: a column can have got the name of another
/// one, or can have been dropped and added again. So only two things count as plain: something was added at the end, or one column has a
/// new name. What stands behind that one can also have been dropped and added again.
fn known_columns(old_conn: &Connection, new_conn: &Connection, table: &str, key: &[String]) -> Result<Option<usize>, VfsError> {
    type Column = (String, (String, bool, Option<String>));
    let read = |conn: &Connection| -> Result<Vec<Column>, VfsError> {
        let mut stmt = conn.prepare("SELECT name, type, \"notnull\", dflt_value FROM pragma_table_info(?1) ORDER BY cid")?;
        let rows = stmt.query_map([table], |r| Ok((r.get(0)?, (r.get(1)?, r.get(2)?, r.get(3)?))))?;
        Ok(rows.collect::<Result<_, _>>()?)
    };
    let (old, new) = (read(old_conn)?, read(new_conn)?);
    let same_names = old.iter().zip(&new).take_while(|(old, new)| old.0 == new.0).count();
    let names = |columns: &[Column]| columns.iter().skip(same_names + 1).map(|c| c.0.clone()).collect::<Vec<_>>();
    let same_key = old.iter().zip(&new).all(|(old, new)| !key.contains(&old.0) || old == new);
    // The last one can have been dropped and added again with another definition. Behind a new name, that goes for all before it, too.
    let added = same_names == old.len() && old.last() == new.get(same_names - 1);
    let renamed = old.len() == new.len() && names(&old) == names(&new) && old[..same_names] == new[..same_names];
    Ok((same_key && (added || renamed)).then_some(same_names))
}

/// The target's table isn't what it was in `old`. Has it only got more columns, so that its rows can still be compared with those? If not, why not?
fn only_got_more_columns(old_conn: &Connection, target_conn: &Connection, table: &str, old: Shape, target: &TableSnapshot) -> Result<Result<(), String>, VfsError> {
    let (columns, pk_columns, uses_rowid) = old;
    if uses_rowid || target.uses_rowid {
        // A row only has its number, and a table that was made anew counts from 1 again.
        return Ok(Err("It has no primary key, so nobody knows which rows belong together".into()));
    }
    if target.pk_columns != pk_columns {
        return Ok(Err("It has another primary key, so nobody knows which rows belong together".into()));
    }
    if known_columns(old_conn, target_conn, table, pk_columns)? == Some(columns.len()) {
        return Ok(Ok(()));
    }
    let only_in = |these: &[String], those: &[String]| these.iter().filter(|c| !those.contains(c)).map(|c| format!("'{c}'")).collect::<Vec<_>>().join(", ");
    let (gone, new) = (only_in(columns, &target.columns), only_in(&target.columns, columns));
    Ok(Err(match (gone.is_empty(), new.is_empty()) {
        (false, false) => format!("{gone} is gone, and {new} is new"),
        (false, true) => format!("{gone} is gone"),
        (true, _) => "Its columns are in another order, or one has another definition".into(),
    }))
}

/// Columns, primary key, and whether that's only the number of the row.
type Shape<'a> = (&'a [String], &'a [String], bool);

/// The columns of the target that a change doesn't know, because they came later. What somebody has written there must not go with a row without
/// a word. A generated column isn't one of them: nobody can write there.
struct LaterColumns(Vec<(usize, Result<SqlVal, String>)>);

/// Why a row isn't deleted, although nobody has changed what the change knows of it: the later columns in which it has something, and the words for it.
#[derive(Default)]
struct WouldGo {
    columns: Vec<String>,
    why: String,
}

impl LaterColumns {
    fn new(target_conn: &Connection, table: &str, target: &TableSnapshot, known: &[String]) -> Result<Self, VfsError> {
        let later = own_columns(target_conn, table, known)?;
        let at = target.columns.iter().enumerate().filter(|(_, c)| later.contains(c));
        Ok(Self(at.map(|(i, c)| Ok((i, default_of(target_conn, table, c)?))).collect::<Result<_, VfsError>>()?))
    }

    /// What the row has there besides the defaults. Nobody can tell whether a person has written it or a migration. `NULL` is nothing, whatever the
    /// default is: `change_column_default` doesn't touch the rows that are there.
    fn would_go(&self, target: &TableSnapshot, row: &[SqlVal]) -> WouldGo {
        let mut go = WouldGo::default();
        for (i, default) in self.0.iter().filter(|(i, default)| row[*i] != SqlVal::Null && default.as_ref() != Ok(&row[*i])) {
            let (column, has) = (&target.columns[*i], in_words(&row[*i]));
            go.why.push_str(&match default {
                Ok(_) => format!(". '{column}' has {has}: somebody has written it, or a migration has"),
                Err(default) => format!(". '{column}' has {has}: its default is {default}, and that's something else each time, so nobody can tell whether somebody has written it"),
            });
            go.columns.push(column.clone());
        }
        if !go.columns.is_empty() {
            go.why.insert_str(0, "this change doesn't know the columns that came later, and what this row has there would be gone with it");
        }
        go
    }
}

/// A value for a message.
fn in_words(value: &SqlVal) -> String {
    match value {
        SqlVal::Null => "NULL".into(),
        SqlVal::Integer(i) => i.to_string(),
        SqlVal::Real(f) => format!("{f:?}"),
        SqlVal::Text(text) if text.chars().count() > 80 => format!("'{}…'", text.chars().take(80).collect::<String>()),
        SqlVal::Text(text) => format!("'{text}'"),
        SqlVal::Blob(bytes) => format!("a BLOB of {} bytes", bytes.len()),
    }
}

/// What a row has in this column if nobody has written there. `Err` is the default itself if that's something else each time, or if only the app
/// can say it, because of a function of its own.
pub(crate) fn default_of(conn: &Connection, table: &str, column: &str) -> Result<Result<SqlVal, String>, VfsError> {
    let about = "SELECT type, dflt_value, EXISTS (SELECT 1 FROM pragma_table_list(?1) WHERE strict) FROM pragma_table_info(?1) WHERE name = ?2";
    let (kind, default, strict): (String, Option<String>, bool) = conn.query_row(about, [table, column], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    let Some(default) = default else { return Ok(Ok(SqlVal::Null)) };
    // A database of its own, so that the value gets the type of the column: `ANY` keeps a '5' only in a strict table. An expression has lost its brackets here, and without them it's an error.
    let scratch = Connection::open_in_memory()?;
    // SQLite takes nothing into a generated column that depends on the moment: a `CURRENT_DATE` would look untouched for the rest of the day.
    // A word without quotes can't stand there either, but as a default it's just a text.
    let could_be = default.contains('(') || default.to_ascii_uppercase().contains("CURRENT_");
    if could_be && scratch.execute_batch(&format!("CREATE TABLE g (x, c AS ({default}\n) STORED); INSERT INTO g (x) VALUES (1);")).is_err() {
        return Ok(Err(default));
    }
    let strict = if strict { "STRICT" } else { "" };
    let found = [default.clone(), format!("({default}\n)")].iter().find_map(|default| {
        scratch.execute_batch(&format!("DROP TABLE IF EXISTS t; CREATE TABLE t (c {kind} DEFAULT {default}) {strict}; INSERT INTO t DEFAULT VALUES;")).ok()?;
        scratch.query_row("SELECT c FROM t", [], |r| Ok(SqlVal::from_rusqlite(r.get(0)?))).ok()
    });
    Ok(found.ok_or(default))
}

/// The unique values of the rows that a change adds to a table. A row with a new key is a deleted one and a new one here, and the new one has the
/// unique values of the old one.
struct NewRows {
    any: bool,
    unique: Vec<(Vec<usize>, BTreeSet<Vec<SqlVal>>)>,
}

impl NewRows {
    fn new<'a>(target_conn: &Connection, table: &str, columns: &[String], rows: impl Iterator<Item = &'a Vec<SqlVal>>) -> Result<Self, VfsError> {
        let mut indexes = target_conn.prepare("SELECT name FROM pragma_index_list(?1) WHERE \"unique\" AND origin <> 'pk'")?;
        let mut parts = target_conn.prepare("SELECT name FROM pragma_index_info(?1) ORDER BY seqno")?;
        let mut unique = Vec::new();
        for index in indexes.query_map([table], |r| r.get::<_, String>(0))? {
            let names = parts.query_map([index?], |r| r.get::<_, Option<String>>(0))?.collect::<Result<Vec<_>, _>>()?;
            // An index on an expression, or on a later column.
            if let Some(at) = names.iter().map(|name| columns.iter().position(|c| Some(c) == name.as_ref())).collect::<Option<Vec<_>>>() {
                unique.push((at, BTreeSet::new()));
            }
        }
        let mut any = false;
        for row in rows {
            any = true;
            for (at, values) in &mut unique {
                values.insert(at.iter().map(|i| row[*i].clone()).collect());
            }
        }
        Ok(Self { any, unique })
    }

    /// Does a new row take over a unique value of this one? Then it can neither stay nor go.
    fn take_over(&self, row: &[SqlVal]) -> bool {
        self.unique.iter().any(|(at, values)| {
            let own: Vec<SqlVal> = at.iter().map(|i| row[*i].clone()).collect();
            !own.contains(&SqlVal::Null) && values.contains(&own)
        })
    }

    /// What somebody can do about a row that would go. `row` has the columns that the change knows.
    fn ways_out(&self, row: &[SqlVal], first: &str, when_created: &str) -> String {
        if self.take_over(row) {
            return NO_SIDE.into();
        }
        let new_key = if self.any { ". If the change gave this row a new key, its value doesn't move along" } else { "" };
        [new_key, first, CHOOSE_A_SIDE, when_created, NOT_IN_A_COPY].concat()
    }
}

const NEW_BRANCH: &str = ". Make a new branch after the migration, or";
const CHOOSE_A_SIDE: &str = " choose a side: `--resolve` with this conflict_key, or `--on-conflict` for all such rows. In the packages, that's `conflict_overrides` and `on_conflict` (Node: `conflictOverrides` and `onConflict`)";
const WHEN_CREATED: &str = ". A changeset has to get it when it's created: `apply` takes none of its own";
/// The copies are from before the migration, or from after the deletion.
pub(crate) const NOT_IN_A_COPY: &str = ". LiteBucket's copies may not have what this row has there, so run `checkpoint` before `branch-wins` if somebody could still need it";
pub(crate) const NO_SIDE: &str = ". Neither side works here: the change adds a row with the same unique value, as it does if it gave this row a new key";
const ONLY_A_NEW_BRANCH: &str = ". Make a new branch after the migration, and make the change there again";

/// What hangs on the tables that go, and the change doesn't know it: `known` is the database as the change knows it. SQLite drops an index and a
/// trigger with their table without a word. A view stays, and fails from then on. That's only information, so an error here stops nobody.
fn goes_along(target: &Connection, known: &Connection, to_drop: &[String], to_create: &[(String, String)]) -> Result<Vec<String>, VfsError> {
    if to_drop.is_empty() {
        return Ok(Vec::new());
    }
    type Part = (String, String, String, String);
    let parts = |conn: &Connection| -> rusqlite::Result<Vec<Part>> {
        conn.prepare("SELECT type, name, tbl_name, sql FROM sqlite_schema WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY rowid")?
            .query_map([], |r| {
                // A statement can have bytes that aren't UTF-8.
                let text = |i| Ok::<_, rusqlite::Error>(String::from_utf8_lossy(r.get_ref(i)?.as_bytes()?).into_owned());
                Ok((text(0)?, text(1)?, text(2)?, text(3)?))
            })?
            .collect()
    };
    let (there, before) = (parts(target)?, parts(known)?);
    let new = |kinds: &'static [&'static str]| there.iter().filter(|part| kinds.contains(&part.0.as_str()) && !before.contains(part));
    let hangs_on = |part: &&Part| to_drop.iter().any(|table| table.eq_ignore_ascii_case(&part.2));
    let mut gone: Vec<String> = new(&["index", "trigger"]).filter(hangs_on).map(|(kind, name, table, _)| format!("{kind} '{name}' on '{table}'")).collect();

    // Which views need a table that goes? SQLite says it, in a database that has only the schema.
    let scratch = Connection::open_in_memory()?;
    for kind in ["table", "view"] {
        for (.., sql) in there.iter().filter(|part| part.0 == kind) {
            let _ = scratch.execute(sql, []);
        }
    }
    let works = |view: &str| scratch.prepare(&format!("SELECT * FROM {}", quote_sql_ident(view))).is_ok();
    let views: Vec<&str> = new(&["view"]).map(|(_, name, ..)| name.as_str()).filter(|view| works(view)).collect();
    for table in to_drop {
        let _ = scratch.execute(&format!("DROP TABLE {}", quote_sql_ident(table)), []);
    }
    for (_, sql) in to_create {
        let _ = scratch.execute(sql, []);
    }
    gone.extend(views.iter().filter(|view| !works(view)).map(|view| format!("view '{view}', which fails now")));
    Ok(gone)
}

/// For a table as a whole: nobody knows what its rows had before, and so nothing in it is merged.
fn not_mergeable(table: &str, detail: String) -> MergeConflict {
    MergeConflict {
        table: table.into(),
        kind: "schema_conflict".into(),
        pk: None,
        conflict_key: Some(format!("{table}:__schema__")),
        conflicting_columns: Vec::new(),
        base_row: None,
        target_row: None,
        branch_row: None,
        detail: Some(detail),
        resolution: "unresolved".into(),
    }
}

/// The rows of `base` with the columns that both sides have after the same migration.
///
/// For a column that isn't certainly the same one, there is no value from before. If both sides have the same now, that's it. If not,
/// it's [`UNKNOWN`], and so the row is a conflict.
fn rows_before_migration(base: &TableSnapshot, target: &TableSnapshot, branch: &TableSnapshot, known: usize) -> TableSnapshot {
    let mut same: Vec<bool> = (0..branch.columns.len()).map(|i| i < known).collect();
    let both = |pk| target.rows.get(pk).zip(branch.rows.get(pk));
    let rows: Vec<_> = base.rows.iter().map(|(pk, row)| (pk, row, both(pk))).collect();
    for (i, same) in same.iter_mut().enumerate() {
        // If both sides have the same other value, the migration has written it, or it's another column after all.
        *same = *same && rows.iter().all(|(_, row, now)| now.is_none_or(|(t, br)| t[i] != br[i] || row[i] == br[i]));
    }
    let before = rows.into_iter().map(|(pk, row, now)| {
        let agreed = |i: usize| now.filter(|(t, br)| t[i] == br[i]).map_or(UNKNOWN, |(t, _)| t[i].clone());
        (pk.clone(), (0..same.len()).map(|i| if same[i] { row[i].clone() } else { agreed(i) }).collect())
    });
    let rows = before.collect();
    TableSnapshot {
        ddl: branch.ddl.clone(),
        columns: branch.columns.clone(),
        pk_columns: branch.pk_columns.clone(),
        uses_rowid: branch.uses_rowid,
        rows,
    }
}

/// Compute a pure logical 3-way merge plan from `(base_conn, target_conn, branch_conn)`.
///
/// Supports:
/// - **Column-level 3-way merge** (`MergeGranularity::Column`): disjoint column edits on the same
///   primary key merge cleanly without false conflicts; same-column divergent edits conflict cleanly
///   with `conflicting_columns` populated.
/// - **Row-level 3-way merge** (`MergeGranularity::Row`): any concurrent edit to the same PK conflicts.
/// - **Per-conflict policy overrides** (`conflict_overrides`) layered over the default `policy`.
/// - **Untouched-table skipping** (`dirty_tables_hint`) so unchanged tables are skipped in O(1).
pub fn plan_three_way_merge(
    base_conn: &Connection,
    target_conn: &Connection,
    branch_conn: &Connection,
    opts: &LogicalMergeOptions,
) -> Result<LogicalMergePlan, VfsError> {
    plan_three_way_merge_inner(base_conn, target_conn, branch_conn, opts, true, None)
}

/// The numbers in `sqlite_sequence` that are higher on `from` than on `on`, for the tables that `keeps` one there.
/// `AUTOINCREMENT` never gives a number twice, and the row that had it may be gone.
fn higher_sequences(
    on: &Connection,
    from: &Connection,
    keeps: &dyn Fn(&str) -> bool,
) -> Result<Vec<(String, i64)>, VfsError> {
    let read = |conn: &Connection| -> Result<BTreeMap<String, i64>, VfsError> {
        let there: bool = conn.query_row("SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name = 'sqlite_sequence')", [], |r| r.get(0))?;
        if !there {
            return Ok(BTreeMap::new());
        }
        // An ordinary table: anybody can write anything into it.
        let mut stmt = conn.prepare(
            "SELECT name, max(seq) FROM sqlite_sequence WHERE typeof(name) = 'text' AND typeof(seq) = 'integer' GROUP BY name",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    };
    let mut higher = read(from)?;
    if !higher.is_empty() {
        let there = read(on)?;
        higher.retain(|name, seq| *seq > there.get(name).copied().unwrap_or(0) && keeps(name));
    }
    Ok(higher.into_iter().collect())
}

/// `already_read`: base and branch as [`read_what_differs`] gives them, for local databases. Then the target is asked for exactly those rows, by their key.
pub(crate) fn plan_three_way_merge_inner(
    base_conn: &Connection,
    target_conn: &Connection,
    branch_conn: &Connection,
    opts: &LogicalMergeOptions,
    check_virtual_tables: bool,
    already_read: Option<(TableSnapshots, TableSnapshots)>,
) -> Result<LogicalMergePlan, VfsError> {
    let base_meta = list_user_tables_meta(base_conn)?;
    let target_meta = list_user_tables_meta(target_conn)?;
    let branch_meta = list_user_tables_meta(branch_conn)?;
    let mut all_table_names: BTreeSet<String> = BTreeSet::new();
    all_table_names.extend(base_meta.keys().cloned());
    all_table_names.extend(target_meta.keys().cloned());
    all_table_names.extend(branch_meta.keys().cloned());

    let tables_skipped = if let Some(ref hint) = opts.dirty_tables_hint {
        all_table_names.iter().filter(|n| !hint.contains(*n)).count()
    } else {
        0
    };

    let (tables, scopes) = (opts.dirty_tables_hint.as_ref(), opts.dirty_row_scopes_hint.as_ref());
    let (base_snaps, target_snaps, branch_snaps) = match already_read {
        Some((base, branch)) => {
            // Without a hint, everything is read, on all three sides. The tests compare with that.
            let wanted = if scopes.is_some() { keys_that_differ(&base, &branch) } else { BTreeMap::new() };
            (base, read_table_snapshots(target_conn, tables, None, None, &wanted)?, branch)
        }
        // In the bucket, one key after the other would be one request after the other. The hint has what has changed on the target, too.
        None => {
            let read = |conn| read_table_snapshots_from_conn_scoped(conn, tables, scopes);
            (read(base_conn)?, read(target_conn)?, read(branch_conn)?)
        }
    };

    let mut scan_tables: BTreeSet<String> = BTreeSet::new();
    scan_tables.extend(base_snaps.keys().cloned());
    scan_tables.extend(target_snaps.keys().cloned());
    scan_tables.extend(branch_snaps.keys().cloned());

    let mut tables_to_create: Vec<(String, String)> = Vec::new();
    let mut tables_to_drop: Vec<String> = Vec::new();
    let mut ops: Vec<MergeRowOp> = Vec::new();
    let mut conflicts: Vec<MergeConflict> = Vec::new();
    let mut has_schema_conflict = false;
    let mut has_unresolved_conflict = false;
    let mut rows_inserted = 0usize;
    let mut rows_updated = 0usize;
    let mut rows_deleted = 0usize;
    let mut columns_merged = 0usize;

    // Fail closed if any virtual table (e.g. FTS5 / R-Tree) was created, dropped, altered, or
    // modified on the branch relative to base — logical row-level merging cannot safely rewrite
    // virtual table shadow indexes without risking FTS5/R-Tree corruption.
    if check_virtual_tables {
        let vt_conflicts = check_virtual_table_changes(base_conn, branch_conn)?;
        if !vt_conflicts.is_empty() {
            has_schema_conflict = true;
            has_unresolved_conflict = true;
            conflicts.extend(vt_conflicts);
        }
    }

    // It can have a new name on both sides.
    let gone_on_both = base_meta.keys().find(|t| !target_meta.contains_key(*t) && !branch_meta.contains_key(*t));

    for name in scan_tables {
        let b_opt = base_snaps.get(&name);
        let t_opt = target_snaps.get(&name);
        let br_opt = branch_snaps.get(&name);

        match (b_opt, t_opt, br_opt) {
            // Only target created this table (or absent everywhere) -> keep target untouched.
            (None, _, None) => {}

            // Branch created a brand new table.
            (None, None, Some(br)) => {
                tables_to_create.push((name.clone(), br.ddl.clone()));
                for (pk, vals) in &br.rows {
                    rows_inserted += 1;
                    ops.push(MergeRowOp::Insert {
                        table: name.clone(),
                        columns: br.columns.clone(),
                        uses_rowid: br.uses_rowid,
                        rowid: if br.uses_rowid { pk.first().cloned() } else { None },
                        values: vals.clone(),
                    });
                }
            }

            // Both target and branch created a table with the same name.
            (None, Some(t), Some(br)) => {
                if let Some(gone) = gone_on_both
                    && t.ddl == br.ddl
                    && t.rows != br.rows
                {
                    has_schema_conflict = true;
                    has_unresolved_conflict = true;
                    conflicts.push(not_mergeable(&name, format!(
                        "both sides have a new table '{name}', and the table '{gone}' is gone. If that's the same one with a new name, a row that one side has deleted would come back. \
                         Its rows differ. Make a new branch after the migration"
                    )));
                } else if t.ddl != br.ddl {
                    has_schema_conflict = true;
                    has_unresolved_conflict = true;
                    conflicts.push(MergeConflict {
                        table: name.clone(),
                        kind: "schema_conflict".into(),
                        pk: None,
                        conflict_key: Some(format!("{name}:__schema__")),
                        conflicting_columns: Vec::new(),
                        base_row: None,
                        target_row: None,
                        branch_row: None,
                        detail: Some(format!(
                            "both target and branch created table '{name}' with different DDL"
                        )),
                        resolution: "unresolved".into(),
                    });
                } else {
                    for (pk, br_vals) in &br.rows {
                        match t.rows.get(pk) {
                            None => {
                                rows_inserted += 1;
                                ops.push(MergeRowOp::Insert {
                                    table: name.clone(),
                                    columns: br.columns.clone(),
                                    uses_rowid: br.uses_rowid,
                                    rowid: if br.uses_rowid { pk.first().cloned() } else { None },
                                    values: br_vals.clone(),
                                });
                            }
                            Some(t_vals) if t_vals == br_vals => {}
                            Some(t_vals) => {
                                let pk_map = pk_to_json_map(&br.pk_columns, pk);
                                let ckey = make_conflict_key(&name, &pk_map);
                                let eff_policy = opts
                                    .conflict_overrides
                                    .get(&ckey)
                                    .copied()
                                    .unwrap_or(opts.policy);
                                let resolution = match eff_policy {
                                    MergeConflictPolicy::Fail => {
                                        has_unresolved_conflict = true;
                                        "unresolved"
                                    }
                                    MergeConflictPolicy::BranchWins => {
                                        rows_updated += 1;
                                        ops.push(MergeRowOp::Update {
                                            table: name.clone(),
                                            columns: br.columns.clone(),
                                            pk_columns: br.pk_columns.clone(),
                                            uses_rowid: br.uses_rowid,
                                            pk_values: pk.clone(),
                                            values: br_vals.clone(),
                                        });
                                        "branch_wins"
                                    }
                                    MergeConflictPolicy::TargetWins => "target_wins",
                                };
                                conflicts.push(MergeConflict {
                                    table: name.clone(),
                                    kind: "row_insert_insert".into(),
                                    pk: Some(pk_map),
                                    conflict_key: Some(ckey),
                                    conflicting_columns: Vec::new(),
                                    base_row: None,
                                    target_row: Some(row_to_json_map(&t.columns, t_vals)),
                                    branch_row: Some(row_to_json_map(&br.columns, br_vals)),
                                    detail: None,
                                    resolution: resolution.into(),
                                });
                            }
                        }
                    }
                }
            }

            // Branch dropped an existing table.
            (Some(_), None, None) => {}
            (Some(b), Some(t), None) => {
                if table_snapshots_equal(b, t) {
                    tables_to_drop.push(name.clone());
                } else {
                    has_schema_conflict = true;
                    has_unresolved_conflict = true;
                    conflicts.push(MergeConflict {
                        table: name.clone(),
                        kind: "schema_conflict".into(),
                        pk: None,
                        conflict_key: Some(format!("{name}:__schema__")),
                        conflicting_columns: Vec::new(),
                        base_row: None,
                        target_row: None,
                        branch_row: None,
                        detail: Some(format!(
                            "branch dropped table '{name}', which was modified on target"
                        )),
                        resolution: "unresolved".into(),
                    });
                }
            }

            // Target dropped an existing table while branch kept it.
            (Some(b), None, Some(br)) => {
                if !table_snapshots_equal(b, br) {
                    has_schema_conflict = true;
                    has_unresolved_conflict = true;
                    conflicts.push(MergeConflict {
                        table: name.clone(),
                        kind: "schema_conflict".into(),
                        pk: None,
                        conflict_key: Some(format!("{name}:__schema__")),
                        conflicting_columns: Vec::new(),
                        base_row: None,
                        target_row: None,
                        branch_row: None,
                        detail: Some(format!(
                            "target dropped table '{name}', which was modified on branch"
                        )),
                        resolution: "unresolved".into(),
                    });
                }
            }

            // Table exists in base, target, and branch -> 3-way row/column merge!
            (Some(b), Some(t), Some(br)) => {
                if br.ddl != b.ddl && t.ddl != br.ddl {
                    has_schema_conflict = true;
                    has_unresolved_conflict = true;
                    conflicts.push(MergeConflict {
                        table: name.clone(),
                        kind: "schema_conflict".into(),
                        pk: None,
                        conflict_key: Some(format!("{name}:__schema__")),
                        conflicting_columns: Vec::new(),
                        base_row: None,
                        target_row: None,
                        branch_row: None,
                        detail: Some(format!(
                            "incompatible DDL change on table '{name}' between target and branch"
                        )),
                        resolution: "unresolved".into(),
                    });
                    continue;
                }
                if t.ddl != b.ddl && br.ddl == b.ddl {
                    if table_snapshots_equal(b, br) {
                        continue;
                    }
                    if only_got_more_columns(base_conn, target_conn, &name, (&b.columns, &b.pk_columns, b.uses_rowid), t)?.is_err() {
                        has_schema_conflict = true;
                        has_unresolved_conflict = true;
                        conflicts.push(MergeConflict {
                            table: name.clone(),
                            kind: "schema_conflict".into(),
                            pk: None,
                            conflict_key: Some(format!("{name}:__schema__")),
                            conflicting_columns: Vec::new(),
                            base_row: None,
                            target_row: None,
                            branch_row: None,
                            detail: Some(format!(
                                "target altered table '{name}' incompatibly while branch modified its rows. Make a new branch after the migration"
                            )),
                            resolution: "unresolved".into(),
                        });
                        continue;
                    }
                }

                // Both sides have run the same migration.
                let before = b;
                let migrated;
                let b = if b.ddl != br.ddl {
                    let known = if b.uses_rowid || br.uses_rowid {
                        // A row only has its number, and a table that was made anew counts from 1 again.
                        Err("It has no primary key, so nobody knows which rows belong together".to_string())
                    } else if b.pk_columns != br.pk_columns {
                        Err("It has another primary key, so nobody knows which rows belong together".to_string())
                    } else if let Some(gone) = gone_on_both {
                        Err(format!("The table '{gone}' is gone, so nobody knows whether '{name}' is another table that got its name"))
                    } else {
                        known_columns(base_conn, branch_conn, &name, &b.pk_columns)?
                            .ok_or("More has changed than one name or columns at the end, so nobody knows what a row had before".to_string())
                    };
                    migrated = match known {
                        Ok(known) => rows_before_migration(b, t, br, known),
                        Err(_) if t.rows == br.rows => continue,
                        Err(why) => {
                            has_schema_conflict = true;
                            has_unresolved_conflict = true;
                            conflicts.push(not_mergeable(&name, format!(
                                "both sides ran a migration on table '{name}', and its rows differ. {why}. Make a new branch after the migration"
                            )));
                            continue;
                        }
                    };
                    &migrated
                } else {
                    b
                };
                // A conflict only because of that is one of its own kind.
                let not_known = |row: Option<&Vec<SqlVal>>, columns: &[String], open: bool| {
                    let unknown = br.columns.iter().zip(row.into_iter().flatten()).filter(|(c, v)| is_unknown(v) && (columns.is_empty() || columns.contains(c)));
                    let unknown: Vec<&str> = unknown.map(|(c, _)| c.as_str()).collect();
                    let what_to_do = if open { [NEW_BRANCH, CHOOSE_A_SIDE, WHEN_CREATED].concat() } else { String::new() };
                    (!unknown.is_empty()).then(|| {
                        format!(
                            "both sides ran a migration on table '{name}', so nobody knows what this row had in {} before, and which side has changed it{what_to_do}",
                            unknown.join(", ")
                        )
                    })
                };
                let t_col_positions: Vec<usize> = br
                    .columns
                    .iter()
                    .filter_map(|c| t.columns.iter().position(|tc| tc == c))
                    .collect();
                let project_target = |t_vals: &Vec<SqlVal>| -> Vec<SqlVal> {
                    if t.columns == br.columns {
                        t_vals.clone()
                    } else {
                        t_col_positions.iter().map(|&idx| t_vals[idx].clone()).collect()
                    }
                };

                let later = LaterColumns::new(target_conn, &name, t, &br.columns)?;
                let mut new_rows = None;
                let mut all_pks: BTreeSet<&Vec<SqlVal>> = BTreeSet::new();
                all_pks.extend(b.rows.keys());
                all_pks.extend(t.rows.keys());
                all_pks.extend(br.rows.keys());

                for pk in all_pks {
                    let b_row = b.rows.get(pk);
                    let t_row = t.rows.get(pk);
                    let br_row = br.rows.get(pk);

                    // Branch did not change this row relative to base -> keep target as-is.
                    if br_row == b_row {
                        continue;
                    }
                    let t_proj = t_row.map(project_target);
                    // Convergent edit: both sides produced the exact same row.
                    if t_proj.as_ref() == br_row {
                        continue;
                    }
                    let would_go = t_row.filter(|_| br_row.is_none()).map(|row| later.would_go(t, row)).unwrap_or_default();
                    // Target did not change this row relative to base -> apply branch change cleanly.
                    if t_proj.as_ref() == b_row && would_go.columns.is_empty() {
                        match br_row {
                            Some(br_vals) if b_row.is_none() => {
                                rows_inserted += 1;
                                ops.push(MergeRowOp::Insert {
                                    table: name.clone(),
                                    columns: br.columns.clone(),
                                    uses_rowid: br.uses_rowid,
                                    rowid: if br.uses_rowid { pk.first().cloned() } else { None },
                                    values: br_vals.clone(),
                                });
                            }
                            Some(br_vals) => {
                                rows_updated += 1;
                                ops.push(MergeRowOp::Update {
                                    table: name.clone(),
                                    columns: br.columns.clone(),
                                    pk_columns: br.pk_columns.clone(),
                                    uses_rowid: br.uses_rowid,
                                    pk_values: pk.clone(),
                                    values: br_vals.clone(),
                                });
                            }
                            None => {
                                rows_deleted += 1;
                                ops.push(MergeRowOp::Delete {
                                    table: name.clone(),
                                    pk_columns: br.pk_columns.clone(),
                                    uses_rowid: br.uses_rowid,
                                    pk_values: pk.clone(),
                                });
                            }
                        }
                        continue;
                    }

                    // Column-level 3-way merge when BOTH sides updated an existing row!
                    if opts.granularity == MergeGranularity::Column
                        && let (Some(b_vals), Some(t_vals_proj), Some(br_vals)) =
                            (b_row, t_proj.as_ref(), br_row)
                    {
                        let mut merged_vals = Vec::with_capacity(br.columns.len());
                        let mut conflicting_cols = Vec::new();
                        let mut took_branch_col = false;
                        for (idx, col_name) in br.columns.iter().enumerate() {
                            let bv = &b_vals[idx];
                            let tv = &t_vals_proj[idx];
                            let brv = &br_vals[idx];
                            if brv == bv {
                                // Branch untouched -> keep target's value
                                merged_vals.push(tv.clone());
                            } else if tv == bv || tv == brv {
                                // Target untouched (or convergent) -> take branch's value!
                                merged_vals.push(brv.clone());
                                if tv != brv {
                                    took_branch_col = true;
                                }
                            } else {
                                // Both changed the exact same column to different values!
                                conflicting_cols.push(col_name.clone());
                                merged_vals.push(tv.clone()); // placeholder
                            }
                        }

                        if conflicting_cols.is_empty() {
                            if took_branch_col {
                                rows_updated += 1;
                                columns_merged += 1;
                                ops.push(MergeRowOp::Update {
                                    table: name.clone(),
                                    columns: br.columns.clone(),
                                    pk_columns: br.pk_columns.clone(),
                                    uses_rowid: br.uses_rowid,
                                    pk_values: pk.clone(),
                                    values: merged_vals,
                                });
                            }
                            continue;
                        }

                        // True column-level conflict on `conflicting_cols`!
                        let pk_map = pk_to_json_map(&br.pk_columns, pk);
                        let ckey = make_conflict_key(&name, &pk_map);
                        let eff_policy = opts
                            .conflict_overrides
                            .get(&ckey)
                            .copied()
                            .unwrap_or(opts.policy);
                        let resolution = match eff_policy {
                            MergeConflictPolicy::Fail => {
                                has_unresolved_conflict = true;
                                "unresolved"
                            }
                            MergeConflictPolicy::TargetWins => {
                                // Keep target on conflicting cols, still apply non-conflicting branch cols!
                                if took_branch_col {
                                    rows_updated += 1;
                                    columns_merged += 1;
                                    ops.push(MergeRowOp::Update {
                                        table: name.clone(),
                                        columns: br.columns.clone(),
                                        pk_columns: br.pk_columns.clone(),
                                        uses_rowid: br.uses_rowid,
                                        pk_values: pk.clone(),
                                        values: merged_vals,
                                    });
                                }
                                "target_wins"
                            }
                            MergeConflictPolicy::BranchWins => {
                                // Take branch on conflicting cols AND preserve target's non-conflicting cols!
                                for (idx, col_name) in br.columns.iter().enumerate() {
                                    if conflicting_cols.contains(col_name) {
                                        merged_vals[idx] = br_vals[idx].clone();
                                    }
                                }
                                rows_updated += 1;
                                ops.push(MergeRowOp::Update {
                                    table: name.clone(),
                                    columns: br.columns.clone(),
                                    pk_columns: br.pk_columns.clone(),
                                    uses_rowid: br.uses_rowid,
                                    pk_values: pk.clone(),
                                    values: merged_vals,
                                });
                                "branch_wins"
                            }
                        };
                        let detail = not_known(Some(b_vals), &conflicting_cols, eff_policy == MergeConflictPolicy::Fail);
                        conflicts.push(MergeConflict {
                            table: name.clone(),
                            kind: if detail.is_some() { "after_migration" } else { "column_update_update" }.into(),
                            pk: Some(pk_map),
                            conflict_key: Some(ckey),
                            conflicting_columns: conflicting_cols,
                            base_row: before.rows.get(pk).map(|v| row_to_json_map(&before.columns, v)),
                            target_row: t_row.map(|v| row_to_json_map(&t.columns, v)),
                            branch_row: Some(row_to_json_map(&br.columns, br_vals)),
                            detail,
                            resolution: resolution.into(),
                        });
                        continue;
                    }

                    // Row-level conflict (insert/insert, update/delete, delete/update, or Row granularity)
                    let kind = match (b_row, t_row, br_row) {
                        (None, Some(_), Some(_)) => "row_insert_insert",
                        (Some(_), Some(_), Some(_)) => "row_update_update",
                        (Some(_), Some(_), None) => "row_update_delete",
                        (Some(_), None, Some(_)) => "row_delete_update",
                        _ => "row_update_update",
                    };
                    let pk_map = pk_to_json_map(&br.pk_columns, pk);
                    let ckey = make_conflict_key(&name, &pk_map);
                    let eff_policy = opts
                        .conflict_overrides
                        .get(&ckey)
                        .copied()
                        .unwrap_or(opts.policy);
                    let resolution = match eff_policy {
                        MergeConflictPolicy::Fail => {
                            has_unresolved_conflict = true;
                            "unresolved"
                        }
                        MergeConflictPolicy::TargetWins => "target_wins",
                        MergeConflictPolicy::BranchWins => {
                            match (t_row, br_row) {
                                (None, Some(br_vals)) => {
                                    rows_inserted += 1;
                                    ops.push(MergeRowOp::Insert {
                                        table: name.clone(),
                                        columns: br.columns.clone(),
                                        uses_rowid: br.uses_rowid,
                                        rowid: if br.uses_rowid { pk.first().cloned() } else { None },
                                        values: br_vals.clone(),
                                    });
                                }
                                (Some(_), Some(br_vals)) => {
                                    rows_updated += 1;
                                    ops.push(MergeRowOp::Update {
                                        table: name.clone(),
                                        columns: br.columns.clone(),
                                        pk_columns: br.pk_columns.clone(),
                                        uses_rowid: br.uses_rowid,
                                        pk_values: pk.clone(),
                                        values: br_vals.clone(),
                                    });
                                }
                                (Some(_), None) => {
                                    rows_deleted += 1;
                                    ops.push(MergeRowOp::Delete {
                                        table: name.clone(),
                                        pk_columns: br.pk_columns.clone(),
                                        uses_rowid: br.uses_rowid,
                                        pk_values: pk.clone(),
                                    });
                                }
                                (None, None) => {}
                            }
                            "branch_wins"
                        }
                    };
                    let open = eff_policy == MergeConflictPolicy::Fail;
                    let mut detail = not_known(b_row, &[], open);
                    let kind = if detail.is_some() { "after_migration" } else { kind };
                    if !would_go.columns.is_empty() {
                        let mut say = would_go.why;
                        if open && let Some(known) = &t_proj {
                            if new_rows.is_none() {
                                let added = br.rows.iter().filter(|(pk, _)| !b.rows.contains_key(*pk)).map(|(_, row)| row);
                                new_rows = Some(NewRows::new(target_conn, &name, &br.columns, added)?);
                            }
                            let ways = new_rows.as_ref().map(|new| new.ways_out(known, NEW_BRANCH, WHEN_CREATED)).unwrap_or_default();
                            say.push_str(&ways);
                            if ways == NO_SIDE {
                                say.push_str(ONLY_A_NEW_BRANCH);
                            }
                        }
                        detail = Some(say);
                    }
                    conflicts.push(MergeConflict {
                        table: name.clone(),
                        kind: kind.into(),
                        pk: Some(pk_map),
                        conflict_key: Some(ckey),
                        conflicting_columns: would_go.columns,
                        base_row: before.rows.get(pk).map(|v| row_to_json_map(&before.columns, v)),
                        target_row: t_row.map(|v| row_to_json_map(&t.columns, v)),
                        branch_row: br_row.map(|v| row_to_json_map(&br.columns, v)),
                        detail,
                        resolution: resolution.into(),
                    });
                }
            }
        }
    }

    // Those come after the ordinary ones.
    conflicts.sort_by_key(|c| c.kind == "after_migration");
    let (schema_parts, schema_conflicts) = plan_schema_parts(base_conn, target_conn, branch_conn)?;
    has_schema_conflict |= !schema_conflicts.is_empty();
    has_unresolved_conflict |= !schema_conflicts.is_empty();
    conflicts.extend(schema_conflicts);
    let keeps = |name: &str| {
        let created = tables_to_create.iter().find(|(created, _)| created == name).map(|(_, ddl)| ddl);
        let stays = || target_meta.get(name).filter(|_| !tables_to_drop.iter().any(|t| t == name)).map(|(ddl, _)| ddl);
        created.or_else(stays).is_some_and(|ddl| ddl.to_ascii_uppercase().contains("AUTOINCREMENT"))
    };
    let sequences = higher_sequences(target_conn, branch_conn, &keeps)?;
    let higher_on_target = higher_sequences(branch_conn, target_conn, &keeps)?;
    let goes_along = goes_along(target_conn, base_conn, &tables_to_drop, &tables_to_create).unwrap_or_default();

    Ok(LogicalMergePlan {
        tables_to_create,
        indexes_to_create: Vec::new(),
        tables_to_drop,
        ops,
        schema_parts,
        sequences,
        higher_on_target,
        goes_along,
        conflicts,
        has_schema_conflict,
        has_unresolved_conflict,
        rows_inserted,
        rows_updated,
        rows_deleted,
        columns_merged,
        tables_skipped,
    })
}

fn dump_raw_table_hash(conn: &Connection, table: &str) -> Result<[u8; 32], VfsError> {
    let q = quote_sql_ident(table);
    let mut stmt = conn.prepare(&format!("SELECT * FROM {q}"))?;
    let col_count = stmt.column_count();
    let mut rows = stmt.query([])?;
    let mut hasher = Sha256::new();
    while let Some(r) = rows.next()? {
        for i in 0..col_count {
            let v: rusqlite::types::Value = r.get(i)?;
            match v {
                rusqlite::types::Value::Null => hasher.update([0u8]),
                rusqlite::types::Value::Integer(n) => {
                    hasher.update([1u8]);
                    hasher.update(n.to_le_bytes());
                }
                rusqlite::types::Value::Real(f) => {
                    hasher.update([2u8]);
                    hasher.update(f.to_bits().to_le_bytes());
                }
                rusqlite::types::Value::Text(s) => {
                    hasher.update([3u8]);
                    hasher.update((s.len() as u64).to_le_bytes());
                    hasher.update(s.as_bytes());
                }
                rusqlite::types::Value::Blob(b) => {
                    hasher.update([4u8]);
                    hasher.update((b.len() as u64).to_le_bytes());
                    hasher.update(&b);
                }
            }
        }
    }
    Ok(hasher.finalize().into())
}

/// Verify foreign-key constraints inside an active transaction (before `COMMIT`), scoped strictly
/// to tables written by `plan` plus any child tables whose `FOREIGN KEY` references a deleted,
/// dropped, or non-PK-updated parent column.
///
/// Combined with `PRAGMA foreign_keys = ON; PRAGMA defer_foreign_keys = ON;` (which enforces all
/// deferred FK constraints natively in SQLite at `COMMIT`), this provides exact diagnostics in
/// `O(touched tables)` instead of scanning every FK table in a multi-hundred-MB database while
/// holding `BEGIN IMMEDIATE`.
pub fn verify_foreign_keys_in_tx_scoped(
    conn: &Connection,
    plan: &LogicalMergePlan,
) -> Result<(), VfsError> {
    let dropped_lower: BTreeSet<String> = plan
        .tables_to_drop
        .iter()
        .map(|t| t.to_ascii_lowercase())
        .collect();
    let mut tables_to_check: BTreeSet<String> = BTreeSet::new();
    let mut deleted_or_dropped_parents_lower: BTreeSet<String> = dropped_lower.clone();
    let mut updated_parent_cols_lower: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for (tbl, _) in &plan.tables_to_create {
        if !dropped_lower.contains(&tbl.to_ascii_lowercase()) {
            tables_to_check.insert(tbl.clone());
        }
    }
    for op in &plan.ops {
        match op {
            MergeRowOp::Insert { table, .. } => {
                if !dropped_lower.contains(&table.to_ascii_lowercase()) {
                    tables_to_check.insert(table.clone());
                }
            }
            MergeRowOp::Update {
                table,
                columns,
                pk_columns,
                uses_rowid,
                ..
            } => {
                let lower = table.to_ascii_lowercase();
                if !dropped_lower.contains(&lower) {
                    tables_to_check.insert(table.clone());
                }
                let entry = updated_parent_cols_lower.entry(lower).or_default();
                for col in columns {
                    if !*uses_rowid && pk_columns.contains(col) {
                        continue;
                    }
                    entry.insert(col.to_ascii_lowercase());
                }
            }
            MergeRowOp::Delete { table, .. } => {
                let lower = table.to_ascii_lowercase();
                if !dropped_lower.contains(&lower) {
                    tables_to_check.insert(table.clone());
                }
                deleted_or_dropped_parents_lower.insert(lower);
            }
        }
    }

    if !deleted_or_dropped_parents_lower.is_empty() || !updated_parent_cols_lower.is_empty() {
        let mut tbl_stmt = conn.prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT GLOB 'sqlite_*'",
        )?;
        let all_tables: Vec<String> = tbl_stmt
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        drop(tbl_stmt);

        for child in all_tables {
            if tables_to_check.contains(&child) {
                continue;
            }
            let qchild = quote_sql_ident(&child);
            let mut fk_stmt = conn.prepare(&format!("PRAGMA foreign_key_list({qchild});"))?;
            let mut fk_rows = fk_stmt.query([])?;
            let mut needs_check = false;
            while let Some(row) = fk_rows.next()? {
                let ref_table: String = row.get(2)?;
                let to_col: Option<String> = row.get(4)?;
                let ref_lower = ref_table.to_ascii_lowercase();
                if deleted_or_dropped_parents_lower.contains(&ref_lower) {
                    needs_check = true;
                    break;
                }
                if let Some(updated_cols) = updated_parent_cols_lower.get(&ref_lower)
                    && let Some(tc) = to_col
                    && !tc.is_empty()
                    && updated_cols.contains(&tc.to_ascii_lowercase())
                {
                    needs_check = true;
                    break;
                }
            }
            if needs_check {
                tables_to_check.insert(child);
            }
        }
    }

    for tbl in tables_to_check {
        let qtbl = quote_sql_ident(&tbl);
        let mut stmt = conn.prepare(&format!("PRAGMA foreign_key_check({qtbl});"))?;
        let mut rows = stmt.query([])?;
        if let Some(row) = rows.next()? {
            let table: String = row.get(0)?;
            let rowid: Option<i64> = row.get(1)?;
            let parent: String = row.get(2)?;
            let fkid: i64 = row.get(3)?;
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "merge rejected by foreign key violation: table={table} rowid={rowid:?} parent={parent} fkid={fkid}"
            ))));
        }
    }
    Ok(())
}

/// Verify all foreign-key constraints inside an active transaction (before `COMMIT`).
/// Fails closed with the exact violating `(table, rowid, parent, fkid)` if any violation exists.
pub fn verify_foreign_keys_in_tx(conn: &Connection) -> Result<(), VfsError> {
    let mut stmt = conn.prepare("PRAGMA foreign_key_check;")?;
    let mut rows = stmt.query([])?;
    if let Some(row) = rows.next()? {
        let table: String = row.get(0)?;
        let rowid: Option<i64> = row.get(1)?;
        let parent: String = row.get(2)?;
        let fkid: i64 = row.get(3)?;
        return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
            "merge rejected by foreign key violation: table={table} rowid={rowid:?} parent={parent} fkid={fkid}"
        ))));
    }
    Ok(())
}

/// Turns triggers and `ON DELETE CASCADE` & co. off on `conn`. Call it before `BEGIN`, on a connection
/// that is only used to write a plan.
///
/// They ran when the branch was written, and the plan has the rows they wrote. Here they would write
/// them a second time, and a cascade would delete rows that only the target has.
/// `verify_foreign_keys_in_tx_scoped` checks the foreign keys before the commit, and `ask_triggers` lets
/// triggers refuse a row.
pub(crate) fn only_write_the_plan(conn: &Connection) -> Result<(), VfsError> {
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, false)?;
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER, false)?;
    Ok(())
}

/// SQLite leaves out what a trigger inserts or updates. Otherwise that could collide with a row of the
/// plan, and the triggers after it would not be asked. A `DELETE` can't be left out: SQLite runs it all the
/// same, a later trigger of this row sees the rows gone, and `ROLLBACK TO` brings them back.
unsafe extern "C" fn triggers_only_look(
    _: *mut std::ffi::c_void,
    action: std::ffi::c_int,
    _: *const std::ffi::c_char,
    _: *const std::ffi::c_char,
    _: *const std::ffi::c_char,
    trigger: *const std::ffi::c_char,
) -> std::ffi::c_int {
    match action {
        ffi::SQLITE_INSERT | ffi::SQLITE_UPDATE if !trigger.is_null() => ffi::SQLITE_IGNORE,
        _ => ffi::SQLITE_OK,
    }
}

/// A trigger that stops a write, `RAISE(ABORT)` for example, looks at the target as it is now: a period
/// may have been closed since the branch was made. So write the row with triggers on, and take it back.
/// Any error is a no, also one from a trigger that cannot run here.
fn ask_triggers(conn: &Connection, table: &str, write: impl Fn() -> Result<(), VfsError>) -> Result<(), VfsError> {
    conn.execute_batch("SAVEPOINT litebucket_ask")?;
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER, true)?;
    // SAFETY: the handle is open, and the callback has no state.
    unsafe { ffi::sqlite3_set_authorizer(conn.handle(), Some(triggers_only_look), std::ptr::null_mut()) };
    let answer = write();
    // SAFETY: as above.
    unsafe { ffi::sqlite3_set_authorizer(conn.handle(), None, std::ptr::null_mut()) };
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER, false)?;
    let taken_back = conn.execute_batch("ROLLBACK TO litebucket_ask; RELEASE litebucket_ask");
    answer.map_err(|e| match e {
        VfsError::Sqlite(rusqlite::Error::SqliteFailure(code, Some(why)))
            if code.extended_code == ffi::SQLITE_CONSTRAINT_TRIGGER =>
        {
            VfsError::S3(S3Error::PreconditionFailed(format!("merge rejected by a trigger on {table}: {why}")))
        }
        e => e,
    })?;
    Ok(taken_back?)
}

/// Another row has the value of this one, in a key or a unique index.
fn is_taken(error: &VfsError) -> bool {
    use ffi::{SQLITE_CONSTRAINT_PRIMARYKEY, SQLITE_CONSTRAINT_UNIQUE};
    matches!(error, VfsError::Sqlite(rusqlite::Error::SqliteFailure(code, _))
        if [SQLITE_CONSTRAINT_UNIQUE, SQLITE_CONSTRAINT_PRIMARYKEY].contains(&code.extended_code))
}

/// How long rows may wait for each other in one merge. Nobody else can write meanwhile, and SQLite's programs often wait 5 s for that.
const WAIT_FOR_ROWS: Duration = Duration::from_secs(2);

/// Writes the rows of one table with `write`, one by one. SQLite checks a unique value at every row, and not at the end. So a row can want
/// one that a later row still has: it waits until that one is written. In a circle, two rows exchange their values for example, all of
/// them wait. Then they are taken out, and put back with their new values. If a value is still taken then, it's a real conflict.
/// A new row can wait for one of them, too. It comes last, or it could get the rowid of a row that is out.
///
/// In a list that somebody has sorted by hand, a round may find only one or two rows. `waited` is the time for that, for all tables. When it's up,
/// the rows are taken out at once. If they can't be, there's no end in sight, and the merge is refused.
fn write_rows(
    conn: &Connection,
    ops: &[MergeRowOp],
    write: impl Fn(&MergeRowOp) -> Result<(), VfsError>,
    may_take_out: bool,
    waited: &mut Duration,
    limit: Duration,
) -> Result<(), VfsError> {
    let can_be_out = |op: &MergeRowOp| match op {
        MergeRowOp::Update { columns, .. } => may_take_out && !columns.iter().any(|c| c.eq_ignore_ascii_case("_rowid_")),
        MergeRowOp::Insert { .. } | MergeRowOp::Delete { .. } => true,
    };
    let mut waiting: Vec<&MergeRowOp> = ops.iter().collect();
    let mut last = None;
    // Rows that have all moved on by one need two rounds, in one direction or the other. A few more for a mix of both.
    for round in 0.. {
        let (began, before, mut why, mut still) = (Instant::now(), waiting.len(), None, Vec::new());
        let has_an_end = waiting.iter().all(|op| can_be_out(op));
        for op in waiting {
            if !has_an_end
                && let Some(why) = last.as_ref()
                && *waited + began.elapsed() > limit
            {
                return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                    "{why}. Too many rows of '{}' take over a value from each other, and nobody else can write while the merge looks for an order. Nothing was changed",
                    op.table()
                ))));
            }
            match write(op) {
                Err(e) if is_taken(&e) => {
                    still.push(op);
                    why.get_or_insert(e);
                }
                done => done?,
            }
        }
        *waited += if round > 0 { began.elapsed() } else { Duration::ZERO };
        let Some(why) = why else { return Ok(()) };
        waiting = still;
        waiting.reverse();
        let stuck = waiting.len() == before;
        if (stuck || round >= 5 || *waited > limit) && waiting.iter().all(|op| can_be_out(op)) {
            break;
        }
        if stuck {
            return Err(why);
        }
        last = Some(why);
    }
    let (updated, new): (Vec<_>, Vec<_>) = waiting.into_iter().partition(|op| matches!(op, MergeRowOp::Update { .. }));
    let taken_out = updated.into_iter().map(|op| take_out(conn, op)).collect::<Result<Vec<_>, _>>()?;
    taken_out.iter().chain(new).try_for_each(write)
}

/// The columns of the target's `table` that the branch doesn't know.
fn own_columns(conn: &Connection, table: &str, known: &[String]) -> Result<Vec<String>, VfsError> {
    let there: Vec<String> = conn.prepare("SELECT name FROM pragma_table_info(?1)")?.query_map([table], |r| r.get(0))?.collect::<Result<_, _>>()?;
    Ok(there.into_iter().filter(|c| !known.iter().any(|known| known.eq_ignore_ascii_case(c))).collect())
}

/// The condition that finds a row by its key.
fn by_key(pk_columns: &[String], uses_rowid: bool) -> String {
    if uses_rowid {
        return "_rowid_ = ?".into();
    }
    pk_columns.iter().map(|c| format!("{} = ?", quote_sql_ident(c))).collect::<Vec<_>>().join(" AND ")
}

/// Deletes the row that `op` updates, and gives what inserts it with the new values, under the same rowid.
fn take_out(conn: &Connection, op: &MergeRowOp) -> Result<MergeRowOp, VfsError> {
    let MergeRowOp::Update { table, columns, pk_columns, uses_rowid, pk_values, values } = op else {
        unreachable!("only updated rows are taken out")
    };
    let (name, key) = (quote_sql_ident(table), by_key(pk_columns, *uses_rowid));
    let params = || rusqlite::params_from_iter(pk_values.iter().map(SqlVal::to_rusqlite));
    let without_rowid: bool = conn.query_row("SELECT wr FROM pragma_table_list(?1) WHERE schema = 'main'", [table], |r| r.get(0))?;
    let own = own_columns(conn, table, columns)?;
    let mut kept: Vec<String> = own.iter().map(|c| quote_sql_ident(c)).collect();
    kept.push(if without_rowid { "NULL".into() } else { "_rowid_".into() });
    let mut kept: Vec<SqlVal> = conn.query_row(&format!("SELECT {} FROM {name} WHERE {key}", kept.join(", ")), params(), |r| {
        (0..kept.len()).map(|i| Ok(SqlVal::from_rusqlite(r.get(i)?))).collect()
    })?;
    let rowid = kept.pop().filter(|_| !without_rowid);
    conn.execute(&format!("DELETE FROM {name} WHERE {key}"), params())?;
    let values = values.iter().cloned().chain(kept).collect();
    Ok(MergeRowOp::Insert { table: table.clone(), columns: [columns.as_slice(), &own].concat(), uses_rowid: !without_rowid, rowid, values })
}

/// A row that has got another key is one that goes and a new one. What the target has in a column that the branch doesn't know would be
/// gone then, without a word. The two belong together if the new one takes over a unique value, and so that's refused.
/// A row that was there before and takes over a value is no changed key: it's still itself, and keeps its own.
fn keep_own_values(conn: &Connection, ops: &[MergeRowOp]) -> Result<(), VfsError> {
    let new = || ops.iter().filter(|op| matches!(op, MergeRowOp::Insert { .. }));
    let gone = || {
        ops.iter().filter_map(|op| match op {
            // Without a key, nothing says which row is which.
            MergeRowOp::Delete { pk_columns, uses_rowid: false, pk_values, .. } => Some((pk_columns, pk_values)),
            _ => None,
        })
    };
    let (Some(MergeRowOp::Insert { table, columns, .. }), Some((pk_columns, _))) = (new().next(), gone().next()) else { return Ok(()) };
    let own = own_columns(conn, table, columns)?;
    if own.is_empty() {
        return Ok(());
    }
    let list: Vec<String> = own.iter().map(|c| quote_sql_ident(c)).collect();
    let mut row = conn.prepare(&format!("SELECT {} FROM {} WHERE {}", list.join(", "), quote_sql_ident(table), by_key(pk_columns, false)))?;
    let mut own_values = |key: &[SqlVal]| -> rusqlite::Result<Option<Vec<SqlVal>>> {
        let found = row.query_row(rusqlite::params_from_iter(key.iter().map(SqlVal::to_rusqlite)), |r| (0..own.len()).map(|i| Ok(SqlVal::from_rusqlite(r.get(i)?))).collect());
        found.optional()
    };
    let before = gone().map(|(_, pk)| own_values(pk)).collect::<rusqlite::Result<Vec<_>>>()?;

    // Which rows do the new ones push out? SQLite says it: `OR REPLACE` deletes them, and all of that is taken back.
    conn.execute_batch("SAVEPOINT litebucket_own")?;
    let mut look = || -> rusqlite::Result<Option<(&Vec<SqlVal>, &String)>> {
        let mut defaults = None;
        for op in new() {
            let MergeRowOp::Insert { rowid, values, .. } = op else { continue };
            let (sql, params) = insert_row("REPLACE", table, columns, rowid.as_ref(), values);
            // One that can't be written at all is refused when it's its turn.
            if conn.prepare_cached(&sql)?.execute(rusqlite::params_from_iter(params)).is_ok() && defaults.is_none() {
                let key: Vec<SqlVal> = pk_columns.iter().filter_map(|pk| Some(values[columns.iter().position(|c| c == pk)?].clone())).collect();
                defaults = own_values(&key)?;
            }
        }
        let Some(defaults) = defaults else { return Ok(None) };
        for ((_, pk), before) in gone().zip(&before) {
            if let Some(before) = before
                && let Some(i) = (0..own.len()).find(|i| before[*i] != SqlVal::Null && before[*i] != defaults[*i])
                // The key can belong to the new row now, if capitals make no difference.
                && own_values(pk)?.is_none_or(|now| now == defaults)
            {
                return Ok(Some((pk, &own[i])));
            }
        }
        Ok(None)
    };
    let lost = look();
    conn.execute_batch("ROLLBACK TO litebucket_own; RELEASE litebucket_own")?;
    let Some((pk, column)) = lost? else { return Ok(()) };
    let row: serde_json::Map<_, _> = pk_columns.iter().cloned().zip(pk.iter().map(SqlVal::to_json)).collect();
    Err(VfsError::S3(S3Error::PreconditionFailed(format!(
        "{table}:{} is deleted, and a new row takes over a unique value of it, as with a new key. The target has a value of its own there, in the column '{column}' that the branch doesn't know, \
         and it would be gone. Nothing was changed",
        serde_json::Value::Object(row)
    ))))
}

/// `INSERT` with the values of a row, as statement and parameters.
fn insert_row(or: &str, table: &str, columns: &[String], rowid: Option<&SqlVal>, values: &[SqlVal]) -> (String, Vec<rusqlite::types::Value>) {
    let names = rowid.map(|_| "_rowid_".to_string()).into_iter().chain(columns.iter().map(|c| quote_sql_ident(c))).collect::<Vec<_>>();
    let params: Vec<_> = rowid.into_iter().chain(values).map(SqlVal::to_rusqlite).collect();
    (format!("INSERT OR {or} INTO {} ({}) VALUES ({})", quote_sql_ident(table), names.join(", "), vec!["?"; params.len()].join(", ")), params)
}

/// Runs one statement of a [`SchemaPart`]. In a name with double quotes, SQLite sees a text if there's no such column, and then an
/// index is one for nothing. Not here: the target may have renamed the column.
fn change_schema(conn: &Connection, sql: &str) -> Result<(), VfsError> {
    let before = conn.db_config(DbConfig::SQLITE_DBCONFIG_DQS_DDL)?;
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DDL, false)?;
    let done = conn.execute(sql, []);
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DDL, before)?;
    done.map(|_| ()).map_err(|e| {
        VfsError::S3(S3Error::PreconditionFailed(format!("the merge can't run this on the target: {sql}; {e}. Nothing was changed")))
    })
}

/// Execute the body of a [`LogicalMergePlan`] inside an ALREADY OPEN `BEGIN IMMEDIATE` transaction
/// (with triggers and foreign key actions switched off before it began), followed by `PRAGMA foreign_key_check` and
/// post-merge `validate_sql` invariant checks.
pub fn apply_merge_plan_body_and_validate(
    conn: &Connection,
    plan: &LogicalMergePlan,
    validate_sql: &[String],
) -> Result<(), VfsError> {
    apply_merge_plan_within(conn, plan, validate_sql, WAIT_FOR_ROWS)
}

fn apply_merge_plan_within(conn: &Connection, plan: &LogicalMergePlan, validate_sql: &[String], wait_for_rows: Duration) -> Result<(), VfsError> {
    plan.schema_parts.iter().rev().filter_map(|part| part.drop.as_ref()).try_for_each(|sql| change_schema(conn, sql))?;
    for (_, ddl) in &plan.tables_to_create {
        conn.execute(ddl, [])?;
    }
    for idx_ddl in &plan.indexes_to_create {
        conn.execute(idx_ddl, [])?;
    }
    // Overlays leave triggers on, and refuse if one writes anything.
    let has_triggers: BTreeSet<String> = if conn.db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER)? {
        BTreeSet::new()
    } else {
        conn.prepare("SELECT DISTINCT lower(tbl_name) FROM sqlite_schema WHERE type = 'trigger'")?
            .query_map([], |r| r.get(0))?
            .collect::<Result<_, _>>()?
    };
    let write_row = |op: &MergeRowOp| {
        let (table, sql, params) = match op {
            MergeRowOp::Insert { table, columns, uses_rowid, rowid, values } => {
                let (sql, params) = insert_row("ABORT", table, columns, rowid.as_ref().filter(|_| *uses_rowid), values);
                (table, sql, params)
            }
            MergeRowOp::Update {
                table,
                columns,
                pk_columns,
                uses_rowid,
                pk_values,
                values,
            } => {
                let qtable = quote_sql_ident(table);
                let mut set_clauses = Vec::new();
                let mut params: Vec<rusqlite::types::Value> = Vec::new();
                for (col, val) in columns.iter().zip(values.iter()) {
                    if !*uses_rowid && pk_columns.contains(col) {
                        continue;
                    }
                    set_clauses.push(format!("{} = ?", quote_sql_ident(col)));
                    params.push(val.to_rusqlite());
                }
                if set_clauses.is_empty() {
                    return Ok(());
                }
                let where_clause = if *uses_rowid {
                    params.push(pk_values[0].to_rusqlite());
                    "_rowid_ = ?".to_string()
                } else {
                    for pv in pk_values {
                        params.push(pv.to_rusqlite());
                    }
                    pk_columns
                        .iter()
                        .map(|c| format!("{} = ?", quote_sql_ident(c)))
                        .collect::<Vec<_>>()
                        .join(" AND ")
                };
                let sql = format!(
                    "UPDATE OR ABORT {qtable} SET {} WHERE {where_clause}",
                    set_clauses.join(", ")
                );
                (table, sql, params)
            }
            MergeRowOp::Delete {
                table,
                pk_columns,
                uses_rowid,
                pk_values,
            } => {
                let qtable = quote_sql_ident(table);
                let mut params: Vec<rusqlite::types::Value> = Vec::new();
                let where_clause = if *uses_rowid {
                    params.push(pk_values[0].to_rusqlite());
                    "_rowid_ = ?".to_string()
                } else {
                    for pv in pk_values {
                        params.push(pv.to_rusqlite());
                    }
                    pk_columns
                        .iter()
                        .map(|c| format!("{} = ?", quote_sql_ident(c)))
                        .collect::<Vec<_>>()
                        .join(" AND ")
                };
                let sql = format!("DELETE FROM {qtable} WHERE {where_clause}");
                (table, sql, params)
            }
        };
        // sqlite3_changes excludes writes done by triggers. A BEFORE trigger can
        // write elsewhere then RAISE(IGNORE), leaving total_changes unchanged
        // relative to the plan while silently skipping the reviewed operation.
        let write = || {
            let affected = conn.prepare_cached(&sql)?.execute(rusqlite::params_from_iter(&params))?;
            if affected != 1 {
                return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                    "merge on {table} affected {affected} rows, expected exactly one"
                ))));
            }
            Ok(())
        };
        if has_triggers.contains(&table.to_ascii_lowercase()) {
            ask_triggers(conn, table, write)?;
        }
        write()
    };
    // A trigger would see the table without a row that is out for a moment. In an overlay all of them run, and `ON DELETE CASCADE`, too.
    let overlay = conn.db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER)?;
    // One table after the other: a trigger on a later one looks at this one as it will be.
    let mut waited = Duration::ZERO;
    for ops in plan.ops.chunk_by(|a, b| a.table() == b.table()) {
        keep_own_values(conn, ops)?;
        write_rows(conn, ops, write_row, !overlay && !has_triggers.contains(&ops[0].table().to_ascii_lowercase()), &mut waited, wait_for_rows)?;
    }
    for tbl in &plan.tables_to_drop {
        let qtable = quote_sql_ident(tbl);
        conn.execute_batch(&format!("DROP TABLE {qtable};"))?;
    }
    plan.schema_parts.iter().flat_map(|part| &part.make).try_for_each(|sql| change_schema(conn, sql))?;
    for (name, seq) in &plan.sequences {
        // The rows may have raised it already.
        conn.execute(
            "UPDATE sqlite_sequence SET seq = ?2 WHERE name = ?1 AND (typeof(seq) <> 'integer' OR seq < ?2)",
            rusqlite::params![name, seq],
        )?;
        conn.execute(
            "INSERT INTO sqlite_sequence (name, seq) SELECT ?1, ?2 WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = ?1)",
            rusqlite::params![name, seq],
        )?;
    }
    // Always verify foreign key integrity inside the transaction BEFORE COMMIT, scoped to
    // touched tables + referencing child tables (while PRAGMA foreign_keys = ON +
    // PRAGMA defer_foreign_keys = ON enforce all FKs natively at COMMIT).
    verify_foreign_keys_in_tx_scoped(conn, plan)?;
    validate_invariants(conn, validate_sql)
}

pub(crate) fn validate_invariants(
    conn: &Connection,
    validate_sql: &[String],
) -> Result<(), VfsError> {
    for (idx, v_sql) in validate_sql.iter().enumerate() {
        // Only a query is legal inside a FROM subquery. A read-only statement
        // check alone would also accept COMMIT, ROLLBACK and writable PRAGMAs.
        let sql = v_sql.trim().trim_end_matches(';');
        let mut stmt = conn.prepare(&format!("SELECT * FROM (\n{sql}\n)"))?;
        if !stmt.readonly() || stmt.parameter_count() != 0 {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "SQL invariant #{idx} must be a read-only, parameter-free query"
            ))));
        }
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let first: rusqlite::types::Value = row.get(0)?;
            let violated = match &first {
                rusqlite::types::Value::Null => false,
                rusqlite::types::Value::Integer(i) => *i != 0,
                rusqlite::types::Value::Real(f) => *f != 0.0,
                rusqlite::types::Value::Text(s) => !s.trim().is_empty(),
                rusqlite::types::Value::Blob(b) => !b.is_empty(),
            };
            if violated {
                let msg = match first {
                    rusqlite::types::Value::Text(s) => s,
                    rusqlite::types::Value::Integer(i) => format!("returned {i}"),
                    rusqlite::types::Value::Real(f) => format!("returned {f}"),
                    _ => "returned violation row".into(),
                };
                return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                    "merge rejected by SQL invariant #{idx}: {msg}"
                ))));
            }
        }
    }
    Ok(())
}

/// Execute a [`LogicalMergePlan`] atomically inside ONE `BEGIN IMMEDIATE ... COMMIT` transaction
/// on `conn`, with `PRAGMA foreign_key_check` and optional post-merge
/// `validate_sql` invariant checks. Rolls back cleanly on any SQL, FK, or invariant violation!
pub fn apply_merge_plan_atomic(
    conn: &Connection,
    plan: &LogicalMergePlan,
    validate_sql: &[String],
) -> Result<(), VfsError> {
    let fkeys = conn.db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY)?;
    let triggers = conn.db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER)?;
    only_write_the_plan(conn)?;
    conn.execute_batch("BEGIN IMMEDIATE;")?;
    let apply_res = apply_merge_plan_body_and_validate(conn, plan, validate_sql);
    let final_res = match apply_res {
        Ok(()) => conn.execute_batch("COMMIT;").map_err(VfsError::from),
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK;");
            Err(e)
        }
    };
    let _ = conn.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, fkeys);
    let _ = conn.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER, triggers);
    final_res
}

/// Compare two raw SQLite database files page-by-page (in 4 KB / `page_size` pages) to find the
/// exact set of 1-based page numbers that differ between `path_a` and `path_b`.
///
/// On Linux filesystems supporting `FS_IOC_FIEMAP` (Btrfs/XFS reflinked snapshots), shared physical
/// extents are skipped with **zero disk I/O** (`O(changed extents)` instead of scanning both full
/// files!). Falls back automatically to 1 MiB page-aligned SIMD chunk comparison on other filesystems.
///
/// Only for files that nobody has open in SQLite: closing them drops this process's locks on them.
pub fn diff_sqlite_file_pages(
    path_a: &std::path::Path,
    path_b: &std::path::Path,
) -> Option<BTreeSet<u32>> {
    diff_sqlite_file_pages_with_stats(path_a, path_b).map(|(pages, _)| pages)
}

/// Same as [`diff_sqlite_file_pages`], returning [`PageDiffStats`] (`fiemap_used`,
/// `bytes_skipped_via_fiemap`, `bytes_read`, `pages_modified`).
pub fn diff_sqlite_file_pages_with_stats(
    path_a: &std::path::Path,
    path_b: &std::path::Path,
) -> Option<(BTreeSet<u32>, PageDiffStats)> {
    // raw open: for the callers of this function to know, see `diff_sqlite_file_pages`.
    let (fa, fb) = (std::fs::File::open(path_a).ok()?, std::fs::File::open(path_b).ok()?);
    diff_open_sqlite_files(&fa, &fb)
}

/// [`diff_sqlite_file_pages_with_stats`] for files that are open already.
pub(crate) fn diff_open_sqlite_files(
    mut fa: &std::fs::File,
    mut fb: &std::fs::File,
) -> Option<(BTreeSet<u32>, PageDiffStats)> {
    use std::io::Seek as _;
    let ps_a = decode_sqlite_page_size(&read_sqlite_header(fa)?)?;
    let ps_b = decode_sqlite_page_size(&read_sqlite_header(fb)?)?;
    if ps_a != ps_b {
        return None;
    }

    let (meta_a, meta_b) = (fa.metadata().ok()?, fb.metadata().ok()?);
    let (len_a, len_b) = (meta_a.len(), meta_b.len());

    // Fast path on Linux Btrfs/XFS reflinks: query physical extents via FS_IOC_FIEMAP and skip
    // every page range backed by identical physical disk extents without reading a single byte!
    // On two disks, the same place holds something else.
    #[cfg(target_os = "linux")]
    if std::os::unix::fs::MetadataExt::dev(&meta_a) == std::os::unix::fs::MetadataExt::dev(&meta_b)
        && !crate::wip_copy::clones_can_lack_pages(fa)
        && let (Some(ext_a), Some(ext_b)) = (read_fiemap_extents(fa), read_fiemap_extents(fb))
        && let Some(res) = diff_files_using_fiemap(fa, fb, len_a, len_b, ps_a, &ext_a, &ext_b)
    {
        return Some(res);
    }

    fa.seek(std::io::SeekFrom::Start(0)).ok()?;
    fb.seek(std::io::SeekFrom::Start(0)).ok()?;

    let mut modified = BTreeSet::new();
    let mut bytes_read: u64 = 0;
    // Compare in 1 MiB page-aligned chunks so identical regions skip 256 pages per SIMD memcmp!
    let pages_per_chunk = (1024 * 1024 / ps_a).max(1);
    let chunk_bytes = pages_per_chunk * ps_a;
    let mut buf_a = vec![0u8; chunk_bytes];
    let mut buf_b = vec![0u8; chunk_bytes];
    let mut base_pgno: u32 = 1;
    loop {
        let ra = read_full_or_eof(&mut fa, &mut buf_a).ok()?;
        let rb = read_full_or_eof(&mut fb, &mut buf_b).ok()?;
        bytes_read = bytes_read.saturating_add((ra + rb) as u64);
        if ra == 0 && rb == 0 {
            break;
        }
        if ra == rb && buf_a[..ra] == buf_b[..rb] {
            let chunk_pages = ra.div_ceil(ps_a) as u32;
            base_pgno = base_pgno.saturating_add(chunk_pages);
            continue;
        }
        let max_len = ra.max(rb);
        let chunk_pages = max_len.div_ceil(ps_a);
        for p in 0..chunk_pages {
            let start = p * ps_a;
            let end_a = (start + ps_a).min(ra);
            let end_b = (start + ps_a).min(rb);
            let slice_a = if start < ra { &buf_a[start..end_a] } else { &[] };
            let slice_b = if start < rb { &buf_b[start..end_b] } else { &[] };
            if slice_a != slice_b {
                modified.insert(base_pgno + p as u32);
            }
        }
        base_pgno = base_pgno.saturating_add(chunk_pages as u32);
    }
    let stats = PageDiffStats {
        fiemap_used: false,
        bytes_skipped_via_fiemap: 0,
        bytes_read,
        pages_modified: modified.len(),
    };
    Some((modified, stats))
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy)]
struct SafePhysicalExtent {
    logical: u64,
    physical: u64,
    length: u64,
}

#[cfg(target_os = "linux")]
fn read_fiemap_extents(file: &std::fs::File) -> Option<Vec<SafePhysicalExtent>> {
    use std::os::unix::io::AsRawFd;
    #[cfg(test)]
    if ALL_SHARED.get() {
        return Some(vec![SafePhysicalExtent { logical: 0, physical: 4096, length: file.metadata().ok()?.len() }]);
    }

    // Exact Linux UAPI <linux/fiemap.h> layout (verified on x86_64 & aarch64).
    const FS_IOC_FIEMAP: libc::c_ulong = 0xC020_660B;
    const FIEMAP_FLAG_SYNC: u32 = 0x0000_0001;
    const FIEMAP_EXTENT_LAST: u32 = 0x0000_0001;
    const FIEMAP_EXTENT_UNKNOWN: u32 = 0x0000_0002;
    const FIEMAP_EXTENT_DELALLOC: u32 = 0x0000_0004;
    const FIEMAP_EXTENT_ENCODED: u32 = 0x0000_0008;
    const FIEMAP_EXTENT_DATA_INLINE: u32 = 0x0000_0200;
    const FIEMAP_EXTENT_UNWRITTEN: u32 = 0x0000_0800;
    const UNSAFE_FLAGS: u32 = FIEMAP_EXTENT_UNKNOWN
        | FIEMAP_EXTENT_DELALLOC
        | FIEMAP_EXTENT_ENCODED
        | FIEMAP_EXTENT_DATA_INLINE
        | FIEMAP_EXTENT_UNWRITTEN;
    const BATCH: usize = 128;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct FiemapExtentRaw {
        fe_logical: u64,
        fe_physical: u64,
        fe_length: u64,
        fe_reserved64: [u64; 2],
        fe_flags: u32,
        fe_reserved: [u32; 3],
    }

    #[repr(C)]
    struct FiemapReq {
        fm_start: u64,
        fm_length: u64,
        fm_flags: u32,
        fm_mapped_extents: u32,
        fm_extent_count: u32,
        fm_reserved: u32,
        fm_extents: [FiemapExtentRaw; BATCH],
    }

    let mut out = Vec::new();
    let mut start: u64 = 0;
    let fd = file.as_raw_fd();
    for _ in 0..4096 {
        let mut req = FiemapReq {
            fm_start: start,
            fm_length: u64::MAX - start,
            fm_flags: FIEMAP_FLAG_SYNC,
            fm_mapped_extents: 0,
            fm_extent_count: BATCH as u32,
            fm_reserved: 0,
            fm_extents: [FiemapExtentRaw::default(); BATCH],
        };
        // SAFETY: Valid file descriptor and properly aligned Linux UAPI `struct fiemap` buffer.
        let rc = unsafe { libc::ioctl(fd, FS_IOC_FIEMAP as _, &mut req as *mut FiemapReq) };
        if rc != 0 {
            return None;
        }
        let mapped = (req.fm_mapped_extents as usize).min(BATCH);
        if mapped == 0 {
            break;
        }
        let mut saw_last = false;
        let mut next_start = start;
        for ext in &req.fm_extents[..mapped] {
            if (ext.fe_flags & FIEMAP_EXTENT_LAST) != 0 {
                saw_last = true;
            }
            if ext.fe_physical != 0 && ext.fe_length > 0 && (ext.fe_flags & UNSAFE_FLAGS) == 0 {
                out.push(SafePhysicalExtent {
                    logical: ext.fe_logical,
                    physical: ext.fe_physical,
                    length: ext.fe_length,
                });
            }
            next_start = ext.fe_logical.saturating_add(ext.fe_length);
        }
        if saw_last || next_start <= start {
            break;
        }
        start = next_start;
    }
    Some(out)
}

#[cfg(target_os = "linux")]
fn diff_files_using_fiemap(
    mut fa: &std::fs::File,
    mut fb: &std::fs::File,
    len_a: u64,
    len_b: u64,
    ps: usize,
    ext_a: &[SafePhysicalExtent],
    ext_b: &[SafePhysicalExtent],
) -> Option<(BTreeSet<u32>, PageDiffStats)> {
    use std::io::Seek as _;
    let ps_u64 = ps as u64;
    let max_len = len_a.max(len_b);
    let min_len = len_a.min(len_b);
    let mut modified = BTreeSet::new();
    let mut bytes_skipped: u64 = 0;
    let mut bytes_read: u64 = 0;
    let mut ia = 0usize;
    let mut ib = 0usize;

    let pages_per_chunk = (1024 * 1024 / ps).max(1);
    let max_chunk_bytes = (pages_per_chunk * ps) as u64;
    let mut buf_a = vec![0u8; max_chunk_bytes as usize];
    let mut buf_b = vec![0u8; max_chunk_bytes as usize];

    let mut pos: u64 = 0;
    while pos < max_len {
        while ia < ext_a.len() && ext_a[ia].logical + ext_a[ia].length <= pos {
            ia += 1;
        }
        while ib < ext_b.len() && ext_b[ib].logical + ext_b[ib].length <= pos {
            ib += 1;
        }

        // Check if `pos` sits inside an identical shared physical extent in BOTH files!
        if pos < min_len
            && ia < ext_a.len()
            && ib < ext_b.len()
            && ext_a[ia].logical <= pos
            && ext_b[ib].logical <= pos
        {
            let ea = ext_a[ia];
            let eb = ext_b[ib];
            let phys_a = ea.physical.checked_add(pos - ea.logical)?;
            let phys_b = eb.physical.checked_add(pos - eb.logical)?;
            if phys_a == phys_b {
                let end_shared = (ea.logical + ea.length)
                    .min(eb.logical + eb.length)
                    .min(min_len);
                let aligned_skip = ((end_shared - pos) / ps_u64) * ps_u64;
                if aligned_skip >= ps_u64 {
                    bytes_skipped = bytes_skipped.saturating_add(aligned_skip);
                    pos = pos.saturating_add(aligned_skip);
                    continue;
                }
            }
        }

        // Compute the next page-aligned offset where a shared extent might start, capped at 1 MiB.
        let mut next_stop = (pos + max_chunk_bytes).min(max_len);
        if ia < ext_a.len() {
            let ea_end = if ext_a[ia].logical > pos {
                ext_a[ia].logical
            } else {
                ext_a[ia].logical + ext_a[ia].length
            };
            if ea_end > pos {
                next_stop = next_stop.min(ea_end);
            }
        }
        if ib < ext_b.len() {
            let eb_end = if ext_b[ib].logical > pos {
                ext_b[ib].logical
            } else {
                ext_b[ib].logical + ext_b[ib].length
            };
            if eb_end > pos {
                next_stop = next_stop.min(eb_end);
            }
        }
        // Round span UP to whole page_size (clamped to max_len - pos and max_chunk_bytes).
        let raw_span = next_stop.saturating_sub(pos).max(ps_u64);
        let span = raw_span
            .div_ceil(ps_u64)
            .saturating_mul(ps_u64)
            .min(max_chunk_bytes)
            .min(max_len - pos) as usize;

        let ra = if pos < len_a {
            fa.seek(std::io::SeekFrom::Start(pos)).ok()?;
            read_full_or_eof(&mut fa, &mut buf_a[..span]).ok()?
        } else {
            0
        };
        let rb = if pos < len_b {
            fb.seek(std::io::SeekFrom::Start(pos)).ok()?;
            read_full_or_eof(&mut fb, &mut buf_b[..span]).ok()?
        } else {
            0
        };
        bytes_read = bytes_read.saturating_add((ra + rb) as u64);

        if ra != rb || buf_a[..ra] != buf_b[..rb] {
            let max_r = ra.max(rb);
            let chunk_pages = max_r.div_ceil(ps);
            let base_pgno = (pos / ps_u64) as u32 + 1;
            for p in 0..chunk_pages {
                let s = p * ps;
                let ea = (s + ps).min(ra);
                let eb = (s + ps).min(rb);
                let sa = if s < ra { &buf_a[s..ea] } else { &[] };
                let sb = if s < rb { &buf_b[s..eb] } else { &[] };
                if sa != sb {
                    modified.insert(base_pgno + p as u32);
                }
            }
        }
        pos = pos.saturating_add(span as u64);
    }

    Some((
        modified.clone(),
        PageDiffStats {
            fiemap_used: true,
            bytes_skipped_via_fiemap: bytes_skipped,
            bytes_read,
            pages_modified: modified.len(),
        },
    ))
}

pub(crate) fn read_sqlite_header(mut f: &std::fs::File) -> Option<[u8; 100]> {
    use std::io::{Read as _, Seek as _};
    let mut hdr = [0u8; 100];
    f.seek(std::io::SeekFrom::Start(0)).ok()?;
    f.read_exact(&mut hdr).ok()?;
    Some(hdr)
}

pub(crate) fn read_sqlite_file_page(mut f: &std::fs::File, pgno: u32) -> Option<Vec<u8>> {
    use std::io::Seek as _;
    if pgno == 0 {
        return None;
    }
    let ps = decode_sqlite_page_size(&read_sqlite_header(f)?)?;
    let offset = (pgno as u64 - 1).checked_mul(ps as u64)?;
    f.seek(std::io::SeekFrom::Start(offset)).ok()?;
    let mut buf = vec![0u8; ps];
    let n = read_full_or_eof(&mut f, &mut buf).ok()?;
    if n == ps { Some(buf) } else { None }
}

fn decode_sqlite_page_size(hdr: &[u8; 100]) -> Option<usize> {
    if &hdr[..16] != b"SQLite format 3\0" {
        return None;
    }
    let raw = u16::from_be_bytes([hdr[16], hdr[17]]) as usize;
    let ps = if raw == 1 { 65536 } else { raw };
    if ps.is_power_of_two() && (512..=65536).contains(&ps) {
        Some(ps)
    } else {
        None
    }
}

pub(crate) fn read_full_or_eof<R: std::io::Read>(r: &mut R, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut total = 0;
    while total < buf.len() {
        match r.read(&mut buf[total..])? {
            0 => break,
            n => total += n,
        }
    }
    Ok(total)
}

/// Read the 4-byte SQLite file change counter at header offset `24..28` (and header `schema_cookie`
/// at `40..44`) from a raw SQLite file on disk. Used by P0-02 zero-TOCTOU snapshot fencing.
/// Only for files that nobody has open in SQLite, as [`diff_sqlite_file_pages`].
pub fn read_sqlite_file_header_stamp(path: &std::path::Path) -> Option<(u32, u32)> {
    use std::io::Read as _;
    // raw open: for the callers of this function to know, nobody here calls it.
    let mut f = std::fs::File::open(path).ok()?;
    let mut hdr = [0u8; 100];
    f.read_exact(&mut hdr).ok()?;
    if &hdr[..16] != b"SQLite format 3\0" {
        return None;
    }
    let change_counter = u32::from_be_bytes([hdr[24], hdr[25], hdr[26], hdr[27]]);
    let schema_cookie = u32::from_be_bytes([hdr[40], hdr[41], hdr[42], hdr[43]]);
    Some((change_counter, schema_cookie))
}

// ---------------------------------------------------------------------------
// Portable, Immutable Logical Changesets (RFC §2, §4)
// ---------------------------------------------------------------------------

/// A single typed row update inside a [`LogicalChangeset`], carrying both full before-image
/// (for conflict checking & inversion) and after-image.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChangesetRowUpdate {
    pub pk: serde_json::Map<String, serde_json::Value>,
    pub before: serde_json::Map<String, serde_json::Value>,
    pub after: serde_json::Map<String, serde_json::Value>,
    pub changed_columns: Vec<String>,
}

/// Per-table logical mutations inside an immutable [`LogicalChangeset`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChangesetTableOps {
    pub table: String,
    pub columns: Vec<String>,
    pub pk_columns: Vec<String>,
    pub uses_rowid: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inserts: Vec<serde_json::Map<String, serde_json::Value>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub updates: Vec<ChangesetRowUpdate>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deletes: Vec<serde_json::Map<String, serde_json::Value>>,
}

/// Controls whether an approved changeset requires an exact, unadvanced target head or allows
/// three-way reconciliation under the bound policy (P0-03).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ChangesetApplyMode {
    /// Fail closed if `target_branch` isn't what it was when the changeset was created/reviewed;
    /// requires renewed approval / rebase whenever target moves.
    ///
    /// That's no proof that nobody has written in between: whoever changes a row and changes it back
    /// can leave the same state behind, and that is accepted.
    Exact,
    /// Allow three-way reconciliation against a newer target ONLY under the bound `policy`,
    /// `granularity`, `allowed_tables`, `validator_sqls`, and `conflict_overrides`.
    #[default]
    Reconcile,
}

impl ChangesetApplyMode {
    pub fn parse(raw: &str) -> Result<Self, VfsError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "exact" | "strict" | "fast-forward" | "ff" => Ok(Self::Exact),
            "reconcile" | "merge" | "three-way" => Ok(Self::Reconcile),
            other => Err(VfsError::S3(S3Error::Config(format!(
                "invalid changeset apply mode {other:?} (expected exact or reconcile)"
            )))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::Reconcile => "reconcile",
        }
    }
}

/// Cryptographically bound approval envelope embedded inside [`LogicalChangeset`] so
/// `changeset_sha256` binds target scope, target head revision, conflict policy, granularity,
/// allowed tables, validators, and permitted conflict overrides (P0-03).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChangesetApprovalBinding {
    pub target_branch: String,
    pub target_head_rev_id: String,
    pub target_head_sha256: String,
    pub apply_mode: ChangesetApplyMode,
    pub policy: MergeConflictPolicy,
    pub granularity: MergeGranularity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_tables: Option<BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub validator_sqls: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub conflict_overrides: BTreeMap<String, MergeConflictPolicy>,
}

/// P1-06: Per-page cryptographic Merkle fingerprint enabling O(modified pages) incremental
/// content identity on large sparse-edit databases instead of re-reading the entire file.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PageMerkleIndex {
    pub page_size: usize,
    pub page_count: u32,
    /// 32-byte SHA-256 digest per 1-based page (`page_hashes[pgno - 1]`).
    pub page_hashes: Vec<[u8; 32]>,
    /// Deterministic SHA-256 root over `(page_size, page_count, page_hashes)`.
    pub root_sha256: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PageMerkleStats {
    pub incremental: bool,
    pub pages_hashed: usize,
    pub pages_reused: usize,
    pub bytes_read: u64,
    pub bytes_skipped_via_fiemap: u64,
}

impl PageMerkleIndex {
    fn compute_root(page_size: usize, page_hashes: &[[u8; 32]]) -> String {
        let mut hasher = Sha256::new();
        hasher.update(b"litebucket-page-merkle-v1\0");
        hasher.update((page_size as u64).to_be_bytes());
        hasher.update((page_hashes.len() as u64).to_be_bytes());
        for (idx, h) in page_hashes.iter().enumerate() {
            hasher.update(((idx + 1) as u32).to_be_bytes());
            hasher.update(h);
        }
        hex::encode(hasher.finalize())
    }

    /// Compute a full page-level Merkle index for `path` (reads each page once in 1 MiB chunks).
    /// Only for files that nobody has open in SQLite, as [`diff_sqlite_file_pages`].
    pub fn compute_full(path: &std::path::Path) -> Result<(Self, PageMerkleStats), VfsError> {
        // raw open: a revision, or a private copy.
        let mut f = std::fs::File::open(path).map_err(|e| {
            VfsError::S3(S3Error::Config(format!(
                "open '{}' for page merkle failed: {e}",
                path.display()
            )))
        })?;
        let mut hdr = [0u8; 100];
        let n_hdr = read_full_or_eof(&mut f, &mut hdr)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        let page_size = if n_hdr >= 18 {
            let raw = u16::from_be_bytes([hdr[16], hdr[17]]) as usize;
            let ps = if raw == 1 { 65_536 } else { raw };
            if ps >= 512 && ps.is_power_of_two() {
                ps
            } else {
                4096
            }
        } else {
            4096
        };
        let file_len = f
            .metadata()
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?
            .len();
        let total_pages = (file_len as usize).div_ceil(page_size);
        let mut page_hashes = Vec::with_capacity(total_pages);
        // raw open: as above.
        let mut f_all = std::fs::File::open(path)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        let chunk_pages = (1024 * 1024 / page_size).max(1);
        let mut buf = vec![0u8; chunk_pages * page_size];
        let mut bytes_read = 0u64;
        loop {
            let n = read_full_or_eof(&mut f_all, &mut buf)
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
            if n == 0 {
                break;
            }
            bytes_read = bytes_read.saturating_add(n as u64);
            let pages_in_chunk = n.div_ceil(page_size);
            for p in 0..pages_in_chunk {
                let start = p * page_size;
                let end = (start + page_size).min(n);
                let digest: [u8; 32] = Sha256::digest(&buf[start..end]).into();
                page_hashes.push(digest);
            }
        }
        let pages_hashed = page_hashes.len();
        let root_sha256 = Self::compute_root(page_size, &page_hashes);
        Ok((
            Self {
                page_size,
                page_count: pages_hashed as u32,
                page_hashes,
                root_sha256,
            },
            PageMerkleStats {
                incremental: false,
                pages_hashed,
                pages_reused: 0,
                bytes_read,
                bytes_skipped_via_fiemap: 0,
            },
        ))
    }

    /// Incrementally update `parent_index` (for `parent_path`) to produce the exact [`PageMerkleIndex`]
    /// for `new_path`, hashing ONLY pages modified between `parent_path` and `new_path` (using
    /// `FIEMAP` zero-read extent skipping where supported!). Guaranteed to produce the exact same
    /// `root_sha256` as [`Self::compute_full`].
    pub fn compute_incremental(
        parent_path: &std::path::Path,
        new_path: &std::path::Path,
        parent_index: &Self,
    ) -> Result<(Self, PageMerkleStats), VfsError> {
        use std::io::Seek as _;
        let Some((modified_pages, diff_stats)) =
            diff_sqlite_file_pages_with_stats(parent_path, new_path)
        else {
            return Self::compute_full(new_path);
        };
        // raw open: a new revision.
        let mut f_new = std::fs::File::open(new_path)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        let new_len = f_new
            .metadata()
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?
            .len();
        let ps = parent_index.page_size;
        let new_page_count = (new_len as usize).div_ceil(ps);
        let mut page_hashes = parent_index.page_hashes.clone();
        page_hashes.resize(new_page_count, [0u8; 32]);

        let mut buf = vec![0u8; ps];
        let mut pages_hashed = 0usize;
        let mut hash_bytes_read = 0u64;
        for &pgno in &modified_pages {
            if pgno == 0 || (pgno as usize) > new_page_count {
                continue;
            }
            let off = (pgno as u64 - 1) * (ps as u64);
            f_new
                .seek(std::io::SeekFrom::Start(off))
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
            let n = read_full_or_eof(&mut f_new, &mut buf)
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
            if n > 0 {
                hash_bytes_read = hash_bytes_read.saturating_add(n as u64);
                page_hashes[pgno as usize - 1] = Sha256::digest(&buf[..n]).into();
                pages_hashed += 1;
            }
        }
        if new_page_count > parent_index.page_hashes.len() {
            for pgno in (parent_index.page_hashes.len() + 1)..=new_page_count {
                if modified_pages.contains(&(pgno as u32)) {
                    continue;
                }
                let off = (pgno as u64 - 1) * (ps as u64);
                f_new
                    .seek(std::io::SeekFrom::Start(off))
                    .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
                let n = read_full_or_eof(&mut f_new, &mut buf)
                    .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
                if n > 0 {
                    hash_bytes_read = hash_bytes_read.saturating_add(n as u64);
                    page_hashes[pgno - 1] = Sha256::digest(&buf[..n]).into();
                    pages_hashed += 1;
                }
            }
        }
        let root_sha256 = Self::compute_root(ps, &page_hashes);
        Ok((
            Self {
                page_size: ps,
                page_count: new_page_count as u32,
                page_hashes,
                root_sha256,
            },
            PageMerkleStats {
                incremental: true,
                pages_hashed,
                pages_reused: new_page_count.saturating_sub(pages_hashed),
                bytes_read: diff_stats.bytes_read.saturating_add(hash_bytes_read),
                bytes_skipped_via_fiemap: diff_stats.bytes_skipped_via_fiemap,
            },
        ))
    }
}

/// Immutable, portable, content-addressed representation of intended logical SQLite modifications.
///
/// Decouples *what* is changing from *how* an application approves it (Data PR, billing adjustment,
/// draft publication, selective surgical recovery, or revert).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LogicalChangeset {
    pub format_version: u32,
    pub base_rev_id: String,
    pub source_rev_id: String,
    pub source_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<ChangesetApprovalBinding>,
    pub tables_to_create: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub indexes_to_create: Vec<String>,
    pub tables_to_drop: Vec<String>,
    pub table_changes: Vec<ChangesetTableOps>,
    pub rows_inserted: usize,
    pub rows_updated: usize,
    pub rows_deleted: usize,
    pub invertible: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_invertible_reason: Option<String>,
    /// Canonical SHA-256 hex digest over the changeset's content (excluding this field).
    pub changeset_sha256: String,
}

impl LogicalChangeset {
    /// Compute canonical content SHA-256 over all semantic fields of this changeset.
    pub fn compute_digest(&self) -> String {
        let mut clone = self.clone();
        clone.changeset_sha256.clear();
        let bytes = serde_json::to_vec(&clone).unwrap_or_default();
        hex::encode(Sha256::digest(&bytes))
    }

    /// Verify that `self.changeset_sha256` matches the canonical content digest.
    pub fn verify_digest(&self) -> bool {
        !self.changeset_sha256.is_empty() && self.changeset_sha256 == self.compute_digest()
    }
}

/// Build an immutable, content-addressed [`LogicalChangeset`] comparing `base_conn` -> `source_conn`.
pub fn build_logical_changeset(
    base_conn: &Connection,
    source_conn: &Connection,
    base_rev_id: impl Into<String>,
    source_rev_id: impl Into<String>,
    source_sha256: impl Into<String>,
    dirty_scope: Option<&DirtyScopeHint>,
) -> Result<LogicalChangeset, VfsError> {
    let (base_snaps, source_snaps) = read_what_differs(base_conn, source_conn, dirty_scope.map(|s| &s.dirty_tables), dirty_scope.map(|s| &s.row_scopes))?;
    changeset_from_snapshots(
        &base_snaps,
        &source_snaps,
        source_conn,
        base_rev_id,
        source_rev_id,
        source_sha256,
    )
}

pub(crate) fn changeset_from_snapshots(
    base_snaps: &BTreeMap<String, TableSnapshot>,
    source_snaps: &BTreeMap<String, TableSnapshot>,
    source_conn: &Connection,
    base_rev_id: impl Into<String>,
    source_rev_id: impl Into<String>,
    source_sha256: impl Into<String>,
) -> Result<LogicalChangeset, VfsError> {
    let mut all_names: BTreeSet<String> = BTreeSet::new();
    all_names.extend(base_snaps.keys().cloned());
    all_names.extend(source_snaps.keys().cloned());

    let mut tables_to_create = Vec::new();
    let mut indexes_to_create = Vec::new();
    let mut tables_to_drop = Vec::new();
    let mut table_changes = Vec::new();
    let mut rows_inserted = 0usize;
    let mut rows_updated = 0usize;
    let mut rows_deleted = 0usize;
    let mut invertible = true;
    let mut non_invertible_reason = None;

    for name in all_names {
        match (base_snaps.get(&name), source_snaps.get(&name)) {
            (None, Some(src)) => {
                tables_to_create.push((name.clone(), src.ddl.clone()));
                indexes_to_create.extend(list_indexes_for_table(source_conn, &name)?);
                let mut inserts = Vec::with_capacity(src.rows.len());
                for (pk, vals) in &src.rows {
                    let mut m = row_to_json_map(&src.columns, vals);
                    if src.uses_rowid && let Some(rid) = pk.first() {
                        m.insert("_rowid_".into(), rid.to_json());
                    }
                    inserts.push(m);
                }
                rows_inserted += inserts.len();
                if !inserts.is_empty() {
                    table_changes.push(ChangesetTableOps {
                        table: name,
                        columns: src.columns.clone(),
                        pk_columns: src.pk_columns.clone(),
                        uses_rowid: src.uses_rowid,
                        inserts,
                        updates: Vec::new(),
                        deletes: Vec::new(),
                    });
                }
            }
            (Some(base), None) => {
                tables_to_drop.push(name.clone());
                invertible = false;
                if non_invertible_reason.is_none() {
                    non_invertible_reason = Some(format!(
                        "table '{name}' was dropped; DDL drop inversion requires full schema+row snapshot restore"
                    ));
                }
                let _ = base;
            }
            (Some(base), Some(src)) => {
                if base.ddl != src.ddl {
                    invertible = false;
                    if non_invertible_reason.is_none() {
                        non_invertible_reason = Some(format!(
                            "table '{name}' DDL changed; schema mutation cannot be losslessly inverted"
                        ));
                    }
                    continue;
                }
                let mut all_pks: BTreeSet<&Vec<SqlVal>> = BTreeSet::new();
                all_pks.extend(base.rows.keys());
                all_pks.extend(src.rows.keys());

                let mut inserts = Vec::new();
                let mut updates = Vec::new();
                let mut deletes = Vec::new();

                for pk in all_pks {
                    match (base.rows.get(pk), src.rows.get(pk)) {
                        (None, Some(after_vals)) => {
                            let mut m = row_to_json_map(&src.columns, after_vals);
                            if src.uses_rowid && let Some(rid) = pk.first() {
                                m.insert("_rowid_".into(), rid.to_json());
                            }
                            inserts.push(m);
                            rows_inserted += 1;
                        }
                        (Some(before_vals), None) => {
                            let mut m = row_to_json_map(&base.columns, before_vals);
                            if base.uses_rowid && let Some(rid) = pk.first() {
                                m.insert("_rowid_".into(), rid.to_json());
                            }
                            deletes.push(m);
                            rows_deleted += 1;
                        }
                        (Some(before_vals), Some(after_vals)) if before_vals != after_vals => {
                            let mut changed_columns = Vec::new();
                            for (i, col) in src.columns.iter().enumerate() {
                                if before_vals.get(i) != after_vals.get(i) {
                                    changed_columns.push(col.clone());
                                }
                            }
                            let mut before_map = row_to_json_map(&base.columns, before_vals);
                            let mut after_map = row_to_json_map(&src.columns, after_vals);
                            if src.uses_rowid && let Some(rid) = pk.first() {
                                before_map.insert("_rowid_".into(), rid.to_json());
                                after_map.insert("_rowid_".into(), rid.to_json());
                            }
                            updates.push(ChangesetRowUpdate {
                                pk: pk_to_json_map(&src.pk_columns, pk),
                                before: before_map,
                                after: after_map,
                                changed_columns,
                            });
                            rows_updated += 1;
                        }
                        _ => {}
                    }
                }

                if !inserts.is_empty() || !updates.is_empty() || !deletes.is_empty() {
                    table_changes.push(ChangesetTableOps {
                        table: name,
                        columns: src.columns.clone(),
                        pk_columns: src.pk_columns.clone(),
                        uses_rowid: src.uses_rowid,
                        inserts,
                        updates,
                        deletes,
                    });
                }
            }
            (None, None) => {}
        }
    }

    let mut cs = LogicalChangeset {
        format_version: 1,
        base_rev_id: base_rev_id.into(),
        source_rev_id: source_rev_id.into(),
        source_sha256: source_sha256.into(),
        binding: None,
        tables_to_create,
        indexes_to_create,
        tables_to_drop,
        table_changes,
        rows_inserted,
        rows_updated,
        rows_deleted,
        invertible,
        non_invertible_reason,
        changeset_sha256: String::new(),
    };
    cs.changeset_sha256 = cs.compute_digest();
    Ok(cs)
}

/// Produce the exact logical inverse of a [`LogicalChangeset`] (`INSERT <-> DELETE`, `UPDATE`
/// swaps `before <-> after`). Fails closed if the changeset is not losslessly invertible.
pub fn invert_logical_changeset(cs: &LogicalChangeset) -> Result<LogicalChangeset, VfsError> {
    if !cs.invertible {
        return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
            "changeset cannot be inverted: {}",
            cs.non_invertible_reason
                .as_deref()
                .unwrap_or("non-invertible schema change")
        ))));
    }
    if !cs.verify_digest() {
        return Err(VfsError::S3(S3Error::PreconditionFailed(
            "changeset digest verification failed before inversion".into(),
        )));
    }
    let mut inv_changes = Vec::with_capacity(cs.table_changes.len());
    let mut rows_inserted = 0usize;
    let mut rows_updated = 0usize;
    let mut rows_deleted = 0usize;

    for tc in &cs.table_changes {
        let new_inserts = tc.deletes.clone();
        let new_deletes = tc.inserts.clone();
        let new_updates: Vec<ChangesetRowUpdate> = tc
            .updates
            .iter()
            .map(|u| ChangesetRowUpdate {
                pk: u.pk.clone(),
                before: u.after.clone(),
                after: u.before.clone(),
                changed_columns: u.changed_columns.clone(),
            })
            .collect();
        rows_inserted += new_inserts.len();
        rows_updated += new_updates.len();
        rows_deleted += new_deletes.len();
        inv_changes.push(ChangesetTableOps {
            table: tc.table.clone(),
            columns: tc.columns.clone(),
            pk_columns: tc.pk_columns.clone(),
            uses_rowid: tc.uses_rowid,
            inserts: new_inserts,
            updates: new_updates,
            deletes: new_deletes,
        });
    }

    let tables_to_drop: Vec<String> = cs
        .tables_to_create
        .iter()
        .map(|(name, _)| name.clone())
        .collect();

    let mut inv = LogicalChangeset {
        format_version: cs.format_version,
        base_rev_id: cs.source_rev_id.clone(),
        source_rev_id: cs.base_rev_id.clone(),
        source_sha256: cs.source_sha256.clone(),
        binding: None,
        tables_to_create: Vec::new(),
        indexes_to_create: Vec::new(),
        tables_to_drop,
        table_changes: inv_changes,
        rows_inserted,
        rows_updated,
        rows_deleted,
        invertible: cs.tables_to_create.is_empty(),
        non_invertible_reason: if cs.tables_to_create.is_empty() {
            None
        } else {
            Some("inverted changeset drops newly created tables".into())
        },
        changeset_sha256: String::new(),
    };
    inv.changeset_sha256 = inv.compute_digest();
    Ok(inv)
}

/// Plan applying an immutable [`LogicalChangeset`] (including an inverted changeset for `revert`!)
/// directly against `target_conn`, detecting any concurrent divergence on `target_conn` cleanly!
pub fn plan_changeset_against_target(
    target_conn: &Connection,
    cs: &LogicalChangeset,
    opts: &LogicalMergeOptions,
) -> Result<LogicalMergePlan, VfsError> {
    if !cs.verify_digest() {
        return Err(VfsError::S3(S3Error::PreconditionFailed(
            "changeset digest verification failed".into(),
        )));
    }
    plan_changeset_since(target_conn, None, cs, opts)
}

/// The same for a changeset that was only just made, so its digest needs no check: with many rows that takes long, and `revert` holds the lock here. `old` is a database with the tables as `cs` knows them. With that, the target may have got more columns since.
pub(crate) fn plan_changeset_since(
    target_conn: &Connection,
    old: Option<&Connection>,
    cs: &LogicalChangeset,
    opts: &LogicalMergeOptions,
) -> Result<LogicalMergePlan, VfsError> {
    let mut filter: BTreeSet<String> = BTreeSet::new();
    for (t, _) in &cs.tables_to_create {
        filter.insert(t.clone());
    }
    for t in &cs.tables_to_drop {
        filter.insert(t.clone());
    }
    for tc in &cs.table_changes {
        filter.insert(tc.table.clone());
    }
    let target_snaps = read_table_snapshots(target_conn, Some(&filter), None, Some(cs), &BTreeMap::new())?;

    let mut ops = Vec::new();
    let mut conflicts = Vec::new();
    let mut has_schema_conflict = false;
    let mut has_unresolved_conflict = false;
    let mut rows_inserted = 0usize;
    let mut rows_updated = 0usize;
    let mut rows_deleted = 0usize;
    let mut columns_merged = 0usize;

    let tables_to_create = cs.tables_to_create.clone();
    let indexes_to_create = cs.indexes_to_create.clone();
    let mut tables_to_drop = cs.tables_to_drop.clone();

    for (tname, ddl) in &tables_to_create {
        if let Some(existing) = target_snaps.get(tname)
            && &existing.ddl != ddl
        {
            has_schema_conflict = true;
            has_unresolved_conflict = true;
            conflicts.push(MergeConflict {
                table: tname.clone(),
                kind: "schema_conflict".into(),
                pk: None,
                conflict_key: Some(format!("{tname}:__schema__")),
                conflicting_columns: Vec::new(),
                base_row: None,
                target_row: None,
                branch_row: None,
                detail: Some("target already has table with different DDL".into()),
                resolution: "unresolved".into(),
            });
        }
    }

    for tc in &cs.table_changes {
        let there = target_snaps.get(&tc.table);
        if there.is_none()
            && !tables_to_create.iter().any(|(t, _)| t == &tc.table)
            && (!tc.inserts.is_empty() || !tc.updates.is_empty() || !tc.deletes.is_empty())
        {
            has_schema_conflict = true;
            has_unresolved_conflict = true;
            conflicts.push(MergeConflict {
                table: tc.table.clone(),
                kind: "schema_conflict".into(),
                pk: None,
                conflict_key: Some(format!("{}:__schema__", tc.table)),
                conflicting_columns: Vec::new(),
                base_row: None,
                target_row: None,
                branch_row: None,
                detail: Some(format!(
                    "target dropped table '{}', which was modified by changeset",
                    tc.table
                )),
                resolution: "unresolved".into(),
            });
            continue;
        }
        let (mut t_snap, mut later, known) = (there, LaterColumns(Vec::new()), &tc.columns);
        let known_part;
        if let Some(t) = there
            && (known != &t.columns
                || tc.pk_columns != t.pk_columns
                || tc.uses_rowid != t.uses_rowid)
        {
            let Some(old) = old else {
                return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                    "target column or primary key mismatch for table {:?}",
                    tc.table
                ))));
            };
            if let Err(why) = only_got_more_columns(old, target_conn, &tc.table, (known, &tc.pk_columns, tc.uses_rowid), t)? {
                has_schema_conflict = true;
                has_unresolved_conflict = true;
                conflicts.push(not_mergeable(&tc.table, format!("the table '{}' has changed since: {why}. So its rows can't be taken back", tc.table)));
                continue;
            }
            later = LaterColumns::new(target_conn, &tc.table, t, known)?;
            // The columns that the change knows are the first ones.
            let rows = t.rows.iter().map(|(pk, row)| (pk.clone(), row[..known.len()].to_vec())).collect();
            known_part = TableSnapshot { ddl: t.ddl.clone(), columns: known.clone(), pk_columns: t.pk_columns.clone(), uses_rowid: t.uses_rowid, rows };
            t_snap = Some(&known_part);
        }
        let extract_row = |m: &serde_json::Map<String, serde_json::Value>| -> Result<(Vec<SqlVal>, Vec<SqlVal>), VfsError> {
            let mut vals = Vec::with_capacity(tc.columns.len());
            for c in &tc.columns {
                let jv = m.get(c).unwrap_or(&serde_json::Value::Null);
                vals.push(SqlVal::from_json(jv)?);
            }
            let pk_vals = if tc.uses_rowid {
                let rid = m
                    .get("_rowid_")
                    .map(SqlVal::from_json)
                    .transpose()?
                    .unwrap_or(SqlVal::Null);
                vec![rid]
            } else {
                let mut pv = Vec::with_capacity(tc.pk_columns.len());
                for pkc in &tc.pk_columns {
                    let jv = m.get(pkc).unwrap_or(&serde_json::Value::Null);
                    pv.push(SqlVal::from_json(jv)?);
                }
                pv
            };
            Ok((pk_vals, vals))
        };

        // 1. Inserts
        for ins in &tc.inserts {
            let (pk_vals, vals) = extract_row(ins)?;
            let existing = t_snap.and_then(|s| s.rows.get(&pk_vals));
            match existing {
                None => {
                    rows_inserted += 1;
                    ops.push(MergeRowOp::Insert {
                        table: tc.table.clone(),
                        columns: tc.columns.clone(),
                        uses_rowid: tc.uses_rowid,
                        rowid: if tc.uses_rowid { pk_vals.first().cloned() } else { None },
                        values: vals,
                    });
                }
                Some(t_vals) if t_vals == &vals => {
                    // Already present with identical values -> convergent no-op.
                }
                Some(t_vals) => {
                    let pk_map = pk_to_json_map(&tc.pk_columns, &pk_vals);
                    let ckey = make_conflict_key(&tc.table, &pk_map);
                    let pol = opts.effective_policy(&ckey);
                    let resolution = match pol {
                        MergeConflictPolicy::Fail => {
                            has_unresolved_conflict = true;
                            "unresolved"
                        }
                        MergeConflictPolicy::TargetWins => "target_wins",
                        MergeConflictPolicy::BranchWins => {
                            rows_updated += 1;
                            ops.push(MergeRowOp::Update {
                                table: tc.table.clone(),
                                columns: tc.columns.clone(),
                                pk_columns: tc.pk_columns.clone(),
                                uses_rowid: tc.uses_rowid,
                                pk_values: pk_vals.clone(),
                                values: vals,
                            });
                            "branch_wins"
                        }
                    };
                    conflicts.push(MergeConflict {
                        table: tc.table.clone(),
                        kind: "insert_insert".into(),
                        pk: Some(pk_map),
                        conflict_key: Some(ckey),
                        conflicting_columns: Vec::new(),
                        base_row: None,
                        target_row: Some(row_to_json_map(&tc.columns, t_vals)),
                        branch_row: Some(ins.clone()),
                        detail: None,
                        resolution: resolution.into(),
                    });
                }
            }
        }

        // 2. Updates (with column-level 3-way reconciliation against target!)
        for upd in &tc.updates {
            let (pk_vals, before_vals) = extract_row(&upd.before)?;
            let (_, after_vals) = extract_row(&upd.after)?;
            let existing = t_snap.and_then(|s| s.rows.get(&pk_vals));
            match existing {
                Some(t_vals) if t_vals == &after_vals => {}
                Some(t_vals) if t_vals == &before_vals => {
                    rows_updated += 1;
                    ops.push(MergeRowOp::Update {
                        table: tc.table.clone(),
                        columns: tc.columns.clone(),
                        pk_columns: tc.pk_columns.clone(),
                        uses_rowid: tc.uses_rowid,
                        pk_values: pk_vals,
                        values: after_vals,
                    });
                }
                Some(t_vals) => {
                    // Target modified this row too — try column-level 3-way merge!
                    let mut merged = t_vals.clone();
                    let mut conflicting_cols = Vec::new();
                    let mut took_branch_col = false;
                    for (i, col) in tc.columns.iter().enumerate() {
                        let b = &before_vals[i];
                        let t = &t_vals[i];
                        let br = &after_vals[i];
                        if br != b {
                            if t == b {
                                merged[i] = br.clone();
                                took_branch_col = true;
                            } else if t != br {
                                conflicting_cols.push(col.clone());
                            }
                        }
                    }
                    if opts.granularity == MergeGranularity::Column && conflicting_cols.is_empty() {
                        if took_branch_col {
                            columns_merged += 1;
                            rows_updated += 1;
                            ops.push(MergeRowOp::Update {
                                table: tc.table.clone(),
                                columns: tc.columns.clone(),
                                pk_columns: tc.pk_columns.clone(),
                                uses_rowid: tc.uses_rowid,
                                pk_values: pk_vals,
                                values: merged,
                            });
                        }
                    } else {
                        let pk_map = pk_to_json_map(&tc.pk_columns, &pk_vals);
                        let ckey = make_conflict_key(&tc.table, &pk_map);
                        let pol = opts.effective_policy(&ckey);
                        let resolution = match pol {
                            MergeConflictPolicy::Fail => {
                                has_unresolved_conflict = true;
                                "unresolved"
                            }
                            MergeConflictPolicy::TargetWins => {
                                if opts.granularity == MergeGranularity::Column && took_branch_col {
                                    columns_merged += 1;
                                    rows_updated += 1;
                                    ops.push(MergeRowOp::Update {
                                        table: tc.table.clone(),
                                        columns: tc.columns.clone(),
                                        pk_columns: tc.pk_columns.clone(),
                                        uses_rowid: tc.uses_rowid,
                                        pk_values: pk_vals,
                                        values: merged,
                                    });
                                }
                                "target_wins"
                            }
                            MergeConflictPolicy::BranchWins => {
                                for (i, col) in tc.columns.iter().enumerate() {
                                    if conflicting_cols.contains(col) {
                                        merged[i] = after_vals[i].clone();
                                    }
                                }
                                rows_updated += 1;
                                ops.push(MergeRowOp::Update {
                                    table: tc.table.clone(),
                                    columns: tc.columns.clone(),
                                    pk_columns: tc.pk_columns.clone(),
                                    uses_rowid: tc.uses_rowid,
                                    pk_values: pk_vals,
                                    values: if opts.granularity == MergeGranularity::Column {
                                        merged
                                    } else {
                                        after_vals
                                    },
                                });
                                "branch_wins"
                            }
                        };
                        conflicts.push(MergeConflict {
                            table: tc.table.clone(),
                            kind: if opts.granularity == MergeGranularity::Column {
                                "column_update_update"
                            } else {
                                "update_update"
                            }
                            .into(),
                            pk: Some(pk_map),
                            conflict_key: Some(ckey),
                            conflicting_columns: conflicting_cols,
                            base_row: Some(upd.before.clone()),
                            target_row: Some(row_to_json_map(&tc.columns, t_vals)),
                            branch_row: Some(upd.after.clone()),
                            detail: None,
                            resolution: resolution.into(),
                        });
                    }
                }
                None => {
                    // Target deleted a row that this changeset wants to update!
                    let pk_map = pk_to_json_map(&tc.pk_columns, &pk_vals);
                    let ckey = make_conflict_key(&tc.table, &pk_map);
                    let pol = opts.effective_policy(&ckey);
                    let resolution = match pol {
                        MergeConflictPolicy::Fail => {
                            has_unresolved_conflict = true;
                            "unresolved"
                        }
                        MergeConflictPolicy::TargetWins => "target_wins",
                        MergeConflictPolicy::BranchWins => {
                            rows_inserted += 1;
                            ops.push(MergeRowOp::Insert {
                                table: tc.table.clone(),
                                columns: tc.columns.clone(),
                                uses_rowid: tc.uses_rowid,
                                rowid: if tc.uses_rowid { pk_vals.first().cloned() } else { None },
                                values: after_vals,
                            });
                            "branch_wins"
                        }
                    };
                    conflicts.push(MergeConflict {
                        table: tc.table.clone(),
                        kind: "delete_update".into(),
                        pk: Some(pk_map),
                        conflict_key: Some(ckey),
                        conflicting_columns: Vec::new(),
                        base_row: Some(upd.before.clone()),
                        target_row: None,
                        branch_row: Some(upd.after.clone()),
                        detail: None,
                        resolution: resolution.into(),
                    });
                }
            }
        }

        // 3. Deletes
        let mut new_rows = None;
        for del in &tc.deletes {
            let (pk_vals, before_vals) = extract_row(del)?;
            let existing = t_snap.and_then(|s| s.rows.get(&pk_vals));
            let whole = there.and_then(|t| Some((t, t.rows.get(&pk_vals)?)));
            let would_go = whole.map(|(t, row)| later.would_go(t, row)).unwrap_or_default();
            match existing {
                None => {} // Already deleted -> convergent no-op.
                Some(t_vals) if t_vals == &before_vals && would_go.columns.is_empty() => {
                    rows_deleted += 1;
                    ops.push(MergeRowOp::Delete {
                        table: tc.table.clone(),
                        pk_columns: tc.pk_columns.clone(),
                        uses_rowid: tc.uses_rowid,
                        pk_values: pk_vals,
                    });
                }
                Some(t_vals) => {
                    // Target modified the row since base -> update_delete conflict!
                    let pk_map = pk_to_json_map(&tc.pk_columns, &pk_vals);
                    let ckey = make_conflict_key(&tc.table, &pk_map);
                    let pol = opts.effective_policy(&ckey);
                    let resolution = match pol {
                        MergeConflictPolicy::Fail => {
                            has_unresolved_conflict = true;
                            "unresolved"
                        }
                        MergeConflictPolicy::TargetWins => "target_wins",
                        MergeConflictPolicy::BranchWins => {
                            rows_deleted += 1;
                            ops.push(MergeRowOp::Delete {
                                table: tc.table.clone(),
                                pk_columns: tc.pk_columns.clone(),
                                uses_rowid: tc.uses_rowid,
                                pk_values: pk_vals,
                            });
                            "branch_wins"
                        }
                    };
                    let mut detail = None;
                    if !would_go.columns.is_empty() {
                        let mut say = would_go.why;
                        if pol == MergeConflictPolicy::Fail {
                            if new_rows.is_none() {
                                let added = tc.inserts.iter().map(|ins| Ok(extract_row(ins)?.1)).collect::<Result<Vec<_>, VfsError>>()?;
                                new_rows = Some(NewRows::new(target_conn, &tc.table, &tc.columns, added.iter())?);
                            }
                            say.push_str(&new_rows.as_ref().map(|new| new.ways_out(t_vals, ". To delete it all the same,", "")).unwrap_or_default());
                        }
                        detail = Some(say);
                    }
                    conflicts.push(MergeConflict {
                        table: tc.table.clone(),
                        kind: "update_delete".into(),
                        pk: Some(pk_map),
                        conflict_key: Some(ckey),
                        conflicting_columns: would_go.columns,
                        base_row: Some(del.clone()),
                        target_row: whole.map(|(t, row)| row_to_json_map(&t.columns, row)),
                        branch_row: None,
                        detail,
                        resolution: resolution.into(),
                    });
                }
            }
        }
    }

    // A table that the change has made goes with everything in it. So this plan has to delete each row in it itself.
    for table in tables_to_drop.iter().filter(|t| old.is_some() && target_snaps.contains_key(*t)) {
        let all: i64 = target_conn.query_row(&format!("SELECT count(*) FROM {}", quote_sql_ident(table)), [], |r| r.get(0))?;
        let goes = ops.iter().filter(|op| matches!(op, MergeRowOp::Delete { table: t, .. } if t == table)).count() as i64;
        // The others have a conflict of their own already, or the whole table has one.
        if conflicts.iter().any(|c| &c.table == table && c.pk.is_none()) {
            continue;
        }
        let with = |resolution: &str| conflicts.iter().filter(|c| &c.table == table && c.pk.is_some() && c.resolution == resolution).count() as i64;
        let (stay, more) = (with("target_wins"), (all - goes - with("unresolved") - with("target_wins")).max(0));
        let why = match (stay, more) {
            (0, 0) => continue,
            (0, _) => format!("it has {more} more row(s) now than the change knows. They would be gone with the table. Nothing was changed. If they may go, delete them and run this again"),
            (_, 0) => format!("{stay} row(s) in it stay with target-wins, so the table can't go. Nothing was changed. If they may go, choose branch-wins for them"),
            _ => format!("{stay} row(s) in it stay with target-wins, and it has {more} more than the change knows. So the table can't go. Nothing was changed"),
        };
        has_schema_conflict = true;
        has_unresolved_conflict = true;
        conflicts.push(not_mergeable(table, format!("the change has made the table '{table}', and {why}")));
    }
    tables_to_drop.retain(|table| !conflicts.iter().any(|c| &c.table == table && c.pk.is_none()));

    let goes_along = old.and_then(|old| goes_along(target_conn, old, &tables_to_drop, &tables_to_create).ok()).unwrap_or_default();

    Ok(LogicalMergePlan {
        tables_to_create,
        indexes_to_create,
        tables_to_drop,
        ops,
        schema_parts: Vec::new(),
        sequences: Vec::new(),
        higher_on_target: Vec::new(),
        goes_along,
        conflicts,
        has_schema_conflict,
        has_unresolved_conflict,
        rows_inserted,
        rows_updated,
        rows_deleted,
        columns_merged,
        tables_skipped: 0,
    })
}

// ---------------------------------------------------------------------------
// Kernel-Level SQLite Authorizer & Query Budget Enforcement (RFC §8, §16)
// ---------------------------------------------------------------------------

/// Sandbox mode enforced directly by SQLite's C authorizer callback (`sqlite3_set_authorizer`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteSandboxMode {
    /// Strictly read-only: allows ONLY `SELECT`, `READ`, `FUNCTION`, and safe read-only PRAGMAs
    /// (`table_info`, `table_xinfo`, `index_list`, `index_info`, `foreign_key_list`,
    /// `foreign_key_check`, `integrity_check`, `quick_check`, `page_size`, `page_count`).
    /// Denies ALL writes, DDL, `ATTACH`, `DETACH`, `VACUUM`, `PRAGMA` mutations, and extensions.
    ReadOnly,
    /// Isolated branch execution: allows standard DML/DDL inside the single sandboxed branch file,
    /// while STILL denying `ATTACH`, `DETACH`, unsafe `PRAGMA`s, extension loading, and writes to
    /// internal `sqlite_*` tables.
    IsolatedBranchWrite,
}

fn is_safe_readonly_pragma(name: &str, arg: Option<&str>) -> bool {
    if arg.is_some() {
        // Read-only pragmas that take a table name argument (never a mutating assignment).
        matches!(
            name.to_ascii_lowercase().as_str(),
            "table_info"
                | "table_xinfo"
                | "index_list"
                | "index_info"
                | "index_xinfo"
                | "foreign_key_list"
                | "foreign_key_check"
        )
    } else {
        matches!(
            name.to_ascii_lowercase().as_str(),
            "table_list"
                | "database_list"
                | "foreign_key_check"
                | "integrity_check"
                | "quick_check"
                | "page_size"
                | "page_count"
                | "journal_mode"
                | "foreign_keys"
                | "user_version"
                | "schema_version"
                | "data_version"
        )
    }
}

impl LogicalMergeOptions {
    pub fn effective_policy(&self, key: &str) -> MergeConflictPolicy {
        self.conflict_overrides
            .get(key)
            .copied()
            .unwrap_or(self.policy)
    }
}

/// Fine-grained table access policy enforced directly inside SQLite's C authorizer callback
/// (`sqlite3_set_authorizer`) for P1-05 enterprise authorization.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SqliteTableAccessPolicy {
    /// Optional explicit allowlist of user table names (case-insensitive). When `Some`, any read
    /// or write targeting a user table NOT in this set is denied with `SQLITE_AUTH`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_tables: Option<BTreeSet<String>>,
    /// Explicit denylist of sensitive table names (case-insensitive, e.g. `secrets`, `payroll`).
    /// Denylist ALWAYS takes precedence over `allowed_tables`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub denied_tables: BTreeSet<String>,
}

impl SqliteTableAccessPolicy {
    pub fn permits_table(&self, table_name: &str) -> bool {
        let lower = table_name.to_ascii_lowercase();
        // Allow SQLite metadata catalog lookups (`sqlite_master` / `sqlite_schema`) unless
        // explicitly denied, while blocking denied user tables!
        if self
            .denied_tables
            .iter()
            .any(|d| d.to_ascii_lowercase() == lower)
        {
            return false;
        }
        if lower == "sqlite_master" || lower == "sqlite_schema" || lower == "sqlite_temp_master" {
            return true;
        }
        if let Some(ref allow) = self.allowed_tables {
            return allow.iter().any(|a| a.to_ascii_lowercase() == lower);
        }
        true
    }
}

/// Install a real SQLite C authorizer on `conn` enforcing `mode`.
/// Never relies on SQL string parsing or prompt instructions — SQLite itself rejects disallowed
/// statements at `sqlite3_prepare_v2` time with `SQLITE_AUTH`!
pub fn install_sqlite_authorizer(
    conn: &mut Connection,
    mode: SqliteSandboxMode,
) -> Result<(), VfsError> {
    install_sqlite_authorizer_with_policy(conn, mode, &SqliteTableAccessPolicy::default())
}

/// Install a real SQLite C authorizer on `conn` enforcing both `mode` AND fine-grained
/// [`SqliteTableAccessPolicy`] (`allowed_tables` / `denied_tables`) at `sqlite3_prepare_v2` time!
pub fn install_sqlite_authorizer_with_policy(
    conn: &mut Connection,
    mode: SqliteSandboxMode,
    policy: &SqliteTableAccessPolicy,
) -> Result<(), VfsError> {
    if mode == SqliteSandboxMode::ReadOnly {
        let _ = conn.execute_batch("PRAGMA query_only = ON;");
    }
    let policy = policy.clone();
    conn.authorizer(Some(move |ctx: AuthContext<'_>| -> Authorization {
        match ctx.action {
            AuthAction::Select | AuthAction::Function { .. } => Authorization::Allow,
            AuthAction::Read { table_name, .. } => {
                if policy.permits_table(table_name) {
                    Authorization::Allow
                } else {
                    Authorization::Deny
                }
            }
            AuthAction::Pragma {
                pragma_name,
                pragma_value,
            } => {
                if is_safe_readonly_pragma(pragma_name, pragma_value) {
                    if let Some(tbl) = pragma_value
                        && !policy.permits_table(tbl)
                    {
                        return Authorization::Deny;
                    }
                    Authorization::Allow
                } else {
                    Authorization::Deny
                }
            }
            AuthAction::Attach { .. } | AuthAction::Detach { .. } => Authorization::Deny,
            AuthAction::Transaction { operation } => {
                if mode == SqliteSandboxMode::IsolatedBranchWrite {
                    let _ = operation;
                    Authorization::Allow
                } else {
                    Authorization::Deny
                }
            }
            AuthAction::Savepoint { .. } => {
                if mode == SqliteSandboxMode::IsolatedBranchWrite {
                    Authorization::Allow
                } else {
                    Authorization::Deny
                }
            }
            AuthAction::Insert { table_name }
            | AuthAction::Update { table_name, .. }
            | AuthAction::Delete { table_name } => {
                if mode == SqliteSandboxMode::IsolatedBranchWrite
                    && !table_name.starts_with("sqlite_")
                    && !is_internal_engine_table(table_name)
                    && policy.permits_table(table_name)
                {
                    Authorization::Allow
                } else {
                    Authorization::Deny
                }
            }
            AuthAction::CreateTable { table_name }
            | AuthAction::DropTable { table_name }
            | AuthAction::AlterTable { table_name, .. }
            | AuthAction::CreateIndex { table_name, .. }
            | AuthAction::DropIndex { table_name, .. }
            | AuthAction::CreateTrigger { table_name, .. }
            | AuthAction::DropTrigger { table_name, .. } => {
                if mode == SqliteSandboxMode::IsolatedBranchWrite
                    && !table_name.starts_with("sqlite_")
                    && !is_internal_engine_table(table_name)
                    && policy.permits_table(table_name)
                {
                    Authorization::Allow
                } else {
                    Authorization::Deny
                }
            }
            AuthAction::CreateView { .. }
            | AuthAction::DropView { .. }
            | AuthAction::CreateTempTable { .. }
            | AuthAction::DropTempTable { .. }
            | AuthAction::CreateTempIndex { .. }
            | AuthAction::DropTempIndex { .. }
            | AuthAction::CreateTempView { .. }
            | AuthAction::DropTempView { .. }
            | AuthAction::CreateTempTrigger { .. }
            | AuthAction::DropTempTrigger { .. }
            | AuthAction::Analyze { .. }
            | AuthAction::Reindex { .. } => {
                if mode == SqliteSandboxMode::IsolatedBranchWrite {
                    Authorization::Allow
                } else {
                    Authorization::Deny
                }
            }
            AuthAction::Recursive => Authorization::Allow,
            AuthAction::Unknown { .. } | AuthAction::CreateVtable { .. } | AuthAction::DropVtable { .. } => {
                Authorization::Deny
            }
            _ => Authorization::Deny,
        }
    }))?;
    let _ = Action::SQLITE_INSERT; // keep Action import clean if needed
    Ok(())
}

/// Install a SQLite progress handler that aborts runaway queries once `timeout` elapses,
/// returning a handle whose `AtomicBool` indicates whether the query hit the budget.
pub fn install_query_budget(conn: &mut Connection, timeout: Duration) -> Arc<AtomicBool> {
    let deadline = Instant::now() + timeout;
    let timed_out = Arc::new(AtomicBool::new(false));
    let flag = timed_out.clone();
    let _ = conn.progress_handler(
        5_000,
        Some(move || {
            if Instant::now() >= deadline {
                flag.store(true, Ordering::Relaxed);
                true // interrupt query!
            } else {
                false
            }
        }),
    );
    timed_out
}

#[cfg(all(test, target_os = "linux"))]
thread_local! {
    /// For tests: FIEMAP answers that any two files share all their pages.
    static ALL_SHARED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Where btrfs can leave out pages of a file that was just written, FIEMAP can say that a changed page is still shared. It would be missing in a diff.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_wrong_answer_of_fiemap_hides_no_change() {
        const BTRFS: u32 = 0x9123_683E;
        let dir = std::env::temp_dir().join(format!("fiemap-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (before, after) = (dir.join("before.sqlite3"), dir.join("after.sqlite3"));
        Connection::open(&before)
            .and_then(|c| c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v); INSERT INTO t VALUES (1, zeroblob(9000)), (2, 'old')"))
            .unwrap();
        std::fs::write(&after, std::fs::read(&before).unwrap()).unwrap();
        Connection::open(&after).and_then(|c| c.execute_batch("UPDATE t SET v = 'new' WHERE id = 2")).unwrap();
        let changed = || diff_sqlite_file_pages_with_stats(&before, &after).unwrap();
        let (right, _) = changed();
        assert!(!right.is_empty());

        ALL_SHARED.set(true);
        for (kernel, asked, pages) in [("7.3.7", false, right), ("7.3.8", true, BTreeSet::new())] {
            crate::wip_copy::AS_IF_ON.set(Some((BTRFS, kernel)));
            let (found, stats) = changed();
            assert_eq!((stats.fiemap_used, found), (asked, pages), "{kernel}");
        }
        // On another disk, the same place holds something else.
        use std::os::unix::fs::MetadataExt as _;
        let elsewhere = std::path::Path::new("/dev/shm").join(format!("fiemap-{}", uuid::Uuid::new_v4().simple()));
        std::fs::write(&elsewhere, std::fs::read(&after).unwrap()).unwrap();
        assert_ne!(elsewhere.metadata().unwrap().dev(), before.metadata().unwrap().dev(), "this test needs two disks");
        let (found, stats) = diff_sqlite_file_pages_with_stats(&before, &elsewhere).unwrap();
        std::fs::remove_file(&elsewhere).unwrap();
        assert!(!stats.fiemap_used && !found.is_empty(), "{found:?}");

        ALL_SHARED.set(false);
        crate::wip_copy::AS_IF_ON.set(None);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Rows of a list that somebody has sorted by hand all move on by one. The time only decides when they are taken out, and never whether the
    /// merge gets there. Only if they can't be, because of a trigger or in an overlay, it's refused, and nothing has changed.
    #[test]
    fn only_rows_that_cant_be_taken_out_are_refused_when_the_time_is_up() {
        const NONE_LEFT: Duration = Duration::ZERO;
        const ENOUGH: Duration = Duration::from_secs(3600);
        for (trigger, overlay, limit, merged) in [
            (false, false, NONE_LEFT, true),
            (true, false, NONE_LEFT, false),
            (false, true, NONE_LEFT, false),
            (false, false, ENOUGH, true),
            (true, false, ENOUGH, true),
            (false, true, ENOUGH, true),
        ] {
            let what = format!("trigger {trigger}, overlay {overlay}, limit {limit:?}");
            let [base, target, branch] = [(); 3].map(|()| Connection::open_in_memory().unwrap());
            for c in [&base, &target, &branch] {
                // 101 is a prime number, so each position from 1 to 100 is there once.
                c.execute_batch(
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER UNIQUE);
                     WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 100) INSERT INTO t SELECT i, i * 37 % 101 FROM s;",
                )
                .unwrap();
                if trigger {
                    c.execute_batch("CREATE TRIGGER told AFTER UPDATE ON t BEGIN SELECT 1; END;").unwrap();
                }
            }
            branch.execute_batch("UPDATE t SET position = -position; UPDATE t SET position = 1 - position;").unwrap();
            let list = |c: &Connection| c.query_row("SELECT group_concat(position) FROM (SELECT position FROM t ORDER BY id)", [], |r| r.get::<_, String>(0)).unwrap();
            let before = list(&target);
            let plan = plan_three_way_merge(&base, &target, &branch, &LogicalMergeOptions::default()).unwrap();
            if !overlay {
                only_write_the_plan(&target).unwrap();
            }
            target.execute_batch("BEGIN IMMEDIATE").unwrap();
            let done = apply_merge_plan_within(&target, &plan, &[], limit);
            target.execute_batch(if done.is_ok() { "COMMIT" } else { "ROLLBACK" }).unwrap();
            assert_eq!(done.is_ok(), merged, "{what}: {done:?}");
            assert_eq!(list(&target), if merged { list(&branch) } else { before }, "{what}");
            if let Err(e) = done {
                assert!(e.to_string().contains("Too many rows of 't'"), "{what}: {e}");
            }
        }
    }

    #[test]
    fn column_level_three_way_merge_disjoint_columns_and_per_conflict_overrides_and_invariants() {
        let base = Connection::open_in_memory().unwrap();
        let target = Connection::open_in_memory().unwrap();
        let branch = Connection::open_in_memory().unwrap();
        let seed = "CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT, status TEXT, priority TEXT, budget INT);
                    INSERT INTO tasks VALUES (1, 'Ship v0.8', 'open', 'medium', 100);
                    INSERT INTO tasks VALUES (2, 'Audit GC', 'open', 'low', 50);
                    INSERT INTO tasks VALUES (3, 'Bench', 'open', 'low', 50);";
        for c in [&base, &target, &branch] {
            c.execute_batch(seed).unwrap();
        }

        // Row 1: DISJOINT column edits! Target changes priority -> urgent; Branch changes status -> done.
        target
            .execute("UPDATE tasks SET priority = 'urgent' WHERE id = 1", [])
            .unwrap();
        branch
            .execute("UPDATE tasks SET status = 'done' WHERE id = 1", [])
            .unwrap();

        // Row 2: SAME column conflict on `status`!
        target
            .execute("UPDATE tasks SET status = 'target-done' WHERE id = 2", [])
            .unwrap();
        branch
            .execute("UPDATE tasks SET status = 'branch-review' WHERE id = 2", [])
            .unwrap();

        // Row 3: SAME column conflict on `budget`!
        target
            .execute("UPDATE tasks SET budget = 75 WHERE id = 3", [])
            .unwrap();
        branch
            .execute("UPDATE tasks SET budget = -20 WHERE id = 3", [])
            .unwrap();

        // 1. Default column-level merge with Fail: row 1 merges cleanly (columns_merged == 1), rows 2 & 3 conflict!
        let plan_fail =
            plan_three_way_merge(&base, &target, &branch, &LogicalMergeOptions::default()).unwrap();
        assert!(plan_fail.has_unresolved_conflict);
        assert_eq!(plan_fail.columns_merged, 1);
        assert_eq!(plan_fail.conflicts.len(), 2);
        assert_eq!(plan_fail.conflicts[0].kind, "column_update_update");
        assert_eq!(plan_fail.conflicts[0].conflicting_columns, vec!["status"]);
        assert_eq!(plan_fail.conflicts[1].conflicting_columns, vec!["budget"]);

        // 2. Per-conflict overrides: pick branch-wins for row 2 AND branch-wins for row 3 ->
        //    SQL invariant validator catches negative budget (-20) and ROLLS BACK atomically!
        let mut overrides = BTreeMap::new();
        overrides.insert(
            plan_fail.conflicts[0].conflict_key.clone().unwrap(),
            MergeConflictPolicy::BranchWins,
        );
        overrides.insert(
            plan_fail.conflicts[1].conflict_key.clone().unwrap(),
            MergeConflictPolicy::BranchWins,
        );
        let opts_bad_inv = LogicalMergeOptions {
            policy: MergeConflictPolicy::Fail,
            granularity: MergeGranularity::Column,
            conflict_overrides: overrides.clone(),
            validate_sql: vec![
                "SELECT 'negative budget on task ' || id FROM tasks WHERE budget < 0 LIMIT 1"
                    .into(),
            ],
            ..Default::default()
        };
        let plan_inv = plan_three_way_merge(&base, &target, &branch, &opts_bad_inv).unwrap();
        assert!(!plan_inv.has_unresolved_conflict);
        let err = apply_merge_plan_atomic(&target, &plan_inv, &opts_bad_inv.validate_sql)
            .unwrap_err();
        assert!(err.to_string().contains("negative budget on task 3"));

        // Verify target was rolled back 100% untouched!
        let r1_status: String = target
            .query_row("SELECT status FROM tasks WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(r1_status, "open");

        // 3. Now override row 3 to TargetWins (keeping budget = 75) while row 2 stays BranchWins!
        overrides.insert(
            plan_fail.conflicts[1].conflict_key.clone().unwrap(),
            MergeConflictPolicy::TargetWins,
        );
        let opts_ok = LogicalMergeOptions {
            policy: MergeConflictPolicy::Fail,
            granularity: MergeGranularity::Column,
            conflict_overrides: overrides,
            validate_sql: opts_bad_inv.validate_sql,
            ..Default::default()
        };
        let plan_ok = plan_three_way_merge(&base, &target, &branch, &opts_ok).unwrap();
        assert!(!plan_ok.has_unresolved_conflict);
        apply_merge_plan_atomic(&target, &plan_ok, &opts_ok.validate_sql).unwrap();

        // Row 1 has BOTH target's priority AND branch's status!
        let (p1, s1): (String, String) = target
            .query_row(
                "SELECT priority, status FROM tasks WHERE id = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((p1.as_str(), s1.as_str()), ("urgent", "done"));
        // Row 2 took branch-wins
        let s2: String = target
            .query_row("SELECT status FROM tasks WHERE id = 2", [], |r| r.get(0))
            .unwrap();
        assert_eq!(s2, "branch-review");
        // Row 3 kept target-wins (budget = 75)
        let b3: i64 = target
            .query_row("SELECT budget FROM tasks WHERE id = 3", [], |r| r.get(0))
            .unwrap();
        assert_eq!(b3, 75);
    }

    #[test]
    fn property_sqlval_json_roundtrip_is_lossless_and_total_order_holds() {
        let samples = vec![
            SqlVal::Null,
            SqlVal::Integer(0),
            SqlVal::Integer(1),
            SqlVal::Integer(-1),
            SqlVal::Integer(i64::MIN),
            SqlVal::Integer(i64::MAX),
            SqlVal::Real(0.0),
            SqlVal::Real(-0.0),
            SqlVal::Real(1.0),
            SqlVal::Real(-42.125),
            SqlVal::Real(f64::MIN_POSITIVE),
            SqlVal::Real(f64::MAX),
            SqlVal::Real(f64::INFINITY),
            SqlVal::Real(f64::NEG_INFINITY),
            SqlVal::Text(String::new()),
            SqlVal::Text("hello".into()),
            SqlVal::Text("{\"$blob_b64\":\"AAAA\"}".into()),
            SqlVal::Text("{\"$real_bits\":0}".into()),
            SqlVal::Text("line1\nline2\0nul".into()),
            SqlVal::Blob(vec![]),
            SqlVal::Blob(vec![0, 1, 2, 0xFE, 0xFF]),
        ];

        for v in &samples {
            // Direct JSON value round-trip
            let jv = v.to_json();
            let back = SqlVal::from_json(&jv).unwrap();
            assert_eq!(&back, v, "direct JSON round-trip failed for {v:?} -> {jv:?} -> {back:?}");

            // Serialized JSON string round-trip (as persisted in catalog / .lbcs)
            let wire = serde_json::to_string(&jv).unwrap();
            let reparsed: serde_json::Value = serde_json::from_str(&wire).unwrap();
            let back2 = SqlVal::from_json(&reparsed).unwrap();
            assert_eq!(&back2, v, "wire JSON round-trip failed for {v:?} -> {wire} -> {back2:?}");
        }

        // Verify antisymmetry & transitivity of Ord on SqlVal
        for a in &samples {
            assert_eq!(a.cmp(a), std::cmp::Ordering::Equal);
            for b in &samples {
                assert_eq!(a.cmp(b), b.cmp(a).reverse());
                for c in &samples {
                    if a <= b && b <= c {
                        assert!(a <= c);
                    }
                }
            }
        }
    }
}
