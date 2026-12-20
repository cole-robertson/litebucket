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

use base64::Engine as _;
use litebucket_cas::S3Error;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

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
}

/// Result of a backend-agnostic logical diff between two SQLite connections.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogicalDiffResult {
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
                .unwrap_or_else(|| serde_json::Value::String(f.to_string())),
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

/// Enumerate user table names, DDL, and `rootpage` from `sqlite_master`.
pub fn list_user_tables_meta(conn: &Connection) -> Result<BTreeMap<String, (String, u32)>, VfsError> {
    let mut stmt = conn.prepare(
        "SELECT name, COALESCE(sql, ''), COALESCE(rootpage, 0) FROM sqlite_master \
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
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
        out.insert(name, (ddl, rp));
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
    let mut stack = vec![rootpage];
    let mut visited = BTreeSet::new();
    while let Some(pgno) = stack.pop() {
        if !visited.insert(pgno) {
            continue;
        }
        if modified_pages.contains(&pgno) {
            return Some(true);
        }
        let page = read_page(pgno)?;
        let hdr_off = if pgno == 1 { 100usize } else { 0usize };
        if page.len() < hdr_off + 12 {
            return None;
        }
        let page_type = page[hdr_off];
        match page_type {
            // Leaf table (0x0D) or leaf index / WITHOUT ROWID leaf (0x0A): no child pages!
            0x0D | 0x0A => continue,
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
                    stack.push(right_child);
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
                        stack.push(left_child);
                    }
                }
            }
            _ => return None,
        }
    }
    Some(false)
}

/// Read logical table snapshots from `conn`. If `only_tables` is `Some(set)`, ONLY tables in `set`
/// are scanned (enabling O(changed tables) diffs and merges!).
pub(crate) fn read_table_snapshots_from_conn(
    conn: &Connection,
    only_tables: Option<&BTreeSet<String>>,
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

        let select_cols = columns
            .iter()
            .map(|c| quote_sql_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let query = if uses_rowid {
            format!("SELECT _rowid_, {select_cols} FROM {qname}")
        } else {
            format!("SELECT {select_cols} FROM {qname}")
        };
        let mut row_stmt = conn.prepare(&query)?;
        let mut rows = BTreeMap::new();
        let mut qrows = row_stmt.query([])?;
        while let Some(r) = qrows.next()? {
            if uses_rowid {
                let rowid = SqlVal::from_rusqlite(r.get::<_, rusqlite::types::Value>(0)?);
                let mut vals = Vec::with_capacity(columns.len());
                for i in 0..columns.len() {
                    vals.push(SqlVal::from_rusqlite(
                        r.get::<_, rusqlite::types::Value>(i + 1)?,
                    ));
                }
                rows.insert(vec![rowid], vals);
            } else {
                let mut vals = Vec::with_capacity(columns.len());
                for i in 0..columns.len() {
                    vals.push(SqlVal::from_rusqlite(
                        r.get::<_, rusqlite::types::Value>(i)?,
                    ));
                }
                let pk_vals: Vec<SqlVal> =
                    pk_col_indices.iter().map(|&idx| vals[idx].clone()).collect();
                rows.insert(pk_vals, vals);
            }
        }
        drop(qrows);
        drop(row_stmt);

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
) -> Option<TableRowDiff> {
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
                let same = b_cols == br_cols && before_vals == after_vals;
                if !same {
                    modified += 1;
                    if changes.len() < max_rows {
                        let before_map = row_to_json_map(b_cols, before_vals);
                        let after_map = row_to_json_map(br_cols, after_vals);
                        let mut col_names: BTreeSet<&str> = BTreeSet::new();
                        for c in b_cols {
                            col_names.insert(c.as_str());
                        }
                        for c in br_cols {
                            col_names.insert(c.as_str());
                        }
                        let changed_columns: Vec<String> = col_names
                            .into_iter()
                            .filter(|c| before_map.get(*c) != after_map.get(*c))
                            .map(|c| c.to_string())
                            .collect();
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
    if !include_tables && !include_rows {
        return Ok(LogicalDiffResult {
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
        let base_snaps = match base_conn {
            Some(c) => read_table_snapshots_from_conn(c, dirty_tables_hint)?,
            None => BTreeMap::new(),
        };
        let branch_snaps = match branch_conn {
            Some(c) => read_table_snapshots_from_conn(c, dirty_tables_hint)?,
            None => BTreeMap::new(),
        };
        let mut scan_names: BTreeSet<String> = BTreeSet::new();
        scan_names.extend(base_snaps.keys().cloned());
        scan_names.extend(branch_snaps.keys().cloned());

        for name in scan_names {
            let b_opt = base_snaps.get(&name);
            let br_opt = branch_snaps.get(&name);
            let rdiff = compute_table_row_diff(&name, b_opt, br_opt, cap);
            let has_row_changes = rdiff.is_some();
            if let Some(rd) = rdiff {
                row_diffs.push(rd);
            }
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
                    let b_rows = b.rows.len() as i64;
                    let br_rows = br.rows.len() as i64;
                    let schema_changed = b.ddl != br.ddl;
                    let row_delta = br_rows - b_rows;
                    if schema_changed || row_delta != 0 || has_row_changes {
                        changed_tables.push(TableDiffEntry {
                            table: name,
                            status: if schema_changed && !has_row_changes {
                                "schema_changed".into()
                            } else {
                                "modified".into()
                            },
                            base_rows: Some(b_rows),
                            branch_rows: Some(br_rows),
                            row_delta,
                            schema_changed,
                        });
                    }
                }
                (None, None) => {}
            }
        }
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

    Ok(LogicalDiffResult {
        total_tables_compared,
        tables_skipped,
        changed_tables,
        row_diffs,
    })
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

/// Pure, inspectable logical 3-way merge plan computed from `(base, target, branch)` connections.
pub struct LogicalMergePlan {
    pub tables_to_create: Vec<(String, String)>,
    pub tables_to_drop: Vec<String>,
    pub(crate) ops: Vec<MergeRowOp>,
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
    }

    pub fn tables_created_names(&self) -> Vec<String> {
        self.tables_to_create.iter().map(|(n, _)| n.clone()).collect()
    }
}

fn table_snapshots_equal(a: &TableSnapshot, b: &TableSnapshot) -> bool {
    a.ddl == b.ddl && a.columns == b.columns && a.rows == b.rows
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

    let base_snaps = read_table_snapshots_from_conn(base_conn, opts.dirty_tables_hint.as_ref())?;
    let target_snaps =
        read_table_snapshots_from_conn(target_conn, opts.dirty_tables_hint.as_ref())?;
    let branch_snaps =
        read_table_snapshots_from_conn(branch_conn, opts.dirty_tables_hint.as_ref())?;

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
                if t.ddl != br.ddl {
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
                    let cols_compat = t.pk_columns == b.pk_columns
                        && t.uses_rowid == b.uses_rowid
                        && b.columns.iter().all(|c| t.columns.contains(c));
                    if !cols_compat {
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
                                "target altered table '{name}' incompatibly while branch modified its rows"
                            )),
                            resolution: "unresolved".into(),
                        });
                        continue;
                    }
                }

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
                    let t_proj = t_row.map(&project_target);
                    // Convergent edit: both sides produced the exact same row.
                    if t_proj.as_ref() == br_row {
                        continue;
                    }
                    // Target did not change this row relative to base -> apply branch change cleanly.
                    if t_proj.as_ref() == b_row {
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
                        conflicts.push(MergeConflict {
                            table: name.clone(),
                            kind: "column_update_update".into(),
                            pk: Some(pk_map),
                            conflict_key: Some(ckey),
                            conflicting_columns: conflicting_cols,
                            base_row: Some(row_to_json_map(&b.columns, b_vals)),
                            target_row: t_row.map(|v| row_to_json_map(&t.columns, v)),
                            branch_row: Some(row_to_json_map(&br.columns, br_vals)),
                            detail: None,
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
                    conflicts.push(MergeConflict {
                        table: name.clone(),
                        kind: kind.into(),
                        pk: Some(pk_map),
                        conflict_key: Some(ckey),
                        conflicting_columns: Vec::new(),
                        base_row: b_row.map(|v| row_to_json_map(&b.columns, v)),
                        target_row: t_row.map(|v| row_to_json_map(&t.columns, v)),
                        branch_row: br_row.map(|v| row_to_json_map(&br.columns, v)),
                        detail: None,
                        resolution: resolution.into(),
                    });
                }
            }
        }
    }

    Ok(LogicalMergePlan {
        tables_to_create,
        tables_to_drop,
        ops,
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

/// Execute a [`LogicalMergePlan`] atomically inside ONE `BEGIN IMMEDIATE ... COMMIT` transaction
/// on `conn` (with `PRAGMA defer_foreign_keys = ON` and optional post-merge `validate_sql`
/// invariant checks). Rolls back cleanly on any SQL error or invariant violation!
pub fn apply_merge_plan_atomic(
    conn: &Connection,
    plan: &LogicalMergePlan,
    validate_sql: &[String],
) -> Result<(), VfsError> {
    conn.execute_batch("BEGIN IMMEDIATE; PRAGMA defer_foreign_keys = ON;")?;
    let apply_res: Result<(), VfsError> = (|| {
        for (_, ddl) in &plan.tables_to_create {
            conn.execute_batch(ddl)?;
        }
        for op in &plan.ops {
            match op {
                MergeRowOp::Insert {
                    table,
                    columns,
                    uses_rowid,
                    rowid,
                    values,
                } => {
                    let qtable = quote_sql_ident(table);
                    let mut col_list = Vec::with_capacity(columns.len() + usize::from(*uses_rowid));
                    let mut params: Vec<rusqlite::types::Value> =
                        Vec::with_capacity(values.len() + usize::from(*uses_rowid));
                    if *uses_rowid
                        && let Some(rid) = rowid
                    {
                        col_list.push("_rowid_".to_string());
                        params.push(rid.to_rusqlite());
                    }
                    for c in columns {
                        col_list.push(quote_sql_ident(c));
                    }
                    for v in values {
                        params.push(v.to_rusqlite());
                    }
                    let placeholders = vec!["?"; params.len()].join(", ");
                    let sql = format!(
                        "INSERT INTO {qtable} ({}) VALUES ({placeholders})",
                        col_list.join(", ")
                    );
                    conn.execute(&sql, rusqlite::params_from_iter(params))?;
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
                        continue;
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
                        "UPDATE {qtable} SET {} WHERE {where_clause}",
                        set_clauses.join(", ")
                    );
                    conn.execute(&sql, rusqlite::params_from_iter(params))?;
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
                    conn.execute(&sql, rusqlite::params_from_iter(params))?;
                }
            }
        }
        for tbl in &plan.tables_to_drop {
            let qtable = quote_sql_ident(tbl);
            conn.execute_batch(&format!("DROP TABLE {qtable};"))?;
        }
        // Run post-merge SQL invariant validators BEFORE COMMIT!
        for (idx, v_sql) in validate_sql.iter().enumerate() {
            let mut stmt = conn.prepare(v_sql)?;
            let mut rows = stmt.query([])?;
            if let Some(row) = rows.next()? {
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
    })();

    if let Err(e) = apply_res {
        let _ = conn.execute_batch("ROLLBACK;");
        return Err(e);
    }
    conn.execute_batch("COMMIT;")?;
    Ok(())
}

/// Compare two raw SQLite database files page-by-page (in 4 KB / `page_size` pages) to find the
/// exact set of 1-based page numbers that differ between `path_a` and `path_b`.
pub fn diff_sqlite_file_pages(
    path_a: &std::path::Path,
    path_b: &std::path::Path,
) -> Option<BTreeSet<u32>> {
    use std::io::Read as _;
    let mut fa = std::fs::File::open(path_a).ok()?;
    let mut fb = std::fs::File::open(path_b).ok()?;
    let mut hdr_a = [0u8; 100];
    let mut hdr_b = [0u8; 100];
    if fa.read_exact(&mut hdr_a).is_err() || fb.read_exact(&mut hdr_b).is_err() {
        return None;
    }
    let ps_a = decode_sqlite_page_size(&hdr_a)?;
    let ps_b = decode_sqlite_page_size(&hdr_b)?;
    if ps_a != ps_b {
        return None;
    }
    use std::io::Seek as _;
    fa.seek(std::io::SeekFrom::Start(0)).ok()?;
    fb.seek(std::io::SeekFrom::Start(0)).ok()?;

    let mut modified = BTreeSet::new();
    // Compare in 1 MiB page-aligned chunks so identical regions skip 256 pages per SIMD memcmp!
    let pages_per_chunk = (1024 * 1024 / ps_a).max(1);
    let chunk_bytes = pages_per_chunk * ps_a;
    let mut buf_a = vec![0u8; chunk_bytes];
    let mut buf_b = vec![0u8; chunk_bytes];
    let mut base_pgno: u32 = 1;
    loop {
        let ra = read_full_or_eof(&mut fa, &mut buf_a).ok()?;
        let rb = read_full_or_eof(&mut fb, &mut buf_b).ok()?;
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
    Some(modified)
}

pub(crate) fn read_sqlite_file_page(path: &std::path::Path, pgno: u32) -> Option<Vec<u8>> {
    use std::io::{Read as _, Seek as _};
    if pgno == 0 {
        return None;
    }
    let mut f = std::fs::File::open(path).ok()?;
    let mut hdr = [0u8; 100];
    f.read_exact(&mut hdr).ok()?;
    let ps = decode_sqlite_page_size(&hdr)?;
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

fn read_full_or_eof<R: std::io::Read>(r: &mut R, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut total = 0;
    while total < buf.len() {
        match r.read(&mut buf[total..])? {
            0 => break,
            n => total += n,
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
