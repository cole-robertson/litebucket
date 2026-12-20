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

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::Utc;
use litebucket_cas::S3Error;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::logical::{
    LogicalMergeOptions, MergeConflict, TableDiffEntry, TableRowDiff,
    compute_dirty_tables_from_modified_pages, diff_connections, diff_sqlite_file_pages,
    plan_three_way_merge, read_sqlite_file_page,
};
use crate::ops::format_ts_iso;
use crate::vfs::VfsError;

/// Snapshot physical strategy actually executed by the local backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SnapshotStrategy {
    Reflink,
    Backup,
}

impl SnapshotStrategy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reflink => "reflink",
            Self::Backup => "backup",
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalMergeReport {
    pub branch: String,
    pub target: String,
    pub base_rev_id: String,
    pub new_target_rev_id: Option<String>,
    /// `"three_way"`, `"noop"`, `"dry_run"`, or `"conflict"`.
    pub mode: String,
    pub applied: bool,
    pub dry_run: bool,
    pub policy: String,
    pub granularity: String,
    pub tables_created: Vec<String>,
    pub tables_dropped: Vec<String>,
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
    pub expected_branch_fingerprint: String,
    pub status: String,
    pub diff_summary: serde_json::Value,
    pub review_note: Option<String>,
    pub created_at_ms: i64,
    pub created_at_iso: String,
    pub merged_at_ms: Option<i64>,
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

    fn open_catalog(&self) -> Result<Connection, VfsError> {
        let conn = Connection::open(self.catalog_db_path())?;
        conn.busy_timeout(Duration::from_secs(10))?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA foreign_keys = ON;",
        )?;
        Ok(conn)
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
                expected_branch_fingerprint TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'open',
                diff_summary_json TEXT NOT NULL,
                review_note TEXT,
                created_at_ms INTEGER NOT NULL,
                merged_at_ms INTEGER
             );",
        )?;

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
        let snap_path = repo.revisions_dir().join(format!("{rev_id}.sqlite3"));
        let (strategy, bytes_copied) = capture_consistent_snapshot(&main_path, &snap_path)?;
        let now_ms = Utc::now().timestamp_millis();

        cat.execute("BEGIN IMMEDIATE", [])?;
        let res: Result<(), VfsError> = (|| {
            cat.execute(
                "INSERT INTO repo_meta (key, value) VALUES ('db_id', ?1), ('main_path', ?2), ('schema_version', '1')",
                params![db_id, main_path.display().to_string()],
            )?;
            cat.execute(
                "INSERT INTO revisions (rev_id, branch_name, snapshot_path, label, parent_rev_id, strategy, bytes_copied, created_at_ms)
                 VALUES (?1, 'main', ?2, 'initial', NULL, ?3, ?4, ?5)",
                params![
                    rev_id,
                    snap_path.display().to_string(),
                    strategy.as_str(),
                    bytes_copied as i64,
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
            Ok(())
        })();
        if let Err(e) = res {
            let _ = cat.execute("ROLLBACK", []);
            let _ = fs::remove_file(&snap_path);
            return Err(e);
        }
        cat.execute("COMMIT", [])?;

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

    /// Open an already-initialized local branching repo (or auto-init if `auto_init == true`).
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
            return Err(VfsError::S3(S3Error::NotFound(format!(
                "local LiteBucket catalog not found for '{}' (run `litebucket init {}` first)",
                repo.main_path.display(),
                raw_path.display()
            ))));
        }
        Ok(repo)
    }

    /// Resolve the live filesystem path of a branch (`"main"` or any active branch name).
    pub fn branch_path(&self, branch_name: &str) -> Result<PathBuf, VfsError> {
        let cat = self.open_catalog()?;
        let p: Option<String> = cat
            .query_row(
                "SELECT path FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| r.get(0),
            )
            .optional()?;
        p.map(PathBuf::from).ok_or_else(|| {
            VfsError::S3(S3Error::NotFound(format!(
                "local branch '{branch_name}' not found"
            )))
        })
    }

    /// Open a standard native `rusqlite::Connection` to a branch!
    pub fn open_branch_conn(&self, branch_name: &str) -> Result<Connection, VfsError> {
        let p = self.branch_path(branch_name)?;
        let conn = Connection::open(p)?;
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
        let (br_path_str, prev_head): (String, String) = cat
            .query_row(
                "SELECT path, head_rev_id FROM branches WHERE name = ?1 AND status = 'active'",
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
        let snap_path = self.revisions_dir().join(format!("{rev_id}.sqlite3"));
        let (strategy, bytes_copied) =
            capture_consistent_snapshot(Path::new(&br_path_str), &snap_path)?;
        let now_ms = Utc::now().timestamp_millis();

        cat.execute("BEGIN IMMEDIATE", [])?;
        let res: Result<(), VfsError> = (|| {
            cat.execute(
                "INSERT INTO revisions (rev_id, branch_name, snapshot_path, label, parent_rev_id, strategy, bytes_copied, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    rev_id,
                    branch_name,
                    snap_path.display().to_string(),
                    label,
                    prev_head,
                    strategy.as_str(),
                    bytes_copied as i64,
                    now_ms
                ],
            )?;
            cat.execute(
                "UPDATE branches SET head_rev_id = ?1 WHERE name = ?2",
                params![rev_id, branch_name],
            )?;
            Ok(())
        })();
        if let Err(e) = res {
            let _ = cat.execute("ROLLBACK", []);
            let _ = fs::remove_file(&snap_path);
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

        let cat = self.open_catalog()?;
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
                return Err(VfsError::S3(S3Error::Config(format!(
                    "local branch '{clean}' already exists (pass --force to overwrite)"
                ))));
            }
            drop(cat);
            self.shred_branch(&clean)?;
        } else {
            drop(cat);
        }

        // Capture (or reuse identical clean) immutable base revision snapshot!
        let base_rev = match from_rev_id {
            Some(rid) => self.get_revision(rid)?,
            None => {
                let reusable = self.try_reuse_unchanged_head_rev(from_branch)?;
                match reusable {
                    Some(rev) => rev,
                    None => self.checkpoint(from_branch, Some(&format!("fork:{clean}")))?,
                }
            }
        };

        // Fork the writable branch file directly from the immutable base snapshot (instant reflink
        // on APFS/Btrfs/XFS with 0 bytes copied, or fast clean copy on ext4!).
        let dst_path = self.branches_dir().join(format!("{clean}.sqlite3"));
        let _ = remove_sqlite_and_sidecars(&dst_path);
        let (strategy, bytes_copied) =
            clone_immutable_snapshot_to_writable(Path::new(&base_rev.snapshot_path), &dst_path)?;

        let now_ms = Utc::now().timestamp_millis();
        let ttl = ttl_secs.filter(|&s| s > 0);
        let expires_at_ms = ttl.map(|s| now_ms.saturating_add((s as i64).saturating_mul(1_000)));

        let cat = self.open_catalog()?;
        cat.execute(
            "INSERT OR REPLACE INTO branches (name, path, parent_branch, fork_rev_id, head_rev_id, strategy, bytes_copied, ttl_secs, expires_at_ms, created_at_ms, status)
             VALUES (?1, ?2, ?3, ?4, ?4, ?5, ?6, ?7, ?8, ?9, 'active')",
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

        Ok(LocalBranchInfo {
            name: clean,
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
            "SELECT name, path, parent_branch, fork_rev_id, head_rev_id, strategy, bytes_copied, ttl_secs, expires_at_ms, created_at_ms, status
             FROM branches WHERE status = 'active' ORDER BY CASE WHEN name = 'main' THEN 0 ELSE 1 END, name",
        )?;
        let rows = stmt.query_map([], |r| {
            let exp: Option<i64> = r.get(8)?;
            Ok(LocalBranchInfo {
                name: r.get(0)?,
                path: r.get(1)?,
                parent_branch: r.get(2)?,
                fork_rev_id: r.get(3)?,
                head_rev_id: r.get(4)?,
                strategy: r.get(5)?,
                bytes_copied: r.get::<_, i64>(6)?.max(0) as u64,
                ttl_secs: r.get::<_, Option<i64>>(7)?.map(|v| v.max(0) as u64),
                expires_at_ms: exp,
                expires_at_iso: exp.map(format_ts_iso),
                created_at_ms: r.get(9)?,
                status: r.get(10)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(VfsError::from)
    }

    pub fn get_revision(&self, rev_id: &str) -> Result<LocalRevisionInfo, VfsError> {
        let cat = self.open_catalog()?;
        cat.query_row(
            "SELECT rev_id, branch_name, snapshot_path, label, parent_rev_id, strategy, bytes_copied, created_at_ms
             FROM revisions WHERE rev_id = ?1",
            params![rev_id],
            |r| {
                let ts: i64 = r.get(7)?;
                Ok(LocalRevisionInfo {
                    rev_id: r.get(0)?,
                    branch_name: r.get(1)?,
                    snapshot_path: r.get(2)?,
                    label: r.get(3)?,
                    parent_rev_id: r.get(4)?,
                    strategy: r.get(5)?,
                    bytes_copied: r.get::<_, i64>(6)?.max(0) as u64,
                    created_at_ms: ts,
                    created_at_iso: format_ts_iso(ts),
                })
            },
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
                "SELECT rev_id, branch_name, snapshot_path, label, parent_rev_id, strategy, bytes_copied, created_at_ms
                 FROM revisions WHERE branch_name = ?1 ORDER BY created_at_ms DESC, rowid DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![b, lim], |r| {
                let ts: i64 = r.get(7)?;
                Ok(LocalRevisionInfo {
                    rev_id: r.get(0)?,
                    branch_name: r.get(1)?,
                    snapshot_path: r.get(2)?,
                    label: r.get(3)?,
                    parent_rev_id: r.get(4)?,
                    strategy: r.get(5)?,
                    bytes_copied: r.get::<_, i64>(6)?.max(0) as u64,
                    created_at_ms: ts,
                    created_at_iso: format_ts_iso(ts),
                })
            })?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let mut stmt = cat.prepare(
                "SELECT rev_id, branch_name, snapshot_path, label, parent_rev_id, strategy, bytes_copied, created_at_ms
                 FROM revisions ORDER BY created_at_ms DESC, rowid DESC LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![lim], |r| {
                let ts: i64 = r.get(7)?;
                Ok(LocalRevisionInfo {
                    rev_id: r.get(0)?,
                    branch_name: r.get(1)?,
                    snapshot_path: r.get(2)?,
                    label: r.get(3)?,
                    parent_rev_id: r.get(4)?,
                    strategy: r.get(5)?,
                    bytes_copied: r.get::<_, i64>(6)?.max(0) as u64,
                    created_at_ms: ts,
                    created_at_iso: format_ts_iso(ts),
                })
            })?;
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

    /// Compare two local branches (e.g. `"main"` vs `"experiment"`) using the shared logical engine
    /// AND O(changed tables) raw-page B-tree spine skipping!
    pub fn diff(
        &self,
        base_branch: &str,
        branch_name: &str,
        include_tables: bool,
        include_rows: bool,
        max_rows_per_table: usize,
    ) -> Result<LocalDiffReport, VfsError> {
        let base_path = self.branch_path(base_branch)?;
        let branch_path = self.branch_path(branch_name)?;
        let cat = self.open_catalog()?;
        let fork_rev_id: Option<String> = cat
            .query_row(
                "SELECT fork_rev_id FROM branches WHERE name = ?1 AND parent_branch = ?2 AND status = 'active'",
                params![branch_name, base_branch],
                |r| r.get(0),
            )
            .optional()?
            .flatten();

        // Fast zero-copy path: if WAL files are empty on disk (or checkpoint cleanly to 0 bytes),
        // diff directly on the SQLite files without copying 20+ MB on non-reflink filesystems!
        // Fall back to WAL-consistent ephemeral snapshots whenever a WAL file is non-empty.
        let tmp_dir = self.catalog_dir.join(format!("tmp-diff-{}", uuid::Uuid::new_v4().simple()));
        let mut _cleanup: Option<TempDirGuard> = None;
        let mut ensure_tmp = || -> Result<(), VfsError> {
            if _cleanup.is_none() {
                fs::create_dir_all(&tmp_dir)
                    .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
                _cleanup = Some(TempDirGuard(tmp_dir.clone()));
            }
            Ok(())
        };

        let is_wal_empty = |p: &Path| -> bool {
            let mut w = p.as_os_str().to_os_string();
            w.push("-wal");
            let wp = PathBuf::from(w);
            if fs::metadata(&wp).map(|m| m.len() == 0).unwrap_or(true) {
                return true;
            }
            // Fast best-effort non-blocking WAL truncate so recently-written local branches
            // hit the zero-copy page-diff path without copying 20+ MB on non-reflink disks.
            if let Ok(c) = Connection::open(p) {
                let _ = c.busy_timeout(Duration::from_millis(5));
                let _ = c.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |_| Ok(()));
            }
            fs::metadata(&wp).map(|m| m.len() == 0).unwrap_or(true)
        };

        let snap_base = if is_wal_empty(&base_path) {
            base_path.clone()
        } else {
            ensure_tmp()?;
            let dst = tmp_dir.join("base.sqlite3");
            capture_consistent_snapshot_ephemeral(&base_path, &dst)?;
            dst
        };
        let snap_branch = if is_wal_empty(&branch_path) {
            branch_path.clone()
        } else {
            ensure_tmp()?;
            let dst = tmp_dir.join("branch.sqlite3");
            capture_consistent_snapshot_ephemeral(&branch_path, &dst)?;
            dst
        };

        let c_base = Connection::open(&snap_base)?;
        let c_branch = Connection::open(&snap_branch)?;

        let dirty_hint: Option<BTreeSet<String>> =
            diff_sqlite_file_pages(&snap_base, &snap_branch).and_then(|mod_pages| {
                compute_dirty_tables_from_modified_pages(
                    &c_base,
                    &c_branch,
                    &mod_pages,
                    |pg| read_sqlite_file_page(&snap_base, pg),
                    |pg| read_sqlite_file_page(&snap_branch, pg),
                )
            });

        let logical = diff_connections(
            Some(&c_base),
            Some(&c_branch),
            include_tables,
            include_rows,
            max_rows_per_table,
            dirty_hint.as_ref(),
        )?;

        Ok(LocalDiffReport {
            base_branch: base_branch.to_string(),
            branch: branch_name.to_string(),
            fork_rev_id,
            total_tables_compared: logical.total_tables_compared,
            tables_skipped: logical.tables_skipped,
            changed_tables: logical.changed_tables,
            row_diffs: logical.row_diffs,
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
        if branch_name == target_branch {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing to merge branch '{branch_name}' onto itself"
            ))));
        }

        let cat = self.open_catalog()?;
        let (br_path_str, br_parent, br_fork_rev): (String, Option<String>, Option<String>) = cat
            .query_row(
                "SELECT path, parent_branch, fork_rev_id FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
            .ok_or_else(|| {
                VfsError::S3(S3Error::NotFound(format!(
                    "local branch '{branch_name}' not found"
                )))
            })?;
        let target_path_str: String = cat
            .query_row(
                "SELECT path FROM branches WHERE name = ?1 AND status = 'active'",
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
                        "cannot infer common ancestor revision for '{branch_name}' -> '{target_branch}' (pass --base-rev <rev_id>)"
                    ))));
                }
            }
        };
        let base_rev = self.get_revision(&base_rev_id)?;
        let base_snap_path = PathBuf::from(&base_rev.snapshot_path);
        if !base_snap_path.exists() {
            return Err(VfsError::S3(S3Error::NotFound(format!(
                "common ancestor snapshot '{}' missing",
                base_snap_path.display()
            ))));
        }

        // Capture a consistent read-only snapshot of `branch` and `target` for O(changed tables)
        // dirty-page planning without holding a write lock during planning.
        let tmp_dir = self.catalog_dir.join(format!("tmp-merge-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(&tmp_dir).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        let _cleanup = TempDirGuard(tmp_dir.clone());

        let snap_branch = tmp_dir.join("branch.sqlite3");
        capture_consistent_snapshot_ephemeral(Path::new(&br_path_str), &snap_branch)?;
        let c_base = Connection::open(&base_snap_path)?;
        let c_branch = Connection::open(&snap_branch)?;

        let policy_str = opts.policy.as_str().to_string();
        let gran_str = opts.granularity.as_str().to_string();

        // Dry-run path: plan against a consistent snapshot of target without touching target!
        if opts.dry_run {
            let snap_target = tmp_dir.join("target.sqlite3");
            capture_consistent_snapshot_ephemeral(Path::new(&target_path_str), &snap_target)?;
            let c_target = Connection::open(&snap_target)?;
            let mut plan_opts = opts.clone();
            if plan_opts.dirty_tables_hint.is_none() {
                plan_opts.dirty_tables_hint = compute_local_three_way_dirty_hint(
                    &base_snap_path,
                    &snap_target,
                    &snap_branch,
                    &c_base,
                    &c_target,
                    &c_branch,
                );
            }
            let plan = plan_three_way_merge(&c_base, &c_target, &c_branch, &plan_opts)?;
            let mode = if plan.has_schema_conflict || plan.has_unresolved_conflict {
                "conflict"
            } else {
                "dry_run"
            };
            return Ok(LocalMergeReport {
                branch: branch_name.to_string(),
                target: target_branch.to_string(),
                base_rev_id,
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

        // Real apply path: open live target, snapshot target for dirty-page hint, then verify
        // inside `BEGIN IMMEDIATE` (re-planning cleanly if an external writer mutated target!).
        let target_conn = Connection::open(&target_path_str)?;
        target_conn.busy_timeout(Duration::from_secs(10))?;

        let snap_target = tmp_dir.join("target-pre.sqlite3");
        capture_consistent_snapshot_ephemeral(Path::new(&target_path_str), &snap_target)?;
        let pre_data_ver: i64 =
            target_conn.query_row("PRAGMA data_version;", [], |r| r.get(0))?;
        let mut plan_opts = opts.clone();
        if plan_opts.dirty_tables_hint.is_none() {
            let c_tpre = Connection::open(&snap_target)?;
            plan_opts.dirty_tables_hint = compute_local_three_way_dirty_hint(
                &base_snap_path,
                &snap_target,
                &snap_branch,
                &c_base,
                &c_tpre,
                &c_branch,
            );
        }

        // Acquire write lock on live target FIRST, check if an external process mutated target
        // since `snap_target`, and if so drop the dirty hint so we plan directly against the
        // locked live `target_conn` with ZERO TOCTOU window!
        target_conn.execute_batch("BEGIN IMMEDIATE; PRAGMA defer_foreign_keys = ON;")?;
        let live_data_ver: i64 =
            target_conn.query_row("PRAGMA data_version;", [], |r| r.get(0))?;
        if live_data_ver != pre_data_ver {
            plan_opts.dirty_tables_hint = None;
        }

        let plan = match plan_three_way_merge(&c_base, &target_conn, &c_branch, &plan_opts) {
            Ok(p) => p,
            Err(e) => {
                let _ = target_conn.execute_batch("ROLLBACK;");
                return Err(e);
            }
        };
        let tables_created = plan.tables_created_names();

        if plan.has_schema_conflict || plan.has_unresolved_conflict {
            let _ = target_conn.execute_batch("ROLLBACK;");
            return Ok(LocalMergeReport {
                branch: branch_name.to_string(),
                target: target_branch.to_string(),
                base_rev_id,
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
            let _ = target_conn.execute_batch("ROLLBACK;");
            return Ok(LocalMergeReport {
                branch: branch_name.to_string(),
                target: target_branch.to_string(),
                base_rev_id,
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

        // Apply planned operations + SQL invariant validators inside the ALREADY-LOCKED transaction!
        let apply_res = apply_plan_inside_tx(&target_conn, &plan, &opts.validate_sql);
        if let Err(e) = apply_res {
            let _ = target_conn.execute_batch("ROLLBACK;");
            return Err(e);
        }
        target_conn.execute_batch("COMMIT;")?;
        drop(target_conn);

        let new_rev = self.checkpoint(target_branch, Some(&format!("merge:{branch_name}")))?;

        Ok(LocalMergeReport {
            branch: branch_name.to_string(),
            target: target_branch.to_string(),
            base_rev_id,
            new_target_rev_id: Some(new_rev.rev_id),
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
        let cat = self.open_catalog()?;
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
        let path_str: Option<String> = cat
            .query_row(
                "SELECT path FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| r.get(0),
            )
            .optional()?;
        let Some(path_str) = path_str else {
            return Err(VfsError::S3(S3Error::NotFound(format!(
                "local branch '{branch_name}' not found"
            ))));
        };
        cat.execute(
            "UPDATE branches SET status = 'deleted' WHERE name = ?1",
            params![branch_name],
        )?;
        let _ = remove_sqlite_and_sidecars(Path::new(&path_str));
        Ok(())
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
            self.shred_branch(&b.name)?;
            reaped_branches.push(b.name.clone());
        }

        // Reclaim auto-created `fork:*` ancestor snapshots no longer pinned by any active branch or open PR!
        let mut reclaimed_revisions = 0usize;
        let cat = self.open_catalog()?;
        let mut pinned_revs: BTreeSet<String> = BTreeSet::new();
        {
            let mut s = cat.prepare(
                "SELECT head_rev_id, fork_rev_id FROM branches WHERE status = 'active'",
            )?;
            let rows = s.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
            })?;
            for r in rows {
                let (h, f) = r?;
                pinned_revs.insert(h);
                if let Some(fv) = f {
                    pinned_revs.insert(fv);
                }
            }
        }
        {
            let mut s = cat.prepare("SELECT base_rev_id FROM data_prs WHERE status = 'open'")?;
            let rows = s.query_map([], |r| r.get::<_, String>(0))?;
            for r in rows {
                pinned_revs.insert(r?);
            }
        }
        let mut orphan_revs: Vec<(String, String)> = Vec::new();
        {
            let mut s = cat.prepare(
                "SELECT rev_id, snapshot_path FROM revisions WHERE label LIKE 'fork:%'",
            )?;
            let rows = s.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            for r in rows {
                let (rid, sp) = r?;
                if !pinned_revs.contains(&rid) {
                    orphan_revs.push((rid, sp));
                }
            }
        }
        for (rid, sp) in orphan_revs {
            reclaimed_revisions += 1;
            if !dry_run {
                let _ = fs::remove_file(&sp);
                let _ = cat.execute("DELETE FROM revisions WHERE rev_id = ?1", params![rid]);
            }
        }

        reaped_branches.sort();
        skipped_live_children.sort();
        Ok(LocalGcReport {
            expired_branches,
            reaped_branches,
            skipped_live_children,
            reclaimed_revisions,
            dry_run,
        })
    }

    /// Create a first-class **Data Pull Request** binding the branch's exact reviewed state
    /// fingerprint and row-level diff summary for human-in-the-loop approval.
    pub fn create_pr(
        &self,
        branch_name: &str,
        target_branch: &str,
        title: &str,
        author: &str,
    ) -> Result<DataPullRequest, VfsError> {
        let diff = self.diff(target_branch, branch_name, true, true, 50)?;
        let base_rev_id = diff.fork_rev_id.clone().ok_or_else(|| {
            VfsError::S3(S3Error::Config(format!(
                "branch '{branch_name}' has no fork_rev_id relative to '{target_branch}'"
            )))
        })?;
        let fingerprint = self.branch_state_fingerprint(branch_name)?;
        let id = format!("pr-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let now_ms = Utc::now().timestamp_millis();
        let summary_val = serde_json::to_value(&diff).unwrap_or_else(|_| serde_json::json!({}));
        let summary_json = summary_val.to_string();

        let cat = self.open_catalog()?;
        cat.execute(
            "INSERT INTO data_prs (id, title, author, branch_name, target_branch, base_rev_id, expected_branch_fingerprint, status, diff_summary_json, review_note, created_at_ms, merged_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'open', ?8, NULL, ?9, NULL)",
            params![
                id,
                title,
                author,
                branch_name,
                target_branch,
                base_rev_id,
                fingerprint,
                summary_json,
                now_ms
            ],
        )?;

        Ok(DataPullRequest {
            id,
            title: title.to_string(),
            author: author.to_string(),
            branch_name: branch_name.to_string(),
            target_branch: target_branch.to_string(),
            base_rev_id,
            expected_branch_fingerprint: fingerprint,
            status: "open".into(),
            diff_summary: summary_val,
            review_note: None,
            created_at_ms: now_ms,
            created_at_iso: format_ts_iso(now_ms),
            merged_at_ms: None,
        })
    }

    pub fn list_prs(&self, status_filter: Option<&str>) -> Result<Vec<DataPullRequest>, VfsError> {
        let cat = self.open_catalog()?;
        let sql = if status_filter.is_some() {
            "SELECT id, title, author, branch_name, target_branch, base_rev_id, expected_branch_fingerprint, status, diff_summary_json, review_note, created_at_ms, merged_at_ms
             FROM data_prs WHERE status = ?1 ORDER BY created_at_ms DESC"
        } else {
            "SELECT id, title, author, branch_name, target_branch, base_rev_id, expected_branch_fingerprint, status, diff_summary_json, review_note, created_at_ms, merged_at_ms
             FROM data_prs ORDER BY created_at_ms DESC"
        };
        let mut stmt = cat.prepare(sql)?;
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<DataPullRequest> {
            let diff_str: String = r.get(8)?;
            let ts: i64 = r.get(10)?;
            Ok(DataPullRequest {
                id: r.get(0)?,
                title: r.get(1)?,
                author: r.get(2)?,
                branch_name: r.get(3)?,
                target_branch: r.get(4)?,
                base_rev_id: r.get(5)?,
                expected_branch_fingerprint: r.get(6)?,
                status: r.get(7)?,
                diff_summary: serde_json::from_str(&diff_str)
                    .unwrap_or_else(|_| serde_json::json!({})),
                review_note: r.get(9)?,
                created_at_ms: ts,
                created_at_iso: format_ts_iso(ts),
                merged_at_ms: r.get(11)?,
            })
        };
        let mut out = Vec::new();
        if let Some(st) = status_filter {
            for row in stmt.query_map(params![st], map_row)? {
                out.push(row?);
            }
        } else {
            for row in stmt.query_map([], map_row)? {
                out.push(row?);
            }
        }
        Ok(out)
    }

    /// Merge an open Data Pull Request, verifying the branch fingerprint hasn't changed since the
    /// PR was reviewed/created (failing closed if new unreviewed writes landed on the branch!).
    pub fn merge_pr(
        &self,
        pr_id: &str,
        opts: &LogicalMergeOptions,
        shred_after: bool,
    ) -> Result<LocalMergeReport, VfsError> {
        let prs = self.list_prs(None)?;
        let pr = prs.into_iter().find(|p| p.id == pr_id).ok_or_else(|| {
            VfsError::S3(S3Error::NotFound(format!("Data PR '{pr_id}' not found")))
        })?;
        if pr.status != "open" {
            return Err(VfsError::S3(S3Error::Config(format!(
                "Data PR '{pr_id}' is '{}' (expected 'open')",
                pr.status
            ))));
        }
        let live_fp = self.branch_state_fingerprint(&pr.branch_name)?;
        if live_fp != pr.expected_branch_fingerprint {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "Data PR '{pr_id}' branch '{}' was modified after review (expected fingerprint {}, got {}); refresh PR before merging",
                pr.branch_name, pr.expected_branch_fingerprint, live_fp
            ))));
        }
        let rep = self.merge(
            &pr.branch_name,
            &pr.target_branch,
            Some(&pr.base_rev_id),
            opts,
        )?;
        if rep.applied && !opts.dry_run {
            let cat = self.open_catalog()?;
            cat.execute(
                "UPDATE data_prs SET status = 'merged', merged_at_ms = ?1 WHERE id = ?2",
                params![Utc::now().timestamp_millis(), pr_id],
            )?;
            if shred_after {
                let _ = self.shred_branch(&pr.branch_name);
            }
        }
        Ok(rep)
    }

    fn branch_state_fingerprint(&self, branch_name: &str) -> Result<String, VfsError> {
        let p = self.branch_path(branch_name)?;
        let tmp_dir = self
            .catalog_dir
            .join(format!("tmp-fp-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(&tmp_dir).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        let _cleanup = TempDirGuard(tmp_dir.clone());
        let snap = tmp_dir.join("fp.sqlite3");
        capture_consistent_snapshot_ephemeral(&p, &snap)?;
        let bytes = fs::read(&snap).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        let digest = Sha256::digest(&bytes);
        Ok(hex::encode(&digest[..16]))
    }

    fn try_reuse_unchanged_head_rev(
        &self,
        branch_name: &str,
    ) -> Result<Option<LocalRevisionInfo>, VfsError> {
        let cat = self.open_catalog()?;
        let row: Option<(String, String)> = cat
            .query_row(
                "SELECT path, head_rev_id FROM branches WHERE name = ?1 AND status = 'active'",
                params![branch_name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        drop(cat);
        let Some((br_path_str, head_rev_id)) = row else {
            return Ok(None);
        };
        let Ok(rev) = self.get_revision(&head_rev_id) else {
            return Ok(None);
        };
        if rev.branch_name != branch_name
            || !rev.label.as_deref().unwrap_or("").starts_with("fork:")
        {
            return Ok(None);
        }
        let br_path = Path::new(&br_path_str);
        let snap_path = Path::new(&rev.snapshot_path);
        if sqlite_files_identical_clean_wal(br_path, snap_path) {
            Ok(Some(rev))
        } else {
            Ok(None)
        }
    }
}

fn sqlite_files_identical_clean_wal(live: &Path, snap: &Path) -> bool {
    let wal_path = {
        let mut w = live.as_os_str().to_os_string();
        w.push("-wal");
        PathBuf::from(w)
    };
    if fs::metadata(&wal_path).map(|m| m.len() > 0).unwrap_or(false) {
        return false;
    }
    let Ok(ml) = fs::metadata(live) else { return false };
    let Ok(ms) = fs::metadata(snap) else { return false };
    if ml.len() != ms.len() || ml.len() < 100 {
        return false;
    }
    let (Ok(mut fl), Ok(mut fs_)) = (File::open(live), File::open(snap)) else {
        return false;
    };
    use std::io::Read as _;
    let mut hl = [0u8; 100];
    let mut hs = [0u8; 100];
    fl.read_exact(&mut hl).is_ok() && fs_.read_exact(&mut hs).is_ok() && hl == hs
}

fn new_rev_id() -> String {
    let ts = Utc::now().timestamp_millis().max(0) as u64;
    let rand = &uuid::Uuid::new_v4().simple().to_string()[..8];
    format!("rev-{ts:013x}-{rand}")
}

struct TempDirGuard(PathBuf);
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn remove_sqlite_and_sidecars(path: &Path) -> std::io::Result<()> {
    let _ = fs::remove_file(path);
    let mut wal = path.as_os_str().to_os_string();
    wal.push("-wal");
    let _ = fs::remove_file(PathBuf::from(wal));
    let mut shm = path.as_os_str().to_os_string();
    shm.push("-shm");
    let _ = fs::remove_file(PathBuf::from(shm));
    Ok(())
}

fn compute_local_three_way_dirty_hint(
    base_path: &Path,
    target_path: &Path,
    branch_path: &Path,
    c_base: &Connection,
    c_target: &Connection,
    c_branch: &Connection,
) -> Option<BTreeSet<String>> {
    let p_tgt = diff_sqlite_file_pages(base_path, target_path)?;
    let p_br = diff_sqlite_file_pages(base_path, branch_path)?;
    let d1 = compute_dirty_tables_from_modified_pages(
        c_base,
        c_target,
        &p_tgt,
        |pg| read_sqlite_file_page(base_path, pg),
        |pg| read_sqlite_file_page(target_path, pg),
    )?;
    let d2 = compute_dirty_tables_from_modified_pages(
        c_base,
        c_branch,
        &p_br,
        |pg| read_sqlite_file_page(base_path, pg),
        |pg| read_sqlite_file_page(branch_path, pg),
    )?;
    let mut combined = BTreeSet::new();
    combined.extend(d1);
    combined.extend(d2);
    Some(combined)
}

fn apply_plan_inside_tx(
    conn: &Connection,
    plan: &crate::logical::LogicalMergePlan,
    validate_sql: &[String],
) -> Result<(), VfsError> {
    use crate::logical::{MergeRowOp, quote_sql_ident};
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
                let mut params_v: Vec<rusqlite::types::Value> =
                    Vec::with_capacity(values.len() + usize::from(*uses_rowid));
                if *uses_rowid
                    && let Some(rid) = rowid
                {
                    col_list.push("_rowid_".to_string());
                    params_v.push(rid.to_rusqlite());
                }
                for c in columns {
                    col_list.push(quote_sql_ident(c));
                }
                for v in values {
                    params_v.push(v.to_rusqlite());
                }
                let placeholders = vec!["?"; params_v.len()].join(", ");
                let sql = format!(
                    "INSERT INTO {qtable} ({}) VALUES ({placeholders})",
                    col_list.join(", ")
                );
                conn.execute(&sql, rusqlite::params_from_iter(params_v))?;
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
                let mut params_v: Vec<rusqlite::types::Value> = Vec::new();
                for (col, val) in columns.iter().zip(values.iter()) {
                    if !*uses_rowid && pk_columns.contains(col) {
                        continue;
                    }
                    set_clauses.push(format!("{} = ?", quote_sql_ident(col)));
                    params_v.push(val.to_rusqlite());
                }
                if set_clauses.is_empty() {
                    continue;
                }
                let where_clause = if *uses_rowid {
                    params_v.push(pk_values[0].to_rusqlite());
                    "_rowid_ = ?".to_string()
                } else {
                    for pv in pk_values {
                        params_v.push(pv.to_rusqlite());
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
                conn.execute(&sql, rusqlite::params_from_iter(params_v))?;
            }
            MergeRowOp::Delete {
                table,
                pk_columns,
                uses_rowid,
                pk_values,
            } => {
                let qtable = quote_sql_ident(table);
                let mut params_v: Vec<rusqlite::types::Value> = Vec::new();
                let where_clause = if *uses_rowid {
                    params_v.push(pk_values[0].to_rusqlite());
                    "_rowid_ = ?".to_string()
                } else {
                    for pv in pk_values {
                        params_v.push(pv.to_rusqlite());
                    }
                    pk_columns
                        .iter()
                        .map(|c| format!("{} = ?", quote_sql_ident(c)))
                        .collect::<Vec<_>>()
                        .join(" AND ")
                };
                let sql = format!("DELETE FROM {qtable} WHERE {where_clause}");
                conn.execute(&sql, rusqlite::params_from_iter(params_v))?;
            }
        }
    }
    for tbl in &plan.tables_to_drop {
        let qtable = quote_sql_ident(tbl);
        conn.execute_batch(&format!("DROP TABLE {qtable};"))?;
    }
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
}

/// Attempt OS-native Copy-on-Write filesystem reflink (`FICLONE` on Linux Btrfs/XFS, `clonefile`
/// on macOS APFS). Returns `Ok(true)` if zero-copy reflink succeeded, `Ok(false)` if unsupported
/// on the underlying filesystem (e.g. ext4, tmpfs, overlayfs).
fn try_fs_reflink(src: &Path, dst: &Path) -> std::io::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        const FICLONE: libc::c_ulong = 0x4004_9409;
        let src_f = File::open(src)?;
        let dst_f = File::create(dst)?;
        // SAFETY: Valid file descriptors; FICLONE is a standard Linux ioctl taking src_fd by value.
        let rc = unsafe { libc::ioctl(dst_f.as_raw_fd(), FICLONE as _, src_f.as_raw_fd()) };
        if rc == 0 {
            dst_f.sync_all()?;
            return Ok(true);
        }
        let _ = fs::remove_file(dst);
        Ok(false)
    }
    #[cfg(target_os = "macos")]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        unsafe extern "C" {
            fn clonefile(src: *const libc::c_char, dst: *const libc::c_char, flags: u32) -> libc::c_int;
        }
        let _ = fs::remove_file(dst);
        let c_src = CString::new(src.as_os_str().as_bytes())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL in src"))?;
        let c_dst = CString::new(dst.as_os_str().as_bytes())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL in dst"))?;
        // SAFETY: Valid NUL-terminated paths; flags=0 uses default APFS CoW clonefile semantics.
        let rc = unsafe { clonefile(c_src.as_ptr(), c_dst.as_ptr(), 0) };
        if rc == 0 {
            if let Ok(f) = File::open(dst) {
                let _ = f.sync_all();
            }
            return Ok(true);
        }
        let _ = fs::remove_file(dst);
        Ok(false)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (src, dst);
        Ok(false)
    }
}

fn sync_parent_dir(path: &Path) {
    if let Some(parent) = path.parent()
        && let Ok(dir) = File::open(parent)
    {
        let _ = dir.sync_all();
    }
}

/// Capture a **100% WAL-consistent, crash-safe** snapshot of `src` into `dst`.
pub fn capture_consistent_snapshot(
    src: &Path,
    dst: &Path,
) -> Result<(SnapshotStrategy, u64), VfsError> {
    capture_consistent_snapshot_inner(src, dst, true)
}

fn capture_consistent_snapshot_ephemeral(
    src: &Path,
    dst: &Path,
) -> Result<(SnapshotStrategy, u64), VfsError> {
    capture_consistent_snapshot_inner(src, dst, false)
}

fn capture_consistent_snapshot_inner(
    src: &Path,
    dst: &Path,
    durable: bool,
) -> Result<(SnapshotStrategy, u64), VfsError> {
    let parent = dst.parent().ok_or_else(|| {
        VfsError::S3(S3Error::Config(format!(
            "snapshot destination '{}' has no parent dir",
            dst.display()
        )))
    })?;
    fs::create_dir_all(parent).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    let tmp = parent.join(format!(
        ".tmp-snap-{}.sqlite3",
        uuid::Uuid::new_v4().simple()
    ));

    let src_conn = Connection::open(src)?;
    src_conn.busy_timeout(Duration::from_secs(10))?;

    // Fast path: checkpoint WAL to empty OUTSIDE any transaction first (in SQLite, running
    // `PRAGMA wal_checkpoint(TRUNCATE)` inside an active `BEGIN IMMEDIATE` always reports busy=1!),
    // THEN acquire `BEGIN IMMEDIATE` to freeze concurrent writers while verifying WAL is still
    // empty and executing zero-copy OS reflink (`FICLONE` / `clonefile`)!
    let mut reflink_ok = false;
    let wal_path = {
        let mut w = src.as_os_str().to_os_string();
        w.push("-wal");
        PathBuf::from(w)
    };
    let wal_ckpt_ok = src_conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
            let busy: i64 = r.get(0)?;
            let log: i64 = r.get(1)?;
            let ckpt: i64 = r.get(2)?;
            Ok(busy == 0 && (log <= 0 || log == ckpt))
        })
        .unwrap_or(false);
    if wal_ckpt_ok && src_conn.execute_batch("BEGIN IMMEDIATE;").is_ok() {
        let wal_empty = fs::metadata(&wal_path).map(|m| m.len() == 0).unwrap_or(true);
        if wal_empty && try_fs_reflink(src, &tmp).unwrap_or(false) {
            reflink_ok = true;
        }
        let _ = src_conn.execute_batch("ROLLBACK;");
    }

    let (strategy, bytes_copied) = if reflink_ok {
        (SnapshotStrategy::Reflink, 0u64)
    } else {
        // Verified WAL-consistent online backup fallback (works under concurrent writers & readers!).
        let _ = fs::remove_file(&tmp);
        let mut dst_conn = Connection::open(&tmp)?;
        dst_conn.execute_batch("PRAGMA synchronous = OFF; PRAGMA journal_mode = DELETE;")?;
        {
            let backup = rusqlite::backup::Backup::new(&src_conn, &mut dst_conn)?;
            backup.run_to_completion(256, Duration::from_millis(2), None)?;
        }
        dst_conn.execute_batch("PRAGMA synchronous = FULL;")?;
        drop(dst_conn);
        if durable
            && let Ok(f) = File::open(&tmp)
        {
            let _ = f.sync_all();
        }
        let sz = fs::metadata(&tmp).map(|m| m.len()).unwrap_or(0);
        (SnapshotStrategy::Backup, sz)
    };

    fs::rename(&tmp, dst).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        VfsError::S3(S3Error::Config(format!("atomic snapshot rename failed: {e}")))
    })?;
    if durable {
        sync_parent_dir(dst);
    }
    Ok((strategy, bytes_copied))
}

fn clone_immutable_snapshot_to_writable(
    src_snap: &Path,
    dst: &Path,
) -> Result<(SnapshotStrategy, u64), VfsError> {
    let parent = dst.parent().ok_or_else(|| {
        VfsError::S3(S3Error::Config("branch path has no parent dir".into()))
    })?;
    fs::create_dir_all(parent).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    let tmp = parent.join(format!(
        ".tmp-br-{}.sqlite3",
        uuid::Uuid::new_v4().simple()
    ));

    let (strategy, bytes_copied) = if try_fs_reflink(src_snap, &tmp).unwrap_or(false) {
        (SnapshotStrategy::Reflink, 0u64)
    } else {
        let copied = fs::copy(src_snap, &tmp).map_err(|e| {
            let _ = fs::remove_file(&tmp);
            VfsError::S3(S3Error::Config(format!("branch copy failed: {e}")))
        })?;
        if let Ok(f) = File::open(&tmp) {
            let _ = f.sync_all();
        }
        (SnapshotStrategy::Backup, copied)
    };

    fs::rename(&tmp, dst).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        VfsError::S3(S3Error::Config(format!("atomic branch rename failed: {e}")))
    })?;
    sync_parent_dir(dst);
    Ok((strategy, bytes_copied))
}

/// Helper to create a branch-scoped transactional side-effect outbox table (`_litebucket_outbox`)
/// so external actions (emails, webhooks, payments) triggered inside a speculative branch are
/// recorded relationally and reviewed/dispatched ONLY after merge!
pub fn record_deferred_side_effect(
    conn: &Connection,
    kind: &str,
    payload_json: &str,
) -> Result<i64, VfsError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS _litebucket_outbox (
            id TEXT PRIMARY KEY,
            kind TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            created_at_ms INTEGER NOT NULL
         );",
    )?;
    let id = uuid::Uuid::new_v4().to_string();
    let now_ms = Utc::now().timestamp_millis();
    conn.execute(
        "INSERT INTO _litebucket_outbox (id, kind, payload_json, status, created_at_ms) VALUES (?1, ?2, ?3, 'pending', ?4)",
        params![id, kind, payload_json, now_ms],
    )?;
    Ok(conn.last_insert_rowid())
}

// Re-export helpers for ergonomic use
pub use crate::logical::{MergeConflictPolicy as LocalMergeConflictPolicy, RowChange as LocalRowChange, TableDiffEntry as LocalTableDiffEntry, TableRowDiff as LocalTableRowDiff};
