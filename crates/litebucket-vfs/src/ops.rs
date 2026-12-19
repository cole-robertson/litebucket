//! High-level operational capabilities for LiteBucket:
//! - Timestamp-based Point-in-Time Recovery (`resolve_txid_at_timestamp`, `list_ltx_history`)
//! - One-command `clone` ("Seed from Prod") with optional SQL redaction & `restore`
//! - Passive Change-Data-Capture (`poll_cdc_events`)
//! - Prometheus metrics exposition (`format_prometheus_metrics`)

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use base64::Engine as _;
use chrono::{DateTime, NaiveDateTime, Utc};
use litebucket_cas::{BlockingObjectStore, BlockingS3Client, S3Config, S3Error};
use serde::{Deserialize, Serialize};

use crate::crypto::EncryptionKey;
use crate::ltx::{
    LTX_FLAG_INCREMENTAL, LTX_HEADER_SIZE, LtxHeader, encode_chunk_commit_ltx, encode_ltx_with_key,
};
use crate::page_index::DEFAULT_SNAPSHOT_CHUNK_PAGES;
use crate::vfs::{
    BranchPinRecord, MAX_VIRTUAL_BRANCH_ANCESTORS, S3SqliteDb, S3VfsOptions, SnapshotManifest,
    VfsError, VfsStats, branch_pin_object_key, fetch_ltx_headers_batch_pub, open_local_sqlite,
    parse_txid_from_key_pub, pull_sqlite_file_with_store_opts, push_sqlite_file_with_store_opts,
    release_retired_branch_pins, validate_snapshot_manifest,
};

#[derive(Debug, Clone, Serialize)]
pub struct LtxFrameInfo {
    pub txid: u64,
    pub key: String,
    pub timestamp_ms: i64,
    pub timestamp_iso: String,
    pub page_count: u32,
    pub commit_pages: u32,
    pub is_snapshot: bool,
    pub encrypted: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct CloneReport {
    pub source_prefix: String,
    pub dest_prefix: String,
    pub source_txid: u64,
    pub source_timestamp_iso: Option<String>,
    pub redacted: bool,
    pub zero_copy: bool,
    #[serde(default)]
    pub virtual_branch: bool,
    pub commit_pages: u32,
    pub bytes_uploaded: usize,
    pub dest_txid: u64,
    pub integrity_check: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RekeyReport {
    pub prefix: String,
    pub previous_txid: u64,
    pub new_txid: u64,
    pub chunks_reencrypted: usize,
    pub commit_pages: u32,
    pub integrity_check: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ShredReport {
    pub prefix: String,
    pub deleted_objects: usize,
    pub deleted_bytes: u64,
    pub remaining_objects: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct InspectReport {
    pub prefix: String,
    pub head_txid: u64,
    pub snapshot_txid: u64,
    pub commit_pages: u32,
    pub logical_bytes: u64,
    pub chunk_count: usize,
    pub uncompacted_ltx_count: usize,
    pub total_history_points: usize,
    pub oldest_pitr_iso: Option<String>,
    pub newest_pitr_iso: Option<String>,
    pub encrypted: bool,
    pub active_lease_owner: Option<String>,
    pub active_lease_owner_addr: Option<String>,
    pub total_s3_objects: usize,
    pub total_s3_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct CdcCommitEvent {
    pub prefix: String,
    pub txid: u64,
    pub timestamp_ms: i64,
    pub timestamp_iso: String,
    pub page_count: u32,
    pub commit_pages: u32,
    pub modified_pages: Vec<u32>,
    pub encrypted: bool,
    pub key: String,
}

/// Report returned by [`set_branch_ttl_with_store`] (`litebucket ttl`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BranchTtlReport {
    pub prefix: String,
    pub expires_at_ms: Option<i64>,
    pub expires_at_iso: Option<String>,
    pub persistent: bool,
    pub updated_parent_pins: usize,
}

/// Per-table schema & row-count delta returned by [`diff_prefixes_with_store`].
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

/// A single row-level change returned by [`diff_prefixes_with_store_opts`] when `include_rows` is
/// enabled (`litebucket diff --rows`).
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

/// Report returned by [`diff_prefixes_with_store`] (`litebucket diff`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiffReport {
    pub base_prefix: String,
    pub branch_prefix: String,
    pub base_txid: u64,
    pub branch_txid: u64,
    pub base_commit_pages: u32,
    pub branch_commit_pages: u32,
    pub page_size: u32,
    pub is_virtual_descendant: bool,
    pub shared_chunks: usize,
    pub divergent_chunks: usize,
    pub base_tail_ltx_frames: usize,
    pub branch_tail_ltx_frames: usize,
    pub estimated_changed_bytes: u64,
    pub total_tables_compared: usize,
    pub changed_tables: Vec<TableDiffEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_txid: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_diffs: Vec<TableRowDiff>,
}

/// Conflict resolution policy for logical SQL 3-way branch merges ([`merge_branch_with_store`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MergeConflictPolicy {
    /// Fail closed without mutating `target` when any row or schema conflict is detected.
    Fail,
    /// Resolve row conflicts in favor of the incoming branch (`--from`).
    BranchWins,
    /// Resolve row conflicts in favor of the target (`--to`).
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

/// A single row or schema conflict detected during logical SQL 3-way merge.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MergeConflict {
    pub table: String,
    /// `"row_update_update"`, `"row_update_delete"`, `"row_delete_update"`,
    /// `"row_insert_insert"`, or `"schema_conflict"`.
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pk: Option<serde_json::Map<String, serde_json::Value>>,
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

/// Report returned by [`merge_branch_with_store`] (`litebucket merge`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeReport {
    pub branch_prefix: String,
    pub target_prefix: String,
    pub base_txid: u64,
    pub previous_target_txid: u64,
    pub branch_txid: u64,
    pub new_target_txid: u64,
    /// `"fast_forward"`, `"three_way"`, `"noop"`, `"dry_run"`, or `"conflict"`.
    pub mode: String,
    pub applied: bool,
    pub dry_run: bool,
    pub policy: String,
    pub tables_created: Vec<String>,
    pub tables_dropped: Vec<String>,
    pub rows_inserted: usize,
    pub rows_updated: usize,
    pub rows_deleted: usize,
    pub conflicts: Vec<MergeConflict>,
}

/// Report returned by [`promote_branch_with_store`] (`litebucket promote`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromoteReport {
    pub branch_prefix: String,
    pub target_prefix: String,
    pub previous_target_txid: u64,
    pub new_target_txid: u64,
    pub commit_pages: u32,
    pub chunks_reused: usize,
    pub chunks_copied: usize,
    pub zero_download: bool,
}

pub fn format_ts_iso(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_else(|| ms.to_string())
}

/// Parse a human-friendly PITR timestamp specification into Unix epoch milliseconds:
/// - Relative duration: `-30s`, `-5m`, `-2h`, `-7d`
/// - RFC 3339 / ISO-8601: `2026-12-02T15:59:00Z`, `2026-12-02T15:59:00-06:00`
/// - UTC SQL/datetime: `2026-12-02 15:59:00` or `2026-12-02`
/// - Unix seconds (10 digits) or milliseconds (13 digits)
pub fn parse_pitr_timestamp(spec: &str, now_ms: i64) -> Result<i64, String> {
    let s = spec.trim();
    if s.is_empty() {
        return Err("timestamp specification is empty".into());
    }
    if s.eq_ignore_ascii_case("now") {
        return Ok(now_ms);
    }
    if let Some(rest) = s.strip_prefix('-') {
        let (num_str, mult_ms): (&str, i64) = if let Some(n) = rest.strip_suffix("ms") {
            (n, 1)
        } else if let Some(n) = rest.strip_suffix('s') {
            (n, 1_000)
        } else if let Some(n) = rest.strip_suffix('m') {
            (n, 60_000)
        } else if let Some(n) = rest.strip_suffix('h') {
            (n, 3_600_000)
        } else if let Some(n) = rest.strip_suffix('d') {
            (n, 86_400_000)
        } else {
            return Err(format!(
                "invalid relative duration '{s}' (use -30s, -5m, -2h, or -7d)"
            ));
        };
        let n: i64 = num_str
            .trim()
            .parse()
            .map_err(|_| format!("invalid relative duration number in '{s}'"))?;
        return Ok(now_ms.saturating_sub(n.saturating_mul(mult_ms)));
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.timestamp_millis());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(ndt.and_utc().timestamp_millis());
        }
    }
    if let Ok(d) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
        && let Some(ndt) = d.and_hms_opt(0, 0, 0) {
            return Ok(ndt.and_utc().timestamp_millis());
        }
    if let Ok(v) = s.parse::<i64>() {
        // Heuristic: >= 1e12 is already milliseconds; smaller positive values are Unix seconds.
        return Ok(if v >= 1_000_000_000_000 { v } else { v * 1_000 });
    }
    Err(format!(
        "unrecognized timestamp '{s}' (use RFC3339 e.g. 2026-12-02T15:59:00Z, relative e.g. -5m/-2h/-1d, or Unix epoch)"
    ))
}

pub(crate) fn canonical_prefix_slash(prefix: &str, allow_empty: bool) -> Result<String, VfsError> {
    let norm = S3Config::validate_and_normalize_prefix(prefix).map_err(VfsError::S3)?;
    let clean = norm.trim_matches('/');
    if clean.is_empty() {
        if !allow_empty {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing empty or root prefix {prefix:?}"
            ))));
        }
        Ok(String::new())
    } else {
        Ok(format!("{clean}/"))
    }
}

/// CAS-advance `{ps}write_lock.json` epoch with an expired fence sentinel (`"__ops_fence__"`)
/// instead of deleting `write_lock.json` out-of-band so stale lease holders observe the epoch
/// change immediately while allowing new legitimate writers to claim at `epoch + 2`.
fn fence_write_lock_epoch(store: &Arc<dyn BlockingObjectStore>, ps: &str) {
    let lock_key = format!("{ps}write_lock.json");
    for _ in 0..4 {
        match store.get_object(&lock_key) {
            Ok(obj) => {
                let parsed = serde_json::from_slice::<serde_json::Value>(&obj.body).ok();
                let cur_epoch = parsed
                    .as_ref()
                    .and_then(|v| v.get("epoch").and_then(|e| e.as_u64()))
                    .unwrap_or(0);
                // Preserve the previous owner's `expires_at_ms` so NO new peer can claim the lease
                // and compact/GC out from under the old holder's local `lease_still_fresh` window
                // before its original lease TTL has actually expired!
                let cur_expires_at_ms = parsed
                    .as_ref()
                    .and_then(|v| v.get("expires_at_ms").and_then(|e| e.as_i64()))
                    .unwrap_or(0);
                let fenced = serde_json::json!({
                    "owner": "__ops_fence__",
                    "epoch": cur_epoch.saturating_add(1),
                    "expires_at_ms": cur_expires_at_ms,
                    "yield_to": serde_json::Value::Null,
                    "owner_addr": serde_json::Value::Null,
                });
                let body = serde_json::to_vec(&fenced).unwrap_or_default();
                match store.put_if_match(&lock_key, body, &obj.etag) {
                    Ok(_) => return,
                    Err(S3Error::PreconditionFailed(_)) => continue,
                    Err(_) => return,
                }
            }
            Err(_) => return,
        }
    }
}

/// Discover only the latest remote `(txid, commit_pages)` in O(1) S3 calls (`manifest.json` +
/// `list_prefix_after(manifest_txid)` + 1 Range GET on the highest LTX frame), avoiding an O(N)
/// scan of retained PITR history on replicator cold start.
pub(crate) fn discover_remote_head_with_store(
    store: &Arc<dyn BlockingObjectStore>,
    prefix: &str,
) -> Result<Option<(u64, u32)>, VfsError> {
    let ps = canonical_prefix_slash(prefix, true)?;
    let mut head: Option<(u64, u32)> = None;
    let mut start_after: Option<String> = None;
    match store.get_object(&format!("{ps}manifest.json")) {
        Ok(obj) => {
            if let Ok(m) = serde_json::from_slice::<SnapshotManifest>(&obj.body) {
                head = Some((m.snapshot_txid, m.commit_pages));
                if m.snapshot_txid > 0 {
                    start_after = Some(format!("{ps}ltx/{:016x}.ltx", m.snapshot_txid));
                }
            }
        }
        Err(S3Error::NotFound(_)) => {}
        Err(e) => return Err(VfsError::S3(e)),
    }
    let mut ltx_objs = store.list_prefix_after(&format!("{ps}ltx/"), start_after.as_deref())?;
    ltx_objs.sort_by(|a, b| a.key.cmp(&b.key));
    let latest = ltx_objs
        .into_iter()
        .rev()
        .find_map(|o| parse_txid_from_key_pub(&o.key).map(|tx| (tx, o.key)));
    if let Some((tx, key)) = latest
        && tx > head.map(|h| h.0).unwrap_or(0)
    {
        let fetched = fetch_ltx_headers_batch_pub(store, &[key])?;
        if let Some((hdr, _)) = fetched.into_iter().next() {
            return Ok(Some((hdr.max_txid, hdr.commit_pages)));
        }
    }
    Ok(head)
}

/// List all restorable historical points (compacted snapshot + incremental LTX frames) sorted by txid.
pub fn list_ltx_history(s3_cfg: S3Config, prefix: &str) -> Result<Vec<LtxFrameInfo>, VfsError> {
    let client = Arc::new(BlockingS3Client::new(s3_cfg)?);
    list_ltx_history_with_store(client, prefix)
}

pub fn list_ltx_history_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
) -> Result<Vec<LtxFrameInfo>, VfsError> {
    let ps = canonical_prefix_slash(prefix, true)?;
    let mut by_txid: BTreeMap<u64, LtxFrameInfo> = BTreeMap::new();
    let mut keys: Vec<(u64, bool, String)> = Vec::new();

    if let Ok(obj) = store.get_object(&format!("{ps}manifest.json"))
        && let Ok(m) = serde_json::from_slice::<SnapshotManifest>(&obj.body)
        && validate_snapshot_manifest(&m, &ps, false).is_ok()
    {
        if !m.chunks.is_empty() {
                by_txid.insert(
                    m.snapshot_txid,
                    LtxFrameInfo {
                        txid: m.snapshot_txid,
                        key: format!("{ps}manifest.json"),
                        timestamp_ms: m.updated_at_ms,
                        timestamp_iso: format_ts_iso(m.updated_at_ms),
                        page_count: m.commit_pages,
                        commit_pages: m.commit_pages,
                        is_snapshot: true,
                        encrypted: m.chunks.iter().any(|c| c.encrypted),
                    },
                );
            } else if !m.snapshot_key.is_empty() {
                keys.push((m.snapshot_txid, true, m.snapshot_key));
            }
        }
    let mut ltx_objs = store.list_prefix(&format!("{ps}ltx/"))?;
    ltx_objs.sort_by(|a, b| a.key.cmp(&b.key));
    for obj in ltx_objs {
        if let Some(txid) = parse_txid_from_key_pub(&obj.key) {
            keys.push((txid, false, obj.key));
        }
    }
    if keys.is_empty() {
        return Ok(by_txid.into_values().collect());
    }

    let raw_keys: Vec<String> = keys.iter().map(|(_, _, k)| k.clone()).collect();
    let fetched = fetch_ltx_headers_batch_pub(&store, &raw_keys)?;

    // Deduplicate by txid (prefer incremental LTX metadata if both snapshot & watermark LTX share a txid)
    for ((txid, is_snap, key), (hdr, _)) in keys.into_iter().zip(fetched) {
        let info = LtxFrameInfo {
            txid,
            key,
            timestamp_ms: hdr.timestamp_ms,
            timestamp_iso: format_ts_iso(hdr.timestamp_ms),
            page_count: if hdr.is_chunk_commit() {
                hdr.commit_pages
            } else {
                hdr.page_count
            },
            commit_pages: hdr.commit_pages,
            is_snapshot: is_snap || hdr.is_snapshot(),
            encrypted: hdr.is_encrypted(),
        };
        by_txid
            .entry(txid)
            .and_modify(|e| {
                if !info.is_snapshot {
                    *e = info.clone();
                }
            })
            .or_insert(info);
    }
    Ok(by_txid.into_values().collect())
}

/// Resolve the latest restorable `LtxFrameInfo` whose commit `timestamp_ms <= target_ms`.
/// E.g., if a bad migration ran at 16:00:00Z, passing `15:59:59Z` returns the exact pre-migration txid!
pub fn resolve_txid_at_timestamp(
    s3_cfg: S3Config,
    prefix: &str,
    target_ms: i64,
) -> Result<Option<LtxFrameInfo>, VfsError> {
    let client = Arc::new(BlockingS3Client::new(s3_cfg)?);
    resolve_txid_at_timestamp_with_store(client, prefix, target_ms)
}

pub fn resolve_txid_at_timestamp_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    target_ms: i64,
) -> Result<Option<LtxFrameInfo>, VfsError> {
    let history = list_ltx_history_with_store(store, prefix)?;
    let mut best: Option<LtxFrameInfo> = None;
    for frame in history {
        if frame.timestamp_ms <= target_ms {
            best = Some(frame);
        } else {
            break;
        }
    }
    Ok(best)
}

/// One-command "Seed from Prod" / branch clone: materializes `from_prefix` (at head, `pin_txid`,
/// or resolved `--at` timestamp), optionally executes a SQL redaction script (`redact_sql`),
/// verifies `PRAGMA integrity_check == ok`, and uploads cleanly to `to_prefix` as `txid=1`.
#[allow(clippy::too_many_arguments)]
pub fn clone_sqlite_prefix(
    s3_cfg: S3Config,
    from_prefix: &str,
    to_prefix: &str,
    pin_txid: Option<u64>,
    redact_sql: Option<&str>,
    force: bool,
    encryption_key: Option<EncryptionKey>,
) -> Result<CloneReport, VfsError> {
    let client = Arc::new(BlockingS3Client::new(s3_cfg)?);
    client.ensure_bucket()?;
    clone_sqlite_prefix_with_store(
        client,
        from_prefix,
        to_prefix,
        pin_txid,
        redact_sql,
        force,
        encryption_key,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn clone_sqlite_prefix_with_store(
    store: Arc<dyn BlockingObjectStore>,
    from_prefix: &str,
    to_prefix: &str,
    pin_txid: Option<u64>,
    redact_sql: Option<&str>,
    force: bool,
    encryption_key: Option<EncryptionKey>,
) -> Result<CloneReport, VfsError> {
    clone_sqlite_prefix_with_store_keys(
        store,
        from_prefix,
        to_prefix,
        pin_txid,
        redact_sql,
        force,
        encryption_key.clone(),
        encryption_key,
        true,
    )
}

/// Clone `from_prefix` to `to_prefix` using distinct source and destination [`EncryptionKey`]s
/// (for example when cloning across tenants with per-tenant HKDF keys).
///
/// Set `same_key = true` only when `src_encryption_key` and `dst_encryption_key` are identical
/// (allowing the zero-download server-side S3 `CopyObject` fast path when unredacted). When
/// `same_key = false`, the source DB is decrypted with `src_encryption_key` and re-encrypted
/// cleanly under `dst_encryption_key`.
#[allow(clippy::too_many_arguments)]
pub fn clone_sqlite_prefix_with_store_keys(
    store: Arc<dyn BlockingObjectStore>,
    from_prefix: &str,
    to_prefix: &str,
    pin_txid: Option<u64>,
    redact_sql: Option<&str>,
    force: bool,
    src_encryption_key: Option<EncryptionKey>,
    dst_encryption_key: Option<EncryptionKey>,
    same_key: bool,
) -> Result<CloneReport, VfsError> {
    let src_ps = canonical_prefix_slash(from_prefix, false)?;
    let dst_ps = canonical_prefix_slash(to_prefix, false)?;
    if src_ps == dst_ps {
        return Err(VfsError::S3(S3Error::Config(format!(
            "refusing to clone prefix '{from_prefix}' onto itself ('{to_prefix}')"
        ))));
    }
    let has_redact = redact_sql.map(|s| !s.trim().is_empty()).unwrap_or(false);

    // Zero-download server-side S3 `CopyObject` fast path:
    // When cloning live head without SQL redaction, with identical source & destination keys,
    // and the source has a chunked `manifest.json`, copy immutable chunks + any tail LTX objects
    // directly inside S3/R2 (0 bytes downloaded!).
    if !has_redact && pin_txid.is_none() && same_key
        && let Ok(m_obj) = store.get_object(&format!("{src_ps}manifest.json"))
        && let Ok(src_manifest) = serde_json::from_slice::<SnapshotManifest>(&m_obj.body)
        && validate_snapshot_manifest(&src_manifest, &src_ps, src_encryption_key.is_some()).is_ok()
    {
        let all_chunks_encrypted = !src_manifest.chunks.is_empty()
            && src_manifest.chunks.iter().all(|c| c.encrypted);
        let any_chunk_encrypted = src_manifest.chunks.iter().any(|c| c.encrypted);
        let uniform_encryption = if src_encryption_key.is_some() {
            all_chunks_encrypted
        } else {
            !any_chunk_encrypted
        };
        // Inspect all tail LTX frames BEFORE touching the destination: if ANY tail frame is
        // `LTX_FLAG_CHUNK_COMMIT` (which embeds `{src_ps}snapshots/...` paths inside its payload)
        // or has mismatched encryption flags, fall back cleanly to the streaming clone path!
        let mut tail_objs: Vec<(u64, String)> = Vec::new();
        let mut tail_compatible = !src_manifest.chunks.is_empty() && uniform_encryption;
        if tail_compatible {
            let src_ltx = store.list_prefix(&format!("{src_ps}ltx/"))?;
            for obj in src_ltx {
                if let Some(t) = parse_txid_from_key_pub(&obj.key)
                    && t >= src_manifest.snapshot_txid
                {
                    tail_objs.push((t, obj.key));
                }
            }
            if !tail_objs.is_empty() {
                for (_, key) in &tail_objs {
                    match store
                        .get_range(key, 0, (LTX_HEADER_SIZE - 1) as u64)
                        .ok()
                        .and_then(|b| LtxHeader::decode(&b).ok())
                    {
                        Some(hdr) => {
                            if hdr.is_chunk_commit()
                                || hdr.is_encrypted() != src_encryption_key.is_some()
                            {
                                tail_compatible = false;
                                break;
                            }
                        }
                        None => {
                            tail_compatible = false;
                            break;
                        }
                    }
                }
            }
        }
        // Only use server-side CopyObject when source and destination use the same
        // uniform encryption state (same key), no tail frame is a CHUNK_COMMIT, and every
        // chunk is strictly validated inside `{src_ps}snapshots/`.
        if tail_compatible {
            let dst_has_ltx = !store.list_prefix(&format!("{dst_ps}ltx/"))?.is_empty();
            let dst_has_snaps = !store.list_prefix(&format!("{dst_ps}snapshots/"))?.is_empty();
            let dst_has_manifest = store.get_object(&format!("{dst_ps}manifest.json")).is_ok();
            if dst_has_ltx || dst_has_snaps || dst_has_manifest {
                if !force {
                    return Err(VfsError::S3(S3Error::Config(format!(
                        "destination prefix '{to_prefix}' already exists (pass --force to overwrite)"
                    ))));
                }
                ensure_no_active_child_branch_pins(&store, &dst_ps, to_prefix)?;
                release_branch_pins(&store, &dst_ps)?;
                for sub in ["ltx/", "snapshots/"] {
                    if let Ok(objs) = store.list_prefix(&format!("{dst_ps}{sub}")) {
                        for o in objs {
                            let _ = store.delete_object(&o.key);
                        }
                    }
                }
                let _ = store.delete_object(&format!("{dst_ps}manifest.json"));
                fence_write_lock_epoch(&store, &dst_ps);
            }

            // Copy all immutable snapshot chunks server-side inside S3/R2!
            let mut new_chunks = Vec::with_capacity(src_manifest.chunks.len());
            for c in &src_manifest.chunks {
                let fname = c.key.rsplit('/').next().unwrap_or("chunk.ltx");
                let dst_chunk_key = format!("{dst_ps}snapshots/{fname}");
                store.copy_object(&c.key, &dst_chunk_key)?;
                let mut nc = c.clone();
                nc.key = dst_chunk_key;
                new_chunks.push(nc);
            }
            // Copy the snapshot watermark LTX + any uncompacted tail LTX frames server-side!
            let mut head_txid = src_manifest.snapshot_txid;
            for (t, key) in tail_objs {
                let fname = key.rsplit('/').next().unwrap_or("frame.ltx");
                let dst_ltx_key = format!("{dst_ps}ltx/{fname}");
                store.copy_object(&key, &dst_ltx_key)?;
                if t > head_txid {
                    head_txid = t;
                }
            }
            let mut dst_manifest = src_manifest.clone();
            dst_manifest.parent_prefixes.clear();
            dst_manifest.snapshot_key = new_chunks
                .first()
                .map(|c| c.key.clone())
                .unwrap_or_default();
            dst_manifest.chunks = new_chunks;
            // Copy 1-RTT `.lbp` boot pack server-side as well if present (keeping destination
            // strictly self-contained under `{dst_ps}snapshots/`!).
            dst_manifest.boot_pack_key = if let Some(ref src_bp) = src_manifest.boot_pack_key {
                let fname = src_bp.rsplit('/').next().unwrap_or("boot.lbp");
                let dst_bp = format!("{dst_ps}snapshots/{fname}");
                if store.copy_object(src_bp, &dst_bp).is_ok() {
                    Some(dst_bp)
                } else {
                    None
                }
            } else {
                None
            };
            let manifest_bytes = serde_json::to_vec(&dst_manifest).unwrap();
            let uploaded = manifest_bytes.len();
            store.put_object(&format!("{dst_ps}manifest.json"), manifest_bytes)?;

            return Ok(CloneReport {
                source_prefix: from_prefix.to_string(),
                dest_prefix: to_prefix.to_string(),
                source_txid: head_txid,
                source_timestamp_iso: Some(format_ts_iso(src_manifest.updated_at_ms)),
                redacted: false,
                zero_copy: true,
                virtual_branch: false,
                commit_pages: src_manifest.commit_pages,
                bytes_uploaded: uploaded,
                dest_txid: head_txid,
                integrity_check: "ok".into(),
            });
        }
    }

    let tmp_path = std::env::temp_dir().join(format!("litebucket-clone-{}.sqlite3", uuid::Uuid::new_v4()));
    struct CloneTmpGuard(std::path::PathBuf);
    impl Drop for CloneTmpGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
            for suffix in ["-wal", "-shm", "-journal"] {
                let mut sidecar = self.0.as_os_str().to_os_string();
                sidecar.push(suffix);
                let _ = std::fs::remove_file(std::path::PathBuf::from(sidecar));
            }
        }
    }
    let _tmp_guard = CloneTmpGuard(tmp_path.clone());
    let pull = pull_sqlite_file_with_store_opts(
        Arc::clone(&store),
        from_prefix,
        &tmp_path,
        pin_txid,
        src_encryption_key,
    )?;

    let mut redacted = false;
    if let Some(sql) = redact_sql
        && !sql.trim().is_empty() {
            let conn = open_local_sqlite(&tmp_path)?;
            // Prevent redaction SQL from attaching external local DBs or other S3 tenant prefixes.
            let _ = conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_ATTACHED, 0);
            let _ = conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true);
            conn.execute_batch(sql)?;
            // SQLite's `VACUUM` internally attaches a temporary database; re-allow 1 attachment for it.
            let _ = conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_ATTACHED, 1);
            conn.execute_batch("VACUUM;")?;
            let check: String = conn.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
            if check != "ok" {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "redaction script left corrupt DB ({check})"
                ))));
            }
            redacted = true;
        }

    let push = push_sqlite_file_with_store_opts(
        Arc::clone(&store),
        to_prefix,
        &tmp_path,
        force,
        dst_encryption_key,
    )?;

    let source_ts = list_ltx_history_with_store(store, from_prefix)
        .ok()
        .and_then(|h| h.into_iter().find(|f| f.txid == pull.txid))
        .map(|f| f.timestamp_iso);

    Ok(CloneReport {
        source_prefix: from_prefix.to_string(),
        dest_prefix: to_prefix.to_string(),
        source_txid: pull.txid,
        source_timestamp_iso: source_ts,
        redacted,
        zero_copy: false,
        virtual_branch: false,
        commit_pages: push.commit_pages,
        bytes_uploaded: push.bytes_uploaded,
        dest_txid: push.txid,
        integrity_check: pull.integrity_check,
    })
}

/// Non-destructive in-place PITR restore: reads the exact historical database state at `pin_txid`
/// and appends it as the next monotonic `txid = head + 1` in `target_prefix` (preserving full
/// prior history so even a restore can be undone!).
pub fn restore_in_place_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    pin_txid: u64,
    encryption_key: Option<EncryptionKey>,
) -> Result<CloneReport, VfsError> {
    // 1. Open exact historical state at `pin_txid` and verify integrity before restoring
    let mut old_opts = S3VfsOptions::new(prefix);
    old_opts.pin_txid = Some(pin_txid);
    old_opts.encryption_key = encryption_key.clone();
    let old_db = S3SqliteDb::open_with_store(Arc::clone(&store), old_opts)?;
    if old_db.current_txid() == 0 || old_db.commit_pages_count() == 0 {
        return Err(VfsError::S3(S3Error::Config(format!(
            "refusing to restore empty or garbage-collected historical txid {pin_txid}"
        ))));
    }
    let check: String = old_db
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    if check != "ok" {
        return Err(VfsError::S3(S3Error::Config(format!(
            "refusing to restore corrupt historical txid {pin_txid}: {check}"
        ))));
    }

    // 2. Discover current head txid so restore appends monotonically as `head + 1`
    let mut head_opts = S3VfsOptions::new(prefix);
    head_opts.encryption_key = encryption_key.clone();
    let head_db = S3SqliteDb::open_with_store(Arc::clone(&store), head_opts)?;
    let next_txid = head_db.current_txid() + 1;
    drop(head_db);

    let ps = canonical_prefix_slash(prefix, true)?;
    let key = format!("{ps}ltx/{next_txid:016x}.ltx");
    let (old_commit_pages, uploaded) = if old_db.commit_pages_count() <= DEFAULT_SNAPSHOT_CHUNK_PAGES {
        let (page_size, cp, pages) = old_db.snapshot_all_pages()?;
        drop(old_db);
        let now_ms = Utc::now().timestamp_millis();
        let ltx_bytes = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            page_size as u32,
            cp,
            next_txid,
            next_txid,
            now_ms,
            &pages,
            encryption_key.as_ref(),
        )?;
        let len = ltx_bytes.len();
        store.put_if_none_match(&key, ltx_bytes)?;
        (cp, len)
    } else {
        // Large DB (> 16 MB): stream 16 MB chunks directly into immutable snapshot chunks
        // and commit atomically via `LTX_FLAG_CHUNK_COMMIT` + manifest CAS (O(16 MB) peak RAM!).
        let manifest = old_db.stream_snapshot_to_txid(next_txid)?;
        drop(old_db);
        let manifest_json = serde_json::to_vec(&manifest).unwrap();
        let ltx_bytes = encode_chunk_commit_ltx(
            manifest.page_size,
            manifest.commit_pages,
            next_txid,
            manifest.updated_at_ms,
            &manifest_json,
        );
        let len = ltx_bytes.len();
        store.put_if_none_match(&key, ltx_bytes)?;
        let mkey = format!("{ps}manifest.json");
        // Best-effort monotonic CAS on manifest.json (never overwrite a newer snapshot!)
        for _ in 0..4 {
            match store.get_object(&mkey) {
                Err(S3Error::NotFound(_)) => {
                    if store.put_if_none_match(&mkey, manifest_json.clone()).is_ok() {
                        break;
                    }
                }
                Ok(existing) => {
                    if let Ok(cur) = serde_json::from_slice::<SnapshotManifest>(&existing.body)
                        && cur.snapshot_txid >= next_txid {
                            break;
                        }
                    if store.put_if_match(&mkey, manifest_json.clone(), &existing.etag).is_ok() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        (manifest.commit_pages, len)
    };

    // CAS-advance write_lock.json epoch so any stale lease holder observes the change
    // immediately and catches up to the newly restored `next_txid`!
    fence_write_lock_epoch(&store, &ps);

    let source_ts = list_ltx_history_with_store(store, prefix)
        .ok()
        .and_then(|h| h.into_iter().find(|f| f.txid == pin_txid))
        .map(|f| f.timestamp_iso);

    Ok(CloneReport {
        source_prefix: prefix.to_string(),
        dest_prefix: prefix.to_string(),
        source_txid: pin_txid,
        source_timestamp_iso: source_ts,
        redacted: false,
        zero_copy: false,
        virtual_branch: false,
        commit_pages: old_commit_pages,
        bytes_uploaded: uploaded,
        dest_txid: next_txid,
        integrity_check: check,
    })
}

/// Result of [`repair_prefix_with_store`] / `litebucket repair` / `sqlite:repair`.
#[derive(Debug, Clone, Serialize)]
pub struct RepairReport {
    pub ok: bool,
    pub repaired: bool,
    pub prefix: String,
    pub action: String,
    pub before_errors: Vec<String>,
    pub after_errors: Vec<String>,
    pub txid: u64,
    pub commit_pages: u32,
}

fn collect_integrity_errors(conn: &rusqlite::Connection) -> Result<Vec<String>, VfsError> {
    let mut stmt = conn.prepare("PRAGMA integrity_check;")?;
    let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
    let mut errs = Vec::new();
    for r in rows {
        let s = r?;
        if s != "ok" {
            errs.push(s);
        }
    }
    Ok(errs)
}

/// Self-healing SQLite index/freelist repair for a live LiteBucket prefix in S3/R2.
///
/// Opens `prefix` in `SyncMode::Strict` with cooperative `write_lease = true`, runs a full
/// multi-row `PRAGMA integrity_check;`, and when corruption is detected:
/// 1. Runs `REINDEX;` (fixes mismatched/ghost secondary and auto-indexes cleanly in 1 commit).
/// 2. If errors remain, runs `VACUUM; REINDEX;` (rebuilds freelists and repacks all B-trees).
/// 3. Re-runs `PRAGMA integrity_check;` and reports whether the DB is now `"ok"` or requires
///    offline `sqlite3 .dump` / reload recovery.
pub fn repair_prefix_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
) -> Result<RepairReport, VfsError> {
    repair_prefix_with_store_opts(store, prefix, None, None)
}

/// Same as [`repair_prefix_with_store`] with optional encryption key and tenant key ID.
pub fn repair_prefix_with_store_opts(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    encryption_key: Option<EncryptionKey>,
    tenant_key_id: Option<String>,
) -> Result<RepairReport, VfsError> {
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = crate::vfs::SyncMode::Strict;
    opts.write_lease = true;
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 0;
    opts.encryption_key = encryption_key;
    opts.tenant_key_id = tenant_key_id;
    let db = S3SqliteDb::open_with_store(store, opts)?;
    let st_init = db.stats();
    if st_init.current_txid == 0 && st_init.commit_pages == 0 {
        db.release_write_lease();
        return Ok(RepairReport {
            ok: false,
            repaired: false,
            prefix: prefix.to_string(),
            action: "empty_prefix".to_string(),
            before_errors: vec!["prefix does not exist or has no committed data".to_string()],
            after_errors: vec!["prefix does not exist or has no committed data".to_string()],
            txid: 0,
            commit_pages: 0,
        });
    }
    let before_errors = collect_integrity_errors(db.conn())?;
    if before_errors.is_empty() {
        let st = db.stats();
        db.release_write_lease();
        return Ok(RepairReport {
            ok: true,
            repaired: false,
            prefix: prefix.to_string(),
            action: "none".to_string(),
            before_errors,
            after_errors: Vec::new(),
            txid: st.current_txid,
            commit_pages: st.commit_pages,
        });
    }

    // Stage 1: REINDEX fixes corrupt secondary/unique index entries (which even VACUUM alone can preserve!).
    let mut action = "reindex";
    let _ = db.conn().execute_batch("REINDEX;");
    let mut after_errors = collect_integrity_errors(db.conn())?;

    // Stage 2: If errors persist, attempt VACUUM + REINDEX to rebuild B-trees & freelists.
    if !after_errors.is_empty() {
        action = "vacuum_reindex";
        let _ = db.conn().execute_batch("VACUUM; REINDEX;");
        after_errors = collect_integrity_errors(db.conn())?;
    }

    let ok = after_errors.is_empty();
    if !ok {
        action = "manual_dump_reload_required";
    }
    let st = db.stats();
    db.release_write_lease();
    Ok(RepairReport {
        ok,
        repaired: ok,
        prefix: prefix.to_string(),
        action: action.to_string(),
        before_errors,
        after_errors,
        txid: st.current_txid,
        commit_pages: st.commit_pages,
    })
}

/// Zero-downtime AES-256-GCM key rotation: opens `prefix` with `new_key` (attached with
/// `previous_key` fallback if provided), verifies `PRAGMA integrity_check == ok`, streams ALL
/// chunks re-encrypted under `new_key` at `head + 1`, commits atomically via
/// `LTX_FLAG_CHUNK_COMMIT` + `manifest.json`, and returns a `RekeyReport`.
/// After this finishes, `LITEBUCKET_PREVIOUS_ENCRYPTION_KEY` can be safely retired!
pub fn rekey_prefix_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    new_key: EncryptionKey,
    previous_key: Option<EncryptionKey>,
) -> Result<RekeyReport, VfsError> {
    rekey_prefix_with_store_hooks(
        store,
        prefix,
        new_key,
        previous_key,
        crate::vfs::VfsMutantHooks::default(),
    )
}

#[doc(hidden)]
pub fn rekey_prefix_with_store_hooks(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    new_key: EncryptionKey,
    previous_key: Option<EncryptionKey>,
    mutant_hooks: crate::vfs::VfsMutantHooks,
) -> Result<RekeyReport, VfsError> {
    let migrating_from_plaintext = previous_key.is_none();
    let reader_key = match previous_key {
        Some(prev) => new_key.clone().with_previous(prev),
        None => new_key.clone(),
    };
    let ps = canonical_prefix_slash(prefix, true)?;
    let existing_chunk_pages = store
        .get_object(&format!("{ps}manifest.json"))
        .ok()
        .and_then(|o| serde_json::from_slice::<SnapshotManifest>(&o.body).ok())
        .map(|m| m.chunk_pages)
        .filter(|&cp| cp > 0);
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = Some(reader_key);
    opts.allow_plaintext_read = migrating_from_plaintext;
    opts.mutant_hooks = mutant_hooks;
    if let Some(cp) = existing_chunk_pages {
        opts.snapshot_chunk_pages = cp;
    }
    let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts)?;
    let check: String = db
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    if check != "ok" {
        return Err(VfsError::S3(S3Error::Config(format!(
            "refusing to rekey corrupt DB ({check})"
        ))));
    }
    let prev_txid = db.current_txid();
    let next_txid = prev_txid + 1;
    let manifest = db.stream_rekey_all_chunks_to_txid(next_txid, &new_key)?;
    drop(db);

    let manifest_json = serde_json::to_vec(&manifest).unwrap();
    let ltx_bytes = encode_chunk_commit_ltx(
        manifest.page_size,
        manifest.commit_pages,
        next_txid,
        manifest.updated_at_ms,
        &manifest_json,
    );
    store.put_if_none_match(&format!("{ps}ltx/{next_txid:016x}.ltx"), ltx_bytes)?;
    let mkey = format!("{ps}manifest.json");
    for _ in 0..4 {
        match store.get_object(&mkey) {
            Err(S3Error::NotFound(_)) => {
                if store.put_if_none_match(&mkey, manifest_json.clone()).is_ok() {
                    break;
                }
            }
            Ok(existing) => {
                if let Ok(cur) = serde_json::from_slice::<SnapshotManifest>(&existing.body)
                    && cur.snapshot_txid >= next_txid {
                        break;
                    }
                if store.put_if_match(&mkey, manifest_json.clone(), &existing.etag).is_ok() {
                    if let Ok(prev) = serde_json::from_slice::<SnapshotManifest>(&existing.body) {
                        release_retired_branch_pins(
                            store.as_ref(),
                            &ps,
                            &prev.parent_prefixes,
                            &manifest.parent_prefixes,
                        );
                    }
                    break;
                }
            }
            Err(_) => break,
        }
    }
    // CAS-advance write_lock.json epoch so any stale lease holder observes the change
    // immediately and catches up to the rekeyed txid!
    fence_write_lock_epoch(&store, &ps);

    Ok(RekeyReport {
        prefix: prefix.to_string(),
        previous_txid: prev_txid,
        new_txid: next_txid,
        chunks_reencrypted: manifest.chunks.len(),
        commit_pages: manifest.commit_pages,
        integrity_check: check,
    })
}

/// Rich Litestream-style diagnostic inspection of an S3/R2 database prefix (zero page downloads!).
pub fn inspect_prefix_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
) -> Result<InspectReport, VfsError> {
    let ps = canonical_prefix_slash(prefix, true)?;
    let all_objs = store.list_prefix(&ps)?;
    let total_s3_objects = all_objs.len();
    let total_s3_bytes: u64 = all_objs.iter().map(|o| o.size).sum();

    let manifest: Option<SnapshotManifest> = store
        .get_object(&format!("{ps}manifest.json"))
        .ok()
        .and_then(|o| serde_json::from_slice(&o.body).ok());
    let history = list_ltx_history_with_store(Arc::clone(&store), prefix)?;

    let snapshot_txid = manifest.as_ref().map(|m| m.snapshot_txid).unwrap_or(0);
    let head_txid = history
        .last()
        .map(|f| f.txid)
        .unwrap_or(snapshot_txid)
        .max(snapshot_txid);
    let commit_pages = history
        .last()
        .map(|f| f.commit_pages)
        .or_else(|| manifest.as_ref().map(|m| m.commit_pages))
        .unwrap_or(0);
    let page_size = manifest
        .as_ref()
        .map(|m| m.page_size as u64)
        .unwrap_or(4096);
    let chunk_count = manifest.as_ref().map(|m| m.chunks.len()).unwrap_or(0);
    let uncompacted_ltx_count = history.iter().filter(|f| f.txid > snapshot_txid).count();
    let encrypted = history.iter().any(|f| f.encrypted)
        || manifest
            .as_ref()
            .map(|m| m.chunks.iter().any(|c| c.encrypted))
            .unwrap_or(false);

    let mut active_lease_owner = None;
    let mut active_lease_owner_addr = None;
    if let Ok(wl) = store.get_object(&format!("{ps}write_lock.json"))
        && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&wl.body) {
            let exp = v.get("expires_at_ms").and_then(|x| x.as_i64()).unwrap_or(0);
            if exp > Utc::now().timestamp_millis() {
                active_lease_owner = v
                    .get("owner")
                    .and_then(|x| x.as_str())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string());
                active_lease_owner_addr = v
                    .get("owner_addr")
                    .and_then(|x| x.as_str())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string());
            }
        }

    Ok(InspectReport {
        prefix: prefix.to_string(),
        head_txid,
        snapshot_txid,
        commit_pages,
        logical_bytes: (commit_pages as u64) * page_size,
        chunk_count,
        uncompacted_ltx_count,
        total_history_points: history.len(),
        oldest_pitr_iso: history.first().map(|f| f.timestamp_iso.clone()),
        newest_pitr_iso: history.last().map(|f| f.timestamp_iso.clone()),
        encrypted,
        active_lease_owner,
        active_lease_owner_addr,
        total_s3_objects,
        total_s3_bytes,
    })
}

/// Passive CDC poller: returns all newly committed LTX1 frames strictly after `after_txid`
/// with zero impact on active writers.
pub fn poll_cdc_events_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    after_txid: u64,
) -> Result<Vec<CdcCommitEvent>, VfsError> {
    let ps = canonical_prefix_slash(prefix, true)?;
    let ltx_prefix = format!("{ps}ltx/");
    let start_after = if after_txid > 0 {
        Some(format!("{ltx_prefix}{after_txid:016x}.ltx"))
    } else {
        None
    };
    let mut objs = store.list_prefix_after(&ltx_prefix, start_after.as_deref())?;
    objs.sort_by(|a, b| a.key.cmp(&b.key));
    let keys: Vec<String> = objs
        .into_iter()
        .filter(|o| {
            parse_txid_from_key_pub(&o.key)
                .map(|t| t > after_txid)
                .unwrap_or(false)
        })
        .map(|o| o.key)
        .collect();
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let fetched = fetch_ltx_headers_batch_pub(&store, &keys)?;
    let mut events = Vec::with_capacity(keys.len());
    for (key, (hdr, pgnos)) in keys.into_iter().zip(fetched) {
        events.push(CdcCommitEvent {
            prefix: prefix.to_string(),
            txid: hdr.max_txid,
            timestamp_ms: hdr.timestamp_ms,
            timestamp_iso: format_ts_iso(hdr.timestamp_ms),
            page_count: hdr.page_count,
            commit_pages: hdr.commit_pages,
            modified_pages: pgnos,
            encrypted: hdr.is_encrypted(),
            key,
        });
    }
    Ok(events)
}

/// Format a slice of `VfsStats` in standard Prometheus text exposition format (`0.0.4`).
pub fn format_prometheus_metrics(stats: &[VfsStats]) -> String {
    let mut out = String::new();
    out.push_str("# HELP litebucket_current_txid Current S3/R2 transaction ID.\n");
    out.push_str("# TYPE litebucket_current_txid gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_current_txid{{prefix=\"{p}\"}} {}\n", s.current_txid));
    }
    out.push_str("# HELP litebucket_db_logical_bytes Logical SQLite database size in bytes.\n");
    out.push_str("# TYPE litebucket_db_logical_bytes gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_db_logical_bytes{{prefix=\"{p}\"}} {}\n", s.db_logical_bytes));
    }
    out.push_str("# HELP litebucket_page_index_bytes In-memory PageIndex footprint in bytes (O(chunks)).\n");
    out.push_str("# TYPE litebucket_page_index_bytes gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_page_index_bytes{{prefix=\"{p}\"}} {}\n", s.page_index_bytes));
    }
    out.push_str("# HELP litebucket_snapshot_chunks Number of immutable 16 MB base snapshot chunks.\n");
    out.push_str("# TYPE litebucket_snapshot_chunks gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_snapshot_chunks{{prefix=\"{p}\"}} {}\n", s.snapshot_chunks));
    }
    out.push_str("# HELP litebucket_staged_pages Unflushed batched pages currently buffered in RAM.\n");
    out.push_str("# TYPE litebucket_staged_pages gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_staged_pages{{prefix=\"{p}\"}} {}\n", s.staged_pages));
    }
    out.push_str("# HELP litebucket_unflushed_age_ms Milliseconds since oldest staged batched commit awaiting S3/R2 flush.\n");
    out.push_str("# TYPE litebucket_unflushed_age_ms gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_unflushed_age_ms{{prefix=\"{p}\"}} {}\n", s.unflushed_age_ms));
    }
    out.push_str("# HELP litebucket_commits_total Total committed SQLite write transactions.\n");
    out.push_str("# TYPE litebucket_commits_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_commits_total{{prefix=\"{p}\"}} {}\n", s.commits));
    }
    out.push_str("# HELP litebucket_flushes_total Total LTX frames flushed to S3/R2.\n");
    out.push_str("# TYPE litebucket_flushes_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_flushes_total{{prefix=\"{p}\"}} {}\n", s.flushes));
    }
    out.push_str("# HELP litebucket_cache_hits_total Page cache hits by tier (l1=RAM, l2=SSD).\n");
    out.push_str("# TYPE litebucket_cache_hits_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_cache_hits_total{{prefix=\"{p}\",tier=\"l1\"}} {}\n", s.cache_hits));
        out.push_str(&format!("litebucket_cache_hits_total{{prefix=\"{p}\",tier=\"l2\"}} {}\n", s.disk_cache_hits));
    }
    out.push_str("# HELP litebucket_hotlist_pages_warmed Number of manifest hotlist pages warmed into L1 RAM.\n");
    out.push_str("# TYPE litebucket_hotlist_pages_warmed gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_hotlist_pages_warmed{{prefix=\"{p}\"}} {}\n", s.hotlist_pages_warmed));
    }
    out.push_str("# HELP litebucket_cache_misses_total Page cache misses by tier.\n");
    out.push_str("# TYPE litebucket_cache_misses_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_cache_misses_total{{prefix=\"{p}\",tier=\"l1\"}} {}\n", s.cache_misses));
        out.push_str(&format!("litebucket_cache_misses_total{{prefix=\"{p}\",tier=\"l2\"}} {}\n", s.disk_cache_misses));
    }
    out.push_str("# HELP litebucket_compactions_total Total snapshot compactions performed.\n");
    out.push_str("# TYPE litebucket_compactions_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_compactions_total{{prefix=\"{p}\"}} {}\n", s.compactions));
    }
    out.push_str("# HELP litebucket_fenced_events_total Total S3 412 fencing events handled.\n");
    out.push_str("# TYPE litebucket_fenced_events_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_fenced_events_total{{prefix=\"{p}\"}} {}\n", s.fenced_events));
    }
    out.push_str("# HELP litebucket_stale_pcache_blocks_total Commits hard-fenced before upload by stale SQLite PCache/RESERVED guards.\n");
    out.push_str("# TYPE litebucket_stale_pcache_blocks_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_stale_pcache_blocks_total{{prefix=\"{p}\"}} {}\n", s.stale_pcache_blocks));
    }
    out.push_str("# HELP litebucket_lease_handoffs_total Cooperative write-lease handoffs completed to peer containers.\n");
    out.push_str("# TYPE litebucket_lease_handoffs_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_lease_handoffs_total{{prefix=\"{p}\"}} {}\n", s.lease_handoffs));
    }
    out.push_str("# HELP litebucket_batched_fences_total Batched write-back flushes fenced by S3 412 If-None-Match.\n");
    out.push_str("# TYPE litebucket_batched_fences_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_batched_fences_total{{prefix=\"{p}\"}} {}\n", s.batched_fences));
    }
    out.push_str("# HELP litebucket_singleflight_coalesced_total Concurrent cold page faults coalesced onto an in-flight S3 Range GET.\n");
    out.push_str("# TYPE litebucket_singleflight_coalesced_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_singleflight_coalesced_total{{prefix=\"{p}\"}} {}\n", s.singleflight_coalesced));
    }
    out.push_str("# HELP litebucket_cold_scatter_warnings_total Rate-limited warnings emitted for uncoalesced random cold page miss storms.\n");
    out.push_str("# TYPE litebucket_cold_scatter_warnings_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_cold_scatter_warnings_total{{prefix=\"{p}\"}} {}\n", s.cold_scatter_warnings));
    }
    out.push_str("# HELP litebucket_s3_range_get_duration_ms S3/R2 Range GET latency distribution in milliseconds.\n");
    out.push_str("# TYPE litebucket_s3_range_get_duration_ms histogram\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        let mut cumulative = 0u64;
        for (idx, &bound) in crate::vfs::RANGE_LATENCY_BUCKET_BOUNDS_MS.iter().enumerate() {
            cumulative = cumulative.saturating_add(s.range_latency.buckets[idx]);
            out.push_str(&format!(
                "litebucket_s3_range_get_duration_ms_bucket{{prefix=\"{p}\",le=\"{bound}\"}} {cumulative}\n"
            ));
        }
        cumulative = cumulative.saturating_add(s.range_latency.buckets[6]);
        out.push_str(&format!(
            "litebucket_s3_range_get_duration_ms_bucket{{prefix=\"{p}\",le=\"+Inf\"}} {cumulative}\n"
        ));
        out.push_str(&format!(
            "litebucket_s3_range_get_duration_ms_sum{{prefix=\"{p}\"}} {}\n",
            s.range_latency.sum_ms
        ));
        out.push_str(&format!(
            "litebucket_s3_range_get_duration_ms_count{{prefix=\"{p}\"}} {}\n",
            s.range_latency.count
        ));
    }
    out.push_str("# HELP litebucket_s3_requests_total S3/R2 object-store requests by operation.\n");
    out.push_str("# TYPE litebucket_s3_requests_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_s3_requests_total{{prefix=\"{p}\",op=\"get\"}} {}\n", s.s3.get_requests));
        out.push_str(&format!("litebucket_s3_requests_total{{prefix=\"{p}\",op=\"range\"}} {}\n", s.s3.range_requests));
        out.push_str(&format!("litebucket_s3_requests_total{{prefix=\"{p}\",op=\"put\"}} {}\n", s.s3.put_requests));
        out.push_str(&format!("litebucket_s3_requests_total{{prefix=\"{p}\",op=\"delete\"}} {}\n", s.s3.delete_requests));
    }
    out.push_str("# HELP litebucket_s3_bytes_total Bytes transferred to/from S3/R2.\n");
    out.push_str("# TYPE litebucket_s3_bytes_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_s3_bytes_total{{prefix=\"{p}\",dir=\"up\"}} {}\n", s.s3.bytes_uploaded));
        out.push_str(&format!("litebucket_s3_bytes_total{{prefix=\"{p}\",dir=\"down\"}} {}\n", s.s3.bytes_downloaded));
    }
    out
}

fn escape_prom_label(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

/// Fail closed if any live child virtual CoW branch still holds a `{ps}branches/*.json` pin
/// marker referencing snapshot chunks under `ps`.
fn ensure_no_active_child_branch_pins(
    store: &Arc<dyn BlockingObjectStore>,
    ps: &str,
    display_prefix: &str,
) -> Result<(), VfsError> {
    let pins: Vec<_> = store
        .list_prefix(&format!("{ps}branches/"))?
        .into_iter()
        .filter(|o| o.key.ends_with(".json"))
        .collect();
    if pins.is_empty() {
        return Ok(());
    }
    let owner_clean = ps.trim_end_matches('/');
    let snaps_prefix = format!("{ps}snapshots/");
    let mut active_count = 0usize;
    let mut names = Vec::new();
    for p in &pins {
        let mut retired = false;
        let mut child_name: Option<String> = None;
        if let Ok(obj) = store.get_object(&p.key)
            && let Ok(rec) = serde_json::from_slice::<BranchPinRecord>(&obj.body)
        {
            let child_clean = rec.branch_prefix.trim_matches('/').to_string();
            if !child_clean.is_empty() {
                child_name = Some(child_clean.clone());
                let child_ps = format!("{child_clean}/");
                match store.get_object(&format!("{child_ps}manifest.json")) {
                    Ok(m_obj) => {
                        if let Ok(bm) = serde_json::from_slice::<SnapshotManifest>(&m_obj.body) {
                            let still_refs = bm
                                .parent_prefixes
                                .iter()
                                .any(|par| par.trim_matches('/') == owner_clean)
                                || bm.chunks.iter().any(|c| c.key.starts_with(&snaps_prefix))
                                || bm
                                    .boot_pack_key
                                    .as_deref()
                                    .is_some_and(|k| k.starts_with(&snaps_prefix));
                            if !still_refs {
                                retired = true;
                            }
                        }
                    }
                    Err(S3Error::NotFound(_)) => {
                        // Child manifest is gone: only treat as orphaned if child prefix is empty
                        // (fail closed on any transient list error).
                        if matches!(store.list_prefix(&child_ps), Ok(objs) if objs.is_empty()) {
                            retired = true;
                        }
                    }
                    Err(_) => {
                        // Transient S3 error: fail closed (keep pin active).
                    }
                }
            }
        }
        if retired {
            let _ = store.delete_object(&p.key);
            continue;
        }
        active_count += 1;
        if names.len() < 4
            && let Some(n) = child_name
        {
            names.push(n);
        }
    }
    if active_count > 0 {
        let detail = if names.is_empty() {
            format!("{active_count} active child branch pin(s)")
        } else {
            format!("{active_count} active child branch(es): {}", names.join(", "))
        };
        return Err(VfsError::S3(S3Error::Config(format!(
            "cannot shred or overwrite prefix '{display_prefix}': {detail} still pin its snapshot chunks (shred or compact child branches first)"
        ))));
    }
    Ok(())
}

/// Release any parent `branches/{hash}.json` pin markers held by `branch_ps` before overwriting
/// or shredding `branch_ps`. Retries transient S3 errors and returns `Err` instead of silently
/// leaking parent pins if `manifest.json` or a pin delete fails with a non-NotFound error.
fn release_branch_pins(
    store: &Arc<dyn BlockingObjectStore>,
    branch_ps: &str,
) -> Result<(), VfsError> {
    let manifest_key = format!("{branch_ps}manifest.json");
    let m_obj = match store.get_object(&manifest_key) {
        Ok(obj) => obj,
        Err(S3Error::NotFound(_)) => return Ok(()),
        Err(e) => return Err(VfsError::S3(e)),
    };
    if let Ok(manifest) = serde_json::from_slice::<SnapshotManifest>(&m_obj.body) {
        for parent in &manifest.parent_prefixes {
            if let Ok(parent_ps) = canonical_prefix_slash(parent, false) {
                let pin_key = branch_pin_object_key(&parent_ps, branch_ps);
                let mut last_err = None;
                for _ in 0..5 {
                    match store.delete_object(&pin_key) {
                        Ok(()) | Err(S3Error::NotFound(_)) => {
                            last_err = None;
                            break;
                        }
                        Err(e) => last_err = Some(e),
                    }
                }
                if let Some(e) = last_err {
                    return Err(VfsError::S3(e));
                }
            }
        }
    }
    Ok(())
}

/// Parse a human-friendly TTL duration string (`30s`, `15m`, `24h`, `7d`, or plain seconds `"3600"`)
/// into positive seconds.
pub fn parse_ttl_duration_secs(raw: &str) -> Result<u64, VfsError> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(VfsError::S3(S3Error::Config("TTL duration must not be empty".into())));
    }
    let (num_str, mult) = if let Some(v) = s.strip_suffix('s') {
        (v, 1u64)
    } else if let Some(v) = s.strip_suffix('m') {
        (v, 60u64)
    } else if let Some(v) = s.strip_suffix('h') {
        (v, 3_600u64)
    } else if let Some(v) = s.strip_suffix('d') {
        (v, 86_400u64)
    } else {
        (s, 1u64)
    };
    let n: u64 = num_str.trim().parse().map_err(|_| {
        VfsError::S3(S3Error::Config(format!(
            "invalid TTL duration {raw:?} (expected e.g. 30m, 24h, 7d, or seconds)"
        )))
    })?;
    let secs = n.checked_mul(mult).filter(|&v| v > 0).ok_or_else(|| {
        VfsError::S3(S3Error::Config(format!(
            "TTL duration {raw:?} must be > 0 and within u64 range"
        )))
    })?;
    Ok(secs)
}

/// Summary returned by [`gc_expired_branches_with_store`].
#[derive(Debug, Clone, Serialize)]
pub struct BranchGcReport {
    pub scanned_pins: usize,
    pub expired_branches: usize,
    pub reaped_prefixes: Vec<String>,
    pub skipped_live_children: Vec<String>,
    pub deleted_objects: usize,
    pub dry_run: bool,
}

/// Summary returned by [`rekey_envelope_with_store`].
#[derive(Debug, Clone, Serialize)]
pub struct EnvelopeRekeyReport {
    pub prefix: String,
    pub mode: String, // "envelope_1put" or "migrated_to_envelope"
    pub txid: u64,
    pub chunks_rewritten: usize,
    pub s3_puts: usize,
    pub kek_id: Option<String>,
}

/// Instant 1-PUT virtual Copy-on-Write database branch (Neon-style branching on S3/R2).
///
/// See [`branch_sqlite_prefix_with_store_ttl`] for optional branch expiration TTL (`--ttl`).
#[allow(clippy::too_many_arguments)]
pub fn branch_sqlite_prefix_with_store_keys(
    store: Arc<dyn BlockingObjectStore>,
    from_prefix: &str,
    to_prefix: &str,
    pin_txid: Option<u64>,
    force: bool,
    src_encryption_key: Option<EncryptionKey>,
    dst_encryption_key: Option<EncryptionKey>,
    same_key: bool,
) -> Result<CloneReport, VfsError> {
    branch_sqlite_prefix_with_store_ttl(
        store,
        from_prefix,
        to_prefix,
        pin_txid,
        force,
        src_encryption_key,
        dst_encryption_key,
        same_key,
        None,
    )
}

/// Instant 1-PUT virtual Copy-on-Write database branch with optional wall-clock expiration TTL
/// (`ttl_secs`) for ephemeral PR preview environments and AI agent sandboxes.
///
/// Reaped automatically when [`gc_expired_branches_with_store`] (`litebucket gc-branches`) runs
/// after expiration, releasing parent GC pins so superseded parent chunks can be reclaimed.
#[allow(clippy::too_many_arguments)]
pub fn branch_sqlite_prefix_with_store_ttl(
    store: Arc<dyn BlockingObjectStore>,
    from_prefix: &str,
    to_prefix: &str,
    pin_txid: Option<u64>,
    force: bool,
    src_encryption_key: Option<EncryptionKey>,
    dst_encryption_key: Option<EncryptionKey>,
    same_key: bool,
    ttl_secs: Option<u64>,
) -> Result<CloneReport, VfsError> {
    let src_ps = canonical_prefix_slash(from_prefix, false)?;
    let dst_ps = canonical_prefix_slash(to_prefix, false)?;
    if src_ps == dst_ps {
        return Err(VfsError::S3(S3Error::Config(format!(
            "refusing to branch prefix '{from_prefix}' onto itself ('{to_prefix}')"
        ))));
    }
    let now_ms = Utc::now().timestamp_millis();
    let expires_at_ms = ttl_secs
        .filter(|&s| s > 0)
        .map(|s| now_ms.saturating_add((s as i64).saturating_mul(1_000)));

    if pin_txid.is_none()
        && same_key
        && let Ok(m_obj) = store.get_object(&format!("{src_ps}manifest.json"))
        && let Ok(src_manifest) = serde_json::from_slice::<SnapshotManifest>(&m_obj.body)
        && validate_snapshot_manifest(&src_manifest, &src_ps, src_encryption_key.is_some()).is_ok()
    {
        let all_chunks_encrypted =
            !src_manifest.chunks.is_empty() && src_manifest.chunks.iter().all(|c| c.encrypted);
        let any_chunk_encrypted = src_manifest.chunks.iter().any(|c| c.encrypted);
        let uniform_encryption = if src_encryption_key.is_some() {
            all_chunks_encrypted
        } else {
            !any_chunk_encrypted
        };

        // Build deduplicated ancestry chain `[from_prefix, ...src.parent_prefixes]`.
        let mut parent_prefixes = Vec::with_capacity(1 + src_manifest.parent_prefixes.len());
        let src_clean = src_ps.trim_end_matches('/').to_string();
        parent_prefixes.push(src_clean);
        for p in &src_manifest.parent_prefixes {
            let clean = p.trim_matches('/').to_string();
            if !clean.is_empty() && !parent_prefixes.iter().any(|x| x == &clean) {
                parent_prefixes.push(clean);
            }
        }

        let mut tail_objs: Vec<(u64, String)> = Vec::new();
        let mut can_virtual = !src_manifest.chunks.is_empty()
            && uniform_encryption
            && parent_prefixes.len() <= MAX_VIRTUAL_BRANCH_ANCESTORS;
        if can_virtual {
            let src_ltx = store.list_prefix(&format!("{src_ps}ltx/"))?;
            for obj in src_ltx {
                if let Some(t) = parse_txid_from_key_pub(&obj.key)
                    && t > src_manifest.snapshot_txid
                {
                    tail_objs.push((t, obj.key));
                }
            }
            for (_, key) in &tail_objs {
                match store
                    .get_range(key, 0, (LTX_HEADER_SIZE - 1) as u64)
                    .ok()
                    .and_then(|b| LtxHeader::decode(&b).ok())
                {
                    Some(hdr) => {
                        if hdr.is_chunk_commit()
                            || hdr.is_encrypted() != src_encryption_key.is_some()
                        {
                            can_virtual = false;
                            break;
                        }
                    }
                    None => {
                        can_virtual = false;
                        break;
                    }
                }
            }
        }

        if can_virtual {
            let dst_has_ltx = !store.list_prefix(&format!("{dst_ps}ltx/"))?.is_empty();
            let dst_has_snaps = !store.list_prefix(&format!("{dst_ps}snapshots/"))?.is_empty();
            let dst_has_manifest = store.get_object(&format!("{dst_ps}manifest.json")).is_ok();
            if dst_has_ltx || dst_has_snaps || dst_has_manifest {
                if !force {
                    return Err(VfsError::S3(S3Error::Config(format!(
                        "destination prefix '{to_prefix}' already exists (pass --force to overwrite)"
                    ))));
                }
                ensure_no_active_child_branch_pins(&store, &dst_ps, to_prefix)?;
                release_branch_pins(&store, &dst_ps)?;
                for sub in ["ltx/", "snapshots/"] {
                    if let Ok(objs) = store.list_prefix(&format!("{dst_ps}{sub}")) {
                        for o in objs {
                            let _ = store.delete_object(&o.key);
                        }
                    }
                }
                let _ = store.delete_object(&format!("{dst_ps}manifest.json"));
                fence_write_lock_epoch(&store, &dst_ps);
            }

            // 1. Fail-closed ordering: write branch pin markers under each owning ancestor prefix
            //    BEFORE publishing the branch manifest so parent compaction GC can never reclaim
            //    any referenced snapshot chunk or boot pack.
            let mut pins_by_owner: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for c in &src_manifest.chunks {
                if let Some((owner_ps, _)) = c.key.split_once("snapshots/") {
                    pins_by_owner
                        .entry(owner_ps.to_string())
                        .or_default()
                        .push(c.key.clone());
                }
            }
            if let Some(ref bp) = src_manifest.boot_pack_key
                && let Some((owner_ps, _)) = bp.split_once("snapshots/")
            {
                pins_by_owner
                    .entry(owner_ps.to_string())
                    .or_default()
                    .push(bp.clone());
            }
            let mut written_pin_keys: Vec<String> = Vec::new();
            for (owner_ps, pinned_keys) in pins_by_owner {
                let pin_key = branch_pin_object_key(&owner_ps, &dst_ps);
                let pin_rec = BranchPinRecord {
                    branch_prefix: dst_ps.trim_end_matches('/').to_string(),
                    manifest_txid: src_manifest.snapshot_txid,
                    pinned_keys,
                    created_at_ms: now_ms,
                    expires_at_ms,
                };
                let pin_bytes = serde_json::to_vec(&pin_rec).unwrap();
                // Track BEFORE PUT so even an ambiguous 503 (object landed, response lost) is rolled back!
                written_pin_keys.push(pin_key.clone());
                if let Err(e) = store.put_object(&pin_key, pin_bytes) {
                    for k in &written_pin_keys {
                        for _ in 0..16 {
                            if matches!(store.delete_object(k), Ok(()) | Err(S3Error::NotFound(_))) {
                                break;
                            }
                        }
                    }
                    return Err(VfsError::S3(e));
                }
            }

            // 2. Copy only uncompacted tail LTX frames (0 snapshot chunk copies!).
            let mut head_txid = src_manifest.snapshot_txid;
            let mut written_ltx_keys: Vec<String> = Vec::new();
            for (t, key) in tail_objs {
                let fname = key.rsplit('/').next().unwrap_or("frame.ltx");
                let dst_ltx_key = format!("{dst_ps}ltx/{fname}");
                written_ltx_keys.push(dst_ltx_key.clone());
                if let Err(e) = store.copy_object(&key, &dst_ltx_key) {
                    for k in written_ltx_keys.iter().chain(written_pin_keys.iter()) {
                        for _ in 0..16 {
                            if matches!(store.delete_object(k), Ok(()) | Err(S3Error::NotFound(_))) {
                                break;
                            }
                        }
                    }
                    return Err(VfsError::S3(e));
                }
                if t > head_txid {
                    head_txid = t;
                }
            }

            // 3. Publish virtual CoW manifest pointing directly at immutable parent chunks!
            let mut dst_manifest = src_manifest.clone();
            let fork_parent_clean = src_ps.trim_end_matches('/').to_string();
            dst_manifest.parent_prefixes = parent_prefixes;
            dst_manifest.expires_at_ms = expires_at_ms;
            dst_manifest.fork_parent_prefix = Some(fork_parent_clean);
            dst_manifest.fork_txid = Some(head_txid);
            // Re-wrap envelope DEK with destination branch prefix AAD so the branch shares
            // immutable parent chunks (same DEK) while preventing cross-prefix AAD replay!
            if let Some(ref src_wd) = src_manifest.wrapped_dek {
                let src_kek = src_encryption_key
                    .as_ref()
                    .ok_or_else(|| {
                        VfsError::Ltx(crate::ltx::LtxError::Crypto(
                            "encryption key required to re-wrap envelope DEK for branch".into(),
                        ))
                    })?;
                let dst_kek = dst_encryption_key.as_ref().unwrap_or(src_kek);
                let dek = src_kek
                    .unwrap_dek(src_wd, from_prefix)
                    .map_err(|e| VfsError::Ltx(crate::ltx::LtxError::Crypto(e)))?;
                let rewrapped = dst_kek
                    .wrap_dek(&dek, to_prefix, src_wd.kek_id.clone())
                    .map_err(|e| VfsError::Ltx(crate::ltx::LtxError::Crypto(e)))?;
                dst_manifest.wrapped_dek = Some(rewrapped);
            }
            let manifest_bytes = serde_json::to_vec(&dst_manifest).unwrap();
            let uploaded = manifest_bytes.len();
            let dst_manifest_key = format!("{dst_ps}manifest.json");
            if let Err(e) = store.put_object(&dst_manifest_key, manifest_bytes) {
                // Fail-closed rollback order: delete manifest first (in case of ambiguous 503 PUT),
                // then copied tail LTX frames, and only finally release parent pin markers.
                for k in std::iter::once(&dst_manifest_key)
                    .chain(written_ltx_keys.iter())
                    .chain(written_pin_keys.iter())
                {
                    for _ in 0..16 {
                        if matches!(store.delete_object(k), Ok(()) | Err(S3Error::NotFound(_))) {
                            break;
                        }
                    }
                }
                return Err(VfsError::S3(e));
            }

            return Ok(CloneReport {
                source_prefix: from_prefix.to_string(),
                dest_prefix: to_prefix.to_string(),
                source_txid: head_txid,
                source_timestamp_iso: Some(format_ts_iso(src_manifest.updated_at_ms)),
                redacted: false,
                zero_copy: true,
                virtual_branch: true,
                commit_pages: src_manifest.commit_pages,
                bytes_uploaded: uploaded,
                dest_txid: head_txid,
                integrity_check: "ok".into(),
            });
        }
    }

    let rep = clone_sqlite_prefix_with_store_keys(
        Arc::clone(&store),
        from_prefix,
        to_prefix,
        pin_txid,
        None,
        force,
        src_encryption_key,
        dst_encryption_key,
        same_key,
    )?;
    // Record fork lineage (and optional TTL) on the cloned branch manifest so 3-way SQL `merge`
    // can automatically resolve the common ancestor `parent@fork_txid` even on full/--at branches.
    {
        let dst_ps = canonical_prefix_slash(to_prefix, false)?;
        let dst_manifest_key = format!("{dst_ps}manifest.json");
        if let Ok(m_obj) = store.get_object(&dst_manifest_key)
            && let Ok(mut m) = serde_json::from_slice::<SnapshotManifest>(&m_obj.body)
        {
            if let Some(exp) = expires_at_ms {
                m.expires_at_ms = Some(exp);
            }
            m.fork_parent_prefix = Some(src_ps.trim_end_matches('/').to_string());
            m.fork_txid = Some(rep.source_txid);
            let body = serde_json::to_vec(&m).unwrap();
            store.put_object(&dst_manifest_key, body)?;
        }
    }
    Ok(rep)
}

/// Permanently delete every object under `{prefix}/` (snapshots, LTX history, manifest, write lease)
/// for GDPR/SOC2 tenant offboarding and cryptographic shredding, verifying zero objects remain.
pub fn shred_prefix_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
) -> Result<ShredReport, VfsError> {
    let ps = canonical_prefix_slash(prefix, false)?;
    // Fail closed if live child virtual CoW branches still pin snapshot chunks under this prefix!
    ensure_no_active_child_branch_pins(&store, &ps, prefix)?;
    crate::vfs::invalidate_prefetched_prefix(prefix);
    // Release any parent virtual-branch GC pin markers BEFORE deleting our manifest.json.
    release_branch_pins(&store, &ps)?;
    let objs = store.list_prefix(&ps)?;
    let mut deleted_objects = 0usize;
    let mut deleted_bytes = 0u64;
    for obj in objs {
        store.delete_object(&obj.key)?;
        deleted_objects += 1;
        deleted_bytes += obj.size;
    }
    let remaining_objects = store.list_prefix(&ps)?.len();
    Ok(ShredReport {
        prefix: prefix.to_string(),
        deleted_objects,
        deleted_bytes,
        remaining_objects,
    })
}

/// Reap expired ephemeral CoW branches (`litebucket branch --ttl ...` -> `litebucket gc-branches`).
///
/// Scans `{parent_prefix}/branches/*.json` (fast O(branches) path when `parent_prefix` is a DB
/// prefix with `manifest.json`), or scans both `*/branches/*.json` AND `*/manifest.json` when
/// `parent_prefix` is a namespace prefix (e.g. `previews`) or `None` (entire bucket) so even
/// ephemeral branches that compacted and detached from their parent are always reaped.
///
/// Checks `expires_at_ms <= now_ms` (double-checking live `manifest.json` so refreshed TTLs are
/// never prematurely reaped), skips any expired branch that still has live child branch pins,
/// shreds expired branches, and deletes stale parent pin markers so parent compaction GC can
/// reclaim superseded chunks.
pub fn gc_expired_branches_with_store(
    store: Arc<dyn BlockingObjectStore>,
    parent_prefix: Option<&str>,
    now_ms_override: Option<i64>,
    dry_run: bool,
) -> Result<BranchGcReport, VfsError> {
    let now_ms = now_ms_override.unwrap_or_else(|| Utc::now().timestamp_millis());
    let (pin_keys, manifest_keys): (Vec<String>, Vec<String>) =
        match parent_prefix.map(str::trim).filter(|s| !s.is_empty()) {
            Some(p) => {
                let ps = canonical_prefix_slash(p, false)?;
                let is_db_prefix = match store.get_object(&format!("{ps}manifest.json")) {
                    Ok(_) => true,
                    Err(S3Error::NotFound(_)) => false,
                    Err(e) => return Err(VfsError::S3(e)),
                };
                if is_db_prefix {
                    // Fast O(branches) path for a parent database prefix: avoid listing `ltx/`.
                    let pins = store
                        .list_prefix(&format!("{ps}branches/"))?
                        .into_iter()
                        .filter(|o| o.key.contains("/branches/") && o.key.ends_with(".json"))
                        .map(|o| o.key)
                        .collect();
                    (pins, Vec::new())
                } else {
                    // Namespace prefix (e.g. `previews` or `agent-sandboxes`): discover both
                    // virtual branch pins AND detached/compacted ephemeral manifests.
                    let listed = store.list_prefix(&ps)?;
                    let mut pins = Vec::new();
                    let mut manifests = Vec::new();
                    for o in listed {
                        if o.key.contains("/branches/") && o.key.ends_with(".json") {
                            pins.push(o.key);
                        } else if o.key.ends_with("/manifest.json") {
                            manifests.push(o.key);
                        }
                    }
                    (pins, manifests)
                }
            }
            None => {
                let listed = store.list_prefix("")?;
                let mut pins = Vec::new();
                let mut manifests = Vec::new();
                for o in listed {
                    if o.key.contains("/branches/") && o.key.ends_with(".json") {
                        pins.push(o.key);
                    } else if o.key.ends_with("/manifest.json") {
                        manifests.push(o.key);
                    }
                }
                (pins, manifests)
            }
        };

    let mut scanned_pins = 0usize;
    let mut expired_branches = 0usize;
    let mut reaped_prefixes = Vec::new();
    let mut skipped_live_children = Vec::new();
    let mut deleted_objects = 0usize;
    let mut seen_branches = std::collections::HashSet::new();
    let mut reaped_set = std::collections::HashSet::new();

    for pin_key in pin_keys {
        scanned_pins += 1;
        let obj = match store.get_object(&pin_key) {
            Ok(o) => o,
            Err(S3Error::NotFound(_)) => continue,
            Err(e) => return Err(VfsError::S3(e)),
        };
        let Ok(pin_rec) = serde_json::from_slice::<BranchPinRecord>(&obj.body) else {
            continue;
        };
        let Some(pin_exp) = pin_rec.expires_at_ms else {
            continue;
        };
        if pin_exp > now_ms {
            continue;
        }
        let branch_pfx = pin_rec.branch_prefix.trim_matches('/').to_string();
        if branch_pfx.is_empty() {
            continue;
        }
        let branch_ps = canonical_prefix_slash(&branch_pfx, false)?;

        // Double-check live branch manifest: if the branch's TTL was extended (or cleared), skip it!
        match store.get_object(&format!("{branch_ps}manifest.json")) {
            Ok(m_obj) => {
                if let Ok(m) = serde_json::from_slice::<SnapshotManifest>(&m_obj.body) {
                    match m.expires_at_ms {
                        Some(m_exp) if m_exp > now_ms => continue,
                        None => continue,
                        Some(_) => {}
                    }
                }
            }
            Err(S3Error::NotFound(_)) => {
                // Orphaned pin for an already-deleted branch — safe to remove pin!
            }
            Err(e) => return Err(VfsError::S3(e)),
        }

        if !seen_branches.insert(branch_pfx.clone()) {
            // Only remove a secondary ancestor pin if this branch was actually reaped
            // (never unpin a branch that was skipped due to live child pins!).
            if !dry_run
                && reaped_set.contains(&branch_pfx)
                && matches!(store.delete_object(&pin_key), Ok(()))
            {
                deleted_objects += 1;
            }
            continue;
        }

        expired_branches += 1;
        if ensure_no_active_child_branch_pins(&store, &branch_ps, &branch_pfx).is_err() {
            skipped_live_children.push(branch_pfx);
            continue;
        }

        if dry_run {
            reaped_prefixes.push(branch_pfx);
            continue;
        }

        let shred_rep = shred_prefix_with_store(Arc::clone(&store), &branch_pfx)?;
        deleted_objects += shred_rep.deleted_objects;
        // Also ensure this pin key is deleted even if the branch manifest had already vanished
        match store.delete_object(&pin_key) {
            Ok(()) => deleted_objects += 1,
            Err(S3Error::NotFound(_)) => {}
            Err(e) => return Err(VfsError::S3(e)),
        }
        reaped_set.insert(branch_pfx.clone());
        reaped_prefixes.push(branch_pfx);
    }

    // Also reap expired branches discovered via `{prefix}/manifest.json` (covers compacted/detached
    // ephemeral branches whose parent pin was retired, plus `--full --ttl` branches).
    for manifest_key in manifest_keys {
        let Some(branch_pfx) = manifest_key.strip_suffix("/manifest.json") else {
            continue;
        };
        let branch_pfx = branch_pfx.trim_matches('/').to_string();
        if branch_pfx.is_empty() || seen_branches.contains(&branch_pfx) {
            continue;
        }
        let m_obj = match store.get_object(&manifest_key) {
            Ok(o) => o,
            Err(S3Error::NotFound(_)) => continue,
            Err(e) => return Err(VfsError::S3(e)),
        };
        let Ok(m) = serde_json::from_slice::<SnapshotManifest>(&m_obj.body) else {
            continue;
        };
        let Some(m_exp) = m.expires_at_ms else {
            continue;
        };
        if m_exp > now_ms {
            continue;
        }
        seen_branches.insert(branch_pfx.clone());
        expired_branches += 1;
        let branch_ps = canonical_prefix_slash(&branch_pfx, false)?;
        if ensure_no_active_child_branch_pins(&store, &branch_ps, &branch_pfx).is_err() {
            skipped_live_children.push(branch_pfx);
            continue;
        }
        if dry_run {
            reaped_prefixes.push(branch_pfx);
            continue;
        }
        let shred_rep = shred_prefix_with_store(Arc::clone(&store), &branch_pfx)?;
        deleted_objects += shred_rep.deleted_objects;
        reaped_set.insert(branch_pfx.clone());
        reaped_prefixes.push(branch_pfx);
    }

    reaped_prefixes.sort();
    skipped_live_children.sort();
    Ok(BranchGcReport {
        scanned_pins,
        expired_branches,
        reaped_prefixes,
        skipped_live_children,
        deleted_objects,
        dry_run,
    })
}

/// **1-PUT O(1) Master KEK Rotation** (or seamless one-time migration from direct key to envelope
/// encryption) via AES-256-GCM DEK wrapping in `manifest.json`.
///
/// - When `manifest.json` already carries `wrapped_dek`: unwraps the per-DB DEK with `current_kek`,
///   re-wraps it under `new_kek` (bound to `prefix` AAD), and updates `manifest.json` with a single
///   conditional `If-Match` PUT (`chunks_rewritten == 0`, `s3_puts == 1` even on a 100 GB database!).
/// - When `manifest.json` does not yet carry `wrapped_dek` (legacy direct-key DB): generates a fresh
///   random 256-bit DEK, runs [`rekey_prefix_with_store`] once to encrypt chunks under the DEK, and
///   stores `wrapped_dek` (wrapped by `new_kek`) in `manifest.json` so all *future* KEK rotations
///   take exactly 1 PUT!
pub fn rekey_envelope_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    current_kek: EncryptionKey,
    new_kek: EncryptionKey,
    new_kek_id: Option<String>,
) -> Result<EnvelopeRekeyReport, VfsError> {
    let ps = canonical_prefix_slash(prefix, false)?;
    let mkey = format!("{ps}manifest.json");

    // Fast path: 1-PUT atomic `If-Match` CAS re-wrap of existing `wrapped_dek`!
    for _ in 0..4 {
        match store.get_object(&mkey) {
            Ok(existing) => {
                let mut manifest: SnapshotManifest =
                    serde_json::from_slice(&existing.body).map_err(|e| {
                        VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
                    })?;
                if let Some(ref cur_wd) = manifest.wrapped_dek {
                    let dek = current_kek
                        .unwrap_dek(cur_wd, prefix)
                        .map_err(|e| VfsError::Ltx(crate::ltx::LtxError::Crypto(e)))?;
                    let next_wd = new_kek
                        .wrap_dek(&dek, prefix, new_kek_id.clone())
                        .map_err(|e| VfsError::Ltx(crate::ltx::LtxError::Crypto(e)))?;
                    manifest.wrapped_dek = Some(next_wd);
                    manifest.updated_at_ms = Utc::now().timestamp_millis();
                    let body = serde_json::to_vec(&manifest).unwrap();
                    match store.put_if_match(&mkey, body, &existing.etag) {
                        Ok(_) => {
                            crate::vfs::invalidate_prefetched_prefix(prefix);
                            return Ok(EnvelopeRekeyReport {
                                prefix: prefix.to_string(),
                                mode: "envelope_1put".to_string(),
                                txid: manifest.snapshot_txid,
                                chunks_rewritten: 0,
                                s3_puts: 1,
                                kek_id: new_kek_id,
                            });
                        }
                        Err(S3Error::PreconditionFailed(_)) => continue,
                        Err(e) => return Err(VfsError::S3(e)),
                    }
                }
                // Not yet envelope-encrypted -> fall through to one-time migration below.
                break;
            }
            Err(S3Error::NotFound(_)) => break,
            Err(e) => return Err(VfsError::S3(e)),
        }
    }

    // One-time migration: direct-key (or plaintext) DB -> envelope-encrypted DB with random DEK.
    let dek = EncryptionKey::generate_random();
    let rekey_rep = rekey_prefix_with_store(
        Arc::clone(&store),
        prefix,
        dek.clone(),
        Some(current_kek),
    )?;
    let wrapped = new_kek
        .wrap_dek(&dek, prefix, new_kek_id.clone())
        .map_err(|e| VfsError::Ltx(crate::ltx::LtxError::Crypto(e)))?;

    for _ in 0..4 {
        let existing = store.get_object(&mkey)?;
        let mut manifest: SnapshotManifest =
            serde_json::from_slice(&existing.body).map_err(|e| {
                VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
            })?;
        manifest.wrapped_dek = Some(wrapped.clone());
        manifest.updated_at_ms = Utc::now().timestamp_millis();
        let body = serde_json::to_vec(&manifest).unwrap();
        match store.put_if_match(&mkey, body, &existing.etag) {
            Ok(_) => {
                crate::vfs::invalidate_prefetched_prefix(prefix);
                return Ok(EnvelopeRekeyReport {
                    prefix: prefix.to_string(),
                    mode: "migrated_to_envelope".to_string(),
                    txid: rekey_rep.new_txid,
                    chunks_rewritten: rekey_rep.chunks_reencrypted,
                    s3_puts: rekey_rep.chunks_reencrypted + 3,
                    kek_id: new_kek_id,
                });
            }
            Err(S3Error::PreconditionFailed(_)) => continue,
            Err(e) => return Err(VfsError::S3(e)),
        }
    }
    Err(VfsError::Fenced)
}

/// Update or clear (`ttl_secs = None`) the wall-clock TTL on a branch's `manifest.json` via
/// 1-PUT `If-Match` CAS, and mirror the updated expiration onto any ancestor GC pin records so
/// `litebucket gc-branches` immediately respects extended or persisted branches.
pub fn set_branch_ttl_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    ttl_secs: Option<u64>,
) -> Result<BranchTtlReport, VfsError> {
    if ttl_secs == Some(0) {
        return Err(VfsError::S3(S3Error::Config(
            "TTL must be greater than zero (pass None / --clear to persist permanently)".into(),
        )));
    }
    let ps = canonical_prefix_slash(prefix, false)?;
    let mkey = format!("{ps}manifest.json");
    let now_ms = Utc::now().timestamp_millis();
    let expires_at_ms = ttl_secs.map(|s| now_ms.saturating_add((s as i64).saturating_mul(1_000)));

    let mut parent_prefixes = Vec::new();
    let mut committed = false;
    for _ in 0..4 {
        let existing = store.get_object(&mkey)?;
        let mut manifest: SnapshotManifest =
            serde_json::from_slice(&existing.body).map_err(|e| {
                VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
            })?;
        manifest.expires_at_ms = expires_at_ms;
        manifest.updated_at_ms = now_ms;
        parent_prefixes = manifest.parent_prefixes.clone();
        let body = serde_json::to_vec(&manifest).unwrap();
        match store.put_if_match(&mkey, body, &existing.etag) {
            Ok(_) => {
                committed = true;
                break;
            }
            Err(S3Error::PreconditionFailed(_)) => continue,
            Err(e) => return Err(VfsError::S3(e)),
        }
    }
    if !committed {
        return Err(VfsError::Fenced);
    }

    let mut updated_parent_pins = 0usize;
    for parent in &parent_prefixes {
        if let Ok(parent_ps) = canonical_prefix_slash(parent, false) {
            let pin_key = branch_pin_object_key(&parent_ps, &ps);
            if let Ok(pin_obj) = store.get_object(&pin_key)
                && let Ok(mut rec) = serde_json::from_slice::<BranchPinRecord>(&pin_obj.body)
            {
                rec.expires_at_ms = expires_at_ms;
                let pin_bytes = serde_json::to_vec(&rec).unwrap();
                if store.put_object(&pin_key, pin_bytes).is_ok() {
                    updated_parent_pins += 1;
                }
            }
        }
    }
    crate::vfs::invalidate_prefetched_prefix(prefix);

    Ok(BranchTtlReport {
        prefix: prefix.to_string(),
        expires_at_ms,
        expires_at_iso: expires_at_ms.map(format_ts_iso),
        persistent: expires_at_ms.is_none(),
        updated_parent_pins,
    })
}

type PrefixHeadMeta = (Option<SnapshotManifest>, u64, Vec<(u64, u64)>);

fn read_prefix_head_meta(
    store: &Arc<dyn BlockingObjectStore>,
    ps: &str,
) -> Result<PrefixHeadMeta, VfsError> {
    let manifest = match store.get_object(&format!("{ps}manifest.json")) {
        Ok(obj) => Some(serde_json::from_slice::<SnapshotManifest>(&obj.body).map_err(|e| {
            VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
        })?),
        Err(S3Error::NotFound(_)) => None,
        Err(e) => return Err(VfsError::S3(e)),
    };
    let snap_txid = manifest.as_ref().map(|m| m.snapshot_txid).unwrap_or(0);
    let mut head_txid = snap_txid;
    let mut tail_ltx = Vec::new();
    for obj in store.list_prefix(&format!("{ps}ltx/"))? {
        if let Some(t) = parse_txid_from_key_pub(&obj.key) {
            if t > head_txid {
                head_txid = t;
            }
            if t > snap_txid {
                tail_ltx.push((t, obj.size));
            }
        }
    }
    Ok((manifest, head_txid, tail_ltx))
}

fn read_user_table_summary(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    head_txid: u64,
    key: Option<EncryptionKey>,
) -> Result<BTreeMap<String, (String, i64)>, VfsError> {
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = key;
    opts.pin_txid = Some(head_txid);
    opts.disk_cache_bytes = 0;
    let db = S3SqliteDb::open_with_store(store, opts)?;
    let mut stmt = db.conn().prepare(
        "SELECT name, COALESCE(sql, '') FROM sqlite_master \
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )?;
    let tables: Vec<(String, String)> = stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);

    let mut out = BTreeMap::new();
    for (name, ddl) in tables {
        let escaped = name.replace('"', "\"\"");
        let count: i64 = db
            .conn()
            .query_row(&format!("SELECT COUNT(*) FROM \"{escaped}\""), [], |r| r.get(0))?;
        out.insert(name, (ddl, count));
    }
    Ok(out)
}

#[derive(Debug, Clone)]
enum SqlVal {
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
    fn from_rusqlite(v: rusqlite::types::Value) -> Self {
        match v {
            rusqlite::types::Value::Null => Self::Null,
            rusqlite::types::Value::Integer(i) => Self::Integer(i),
            rusqlite::types::Value::Real(f) => Self::Real(f),
            rusqlite::types::Value::Text(s) => Self::Text(s),
            rusqlite::types::Value::Blob(b) => Self::Blob(b),
        }
    }

    fn to_rusqlite(&self) -> rusqlite::types::Value {
        match self {
            Self::Null => rusqlite::types::Value::Null,
            Self::Integer(i) => rusqlite::types::Value::Integer(*i),
            Self::Real(f) => rusqlite::types::Value::Real(*f),
            Self::Text(s) => rusqlite::types::Value::Text(s.clone()),
            Self::Blob(b) => rusqlite::types::Value::Blob(b.clone()),
        }
    }

    fn to_json(&self) -> serde_json::Value {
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
struct TableSnapshot {
    ddl: String,
    columns: Vec<String>,
    pk_columns: Vec<String>,
    uses_rowid: bool,
    rows: BTreeMap<Vec<SqlVal>, Vec<SqlVal>>,
}

fn quote_sql_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn row_to_json_map(columns: &[String], vals: &[SqlVal]) -> serde_json::Map<String, serde_json::Value> {
    let mut m = serde_json::Map::with_capacity(columns.len());
    for (col, val) in columns.iter().zip(vals.iter()) {
        m.insert(col.clone(), val.to_json());
    }
    m
}

fn pk_to_json_map(pk_cols: &[String], pk_vals: &[SqlVal]) -> serde_json::Map<String, serde_json::Value> {
    let mut m = serde_json::Map::with_capacity(pk_cols.len());
    for (col, val) in pk_cols.iter().zip(pk_vals.iter()) {
        m.insert(col.clone(), val.to_json());
    }
    m
}

fn read_user_table_snapshots(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    pin_txid: u64,
    key: Option<EncryptionKey>,
) -> Result<BTreeMap<String, TableSnapshot>, VfsError> {
    if pin_txid == 0 {
        return Ok(BTreeMap::new());
    }
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = key;
    opts.pin_txid = Some(pin_txid);
    opts.disk_cache_bytes = 0;
    let db = S3SqliteDb::open_with_store(store, opts)?;

    let mut stmt = db.conn().prepare(
        "SELECT name, COALESCE(sql, '') FROM sqlite_master \
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )?;
    let tables: Vec<(String, String)> = stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);

    let mut out = BTreeMap::new();
    for (name, ddl) in tables {
        let qname = quote_sql_ident(&name);
        let mut info_stmt = db.conn().prepare(&format!("PRAGMA table_info({qname})"))?;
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
        let mut row_stmt = db.conn().prepare(&query)?;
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
                let pk_vals: Vec<SqlVal> = pk_col_indices.iter().map(|&idx| vals[idx].clone()).collect();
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
    let mut all_pks: std::collections::BTreeSet<&Vec<SqlVal>> = std::collections::BTreeSet::new();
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
                let before_map = row_to_json_map(b_cols, before_vals);
                let after_map = row_to_json_map(br_cols, after_vals);
                let same = b_cols == br_cols && before_vals == after_vals;
                if !same {
                    modified += 1;
                    if changes.len() < max_rows {
                        let mut col_names: std::collections::BTreeSet<&str> =
                            std::collections::BTreeSet::new();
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

/// Compare a base database prefix and a branch prefix directly in S3/R2 without downloading full
/// database files. Reports chunk sharing/divergence, tail LTX delta, estimated changed bytes, and
/// (when `include_tables` is `true`) per-table schema & row-count deltas.
pub fn diff_prefixes_with_store(
    store: Arc<dyn BlockingObjectStore>,
    base_prefix: &str,
    branch_prefix: &str,
    base_key: Option<EncryptionKey>,
    branch_key: Option<EncryptionKey>,
    include_tables: bool,
) -> Result<DiffReport, VfsError> {
    diff_prefixes_with_store_opts(
        store,
        base_prefix,
        branch_prefix,
        base_key,
        branch_key,
        include_tables,
        false,
        200,
    )
}

/// Extended version of [`diff_prefixes_with_store`] supporting exact **row-level diffs**
/// (`include_rows = true`, capped at `max_rows_per_table` changed rows emitted per table).
#[allow(clippy::too_many_arguments)]
pub fn diff_prefixes_with_store_opts(
    store: Arc<dyn BlockingObjectStore>,
    base_prefix: &str,
    branch_prefix: &str,
    base_key: Option<EncryptionKey>,
    branch_key: Option<EncryptionKey>,
    include_tables: bool,
    include_rows: bool,
    max_rows_per_table: usize,
) -> Result<DiffReport, VfsError> {
    let base_ps = canonical_prefix_slash(base_prefix, false)?;
    let branch_ps = canonical_prefix_slash(branch_prefix, false)?;
    let base_clean = base_ps.trim_end_matches('/');

    let (base_manifest, base_txid, base_tail) = read_prefix_head_meta(&store, &base_ps)?;
    let (branch_manifest, branch_txid, branch_tail) = read_prefix_head_meta(&store, &branch_ps)?;

    let base_chunk_keys: std::collections::HashSet<&str> = base_manifest
        .as_ref()
        .map(|m| m.chunks.iter().map(|c| c.key.as_str()).collect())
        .unwrap_or_default();

    let mut shared_chunks = 0usize;
    let mut divergent_chunks = 0usize;
    let mut estimated_changed_bytes = 0u64;
    if let Some(ref bm) = branch_manifest {
        for c in &bm.chunks {
            if base_chunk_keys.contains(c.key.as_str()) {
                shared_chunks += 1;
            } else {
                divergent_chunks += 1;
                estimated_changed_bytes = estimated_changed_bytes
                    .saturating_add((c.page_count as u64).saturating_mul(bm.page_size as u64));
            }
        }
    }
    for &(_, sz) in &branch_tail {
        estimated_changed_bytes = estimated_changed_bytes.saturating_add(sz);
    }

    let is_virtual_descendant = branch_manifest
        .as_ref()
        .map(|m| m.parent_prefixes.iter().any(|p| p.trim_matches('/') == base_clean))
        .unwrap_or(false);
    let fork_txid = branch_manifest.as_ref().and_then(|m| {
        if m.fork_parent_prefix
            .as_deref()
            .map(|p| p.trim_matches('/') == base_clean)
            .unwrap_or(false)
        {
            m.fork_txid
        } else {
            None
        }
    });

    let page_size = branch_manifest
        .as_ref()
        .or(base_manifest.as_ref())
        .map(|m| m.page_size)
        .unwrap_or(4096);
    let base_commit_pages = base_manifest.as_ref().map(|m| m.commit_pages).unwrap_or(0);
    let branch_commit_pages = branch_manifest.as_ref().map(|m| m.commit_pages).unwrap_or(0);

    let mut total_tables_compared = 0usize;
    let mut changed_tables = Vec::new();
    let mut row_diffs = Vec::new();
    if include_rows {
        let cap = max_rows_per_table.max(1);
        let base_snaps =
            read_user_table_snapshots(Arc::clone(&store), base_prefix, base_txid, base_key)?;
        let branch_snaps =
            read_user_table_snapshots(Arc::clone(&store), branch_prefix, branch_txid, branch_key)?;
        let mut all_names: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        all_names.extend(base_snaps.keys().cloned());
        all_names.extend(branch_snaps.keys().cloned());
        total_tables_compared = all_names.len();

        for name in all_names {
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
    } else if include_tables {
        let base_tables = if base_txid > 0 {
            read_user_table_summary(Arc::clone(&store), base_prefix, base_txid, base_key)?
        } else {
            BTreeMap::new()
        };
        let branch_tables = if branch_txid > 0 {
            read_user_table_summary(Arc::clone(&store), branch_prefix, branch_txid, branch_key)?
        } else {
            BTreeMap::new()
        };
        let mut all_names: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        all_names.extend(base_tables.keys().cloned());
        all_names.extend(branch_tables.keys().cloned());
        total_tables_compared = all_names.len();

        for name in all_names {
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

    Ok(DiffReport {
        base_prefix: base_prefix.to_string(),
        branch_prefix: branch_prefix.to_string(),
        base_txid,
        branch_txid,
        base_commit_pages,
        branch_commit_pages,
        page_size,
        is_virtual_descendant,
        shared_chunks,
        divergent_chunks,
        base_tail_ltx_frames: base_tail.len(),
        branch_tail_ltx_frames: branch_tail.len(),
        estimated_changed_bytes,
        total_tables_compared,
        changed_tables,
        fork_txid,
        row_diffs,
    })
}

/// **Atomic CAS Fast-Forward Branch Promote** (`litebucket promote`):
///
/// Promotes `branch_prefix` onto `target_prefix` atomically:
/// 1. Verifies `target_prefix`'s head txid matches `expect_target_txid` when provided (unless
///    `force = true`), preventing silent clobbering of concurrent production writes.
/// 2. Verifies `PRAGMA integrity_check == ok` on `branch_prefix` and compacts any uncompacted
///    tail LTX on `branch_prefix` so untouched parent chunks remain zero-copy shared.
/// 3. Reuses chunks already owned by `{target_prefix}/snapshots/` in-place (0 copies!) and
///    server-side `CopyObject`s only dirty chunks into `{target_prefix}/snapshots/`.
/// 4. Commits an atomic `LTX_FLAG_CHUNK_COMMIT` frame at `target_txid + 1` via
///    `PUT If-None-Match: *` (rolling back newly copied chunks if a live writer raced us!),
///    updates `{target_prefix}/manifest.json` via `If-Match` CAS (preserving `target`'s live
///    `wrapped_dek` & `expires_at_ms`), and advances `write_lock.json` epoch so live replicas
///    catch up immediately.
#[allow(clippy::too_many_arguments)]
pub fn promote_branch_with_store(
    store: Arc<dyn BlockingObjectStore>,
    branch_prefix: &str,
    target_prefix: &str,
    expect_target_txid: Option<u64>,
    force: bool,
    branch_key: Option<EncryptionKey>,
    target_key: Option<EncryptionKey>,
) -> Result<PromoteReport, VfsError> {
    let branch_ps = canonical_prefix_slash(branch_prefix, false)?;
    let target_ps = canonical_prefix_slash(target_prefix, false)?;
    if branch_ps == target_ps {
        return Err(VfsError::S3(S3Error::Config(format!(
            "refusing to promote prefix '{branch_prefix}' onto itself"
        ))));
    }

    let (target_manifest_opt, target_head_txid, _) = read_prefix_head_meta(&store, &target_ps)?;
    if let Some(exp) = expect_target_txid
        && !force
        && target_head_txid != exp
    {
        return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
            "target '{target_prefix}' diverged: expected txid {exp}, live head is {target_head_txid} (re-branch or pass --force)"
        ))));
    }

    let (branch_manifest_pre, branch_head_txid, branch_tail) =
        read_prefix_head_meta(&store, &branch_ps)?;
    if branch_head_txid == 0 {
        return Err(VfsError::S3(S3Error::NotFound(format!(
            "branch prefix '{branch_prefix}' has no committed data"
        ))));
    }

    // Verify integrity on `branch_prefix` and materialize any uncompacted tail LTX into dirty
    // branch chunks (preserving untouched `{target_ps}snapshots/` chunks for zero-copy reuse!).
    let needs_branch_compact = branch_manifest_pre
        .as_ref()
        .map(|m| m.chunks.is_empty() || !branch_tail.is_empty())
        .unwrap_or(true);
    {
        let mut b_opts = S3VfsOptions::new(branch_prefix);
        b_opts.sync_mode = crate::vfs::SyncMode::Strict;
        b_opts.encryption_key = branch_key.clone();
        b_opts.disk_cache_bytes = 0;
        if let Some(ref m) = branch_manifest_pre
            && m.chunk_pages > 0
        {
            b_opts.snapshot_chunk_pages = m.chunk_pages;
        }
        let b_db = S3SqliteDb::open_with_store(Arc::clone(&store), b_opts)?;
        let check: String = b_db
            .conn()
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
        if check != "ok" {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing to promote corrupt branch '{branch_prefix}' ({check})"
            ))));
        }
        if needs_branch_compact {
            b_db.compact_and_gc()?;
        }
    }

    let branch_manifest_obj = store.get_object(&format!("{branch_ps}manifest.json"))?;
    let branch_manifest: SnapshotManifest =
        serde_json::from_slice(&branch_manifest_obj.body).map_err(|e| {
            VfsError::S3(S3Error::Config(format!("invalid branch manifest: {e}")))
        })?;
    if branch_manifest.chunks.is_empty() {
        return Err(VfsError::S3(S3Error::Config(format!(
            "branch '{branch_prefix}' has no snapshot chunks to promote"
        ))));
    }

    // Verify encryption compatibility before copying chunks into `target`.
    let target_eff_key = match (&target_manifest_opt, &target_key) {
        (Some(tm), Some(tk)) => {
            if let Some(ref wd) = tm.wrapped_dek {
                Some(
                    tk.unwrap_dek(wd, target_prefix)
                        .map_err(|e| VfsError::Ltx(crate::ltx::LtxError::Crypto(e)))?,
                )
            } else {
                Some(tk.clone())
            }
        }
        (Some(tm), None) if tm.wrapped_dek.is_some() => {
            return Err(VfsError::Ltx(crate::ltx::LtxError::Crypto(
                "target encryption key required to promote into envelope-encrypted target".into(),
            )));
        }
        (_, tk) => tk.clone(),
    };
    let branch_eff_key = match (&branch_manifest.wrapped_dek, &branch_key) {
        (Some(wd), Some(bk)) => Some(
            bk.unwrap_dek(wd, branch_prefix)
                .map_err(|e| VfsError::Ltx(crate::ltx::LtxError::Crypto(e)))?,
        ),
        (Some(_), None) => {
            return Err(VfsError::Ltx(crate::ltx::LtxError::Crypto(
                "branch encryption key required to promote envelope-encrypted branch".into(),
            )));
        }
        (None, bk) => bk.clone(),
    };
    let keys_compatible = match (&branch_eff_key, &target_eff_key) {
        (None, None) => !branch_manifest.chunks.iter().any(|c| c.encrypted),
        (Some(bk), Some(tk)) => {
            bk.primary_key_eq(tk) && branch_manifest.chunks.iter().all(|c| c.encrypted)
        }
        _ => false,
    };
    if !keys_compatible {
        return Err(VfsError::S3(S3Error::Config(format!(
            "cannot zero-copy promote '{branch_prefix}' onto '{target_prefix}': encryption keys do not match"
        ))));
    }

    let next_txid = target_head_txid + 1;
    let now_ms = Utc::now().timestamp_millis();
    let target_snaps_prefix = format!("{target_ps}snapshots/");
    let uniq_full = uuid::Uuid::new_v4().simple().to_string();
    let uniq = &uniq_full[..8];

    let mut promoted_chunks = Vec::with_capacity(branch_manifest.chunks.len());
    let mut copied_keys = Vec::new();
    let mut chunks_reused = 0usize;
    let mut chunks_copied = 0usize;

    for (idx, chunk) in branch_manifest.chunks.iter().enumerate() {
        if chunk.key.starts_with(&target_snaps_prefix) {
            promoted_chunks.push(chunk.clone());
            chunks_reused += 1;
        } else {
            let dst_key = format!(
                "{target_snaps_prefix}chunk-{idx:06}-tx{next_txid:016x}-{uniq}.ltx"
            );
            copied_keys.push(dst_key.clone());
            if let Err(e) = store.copy_object(&chunk.key, &dst_key) {
                for k in &copied_keys {
                    let _ = store.delete_object(k);
                }
                return Err(VfsError::S3(e));
            }
            let mut next_chunk = chunk.clone();
            next_chunk.key = dst_key;
            promoted_chunks.push(next_chunk);
            chunks_copied += 1;
        }
    }

    let target_wrapped_dek = target_manifest_opt
        .as_ref()
        .and_then(|m| m.wrapped_dek.clone());
    let target_expires_at_ms = target_manifest_opt
        .as_ref()
        .and_then(|m| m.expires_at_ms);
    let target_fork_parent_prefix = target_manifest_opt
        .as_ref()
        .and_then(|m| m.fork_parent_prefix.clone());
    let target_fork_txid = target_manifest_opt
        .as_ref()
        .and_then(|m| m.fork_txid);

    let promoted_manifest = SnapshotManifest {
        snapshot_txid: next_txid,
        snapshot_key: promoted_chunks
            .first()
            .map(|c| c.key.clone())
            .unwrap_or_default(),
        page_size: branch_manifest.page_size,
        commit_pages: branch_manifest.commit_pages,
        updated_at_ms: now_ms,
        chunk_pages: branch_manifest.chunk_pages,
        chunks: promoted_chunks,
        inline_chunk_b64: None,
        hot_page_ranges: branch_manifest.hot_page_ranges.clone(),
        db_checksum: branch_manifest.db_checksum,
        boot_pack_key: None,
        parent_prefixes: Vec::new(),
        expires_at_ms: target_expires_at_ms,
        wrapped_dek: target_wrapped_dek,
        fork_parent_prefix: target_fork_parent_prefix,
        fork_txid: target_fork_txid,
    };

    let manifest_json = serde_json::to_vec(&promoted_manifest).unwrap();
    let ltx_bytes = encode_chunk_commit_ltx(
        promoted_manifest.page_size,
        promoted_manifest.commit_pages,
        next_txid,
        now_ms,
        &manifest_json,
    );
    let ltx_key = format!("{target_ps}ltx/{next_txid:016x}.ltx");
    if let Err(e) = store.put_if_none_match(&ltx_key, ltx_bytes) {
        // Atomic CAS failed (concurrent writer committed `next_txid` first): roll back copied chunks!
        for k in &copied_keys {
            let _ = store.delete_object(k);
        }
        return Err(VfsError::S3(e));
    }

    // Advance `{target_ps}manifest.json` via `If-Match` CAS (preserving live `wrapped_dek` / TTL).
    let mkey = format!("{target_ps}manifest.json");
    for _ in 0..4 {
        match store.get_object(&mkey) {
            Err(S3Error::NotFound(_)) => {
                if store.put_if_none_match(&mkey, manifest_json.clone()).is_ok() {
                    break;
                }
            }
            Ok(existing) => {
                if let Ok(cur) = serde_json::from_slice::<SnapshotManifest>(&existing.body)
                    && cur.snapshot_txid >= next_txid
                {
                    break;
                }
                let mut cas_manifest = promoted_manifest.clone();
                if let Ok(prev) = serde_json::from_slice::<SnapshotManifest>(&existing.body) {
                    if prev.wrapped_dek.is_some() {
                        cas_manifest.wrapped_dek = prev.wrapped_dek.clone();
                    }
                    if prev.expires_at_ms.is_some() {
                        cas_manifest.expires_at_ms = prev.expires_at_ms;
                    }
                    if prev.fork_parent_prefix.is_some() {
                        cas_manifest.fork_parent_prefix = prev.fork_parent_prefix.clone();
                    }
                    if prev.fork_txid.is_some() {
                        cas_manifest.fork_txid = prev.fork_txid;
                    }
                }
                let cas_bytes = serde_json::to_vec(&cas_manifest).unwrap();
                if store.put_if_match(&mkey, cas_bytes, &existing.etag).is_ok() {
                    if let Ok(prev) = serde_json::from_slice::<SnapshotManifest>(&existing.body) {
                        release_retired_branch_pins(
                            store.as_ref(),
                            &target_ps,
                            &prev.parent_prefixes,
                            &cas_manifest.parent_prefixes,
                        );
                    }
                    break;
                }
            }
            Err(_) => break,
        }
    }

    fence_write_lock_epoch(&store, &target_ps);
    crate::vfs::invalidate_prefetched_prefix(target_prefix);

    Ok(PromoteReport {
        branch_prefix: branch_prefix.to_string(),
        target_prefix: target_prefix.to_string(),
        previous_target_txid: target_head_txid,
        new_target_txid: next_txid,
        commit_pages: promoted_manifest.commit_pages,
        chunks_reused,
        chunks_copied,
        zero_download: true,
    })
}

enum MergeRowOp {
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

fn table_snapshots_equal(a: &TableSnapshot, b: &TableSnapshot) -> bool {
    a.ddl == b.ddl && a.columns == b.columns && a.rows == b.rows
}

/// **Logical SQL 3-Way Branch Merge** (`litebucket merge`):
///
/// Reconciles a diverged branch (`branch_prefix`) back onto `target_prefix` using the common
/// ancestor snapshot `target@base_txid` (automatically discovered from the branch manifest's
/// `fork_txid`, or supplied via `base_txid_override`):
/// - **Fast-forward path:** If `target` has not advanced since `base_txid` (and `dry_run == false`
///   and encryption keys match), delegates cleanly to zero-copy CAS [`promote_branch_with_store`].
/// - **Diverged 3-way path:** Reads logical table schemas and PK-keyed rows from `base`, `target`,
///   and `branch`:
///   - Non-conflicting inserts, updates, deletes, and additive `CREATE TABLE` statements from
///     `branch` are applied atomically in a single `BEGIN IMMEDIATE ... COMMIT` SQLite transaction
///     on `target` (preserving all concurrent changes committed to `target`).
///   - Same-PK conflicts (`row_update_update`, `row_update_delete`, `row_delete_update`,
///     `row_insert_insert`) are handled according to `conflict_policy` (`Fail`, `BranchWins`, or
///     `TargetWins`).
///   - Incompatible schema/DDL divergences always fail closed (`mode == "conflict"`, `applied == false`)
///     without mutating `target`.
#[allow(clippy::too_many_arguments)]
pub fn merge_branch_with_store(
    store: Arc<dyn BlockingObjectStore>,
    branch_prefix: &str,
    target_prefix: &str,
    base_txid_override: Option<u64>,
    conflict_policy: MergeConflictPolicy,
    dry_run: bool,
    branch_key: Option<EncryptionKey>,
    target_key: Option<EncryptionKey>,
) -> Result<MergeReport, VfsError> {
    let branch_ps = canonical_prefix_slash(branch_prefix, false)?;
    let target_ps = canonical_prefix_slash(target_prefix, false)?;
    if branch_ps == target_ps {
        return Err(VfsError::S3(S3Error::Config(format!(
            "refusing to merge prefix '{branch_prefix}' onto itself"
        ))));
    }
    let target_clean = target_ps.trim_end_matches('/');

    let (target_manifest_opt, target_head_txid, _) = read_prefix_head_meta(&store, &target_ps)?;
    if target_head_txid == 0 {
        return Err(VfsError::S3(S3Error::NotFound(format!(
            "target prefix '{target_prefix}' has no committed data"
        ))));
    }
    let (branch_manifest_opt, branch_head_txid, _) = read_prefix_head_meta(&store, &branch_ps)?;
    if branch_head_txid == 0 {
        return Err(VfsError::S3(S3Error::NotFound(format!(
            "branch prefix '{branch_prefix}' has no committed data"
        ))));
    }

    let base_txid = match base_txid_override {
        Some(t) => t,
        None => {
            let inferred = branch_manifest_opt.as_ref().and_then(|m| {
                let matches_target = m
                    .fork_parent_prefix
                    .as_deref()
                    .map(|p| p.trim_matches('/') == target_clean)
                    .unwrap_or(false)
                    || m.parent_prefixes
                        .iter()
                        .any(|p| p.trim_matches('/') == target_clean);
                if matches_target { m.fork_txid } else { None }
            });
            inferred.ok_or_else(|| {
                VfsError::S3(S3Error::Config(format!(
                    "cannot determine common ancestor txid between '{branch_prefix}' and '{target_prefix}' \
                     (branch was not forked from '{target_prefix}' with fork_txid metadata; pass --base-txid <txid>)"
                )))
            })?
        }
    };
    if base_txid == 0 || base_txid > target_head_txid {
        return Err(VfsError::S3(S3Error::Config(format!(
            "invalid common ancestor base_txid {base_txid} for target '{target_prefix}' at head txid {target_head_txid}"
        ))));
    }

    // Read base, target, and branch logical snapshots.
    let base_snaps = read_user_table_snapshots(
        Arc::clone(&store),
        target_prefix,
        base_txid,
        target_key.clone(),
    )?;
    let target_snaps = if target_head_txid == base_txid {
        base_snaps.clone()
    } else {
        read_user_table_snapshots(
            Arc::clone(&store),
            target_prefix,
            target_head_txid,
            target_key.clone(),
        )?
    };
    let branch_snaps = read_user_table_snapshots(
        Arc::clone(&store),
        branch_prefix,
        branch_head_txid,
        branch_key.clone(),
    )?;

    let mut all_tables: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    all_tables.extend(base_snaps.keys().cloned());
    all_tables.extend(target_snaps.keys().cloned());
    all_tables.extend(branch_snaps.keys().cloned());

    let mut tables_to_create: Vec<(String, String)> = Vec::new();
    let mut tables_to_drop: Vec<String> = Vec::new();
    let mut ops: Vec<MergeRowOp> = Vec::new();
    let mut conflicts: Vec<MergeConflict> = Vec::new();
    let mut has_schema_conflict = false;
    let mut rows_inserted = 0usize;
    let mut rows_updated = 0usize;
    let mut rows_deleted = 0usize;

    for name in all_tables {
        let b_opt = base_snaps.get(&name);
        let t_opt = target_snaps.get(&name);
        let br_opt = branch_snaps.get(&name);

        match (b_opt, t_opt, br_opt) {
            // Neither base nor branch has this table (only target created it) -> keep target as-is
            (None, _, None) => {}

            // Branch created a brand new table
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

            // Both target and branch created a table with the same name
            (None, Some(t), Some(br)) => {
                if t.ddl != br.ddl {
                    has_schema_conflict = true;
                    conflicts.push(MergeConflict {
                        table: name.clone(),
                        kind: "schema_conflict".into(),
                        pk: None,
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
                                let resolution = match conflict_policy {
                                    MergeConflictPolicy::Fail => "unresolved",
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
                                    pk: Some(pk_to_json_map(&br.pk_columns, pk)),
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

            // Branch dropped an existing table
            (Some(_), None, None) => {}
            (Some(b), Some(t), None) => {
                if table_snapshots_equal(b, t) {
                    tables_to_drop.push(name.clone());
                } else {
                    has_schema_conflict = true;
                    conflicts.push(MergeConflict {
                        table: name.clone(),
                        kind: "schema_conflict".into(),
                        pk: None,
                        base_row: None,
                        target_row: None,
                        branch_row: None,
                        detail: Some(format!(
                            "branch dropped table '{name}', which was modified on target since base txid {base_txid}"
                        )),
                        resolution: "unresolved".into(),
                    });
                }
            }

            // Target dropped an existing table while branch kept it
            (Some(b), None, Some(br)) => {
                if !table_snapshots_equal(b, br) {
                    has_schema_conflict = true;
                    conflicts.push(MergeConflict {
                        table: name.clone(),
                        kind: "schema_conflict".into(),
                        pk: None,
                        base_row: None,
                        target_row: None,
                        branch_row: None,
                        detail: Some(format!(
                            "target dropped table '{name}', which was modified on branch since base txid {base_txid}"
                        )),
                        resolution: "unresolved".into(),
                    });
                }
            }

            // Table exists in base, target, and branch -> 3-way row merge!
            (Some(b), Some(t), Some(br)) => {
                if br.ddl != b.ddl && t.ddl != br.ddl {
                    has_schema_conflict = true;
                    conflicts.push(MergeConflict {
                        table: name.clone(),
                        kind: "schema_conflict".into(),
                        pk: None,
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
                    // Allow merging branch row changes onto target only if target kept all base columns & PK.
                    let cols_compat = t.pk_columns == b.pk_columns
                        && t.uses_rowid == b.uses_rowid
                        && b.columns.iter().all(|c| t.columns.contains(c));
                    if !cols_compat {
                        has_schema_conflict = true;
                        conflicts.push(MergeConflict {
                            table: name.clone(),
                            kind: "schema_conflict".into(),
                            pk: None,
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

                // Map target row columns onto branch's column order when target added extra columns.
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

                let mut all_pks: std::collections::BTreeSet<&Vec<SqlVal>> =
                    std::collections::BTreeSet::new();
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
                    // Both sides reached the exact same state -> convergent no-op.
                    if t_proj.as_ref() == br_row {
                        continue;
                    }
                    // Target did not change this row relative to base -> apply branch change cleanly!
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

                    // True 3-way conflict: both target and branch diverged on this PK since base!
                    let kind = match (b_row, t_row, br_row) {
                        (None, Some(_), Some(_)) => "row_insert_insert",
                        (Some(_), Some(_), Some(_)) => "row_update_update",
                        (Some(_), Some(_), None) => "row_update_delete",
                        (Some(_), None, Some(_)) => "row_delete_update",
                        _ => "row_update_update",
                    };
                    let resolution = match conflict_policy {
                        MergeConflictPolicy::Fail => "unresolved",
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
                        pk: Some(pk_to_json_map(&br.pk_columns, pk)),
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

    let tables_created: Vec<String> = tables_to_create.iter().map(|(n, _)| n.clone()).collect();
    let policy_str = conflict_policy.as_str().to_string();

    // Fail closed on any schema conflict, or on any row conflict when policy == Fail.
    if has_schema_conflict || (conflict_policy == MergeConflictPolicy::Fail && !conflicts.is_empty())
    {
        return Ok(MergeReport {
            branch_prefix: branch_prefix.to_string(),
            target_prefix: target_prefix.to_string(),
            base_txid,
            previous_target_txid: target_head_txid,
            branch_txid: branch_head_txid,
            new_target_txid: target_head_txid,
            mode: "conflict".into(),
            applied: false,
            dry_run,
            policy: policy_str,
            tables_created,
            tables_dropped: tables_to_drop,
            rows_inserted,
            rows_updated,
            rows_deleted,
            conflicts,
        });
    }

    if dry_run {
        return Ok(MergeReport {
            branch_prefix: branch_prefix.to_string(),
            target_prefix: target_prefix.to_string(),
            base_txid,
            previous_target_txid: target_head_txid,
            branch_txid: branch_head_txid,
            new_target_txid: target_head_txid,
            mode: "dry_run".into(),
            applied: false,
            dry_run: true,
            policy: policy_str,
            tables_created,
            tables_dropped: tables_to_drop,
            rows_inserted,
            rows_updated,
            rows_deleted,
            conflicts,
        });
    }

    if tables_to_create.is_empty() && tables_to_drop.is_empty() && ops.is_empty() {
        return Ok(MergeReport {
            branch_prefix: branch_prefix.to_string(),
            target_prefix: target_prefix.to_string(),
            base_txid,
            previous_target_txid: target_head_txid,
            branch_txid: branch_head_txid,
            new_target_txid: target_head_txid,
            mode: "noop".into(),
            applied: true,
            dry_run: false,
            policy: policy_str,
            tables_created,
            tables_dropped: tables_to_drop,
            rows_inserted: 0,
            rows_updated: 0,
            rows_deleted: 0,
            conflicts,
        });
    }

    // Fast-forward shortcut: when target hasn't moved since base_txid, try zero-copy CAS promote!
    if target_head_txid == base_txid {
        match promote_branch_with_store(
            Arc::clone(&store),
            branch_prefix,
            target_prefix,
            Some(target_head_txid),
            false,
            branch_key.clone(),
            target_key.clone(),
        ) {
            Ok(promo) => {
                return Ok(MergeReport {
                    branch_prefix: branch_prefix.to_string(),
                    target_prefix: target_prefix.to_string(),
                    base_txid,
                    previous_target_txid: promo.previous_target_txid,
                    branch_txid: branch_head_txid,
                    new_target_txid: promo.new_target_txid,
                    mode: "fast_forward".into(),
                    applied: true,
                    dry_run: false,
                    policy: policy_str,
                    tables_created,
                    tables_dropped: tables_to_drop,
                    rows_inserted,
                    rows_updated,
                    rows_deleted,
                    conflicts,
                });
            }
            Err(VfsError::S3(S3Error::PreconditionFailed(msg))) => {
                return Err(VfsError::S3(S3Error::PreconditionFailed(msg)));
            }
            Err(_) => {
                // Fall through to logical SQL apply (e.g. different encryption keys or uncompacted target).
            }
        }
    }

    // Apply all merged DDL and row operations atomically inside ONE SQLite transaction on `target`!
    let mut t_opts = S3VfsOptions::new(target_prefix);
    t_opts.sync_mode = crate::vfs::SyncMode::Strict;
    t_opts.encryption_key = target_key;
    t_opts.disk_cache_bytes = 0;
    if let Some(ref m) = target_manifest_opt
        && m.chunk_pages > 0
    {
        t_opts.snapshot_chunk_pages = m.chunk_pages;
    }
    let target_db = S3SqliteDb::open_with_store(Arc::clone(&store), t_opts)?;
    let live_txid = target_db.stats().current_txid;
    if live_txid != target_head_txid {
        return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
            "target '{target_prefix}' advanced concurrently during 3-way merge (expected txid {target_head_txid}, live head is {live_txid}); retry merge"
        ))));
    }

    let conn = target_db.conn();
    conn.execute_batch("BEGIN IMMEDIATE; PRAGMA defer_foreign_keys = ON;")?;
    let apply_res: Result<(), VfsError> = (|| {
        for (_, ddl) in &tables_to_create {
            conn.execute_batch(ddl)?;
        }
        for op in &ops {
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
        for tbl in &tables_to_drop {
            let qtable = quote_sql_ident(tbl);
            conn.execute_batch(&format!("DROP TABLE {qtable};"))?;
        }
        Ok(())
    })();

    if let Err(e) = apply_res {
        let _ = conn.execute_batch("ROLLBACK;");
        return Err(e);
    }
    conn.execute_batch("COMMIT;")?;
    let new_target_txid = target_db.stats().current_txid;
    crate::vfs::invalidate_prefetched_prefix(target_prefix);

    Ok(MergeReport {
        branch_prefix: branch_prefix.to_string(),
        target_prefix: target_prefix.to_string(),
        base_txid,
        previous_target_txid: target_head_txid,
        branch_txid: branch_head_txid,
        new_target_txid,
        mode: "three_way".into(),
        applied: true,
        dry_run: false,
        policy: policy_str,
        tables_created,
        tables_dropped: tables_to_drop,
        rows_inserted,
        rows_updated,
        rows_deleted,
        conflicts,
    })
}

/// Helper for executing a SQL redaction file path (used by CLI `litebucket clone --redact`).
pub fn read_redact_sql(path: &Path) -> Result<String, VfsError> {
    std::fs::read_to_string(path).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_relative_rfc3339_and_epoch_timestamps() {
        let now = 1_764_700_000_000i64;
        assert_eq!(parse_pitr_timestamp("-30s", now).unwrap(), now - 30_000);
        assert_eq!(parse_pitr_timestamp("-5m", now).unwrap(), now - 300_000);
        assert_eq!(parse_pitr_timestamp("-2h", now).unwrap(), now - 7_200_000);
        assert_eq!(parse_pitr_timestamp("-1d", now).unwrap(), now - 86_400_000);
        assert_eq!(
            parse_pitr_timestamp("2026-12-02T15:59:00Z", now).unwrap(),
            DateTime::parse_from_rfc3339("2026-12-02T15:59:00Z")
                .unwrap()
                .timestamp_millis()
        );
        assert_eq!(
            parse_pitr_timestamp("2026-12-02 15:59:00", now).unwrap(),
            DateTime::parse_from_rfc3339("2026-12-02T15:59:00Z")
                .unwrap()
                .timestamp_millis()
        );
        assert_eq!(parse_pitr_timestamp("1764700000", now).unwrap(), 1_764_700_000_000);
        assert_eq!(parse_pitr_timestamp("1764700000123", now).unwrap(), 1_764_700_000_123);
    }

    #[derive(Default)]
    struct OpsMemStore {
        objs: parking_lot::RwLock<BTreeMap<String, (Vec<u8>, String)>>,
        seq: std::sync::atomic::AtomicU64,
    }

    impl BlockingObjectStore for OpsMemStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
            let norm = S3Config::validate_and_normalize_key(key)?;
            let g = self.objs.read();
            let (b, e) = g.get(&norm).ok_or_else(|| S3Error::NotFound(norm))?;
            Ok(litebucket_cas::ObjectData {
                body: bytes::Bytes::copy_from_slice(b),
                etag: e.clone(),
            })
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
            let norm = S3Config::validate_and_normalize_key(key)?;
            let g = self.objs.read();
            let (b, _) = g.get(&norm).ok_or_else(|| S3Error::NotFound(norm))?;
            let s = (start as usize).min(b.len());
            let e = ((end_inclusive as usize) + 1).min(b.len());
            Ok(bytes::Bytes::copy_from_slice(&b[s..e]))
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            let norm = S3Config::validate_and_normalize_key(key)?;
            let etag = format!("\"e{}\"", self.seq.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1);
            self.objs.write().insert(norm, (body, etag.clone()));
            Ok(etag)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            let norm = S3Config::validate_and_normalize_key(key)?;
            let mut g = self.objs.write();
            if g.contains_key(&norm) {
                return Err(S3Error::PreconditionFailed(norm));
            }
            let etag = format!("\"e{}\"", self.seq.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1);
            g.insert(norm, (body, etag.clone()));
            Ok(etag)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            let norm = S3Config::validate_and_normalize_key(key)?;
            let mut g = self.objs.write();
            match g.get(&norm) {
                Some((_, cur)) if cur == etag => {}
                _ => return Err(S3Error::PreconditionFailed(norm)),
            }
            let new_etag = format!("\"e{}\"", self.seq.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1);
            g.insert(norm, (body, new_etag.clone()));
            Ok(new_etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            let norm = S3Config::validate_and_normalize_key(key)?;
            self.objs.write().remove(&norm);
            Ok(())
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<litebucket_cas::ListedObject>, S3Error> {
            let norm = S3Config::validate_and_normalize_prefix(prefix)?;
            let g = self.objs.read();
            Ok(g.iter()
                .filter(|(k, _)| k.starts_with(&norm))
                .map(|(k, (b, e))| litebucket_cas::ListedObject {
                    key: k.clone(),
                    size: b.len() as u64,
                    etag: e.clone(),
                })
                .collect())
        }
        fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
            litebucket_cas::S3MetricsSnapshot {
                get_requests: 0,
                range_requests: 0,
                put_requests: 0,
                delete_requests: 0,
                bytes_downloaded: 0,
                bytes_uploaded: 0,
                retries: 0,
                precondition_failures: 0,
            }
        }
        fn reset_metrics(&self) {}
    }

    #[test]
    fn crit1_and_high5_and_med2_ops_regressions() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(OpsMemStore::default());
        store.put_object("tenant-a/manifest.json", b"{}".to_vec()).unwrap();
        store.put_object("tenant-b/ltx/0000000000000001.ltx", b"data".to_vec()).unwrap();

        // CRIT-1: shred MUST reject ".", "./", "./.", "..", "", "/" without deleting anything!
        for bad in ["", "/", ".", "./", "./.", "a/./b", "../escape"] {
            assert!(
                shred_prefix_with_store(Arc::clone(&store), bad).is_err(),
                "shred({bad:?}) must be rejected"
            );
        }
        assert!(store.get_object("tenant-a/manifest.json").is_ok());
        assert!(store.get_object("tenant-b/ltx/0000000000000001.ltx").is_ok());

        // Seed a real compacted DB at `prod/src`
        let mut opts = S3VfsOptions::new("prod/src");
        opts.snapshot_chunk_pages = 4;
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'hello');")
            .unwrap();
        db.compact_and_gc().unwrap();
        drop(db);

        // HIGH-5: self-clone (even with --force and different slash normalization) must fail WITHOUT wiping source!
        assert!(
            clone_sqlite_prefix_with_store(Arc::clone(&store), "prod/src", "/prod/src/", None, None, true, None)
                .is_err()
        );
        assert!(store.get_object("prod/src/manifest.json").is_ok());

        // HIGH-5: destination having only `manifest.json` must fail without --force!
        store.put_object("dst-manifest-only/manifest.json", b"{}".to_vec()).unwrap();
        assert!(
            clone_sqlite_prefix_with_store(Arc::clone(&store), "prod/src", "dst-manifest-only", None, None, false, None)
                .is_err()
        );

        // MED-2: rekey advances write_lock.json epoch with `__ops_fence__` preserving the old
        // holder's `expires_at_ms` (never zeroing it early!) so no peer can claim the lease while
        // the old holder's local `lease_still_fresh` window is still active.
        let old_expires = Utc::now().timestamp_millis() + 60_000;
        let lock_body = serde_json::json!({
            "owner": "stale-pod",
            "epoch": 7u64,
            "expires_at_ms": old_expires,
            "yield_to": null,
            "owner_addr": null
        });
        store
            .put_object("prod/src/write_lock.json", serde_json::to_vec(&lock_body).unwrap())
            .unwrap();
        let new_key = EncryptionKey::from_bytes([0xAB; 32]);
        rekey_prefix_with_store(Arc::clone(&store), "prod/src", new_key.clone(), None).unwrap();
        let post_lock = store.get_object("prod/src/write_lock.json").unwrap();
        let v: serde_json::Value = serde_json::from_slice(&post_lock.body).unwrap();
        assert_eq!(v["owner"].as_str(), Some("__ops_fence__"));
        assert_eq!(v["epoch"].as_u64(), Some(8));
        assert_eq!(v["expires_at_ms"].as_i64(), Some(old_expires));

        // Empty prefix repair must fail closed (`ok == false`, `action == "empty_prefix"`).
        let empty_rep =
            repair_prefix_with_store_opts(Arc::clone(&store), "does-not-exist", None, None)
                .unwrap();
        assert!(!empty_rep.ok);
        assert_eq!(empty_rep.action, "empty_prefix");

        // HIGH-5: `prod/src` now has an `LTX_FLAG_CHUNK_COMMIT` frame at head (written by rekey)!
        // Cloning it MUST fall back from zero-copy to streaming clone so dst manifest paths belong to `prod/dst`!
        let cloned = clone_sqlite_prefix_with_store(
            Arc::clone(&store),
            "prod/src",
            "prod/dst",
            None,
            None,
            false,
            Some(new_key.clone()),
        )
        .unwrap();
        assert!(!cloned.zero_copy, "CHUNK_COMMIT tail must fall back from zero-copy");
        let mut dst_opts = S3VfsOptions::new("prod/dst");
        dst_opts.encryption_key = Some(new_key);
        let dst_db = S3SqliteDb::open_with_store(Arc::clone(&store), dst_opts).unwrap();
        let val: String = dst_db.conn().query_row("SELECT v FROM t WHERE id=1", [], |r| r.get(0)).unwrap();
        assert_eq!(val, "hello");
    }

    #[test]
    fn virtual_cow_branch_zero_chunk_copies_survives_parent_gc_and_releases_pin_on_shred() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(OpsMemStore::default());

        // 1. Seed a multi-chunk parent DB (`snapshot_chunk_pages = 4`) and compact it.
        let mut parent_opts = S3VfsOptions::new("prod/main");
        parent_opts.snapshot_chunk_pages = 4;
        parent_opts.retain_txids = 1;
        let parent_db = S3SqliteDb::open_with_store(Arc::clone(&store), parent_opts).unwrap();
        parent_db
            .conn()
            .execute_batch(
                "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT);
                 INSERT INTO docs VALUES (1, zeroblob(12000)), (2, zeroblob(12000)), (3, 'parent-v1');",
            )
            .unwrap();
        parent_db.compact().unwrap();

        let parent_manifest_before: SnapshotManifest = serde_json::from_slice(
            &store.get_object("prod/main/manifest.json").unwrap().body,
        )
        .unwrap();
        assert!(
            parent_manifest_before.chunks.len() >= 2,
            "expected multi-chunk parent DB, got {} chunks",
            parent_manifest_before.chunks.len()
        );
        let pinned_parent_chunk_keys: Vec<String> = parent_manifest_before
            .chunks
            .iter()
            .map(|c| c.key.clone())
            .collect();

        // 2. Create instant virtual CoW branch `preview/pr-1` from `prod/main`.
        let rep1 = branch_sqlite_prefix_with_store_keys(
            Arc::clone(&store),
            "prod/main",
            "preview/pr-1",
            None,
            false,
            None,
            None,
            true,
        )
        .unwrap();
        assert!(rep1.zero_copy);
        assert!(rep1.virtual_branch);
        // Zero snapshot chunk objects copied under `preview/pr-1/snapshots/`!
        assert!(
            store.list_prefix("preview/pr-1/snapshots/").unwrap().is_empty(),
            "virtual branch must not copy parent snapshot chunks"
        );
        // Parent pin marker must exist under `prod/main/branches/`.
        assert_eq!(
            store.list_prefix("prod/main/branches/").unwrap().len(),
            1,
            "parent must hold branch pin marker"
        );

        // 3. Create a 2nd-level branch-of-a-branch (`preview/pr-1` -> `preview/pr-2`).
        let rep2 = branch_sqlite_prefix_with_store_keys(
            Arc::clone(&store),
            "preview/pr-1",
            "preview/pr-2",
            None,
            false,
            None,
            None,
            true,
        )
        .unwrap();
        assert!(rep2.virtual_branch);
        assert!(store.list_prefix("preview/pr-2/snapshots/").unwrap().is_empty());

        // 4. Mutate parent heavily and compact twice with `retain_txids = 1` so old parent chunks
        //    would normally be GC'd — verify pin markers KEEP them alive for the live branches!
        parent_db
            .conn()
            .execute("UPDATE docs SET body = 'parent-v2' WHERE id = 3", [])
            .unwrap();
        parent_db
            .conn()
            .execute("UPDATE docs SET body = 'parent-v3' WHERE id = 3", [])
            .unwrap();
        parent_db.compact_and_gc().unwrap();
        parent_db
            .conn()
            .execute("UPDATE docs SET body = 'parent-v4' WHERE id = 3", [])
            .unwrap();
        parent_db
            .conn()
            .execute("UPDATE docs SET body = 'parent-v5' WHERE id = 3", [])
            .unwrap();
        parent_db.compact_and_gc().unwrap();

        for key in &pinned_parent_chunk_keys {
            assert!(
                store.get_object(key).is_ok(),
                "parent GC must NOT delete chunk {key} while virtual CoW branch pins it"
            );
        }

        // 5. Open both branches: they still see `parent-v1` and can diverge independently!
        let b1 = S3SqliteDb::open_with_store(
            Arc::clone(&store),
            S3VfsOptions::new("preview/pr-1"),
        )
        .unwrap();
        let b1_val: String = b1
            .conn()
            .query_row("SELECT body FROM docs WHERE id = 3", [], |r| r.get(0))
            .unwrap();
        assert_eq!(b1_val, "parent-v1");
        b1.conn()
            .execute("UPDATE docs SET body = 'branch-1-edit' WHERE id = 3", [])
            .unwrap();
        b1.compact().unwrap();

        let b2 = S3SqliteDb::open_with_store(
            Arc::clone(&store),
            S3VfsOptions::new("preview/pr-2"),
        )
        .unwrap();
        let b2_val: String = b2
            .conn()
            .query_row("SELECT body FROM docs WHERE id = 3", [], |r| r.get(0))
            .unwrap();
        assert_eq!(b2_val, "parent-v1");

        // Parent is completely unaffected by branch edits.
        let p_val: String = parent_db
            .conn()
            .query_row("SELECT body FROM docs WHERE id = 3", [], |r| r.get(0))
            .unwrap();
        assert_eq!(p_val, "parent-v5");
        drop(b1);
        drop(b2);

        // 6. Multi-level branch protection: once an intermediate branch owns a compacted snapshot
        //    chunk, shredding it while a 2nd-level child branch pins that chunk MUST fail closed!
        let b2_mut_check = S3SqliteDb::open_with_store(
            Arc::clone(&store),
            S3VfsOptions::new("preview/pr-2"),
        )
        .unwrap();
        b2_mut_check
            .conn()
            .execute("UPDATE docs SET body = 'b2-owned' WHERE id = 1", [])
            .unwrap();
        b2_mut_check.compact_and_gc().unwrap();
        drop(b2_mut_check);
        let child_rep = branch_sqlite_prefix_with_store_keys(
            Arc::clone(&store),
            "preview/pr-2",
            "preview/pr-2-child",
            None,
            false,
            None,
            None,
            true,
        )
        .unwrap();
        assert!(child_rep.virtual_branch);
        assert!(
            shred_prefix_with_store(Arc::clone(&store), "preview/pr-2").is_err(),
            "must refuse to shred intermediate branch while child virtual branch pins it"
        );

        // 7. Shred child first, then intermediate & sibling branches -> parent pin markers are removed cleanly!
        shred_prefix_with_store(Arc::clone(&store), "preview/pr-2-child").unwrap();
        shred_prefix_with_store(Arc::clone(&store), "preview/pr-1").unwrap();
        shred_prefix_with_store(Arc::clone(&store), "preview/pr-2").unwrap();
        assert!(
            store.list_prefix("prod/main/branches/").unwrap().is_empty(),
            "shredding virtual branches must release parent GC pin markers"
        );
    }

    #[test]
    fn commit_push_hook_and_notify_remote_commit_wake_standby_immediately() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(OpsMemStore::default());
        let seen: Arc<parking_lot::Mutex<Vec<(String, u64)>>> =
            Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen_cb = Arc::clone(&seen);
        crate::vfs::set_commit_push_hook(Some(Arc::new(move |pfx: &str, txid: u64| {
            seen_cb.lock().push((pfx.to_string(), txid));
        })));

        let mut writer_opts = S3VfsOptions::new("push/demo");
        writer_opts.sync_mode = crate::vfs::SyncMode::Strict;
        let writer = S3SqliteDb::open_with_store(Arc::clone(&store), writer_opts).unwrap();
        writer
            .conn()
            .execute_batch("CREATE TABLE k (v TEXT); INSERT INTO k VALUES ('one');")
            .unwrap();

        // Open standby with a very long refresh interval (60s) so polling alone would never fire.
        let mut reader_opts = S3VfsOptions::new("push/demo");
        reader_opts.refresh_interval_ms = 60_000;
        let reader = S3SqliteDb::open_with_store(Arc::clone(&store), reader_opts).unwrap();
        let initial: i64 = reader
            .conn()
            .query_row("SELECT COUNT(*) FROM k", [], |r| r.get(0))
            .unwrap();
        assert_eq!(initial, 1);

        // Writer commits a second row -> commit push hook fires with exact prefix & new txid!
        writer.conn().execute("INSERT INTO k VALUES ('two')", []).unwrap();
        let last_event = seen
            .lock()
            .iter()
            .rev()
            .find(|(p, _)| p == "push/demo")
            .cloned()
            .expect("commit push hook must fire for push/demo");
        assert!(last_event.1 > reader.stats().current_txid);

        // Push notification wakes the standby immediately (without waiting 60s!).
        assert!(crate::vfs::notify_remote_commit(&last_event.0, last_event.1));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while reader.stats().current_txid < last_event.1 && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(reader.stats().current_txid >= last_event.1);
        let updated: i64 = reader
            .conn()
            .query_row("SELECT COUNT(*) FROM k", [], |r| r.get(0))
            .unwrap();
        assert_eq!(updated, 2);

        crate::vfs::set_commit_push_hook(None);
    }

    #[test]
    fn branch_ttl_lifecycle_protects_live_and_reaps_expired_while_respecting_grandchild() {
        assert_eq!(parse_ttl_duration_secs("30s").unwrap(), 30);
        assert_eq!(parse_ttl_duration_secs("15m").unwrap(), 900);
        assert_eq!(parse_ttl_duration_secs("24h").unwrap(), 86_400);
        assert_eq!(parse_ttl_duration_secs("7d").unwrap(), 604_800);
        assert_eq!(parse_ttl_duration_secs("120").unwrap(), 120);
        assert!(parse_ttl_duration_secs("0s").is_err());

        let store: Arc<dyn BlockingObjectStore> = Arc::new(OpsMemStore::default());
        let mut opts = S3VfsOptions::new("ttl/main");
        opts.sync_mode = crate::vfs::SyncMode::Strict;
        opts.snapshot_chunk_pages = 4; // Multi-chunk DB so partial CoW compaction keeps parent pin!
        let main_db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
        main_db
            .conn()
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); \
                 CREATE TABLE pad (id INTEGER PRIMARY KEY, blob BLOB);",
            )
            .unwrap();
        let big = vec![0xABu8; 3200];
        for i in 1..=12i64 {
            main_db
                .conn()
                .execute("INSERT INTO pad VALUES (?1, ?2)", rusqlite::params![i, &big])
                .unwrap();
        }
        main_db
            .conn()
            .execute("INSERT INTO t VALUES (1, 'v1')", [])
            .unwrap();
        main_db.compact_and_gc().unwrap();

        // Branch 1: short TTL (60s)
        let b1 = branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store),
            "ttl/main",
            "ttl/pr-1",
            None,
            false,
            None,
            None,
            true,
            Some(60),
        )
        .unwrap();
        assert!(b1.virtual_branch);

        // Branch 2: short TTL (60s), writes a small row & compacts ONE chunk (still pinning
        // untouched parent chunks AND preserving expires_at_ms!), and has a LIVE grandchild
        // (1 hour TTL) pinning Branch 2's new chunk!
        branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store),
            "ttl/main",
            "ttl/pr-2",
            None,
            false,
            None,
            None,
            true,
            Some(60),
        )
        .unwrap();
        {
            let mut pr2_opts = S3VfsOptions::new("ttl/pr-2");
            pr2_opts.sync_mode = crate::vfs::SyncMode::Strict;
            pr2_opts.snapshot_chunk_pages = 4;
            let pr2_db = S3SqliteDb::open_with_store(Arc::clone(&store), pr2_opts).unwrap();
            pr2_db
                .conn()
                .execute("INSERT INTO t VALUES (2, 'from-pr2')", [])
                .unwrap();
            pr2_db.compact_and_gc().unwrap();
        }
        branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store),
            "ttl/pr-2",
            "ttl/pr-2-child",
            None,
            false,
            None,
            None,
            true,
            Some(3600),
        )
        .unwrap();

        // Branch 3: virtual branch with short TTL (60s) that writes & compacts ALL chunks
        // (default 4096-page chunk -> completely detaches from `ttl/main`, retiring its parent pin!).
        // Namespace/bucket `manifest.json` scan must still discover and reap it!
        let b3 = branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store),
            "ttl/main",
            "ttl/pr-detached",
            None,
            false,
            None,
            None,
            true,
            Some(60),
        )
        .unwrap();
        assert!(b3.virtual_branch);
        {
            let mut det_opts = S3VfsOptions::new("ttl/pr-detached");
            det_opts.sync_mode = crate::vfs::SyncMode::Strict;
            let det_db = S3SqliteDb::open_with_store(Arc::clone(&store), det_opts).unwrap();
            det_db
                .conn()
                .execute("UPDATE pad SET blob = zeroblob(3200)", [])
                .unwrap();
            det_db.compact_and_gc().unwrap();
        }

        // Before expiry: nothing should be reaped!
        let now_ms = Utc::now().timestamp_millis();
        let before = gc_expired_branches_with_store(
            Arc::clone(&store),
            Some("ttl/main"),
            Some(now_ms + 10_000),
            false,
        )
        .unwrap();
        assert_eq!(before.expired_branches, 0);
        assert!(before.reaped_prefixes.is_empty());

        // After 120s on parent DB `ttl/main`: dry-run reports pr-1 as reapable and pr-2 skipped due to live child!
        let dry = gc_expired_branches_with_store(
            Arc::clone(&store),
            Some("ttl/main"),
            Some(now_ms + 120_000),
            true,
        )
        .unwrap();
        assert_eq!(dry.expired_branches, 2);
        assert_eq!(dry.reaped_prefixes, vec!["ttl/pr-1".to_string()]);
        assert_eq!(dry.skipped_live_children, vec!["ttl/pr-2".to_string()]);
        assert_eq!(dry.deleted_objects, 0);

        // Live reap after 120s on namespace `ttl`: reaps BOTH `ttl/pr-1` (virtual) AND
        // `ttl/pr-detached` (detached via manifest.json), while skipping `ttl/pr-2` for its live grandchild!
        let reaped = gc_expired_branches_with_store(
            Arc::clone(&store),
            Some("ttl"),
            Some(now_ms + 120_000),
            false,
        )
        .unwrap();
        assert_eq!(
            reaped.reaped_prefixes,
            vec!["ttl/pr-1".to_string(), "ttl/pr-detached".to_string()]
        );
        assert_eq!(reaped.skipped_live_children, vec!["ttl/pr-2".to_string()]);
        assert!(reaped.deleted_objects > 0);
        assert!(store.list_prefix("ttl/pr-1/").unwrap().is_empty());
        assert!(store.list_prefix("ttl/pr-detached/").unwrap().is_empty());
        assert!(!store.list_prefix("ttl/pr-2-child/").unwrap().is_empty());

        // After 2 hours: scan entire bucket (parent_prefix = None) -> grandchild expires first, then pr-2!
        let r2 = gc_expired_branches_with_store(
            Arc::clone(&store),
            None,
            Some(now_ms + 7_200_000),
            false,
        )
        .unwrap();
        assert!(r2.reaped_prefixes.contains(&"ttl/pr-2-child".to_string()));
        let r3 = gc_expired_branches_with_store(
            Arc::clone(&store),
            Some("ttl/main"),
            Some(now_ms + 7_200_000),
            false,
        )
        .unwrap();
        assert_eq!(r3.reaped_prefixes, vec!["ttl/pr-2".to_string()]);
        assert!(store.list_prefix("ttl/main/branches/").unwrap().is_empty());
    }

    #[test]
    fn envelope_encryption_1put_kek_rotation_and_cow_branch_rewrap() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(OpsMemStore::default());
        let kek_v1 = EncryptionKey::from_bytes([0x11; 32]);
        let kek_v2 = EncryptionKey::from_bytes([0x22; 32]);

        let mut opts = S3VfsOptions::new("env/prod");
        opts.sync_mode = crate::vfs::SyncMode::Strict;
        opts.encryption_key = Some(kek_v1.clone());
        opts.envelope_encryption = true;
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE secrets (id INTEGER PRIMARY KEY, val TEXT NOT NULL);
                 INSERT INTO secrets VALUES (1, 'alpha'), (2, 'beta');",
            )
            .unwrap();
        db.compact_and_gc().unwrap();
        drop(db);

        // Verify manifest carries wrapped_dek and chunks are encrypted
        let m_obj = store.get_object("env/prod/manifest.json").unwrap();
        let m_before: SnapshotManifest = serde_json::from_slice(&m_obj.body).unwrap();
        assert!(m_before.wrapped_dek.is_some());
        assert!(!m_before.chunks.is_empty());

        // 1-PUT O(1) KEK rotation: zero chunks rewritten, exact 1 S3 PUT!
        let rot = rekey_envelope_with_store(
            Arc::clone(&store),
            "env/prod",
            kek_v1.clone(),
            kek_v2.clone(),
            Some("kms-v2".into()),
        )
        .unwrap();
        assert_eq!(rot.mode, "envelope_1put");
        assert_eq!(rot.chunks_rewritten, 0);
        assert_eq!(rot.s3_puts, 1);
        assert_eq!(rot.kek_id.as_deref(), Some("kms-v2"));

        // Old KEK v1 MUST now fail closed!
        let mut bad_opts = S3VfsOptions::new("env/prod");
        bad_opts.encryption_key = Some(kek_v1.clone());
        assert!(S3SqliteDb::open_with_store(Arc::clone(&store), bad_opts).is_err());

        // New KEK v2 opens cleanly, reads existing rows, writes new rows, and preserves wrapped_dek across compaction!
        let mut good_opts = S3VfsOptions::new("env/prod");
        good_opts.sync_mode = crate::vfs::SyncMode::Strict;
        good_opts.encryption_key = Some(kek_v2.clone());
        let db2 = S3SqliteDb::open_with_store(Arc::clone(&store), good_opts).unwrap();
        let rows: Vec<String> = {
            let mut stmt = db2.conn().prepare("SELECT val FROM secrets ORDER BY id").unwrap();
            stmt.query_map([], |r| r.get(0))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        };
        assert_eq!(rows, vec!["alpha", "beta"]);
        db2.conn()
            .execute("INSERT INTO secrets VALUES (3, 'gamma')", [])
            .unwrap();
        db2.compact_and_gc().unwrap();
        drop(db2);

        let m_after: SnapshotManifest =
            serde_json::from_slice(&store.get_object("env/prod/manifest.json").unwrap().body)
                .unwrap();
        assert_eq!(
            m_after.wrapped_dek.as_ref().and_then(|w| w.kek_id.as_deref()),
            Some("kms-v2")
        );

        // 1-PUT CoW branch of envelope-encrypted DB re-wraps DEK with branch AAD & shares parent chunks!
        let br = branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store),
            "env/prod",
            "env/preview-1",
            None,
            false,
            Some(kek_v2.clone()),
            Some(kek_v2.clone()),
            true,
            Some(600),
        )
        .unwrap();
        assert!(br.virtual_branch);
        let mut br_opts = S3VfsOptions::new("env/preview-1");
        br_opts.encryption_key = Some(kek_v2.clone());
        let br_db = S3SqliteDb::open_with_store(Arc::clone(&store), br_opts).unwrap();
        let cnt: i64 = br_db
            .conn()
            .query_row("SELECT COUNT(*) FROM secrets", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 3);
    }

    #[test]
    fn explicit_compact_and_gc_does_not_stall_concurrent_reads() {
        struct SlowSnapPutStore {
            inner: OpsMemStore,
            snap_put_delay: std::time::Duration,
        }
        impl BlockingObjectStore for SlowSnapPutStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
                self.inner.get_object(key)
            }
            fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
                self.inner.get_range(key, start, end_inclusive)
            }
            fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                if key.contains("/snapshots/") {
                    std::thread::sleep(self.snap_put_delay);
                }
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                if key.contains("/snapshots/") {
                    std::thread::sleep(self.snap_put_delay);
                }
                self.inner.put_if_none_match(key, body)
            }
            fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
                self.inner.put_if_match(key, body, etag)
            }
            fn delete_object(&self, key: &str) -> Result<(), S3Error> {
                self.inner.delete_object(key)
            }
            fn list_prefix(&self, prefix: &str) -> Result<Vec<litebucket_cas::ListedObject>, S3Error> {
                self.inner.list_prefix(prefix)
            }
            fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
                self.inner.metrics_snapshot()
            }
            fn reset_metrics(&self) {
                self.inner.reset_metrics()
            }
        }

        let store: Arc<dyn BlockingObjectStore> = Arc::new(SlowSnapPutStore {
            inner: OpsMemStore::default(),
            snap_put_delay: std::time::Duration::from_millis(120),
        });
        let mut opts = S3VfsOptions::new("nonblock/compact");
        opts.sync_mode = crate::vfs::SyncMode::Strict;
        let db = S3SqliteDb::open_with_store(store, opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE k (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO k VALUES (1, 'ok');")
            .unwrap();
        // Warm L1 cache
        let _: i64 = db.conn().query_row("SELECT COUNT(*) FROM k", [], |r| r.get(0)).unwrap();

        let h = std::thread::spawn(move || {
            db.compact_and_gc().unwrap();
            db
        });
        std::thread::sleep(std::time::Duration::from_millis(25));

        // While compact_and_gc is sleeping 120ms inside snapshot PUT, `effective_txid_for_prefix`
        // (which locks `DbInner` via the VFS registry) MUST NOT stall!
        let t0 = std::time::Instant::now();
        let tx = crate::vfs::effective_txid_for_prefix(Some("nonblock/compact")).unwrap_or(0);
        let elapsed = t0.elapsed();
        assert!(tx >= 1);
        assert!(
            elapsed < std::time::Duration::from_millis(60),
            "explicit compact_and_gc stalled concurrent DbInner lock acquisition for {:?}",
            elapsed
        );
        let _db = h.join().unwrap();
    }

    #[test]
    fn git_for_sqlite_diff_set_ttl_and_atomic_cas_promote() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(OpsMemStore::default());
        let kek = EncryptionKey::from_bytes([0x55; 32]);

        // 1. Seed a multi-chunk envelope-encrypted main DB (`chunk_pages = 4`)
        let mut main_opts = S3VfsOptions::new("git/main");
        main_opts.sync_mode = crate::vfs::SyncMode::Strict;
        main_opts.snapshot_chunk_pages = 4;
        main_opts.encryption_key = Some(kek.clone());
        main_opts.envelope_encryption = true;
        let main_db = S3SqliteDb::open_with_store(Arc::clone(&store), main_opts).unwrap();
        main_db
            .conn()
            .execute_batch(
                "CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner TEXT, balance INT); \
                 CREATE TABLE pad (id INTEGER PRIMARY KEY, blob BLOB); \
                 INSERT INTO accounts VALUES (1, 'alice', 100), (2, 'bob', 200);",
            )
            .unwrap();
        let big = vec![0xCDu8; 3200];
        for i in 1..=12i64 {
            main_db
                .conn()
                .execute("INSERT INTO pad VALUES (?1, ?2)", rusqlite::params![i, &big])
                .unwrap();
        }
        main_db.compact_and_gc().unwrap();
        let main_base_txid = main_db.current_txid();
        drop(main_db);

        // 2. Fork a 1-PUT CoW sandbox branch with 60s TTL
        branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store),
            "git/main",
            "git/agent-1",
            None,
            false,
            Some(kek.clone()),
            Some(kek.clone()),
            true,
            Some(60),
        )
        .unwrap();

        // 3. Extend TTL (1-PUT CAS) -> prevents premature reaping; then clear TTL -> persistent!
        let now_ms = Utc::now().timestamp_millis();
        let ext = set_branch_ttl_with_store(Arc::clone(&store), "git/agent-1", Some(7200)).unwrap();
        assert!(!ext.persistent);
        assert!(ext.updated_parent_pins >= 1);
        let gc_after_ext = gc_expired_branches_with_store(
            Arc::clone(&store),
            Some("git/main"),
            Some(now_ms + 120_000),
            false,
        )
        .unwrap();
        assert!(gc_after_ext.reaped_prefixes.is_empty());

        let persisted = set_branch_ttl_with_store(Arc::clone(&store), "git/agent-1", None).unwrap();
        assert!(persisted.persistent);
        assert!(persisted.expires_at_ms.is_none());

        // 4. Speculative agent writes on branch (leave tail LTX uncompacted to prove auto-compact)
        {
            let mut br_opts = S3VfsOptions::new("git/agent-1");
            br_opts.sync_mode = crate::vfs::SyncMode::Strict;
            br_opts.snapshot_chunk_pages = 4;
            br_opts.encryption_key = Some(kek.clone());
            let br_db = S3SqliteDb::open_with_store(Arc::clone(&store), br_opts).unwrap();
            br_db
                .conn()
                .execute_batch(
                    "INSERT INTO accounts VALUES (3, 'charlie', 500); \
                     CREATE TABLE audit_log (id INTEGER PRIMARY KEY, msg TEXT); \
                     INSERT INTO audit_log VALUES (1, 'agent promoted');",
                )
                .unwrap();
        }

        // 5. Diff main vs agent-1 (including table-level schema & row counts!)
        let diff = diff_prefixes_with_store(
            Arc::clone(&store),
            "git/main",
            "git/agent-1",
            Some(kek.clone()),
            Some(kek.clone()),
            true,
        )
        .unwrap();
        assert!(diff.is_virtual_descendant);
        assert!(diff.shared_chunks >= 1);
        assert!(diff.branch_tail_ltx_frames >= 1);
        assert_eq!(diff.total_tables_compared, 3);
        assert!(diff.changed_tables.iter().any(|t| t.table == "accounts" && t.row_delta == 1));
        assert!(diff.changed_tables.iter().any(|t| t.table == "audit_log" && t.status == "added" && t.branch_rows == Some(1)));

        // 6. Optimistic concurrency check: wrong `expect_target_txid` MUST fail closed!
        let bad = promote_branch_with_store(
            Arc::clone(&store),
            "git/agent-1",
            "git/main",
            Some(main_base_txid.saturating_sub(1)),
            false,
            Some(kek.clone()),
            Some(kek.clone()),
        );
        assert!(bad.is_err(), "stale expect_target_txid must fail closed");

        // 7. Atomic CAS promote onto `git/main` reuses untouched parent chunks and copies only dirty ones!
        let promo = promote_branch_with_store(
            Arc::clone(&store),
            "git/agent-1",
            "git/main",
            Some(main_base_txid),
            false,
            Some(kek.clone()),
            Some(kek.clone()),
        )
        .unwrap();
        assert_eq!(promo.previous_target_txid, main_base_txid);
        assert_eq!(promo.new_target_txid, main_base_txid + 1);
        assert!(promo.chunks_reused >= 1, "expected zero-copy reuse of untouched parent chunks");
        assert!(promo.chunks_copied >= 1, "expected dirty chunks copied into target");
        assert!(promo.zero_download);

        // 8. Shred branch afterwards -> promoted `git/main` MUST remain 100% self-contained & readable!
        shred_prefix_with_store(Arc::clone(&store), "git/agent-1").unwrap();
        let mut verify_opts = S3VfsOptions::new("git/main");
        verify_opts.encryption_key = Some(kek);
        let verify_db = S3SqliteDb::open_with_store(Arc::clone(&store), verify_opts).unwrap();
        let chk: String = verify_db
            .conn()
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(chk, "ok");
        let cnt: i64 = verify_db
            .conn()
            .query_row("SELECT COUNT(*) FROM accounts", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 3);
        let msg: String = verify_db
            .conn()
            .query_row("SELECT msg FROM audit_log WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(msg, "agent promoted");
    }

    #[test]
    fn row_level_diff_and_three_way_merge_parallel_agents_and_conflicts() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(OpsMemStore::default());

        // 1. Seed `m3/main` with tasks + blob data and compact so branches are 1-PUT virtual CoW
        let base_txid = {
            let mut opts = S3VfsOptions::new("m3/main");
            opts.sync_mode = crate::vfs::SyncMode::Strict;
            opts.snapshot_chunk_pages = 4;
            let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
            db.conn()
                .execute_batch(
                    "CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT, status TEXT, payload BLOB); \
                     INSERT INTO tasks VALUES (1, 'Draft spec', 'open', X'DEADBEEF'); \
                     INSERT INTO tasks VALUES (2, 'Write tests', 'open', NULL); \
                     INSERT INTO tasks VALUES (3, 'Legacy cleanup', 'open', X'0102');",
                )
                .unwrap();
            db.compact_and_gc().unwrap();
            db.stats().current_txid
        };

        // 2. Fork TWO parallel agent branches from the exact same base txid!
        let br_a = branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store),
            "m3/main",
            "m3/agent-a",
            None,
            false,
            None,
            None,
            true,
            Some(3600),
        )
        .unwrap();
        let br_b = branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store),
            "m3/main",
            "m3/agent-b",
            None,
            false,
            None,
            None,
            true,
            Some(3600),
        )
        .unwrap();
        assert_eq!(br_a.source_txid, base_txid);
        assert_eq!(br_b.source_txid, base_txid);

        // 3. Agent A updates task 1 in-place and inserts task 4
        {
            let mut opts = S3VfsOptions::new("m3/agent-a");
            opts.sync_mode = crate::vfs::SyncMode::Strict;
            let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
            db.conn()
                .execute_batch(
                    "UPDATE tasks SET status = 'done' WHERE id = 1; \
                     INSERT INTO tasks VALUES (4, 'Ship blog', 'in_progress', X'CAFE');",
                )
                .unwrap();
        }

        // 4. Agent B updates task 2, deletes task 3, inserts task 5, and adds `agent_notes` table
        {
            let mut opts = S3VfsOptions::new("m3/agent-b");
            opts.sync_mode = crate::vfs::SyncMode::Strict;
            let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
            db.conn()
                .execute_batch(
                    "UPDATE tasks SET status = 'review', payload = X'AABB' WHERE id = 2; \
                     DELETE FROM tasks WHERE id = 3; \
                     INSERT INTO tasks VALUES (5, 'Benchmark R2', 'done', NULL); \
                     CREATE TABLE agent_notes (id INTEGER PRIMARY KEY, body TEXT); \
                     INSERT INTO agent_notes VALUES (1, 'from agent-b');",
                )
                .unwrap();
        }

        // 5. Row-level diff (`include_rows = true`) catches inserts, updates, deletes, and fork_txid!
        let rdiff = diff_prefixes_with_store_opts(
            Arc::clone(&store),
            "m3/main",
            "m3/agent-b",
            None,
            None,
            true,
            true,
            100,
        )
        .unwrap();
        assert_eq!(rdiff.fork_txid, Some(base_txid));
        let tasks_diff = rdiff.row_diffs.iter().find(|t| t.table == "tasks").unwrap();
        assert_eq!(tasks_diff.inserted, 1);
        assert_eq!(tasks_diff.modified, 1);
        assert_eq!(tasks_diff.deleted, 1);
        assert!(tasks_diff.changes.iter().any(|c| {
            c.kind == "modified"
                && c.pk.get("id") == Some(&serde_json::json!(2))
                && c.changed_columns.contains(&"status".to_string())
                && c.changed_columns.contains(&"payload".to_string())
        }));

        // 6. Merge Agent A into main -> fast-forward zero-copy CAS!
        let merge_a = merge_branch_with_store(
            Arc::clone(&store),
            "m3/agent-a",
            "m3/main",
            None,
            MergeConflictPolicy::Fail,
            false,
            None,
            None,
        )
        .unwrap();
        assert_eq!(merge_a.mode, "fast_forward");
        assert!(merge_a.applied);
        assert_eq!(merge_a.rows_inserted, 1);
        assert_eq!(merge_a.rows_updated, 1);
        assert!(merge_a.conflicts.is_empty());

        // 7. Dry-run 3-way merge of diverged Agent B -> computes exact changes without mutating main
        let dry_b = merge_branch_with_store(
            Arc::clone(&store),
            "m3/agent-b",
            "m3/main",
            None,
            MergeConflictPolicy::Fail,
            true,
            None,
            None,
        )
        .unwrap();
        assert_eq!(dry_b.mode, "dry_run");
        assert!(!dry_b.applied);
        assert_eq!(dry_b.tables_created, vec!["agent_notes"]);
        assert_eq!(dry_b.rows_inserted, 2); // task 5 + agent_notes 1
        assert_eq!(dry_b.rows_updated, 1); // task 2
        assert_eq!(dry_b.rows_deleted, 1); // task 3
        assert!(dry_b.conflicts.is_empty());

        // 8. Real 3-way merge of diverged Agent B -> merges cleanly alongside Agent A's work!
        let merge_b = merge_branch_with_store(
            Arc::clone(&store),
            "m3/agent-b",
            "m3/main",
            None,
            MergeConflictPolicy::Fail,
            false,
            None,
            None,
        )
        .unwrap();
        assert_eq!(merge_b.mode, "three_way");
        assert!(merge_b.applied);
        assert!(merge_b.conflicts.is_empty());
        assert!(merge_b.new_target_txid > merge_b.previous_target_txid);

        // Verify BOTH Agent A and Agent B changes exist atomically on `m3/main`!
        {
            let opts = S3VfsOptions::new("m3/main");
            let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
            let chk: String = db
                .conn()
                .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                .unwrap();
            assert_eq!(chk, "ok");
            let s1: String = db
                .conn()
                .query_row("SELECT status FROM tasks WHERE id = 1", [], |r| r.get(0))
                .unwrap();
            let s2: String = db
                .conn()
                .query_row("SELECT status FROM tasks WHERE id = 2", [], |r| r.get(0))
                .unwrap();
            let c3: i64 = db
                .conn()
                .query_row("SELECT COUNT(*) FROM tasks WHERE id = 3", [], |r| r.get(0))
                .unwrap();
            let t4: String = db
                .conn()
                .query_row("SELECT title FROM tasks WHERE id = 4", [], |r| r.get(0))
                .unwrap();
            let t5: String = db
                .conn()
                .query_row("SELECT title FROM tasks WHERE id = 5", [], |r| r.get(0))
                .unwrap();
            let note: String = db
                .conn()
                .query_row("SELECT body FROM agent_notes WHERE id = 1", [], |r| r.get(0))
                .unwrap();
            assert_eq!(s1, "done");
            assert_eq!(s2, "review");
            assert_eq!(c3, 0);
            assert_eq!(t4, "Ship blog");
            assert_eq!(t5, "Benchmark R2");
            assert_eq!(note, "from agent-b");
        }

        // 9. Conflict test: fork Agent C from current main, then BOTH main and Agent C edit task 1!
        let _br_c = branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store),
            "m3/main",
            "m3/agent-c",
            None,
            false,
            None,
            None,
            true,
            None,
        )
        .unwrap();
        {
            let mut opts = S3VfsOptions::new("m3/main");
            opts.sync_mode = crate::vfs::SyncMode::Strict;
            let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
            db.conn()
                .execute("UPDATE tasks SET status = 'shipped-by-main' WHERE id = 1", [])
                .unwrap();
        }
        {
            let mut opts = S3VfsOptions::new("m3/agent-c");
            opts.sync_mode = crate::vfs::SyncMode::Strict;
            let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
            db.conn()
                .execute("UPDATE tasks SET status = 'reopened-by-c' WHERE id = 1", [])
                .unwrap();
        }

        // Default `Fail` policy MUST fail closed without mutating main!
        let conflict_rep = merge_branch_with_store(
            Arc::clone(&store),
            "m3/agent-c",
            "m3/main",
            None,
            MergeConflictPolicy::Fail,
            false,
            None,
            None,
        )
        .unwrap();
        assert_eq!(conflict_rep.mode, "conflict");
        assert!(!conflict_rep.applied);
        assert_eq!(conflict_rep.conflicts.len(), 1);
        assert_eq!(conflict_rep.conflicts[0].kind, "row_update_update");
        assert_eq!(conflict_rep.conflicts[0].resolution, "unresolved");
        assert_eq!(
            conflict_rep.conflicts[0]
                .target_row
                .as_ref()
                .unwrap()
                .get("status"),
            Some(&serde_json::json!("shipped-by-main"))
        );
        assert_eq!(
            conflict_rep.conflicts[0]
                .branch_row
                .as_ref()
                .unwrap()
                .get("status"),
            Some(&serde_json::json!("reopened-by-c"))
        );

        // `TargetWins` preserves main's status cleanly
        let tw_rep = merge_branch_with_store(
            Arc::clone(&store),
            "m3/agent-c",
            "m3/main",
            None,
            MergeConflictPolicy::TargetWins,
            false,
            None,
            None,
        )
        .unwrap();
        assert!(tw_rep.applied);
        assert_eq!(tw_rep.conflicts[0].resolution, "target_wins");

        // `BranchWins` resolves in favor of Agent C!
        let bw_rep = merge_branch_with_store(
            Arc::clone(&store),
            "m3/agent-c",
            "m3/main",
            None,
            MergeConflictPolicy::BranchWins,
            false,
            None,
            None,
        )
        .unwrap();
        assert_eq!(bw_rep.mode, "three_way");
        assert!(bw_rep.applied);
        assert_eq!(bw_rep.conflicts[0].resolution, "branch_wins");

        let final_db = S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("m3/main"))
            .unwrap();
        let final_status: String = final_db
            .conn()
            .query_row("SELECT status FROM tasks WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(final_status, "reopened-by-c");
    }
}
