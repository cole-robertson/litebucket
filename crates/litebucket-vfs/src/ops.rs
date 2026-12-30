//! High-level operational capabilities for LiteBucket:
//! - Timestamp-based Point-in-Time Recovery (`resolve_txid_at_timestamp`, `list_ltx_history`)
//! - One-command `clone` ("Seed from Prod") with optional SQL redaction & `restore`
//! - Passive Change-Data-Capture (`poll_cdc_events`)
//! - Prometheus metrics exposition (`format_prometheus_metrics`)

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, Utc};
use litebucket_cas::fork::PerProcess;
use litebucket_cas::settings::differs_little;
use litebucket_cas::{BlockingObjectStore, BlockingS3Client, ListedObject, S3Config, S3Error};
use serde::{Deserialize, Serialize};

use crate::cache::SharedRamCache;
use crate::crypto::{AES_GCM_OVERHEAD, EncryptionKey};
pub use crate::logical::{
    LogicalDiffResult, LogicalMergeOptions, LogicalMergePlan, MergeConflict, MergeConflictPolicy,
    MergeGranularity, RowChange, TableDiffEntry, TableRowDiff,
};
use crate::logical::{
    DirtyScopeHint, apply_merge_plan_if, compute_dirty_scope_from_modified_pages,
    NOT_IN_A_COPY, diff_connections_scoped, merge_dirty_scopes, plan_three_way_merge,
};
use crate::ltx::{
    LTX_FLAG_INCREMENTAL, LTX_HEADER_SIZE, LtxHeader, decode_chunk_commit_payload, encode_chunk_commit_ltx,
    encode_ltx_with_key,
};
use crate::page_index::DEFAULT_SNAPSHOT_CHUNK_PAGES;
use crate::restore_base::{self, Bases, Runs};
use crate::vfs::{FrameState, frame_states};
use crate::vfs::{
    BranchPinRecord, MAX_VIRTUAL_BRANCH_ANCESTORS, PushOptions, S3SqliteDb, S3VfsOptions, SnapshotManifest,
    VfsError, VfsStats, branch_pin_object_key, commit_version, fetch_ltx_headers_batch_pub, new_life, nothing_there,
    open_own_sqlite, overtaken_in_the_bucket, parse_txid_from_key_pub, pull_sqlite_file_with_store_opts, push_sqlite_file_with_fork,
    put_empty_manifest, release_retired_branch_pins, txid_in_name, validate_snapshot_manifest, with_kept_lease, with_write_lease, KeptLease,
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
    /// The bucket has copied the pieces itself, or those without changes since the last snapshot if there are many.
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
    /// How many files below this name stay, and whose they are: `{"a": 3}` after `a/snapshots` was deleted.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub left_for_others: BTreeMap<String, usize>,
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
    #[serde(default)]
    pub tables_skipped: usize,
    pub changed_tables: Vec<TableDiffEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_txid: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_diffs: Vec<TableRowDiff>,
    /// The statements for everything that has changed beside tables and rows: indexes, views, triggers and `user_version`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schema_changes: Vec<String>,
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
    #[serde(default = "default_granularity_str")]
    pub granularity: String,
    pub tables_created: Vec<String>,
    pub tables_dropped: Vec<String>,
    /// The statements that the merge runs on the target beside tables and rows: for indexes, views, triggers and `user_version`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schema_changes: Vec<String>,
    /// Indexes, triggers and views that this change doesn't know: they go with a dropped table, or fail without it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gone_with_tables: Vec<String>,
    pub rows_inserted: usize,
    pub rows_updated: usize,
    pub rows_deleted: usize,
    #[serde(default)]
    pub columns_merged: usize,
    #[serde(default)]
    pub tables_skipped: usize,
    pub conflicts: Vec<MergeConflict>,
}

fn default_granularity_str() -> String {
    "column".into()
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

/// What the bucket calls `typed`. The client leaves out empty parts, so `x//y` is `x/y` there. A name that it refuses stays as
/// it is: the client says why.
pub(crate) fn name_in_bucket(typed: &str) -> String {
    S3Config::validate_and_normalize_prefix(typed).unwrap_or_else(|_| typed.to_string())
}

/// For whoever wanted to read `name`, and nothing is there: most likely it has a typo.
pub fn no_such_database(store: &dyn BlockingObjectStore, name: &str) -> String {
    let there = databases_like(store, name, TO_FIND_A_NAME);
    let hint = if there.is_empty() { "Check the name, and the bucket".to_string() } else { format!("Did you mean {}?", named(&there)) };
    format!("there's no database '{}' in the bucket '{}'. {hint}", name.trim(), bucket_name(store))
}

pub(crate) fn bucket_name(store: &dyn BlockingObjectStore) -> String {
    let scope = store.bucket_scope().unwrap_or_default();
    scope.rsplit('|').next().unwrap_or_default().to_string()
}

pub(crate) fn named(databases: &[String]) -> String {
    databases.iter().map(|name| format!("'{name}'")).collect::<Vec<_>>().join(" or ")
}

/// So long may the search for a similar name take. It's only for a hint, and an app can be waiting for its start.
pub(crate) const TO_FIND_A_NAME: Duration = Duration::from_secs(3);

/// Up to five databases that are really in the bucket and have nearly this name: with other capitals, with a typo, or a folder too many or
/// too few. Only for a message, so a bucket that doesn't answer is no error here. At most about twenty requests, and `limit` in all.
pub(crate) fn databases_like(store: &dyn BlockingObjectStore, name: &str, limit: Duration) -> Vec<String> {
    const MOST: usize = 5;
    let looks_like = |part: &str, folder: &str| {
        let (part, folder) = (part.to_lowercase(), folder.to_lowercase());
        let shorter = part.len().min(folder.len());
        part == folder || shorter > 3 && (part.starts_with(&folder) || folder.starts_with(&part) || differs_little(part.as_bytes(), folder.as_bytes(), 1 + folder.len() / 8))
    };
    let began = std::time::Instant::now();
    let folders = |path: &str| {
        let left = limit.saturating_sub(began.elapsed());
        if left.is_zero() { Vec::new() } else { store.folders(path, left).unwrap_or_default() }
    };
    let is_database = |path: &String| !path.is_empty() && folders(path).iter().any(|folder| folder == "ltx" || folder == "snapshots");
    let below = |path: &str| folders(path).into_iter().map(|folder| format!("{path}{folder}/")).collect::<Vec<_>>();
    let name = name.trim().trim_start_matches("litebucket://");
    let parts: Vec<_> = name.split('/').map(|part| part.trim_matches(|c: char| !c.is_alphanumeric())).filter(|part| !part.is_empty()).collect();
    let Some(last) = parts.last() else { return Vec::new() };
    let similar_in = |path: &str, part: &str| {
        let mut similar: Vec<_> = folders(path).into_iter().filter(|folder| looks_like(part, folder)).collect();
        if similar.iter().any(|folder| folder == part) {
            similar.retain(|folder| folder == part);
        }
        similar.into_iter().take(MOST).map(|folder| format!("{path}{folder}/")).collect::<Vec<_>>()
    };
    let (mut places, mut on_the_way) = (vec![String::new()], Vec::new());
    for part in &parts {
        on_the_way.extend(places.clone());
        places = places.iter().flat_map(|path| similar_in(path, part)).take(MOST).collect();
    }
    let mut found: Vec<_> = places.iter().filter(|path| is_database(path)).cloned().collect();
    if found.is_empty() {
        found.extend(on_the_way.into_iter().filter(is_database));
        found.extend(places.iter().flat_map(|path| below(path)).take(MOST).filter(is_database));
    }
    // `production`, and it is in `litebucket/production`.
    if found.is_empty() {
        found.extend(below("").iter().take(MOST).flat_map(|path| similar_in(path, last)).take(MOST).filter(is_database));
    }
    found.truncate(MOST);
    found.iter().map(|path| path.trim_end_matches('/').to_string()).collect()
}

/// The name of a database that somebody typed. Whoever keeps it as it was typed compares it with names from the bucket sooner
/// or later, and they never match: up to v0.8.1, the cleanup took pieces that `x//y` still needed for old ones.
pub(crate) fn real_prefix(typed: &str) -> String {
    let real = name_in_bucket(typed);
    if real.trim_matches('/') == typed.trim_matches('/') {
        return typed.to_string();
    }
    let real = real.trim_matches('/').to_string();
    if let Some(line) = another_name(typed, &real) {
        crate::vfs::say_on_stderr(&line, std::time::Instant::now() + std::time::Duration::from_secs(1));
    }
    real
}

/// What to say about it, once per name and process.
fn another_name(typed: &str, real: &str) -> Option<String> {
    static SAID: PerProcess<crate::sync::Mutex<BTreeSet<String>>> = PerProcess::new();
    SAID.get_or_init(Default::default).lock().insert(typed.to_string()).then(|| {
        format!("the database '{typed}' is '{real}' in the bucket. Please use that name everywhere: v0.8.1 and older can delete parts of a backup called '{typed}'")
    })
}

/// A name in a command that somebody can copy.
pub fn in_quotes(name: &str) -> String {
    format!("'{}'", name.replace('\'', "'\\''"))
}

/// For names in JSON. Up to v0.8.1, they are in there as somebody typed them.
pub(crate) mod names_in_json {
    use serde::{Deserialize, Deserializer};

    pub(crate) fn one<'de, D: Deserializer<'de>>(json: D) -> Result<String, D::Error> {
        String::deserialize(json).map(|name| super::name_in_bucket(&name))
    }
    pub(crate) fn maybe<'de, D: Deserializer<'de>>(json: D) -> Result<Option<String>, D::Error> {
        Option::<String>::deserialize(json).map(|name| name.map(|name| super::name_in_bucket(&name)))
    }
    pub(crate) fn many<'de, D: Deserializer<'de>>(json: D) -> Result<Vec<String>, D::Error> {
        Vec::<String>::deserialize(json).map(|names| names.iter().map(|name| super::name_in_bucket(name)).collect())
    }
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
pub(crate) fn fence_write_lock_epoch(store: &Arc<dyn BlockingObjectStore>, ps: &str) {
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
                    Err(e) if e.is_refused_for_now() => continue,
                    Err(_) => return,
                }
            }
            Err(_) => return,
        }
    }
}

/// The newest commit in the bucket.
pub(crate) struct RemoteHead {
    pub(crate) txid: u64,
    /// How many pages the database has then. An error if that commit is there, and nobody can read it.
    pub(crate) commit_pages: Result<u32, VfsError>,
    /// Up to which commit the last snapshot goes. 0: there's none.
    pub(crate) compacted: u64,
    /// The commits begin above 1 without a snapshot, or v0.8.1 or older has counted those of a database below `ltx/`, too.
    pub(crate) cannot_be_restored: bool,
    /// The first piece of the last snapshot.
    pub(crate) first_piece: Option<String>,
}

/// Discover only the latest remote `(txid, commit_pages)` in O(1) S3 calls (`manifest.json` +
/// `list_prefix_after(manifest_txid)` + 1 Range GET on the highest LTX frame), avoiding an O(N)
/// scan of retained PITR history on replicator cold start. An error if `key` doesn't fit, see [`check_backup_key`].
///
/// `None`, or that something wasn't found, means that there is no backup, and a replicator begins a new one. So only a missing
/// manifest without any commits may be that. If anything else is gone, a cleanup was faster, or the backup is damaged.
pub(crate) fn discover_remote_head_with_store(
    store: &Arc<dyn BlockingObjectStore>,
    prefix: &str,
    key: Option<&EncryptionKey>,
) -> Result<Option<RemoteHead>, VfsError> {
    remote_head(store, prefix, key).map_err(|e| match e {
        VfsError::S3(S3Error::NotFound(object)) => VfsError::S3(S3Error::Config(format!(
            "NOTHING IS UPLOADED for '{prefix}': {object} is missing in the bucket. A cleanup may just have removed it, so the next \
             pass looks again. If this line stays, the backup is damaged. Start the replicator under a new name then"
        ))),
        e => e,
    })
}

fn remote_head(
    store: &Arc<dyn BlockingObjectStore>,
    prefix: &str,
    key: Option<&EncryptionKey>,
) -> Result<Option<RemoteHead>, VfsError> {
    let ps = canonical_prefix_slash(prefix, true)?;
    let mut head: Option<(u64, u32)> = None;
    let mut start_after: Option<String> = None;
    let mut snapshot = None;
    let mut readable = true;
    match store.get_object(&format!("{ps}manifest.json")) {
        Ok(obj) => {
            if let Ok(m) = serde_json::from_slice::<SnapshotManifest>(&obj.body) {
                head = Some((m.snapshot_txid, m.commit_pages));
                if m.snapshot_txid > 0 {
                    start_after = Some(format!("{ps}ltx/{:016x}.ltx", m.snapshot_txid));
                }
                snapshot = Some(m);
            } else {
                readable = false;
            }
        }
        Err(S3Error::NotFound(_)) => {}
        Err(e) => return Err(VfsError::S3(e)),
    }
    let mut ltx_objs = list_own_files_after(store.as_ref(), &format!("{ps}ltx/"), start_after.as_deref())?;
    ltx_objs.sort_by(|a, b| a.key.cmp(&b.key));
    ltx_objs.retain(|o| parse_txid_from_key_pub(&o.key).is_some_and(|tx| tx > head.map_or(0, |h| h.0)));
    let (mut next, mut gap) = (head.map_or(0, |h| h.0) + 1, None);
    for tx in ltx_objs.iter().filter_map(|o| parse_txid_from_key_pub(&o.key)) {
        gap = gap.or((tx > next).then(|| (next, tx - 1)));
        next = next.max(tx + 1);
    }
    let compacted = |snapshot: &Option<SnapshotManifest>| snapshot.as_ref().map_or(0, |m| m.snapshot_txid);
    let mut newest = None;
    if let Some(latest) = ltx_objs.pop() {
        // An answer can be cut off, or have wrong bytes. So nothing is damaged before the second one says so, too.
        let (hdr, pgnos) = match header(store, &latest.key).or_else(|e| if nobody_can_read(&e) { header(store, &latest.key) } else { Err(e) }) {
            Err(e) if nobody_can_read(&e) => {
                return Ok(Some(RemoteHead { txid: next - 1, commit_pages: Err(e), compacted: compacted(&snapshot), cannot_be_restored: true, first_piece: None }));
            }
            header => header?,
        };
        head = Some((hdr.max_txid, hdr.commit_pages));
        if hdr.is_chunk_commit() {
            // It brings a whole snapshot. The manifest gets it right after, or never if that upload fails.
            let commit = store.get_object(&latest.key)?.body;
            snapshot = serde_json::from_slice(decode_chunk_commit_payload(&commit)?.1).ok();
        } else {
            newest = Some((latest.key, hdr, pgnos));
        }
        // One that only makes the database shorter has no page that a key could be tried on.
        while newest.as_ref().is_some_and(|(_, _, pgnos)| pgnos.is_empty()) {
            let before = ltx_objs.pop().map(|o| header(store, &o.key).map(|(hdr, pgnos)| (o.key, hdr, pgnos)));
            newest = before.transpose()?;
        }
    }
    let compacted = compacted(&snapshot);
    let first_piece = snapshot.as_ref().and_then(|m| Some(m.chunks.first()?.key.clone()));
    check_backup_key(store, prefix, key, snapshot, &ltx_objs, newest)?;
    let below = |last| crate::vfs::one_below(store.as_ref(), &name_in_bucket(&format!("{ps}ltx/")), last).is_some();
    let cannot_be_restored = readable && gap.is_some_and(|(first, last)| first == 1 || below(last));
    Ok(head.map(|(txid, commit_pages)| RemoteHead { txid, commit_pages: Ok(commit_pages), compacted, cannot_be_restored, first_piece }))
}

type Commit = (String, LtxHeader, Vec<u32>);

/// A replicator encrypts with the key it has, or not at all, whatever is there. If that doesn't fit, it would say OK, and nobody
/// could restore the backup. Without a key, everybody could also read what it has uploaded. So it uploads nothing then.
///
/// `newest`: the newest commit, unless it brings a snapshot. `older`: those between the snapshot and that one.
fn check_backup_key(
    store: &Arc<dyn BlockingObjectStore>,
    prefix: &str,
    key: Option<&EncryptionKey>,
    snapshot: Option<SnapshotManifest>,
    older: &[ListedObject],
    newest: Option<Commit>,
) -> Result<(), VfsError> {
    let refused = |why: &str| Err(VfsError::S3(S3Error::Config(format!("NOTHING IS UPLOADED for '{prefix}': {why}"))));
    if snapshot.as_ref().is_some_and(|m| m.wrapped_dek.is_some()) {
        // Also if an older version has gone on with the main key since: then nobody can restore the newest state.
        return refused(
            "this backup has a key of its own, from `rekey --envelope` or from an app, and a replicator can't write with that yet. Use \
             a new name for the backup",
        );
    }
    let chunks = snapshot.map(|m| m.chunks).unwrap_or_default();
    // A commit in plain text with a snapshot that is encrypted, or the other way round, and nobody can restore them.
    let has_plain_text = chunks.iter().any(|c| !c.encrypted) || newest.as_ref().is_some_and(|(_, hdr, _)| !hdr.is_encrypted());
    let mut encrypted = None;
    if let Some((commit, hdr, pgnos)) = newest {
        if hdr.is_encrypted() {
            encrypted = Some((commit, hdr, pgnos));
        } else {
            // Encrypted pages are a little longer, so the list shows which of the older ones can be encrypted.
            let page = 4 + u64::from(hdr.page_size) + AES_GCM_OVERHEAD as u64;
            let can_be = |o: &&ListedObject| o.size.checked_sub(LTX_HEADER_SIZE as u64).is_some_and(|len| len > 0 && len % page == 0);
            for older in older.iter().rev().filter(can_be) {
                let (hdr, pgnos) = header(store, &older.key)?;
                if hdr.is_encrypted() {
                    encrypted = Some((older.key.clone(), hdr, pgnos));
                    break;
                }
            }
        }
    }
    if encrypted.is_none()
        && let Some(chunk) = chunks.into_iter().find(|c| c.encrypted)
    {
        let (hdr, pgnos) = header(store, &chunk.key)?;
        encrypted = Some((chunk.key, hdr, pgnos));
    }
    if let Some((object, hdr, pgnos)) = encrypted {
        let Some(key) = key else {
            return refused(
                "this backup is encrypted, and no key is set here. Set LITEBUCKET_ENCRYPTION_KEY to the key that it was made with. For \
                 a backup without encryption, use a new name",
            );
        };
        let (start, end) = hdr.page_byte_range(0);
        let stored = store.get_range(&object, start, end)?;
        let pgno = pgnos.first().copied().unwrap_or(0);
        if key.decrypt_page(hdr.min_txid, hdr.max_txid, pgno, hdr.page_size, hdr.is_snapshot(), &stored).is_err() {
            return refused(&format!(
                "this backup is encrypted, and the key that is set here doesn't open it. Set LITEBUCKET_ENCRYPTION_KEY to the key that \
                 it was made with, or start the replicator under a new name. To change the key, run `litebucket rekey --prefix {prefix}` \
                 first, with the old key as LITEBUCKET_PREVIOUS_ENCRYPTION_KEY"
            ));
        }
    }
    if key.is_some() && has_plain_text {
        return refused(&format!(
            "a key is set here, and this backup isn't encrypted, or not all of it. Start the replicator under a new name, with the key: \
             then the whole database is uploaded there. Once `litebucket verify --prefix <new name>` ends with 0, delete the old \
             backup with `litebucket shred --prefix {prefix}`, because its rows can be read in the bucket. That deletes everything \
             below the old name, so the new name must not be below it"
        ));
    }
    Ok(())
}

/// Damaged, or in an archive. If there was no answer, that says nothing, and the next pass asks again.
pub(crate) fn nobody_can_read(e: &VfsError) -> bool {
    match e {
        VfsError::S3(e) => matches!(e, S3Error::Status { status: 400..500, .. }) && !e.is_retryable(),
        _ => true,
    }
}

fn header(store: &Arc<dyn BlockingObjectStore>, object: &String) -> Result<(LtxHeader, Vec<u32>), VfsError> {
    Ok(fetch_ltx_headers_batch_pub(store, std::slice::from_ref(object))?.remove(0))
}

/// List all restorable historical points (compacted snapshot + incremental LTX frames) sorted by txid.
pub fn list_ltx_history(s3_cfg: S3Config, prefix: &str) -> Result<Vec<LtxFrameInfo>, VfsError> {
    let client = Arc::new(BlockingS3Client::new(s3_cfg)?);
    list_ltx_history_with_store(client, prefix)
}

fn snapshot_info(m: &SnapshotManifest, key: String) -> LtxFrameInfo {
    LtxFrameInfo {
        txid: m.snapshot_txid,
        key,
        timestamp_ms: m.updated_at_ms,
        timestamp_iso: format_ts_iso(m.updated_at_ms),
        page_count: m.commit_pages,
        commit_pages: m.commit_pages,
        is_snapshot: true,
        encrypted: m.chunks.iter().any(|c| c.encrypted),
    }
}

pub fn list_ltx_history_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
) -> Result<Vec<LtxFrameInfo>, VfsError> {
    let mut gone = None;
    loop {
        match list_ltx_history_once(&store, prefix) {
            // A cleanup has deleted it since we listed it. If it is still listed, that is not the reason.
            Err(VfsError::S3(S3Error::NotFound(key))) if gone.as_ref() != Some(&key) => gone = Some(key),
            res => return res,
        }
    }
}

fn list_ltx_history_once(
    store: &Arc<dyn BlockingObjectStore>,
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
                by_txid.insert(m.snapshot_txid, snapshot_info(&m, format!("{ps}manifest.json")));
            } else if !m.snapshot_key.is_empty() {
                keys.push((m.snapshot_txid, true, m.snapshot_key));
            }
        }
    let mut ltx_objs = list_own_files(store.as_ref(), &format!("{ps}ltx/"))?;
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
    let fetched = fetch_ltx_headers_batch_pub(store, &raw_keys)?;
    let named = raw_keys.iter().map(String::as_str);
    let states = frame_states(&named.zip(fetched.iter().map(|(hdr, _)| *hdr)).collect::<Vec<_>>());
    let live = by_txid.keys().next().copied().or(keys.first().filter(|k| k.1).map(|k| k.0)).unwrap_or(u64::MAX);
    let mut bases = Bases::new(&list_own_files(store.as_ref(), &format!("{ps}snapshots/"))?);
    let spans = keys.iter().zip(&fetched).filter(|(k, _)| !k.1).map(|(_, (hdr, _))| (hdr.min_txid, hdr.max_txid));
    let runs = Runs::new(spans.collect());
    // The last frame, the oldest snapshot that does because of a gap or damage, and one that is whole.
    let (mut last, mut after_gap, mut after_damage, mut base) = (0, 0, 0, None);
    // Deduplicate by txid (prefer incremental LTX metadata if both snapshot & watermark LTX share a txid)
    for (((txid, is_snap, key), (hdr, _)), state) in keys.into_iter().zip(fetched).zip(states) {
        if state == FrameState::Covered {
            continue; // no point in time of its own
        }
        if !is_snap {
            // The same as opening this point does.
            if hdr.is_chunk_commit() {
                after_damage = 0;
            } else if !hdr.is_snapshot() && hdr.min_txid > last + 1 {
                after_gap = hdr.min_txid - 1;
            }
            last = txid;
            if state == FrameState::Damaged {
                after_damage = txid;
                continue;
            }
            let from = after_gap.max(after_damage);
            let whole = if txid >= live {
                live >= from
            } else if from == 0 && (live == u64::MAX || runs.joins(txid, bases.after(txid).unwrap_or(live))) {
                true
            } else {
                if base.is_none_or(|b| b < from) {
                    base = bases.newest(store.as_ref(), &ps, from, txid)?.map(|b| b.snapshot_txid);
                }
                base.is_some()
            };
            if !whole {
                continue;
            }
        }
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
    // The snapshot from before the retention period. Commits after it can be merged into one that ends inside.
    if let Some(base) = bases.oldest(store.as_ref(), &ps)?
        && by_txid.keys().next().is_some_and(|first| base.snapshot_txid < *first)
    {
        let key = restore_base::key(&ps, base.snapshot_txid);
        by_txid.insert(base.snapshot_txid, snapshot_info(&base, key));
    }
    let mut history: Vec<_> = by_txid.into_values().collect();
    // The manifest only knows when its compaction ended, and others may have committed since it began.
    if let Some(i) = history.iter().position(|point| point.key == format!("{ps}manifest.json"))
        && let Some(next) = history.get(i + 1).map(|next| next.timestamp_ms)
    {
        let this = &mut history[i];
        this.timestamp_ms = this.timestamp_ms.min(next);
        this.timestamp_iso = format_ts_iso(this.timestamp_ms);
    }
    Ok(history)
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
    // Not the last one that is early enough: if the clock of a server was behind, that can be one from long after what
    // somebody wants to undo.
    Ok(history.into_iter().take_while(|frame| frame.timestamp_ms <= target_ms).last())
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

/// Copies a database to a name where nothing is, inside the bucket. The pieces go first, under names that nobody else has, and count for
/// nobody. Commit 1 has them, as of the source's last snapshot. S3 creates it only once: if an app creates a database there meanwhile, one
/// of them finds out. Commit 2 follows at once, with everything that has changed since. If that is too much for one commit, the pieces with
/// changes are written anew, and commit 1 has it all. `one_commit`: in any case.
fn clone_in_bucket(
    store: &Arc<dyn BlockingObjectStore>,
    (from_prefix, src_ps): (&str, &str),
    (to_prefix, dst_ps): (&str, &str),
    snapshot: &SnapshotManifest,
    (key, wrapped_dek): (Option<EncryptionKey>, Option<crate::crypto::WrappedDek>),
    mut empty: Option<String>,
    one_commit: bool,
) -> Result<CloneReport, VfsError> {
    let mut opts = S3VfsOptions::new(from_prefix);
    opts.sync_mode = crate::vfs::SyncMode::Strict;
    opts.encryption_key = key.clone();
    opts.disk_cache_bytes = 0;
    opts.warmup_mode = crate::vfs::WarmupMode::Off;
    opts.snapshot_chunk_pages = snapshot.chunk_pages;
    let src = S3SqliteDb::open_with_store(Arc::clone(store), opts)?;
    let (source_txid, commit_pages, data_key) = (src.current_txid(), src.commit_pages_count(), src.data_key());
    let changes = if one_commit { None } else { src.changes_since(snapshot)? };
    let (mut manifest, changes) = match changes {
        Some(changes) => (snapshot.clone(), changes),
        None => (src.stream_snapshot_to(dst_ps, 1)?, BTreeMap::new()),
    };
    drop(src);
    for c in &mut manifest.chunks {
        if database_of(&c.key) != Some(dst_ps) {
            let key = format!("{dst_ps}snapshots/c{:08x}-{:016x}-{}.ltx", c.chunk_idx, 1, &uuid::Uuid::new_v4().simple().to_string()[..12]);
            store.copy_object(&c.key, &key)?;
            c.key = key;
        }
    }
    manifest.snapshot_txid = 1;
    // Without any, the source has been deleted meanwhile, and that is noticed below.
    manifest.snapshot_key = manifest.chunks.first().map(|c| c.key.clone()).unwrap_or_default();
    manifest.boot_pack_key.take_if(|key| database_of(key) != Some(dst_ps)); // the source's only opens with its txid
    manifest.wrapped_dek = wrapped_dek.clone();
    manifest.parent_prefixes.clear();
    // A clone lives on when the branch it was made from expires. It keeps the fork fields:
    // without them it could not be merged into the branch's parent.
    manifest.expires_at_ms = None;
    manifest.fork_parent_prefix = snapshot.fork_parent_prefix.clone();
    manifest.fork_txid = snapshot.fork_txid;
    manifest.life = new_life();
    manifest.last_ltx = None;

    let (json, pieces) = (serde_json::to_vec(&manifest).unwrap(), written_for(&manifest));
    let first = encode_chunk_commit_ltx(manifest.page_size, manifest.commit_pages, 1, manifest.updated_at_ms, &json);
    let now = Utc::now().timestamp_millis();
    let second = encode_ltx_with_key(LTX_FLAG_INCREMENTAL, manifest.page_size, commit_pages, 2, 2, now, &changes, data_key.as_ref())?;
    let bytes_uploaded = first.len() + second.len() + json.len();
    if !same_life(Some(snapshot), read_manifest(store.as_ref(), src_ps)?.as_ref()) {
        let _ = store.delete_objects(&pieces);
        return Err(deleted_meanwhile(src_ps));
    }
    let begin = |until| {
        match (&empty, &manifest.wrapped_dek) {
            (None, dek) if data_key.is_some() => {
                empty = Some(put_empty_manifest(store.as_ref(), dst_ps, manifest.page_size, manifest.chunk_pages, dek.clone())?);
            }
            _ => {}
        }
        commit_version(store.as_ref(), dst_ps, (1, until), first, Some(&manifest), &pieces, "")
    };
    let go_on = |second, until| {
        commit_version(store.as_ref(), dst_ps, (2, Some(until)), second, None, &[], "").map_err(|e| {
            let as_of = format_ts_iso(manifest.updated_at_ms);
            VfsError::S3(S3Error::Config(match e {
                VfsError::S3(S3Error::PreconditionFailed(_)) => format!(
                    "somebody else has written to '{to_prefix}' while it was cloned. It now has the state of '{from_prefix}' of {as_of}, and what they have written since. Nothing was lost. Clone to another name"
                ),
                e => format!(
                    "'{to_prefix}' may only have the state of '{from_prefix}' of {as_of}, without the changes since then ({e}). Clone to another name"
                ),
            }))
        })
    };
    // Between the two commits, an app in batched mode could say OK for a row that then finds no place any more. It needs the lease for that.
    // So we take it, for longer than the second upload needs over a slow line, and no upload may take longer than the lease. Whoever takes it
    // over after that uploads before it says OK, in case one still arrives. If an app has it already, it may only be waiting for this copy,
    // and never give it back. One commit doesn't need it: an app that has the lease only says OK to its first one once that is in the bucket.
    let done = if changes.is_empty() {
        begin(None)
    } else {
        let lease_ms = 30_000 + second.len() as u64 / 128;
        match with_write_lease(store, dst_ps, lease_ms, |until| begin(Some(until)).and_then(|_| go_on(second, until))) {
            Ok(None) => {
                drop(changes);
                let _ = store.delete_objects(&pieces);
                return clone_in_bucket(store, (from_prefix, src_ps), (to_prefix, dst_ps), snapshot, (key, wrapped_dek), empty, true);
            }
            done => done.map(|_| ()),
        }
    };
    done.map_err(|e| match e {
        VfsError::Fenced | VfsError::S3(S3Error::PreconditionFailed(_)) => {
            let _ = store.delete_objects(&pieces);
            somebody_was_faster(to_prefix)
        }
        e => e,
    })?;
    // Everything is in the commits already, and an app may have written on and compacted.
    let mkey = format!("{dst_ps}manifest.json");
    let _ = match empty {
        Some(etag) => store.put_if_match(&mkey, json, &etag),
        None => store.put_if_none_match(&mkey, json),
    };
    Ok(CloneReport {
        source_prefix: from_prefix.to_string(),
        dest_prefix: to_prefix.to_string(),
        source_txid,
        source_timestamp_iso: Some(format_ts_iso(snapshot.updated_at_ms)),
        redacted: false,
        zero_copy: true,
        virtual_branch: false,
        commit_pages,
        bytes_uploaded,
        dest_txid: 1 + u64::from(!changes.is_empty()),
        integrity_check: "ok".into(),
    })
}

fn somebody_was_faster(to_prefix: &str) -> VfsError {
    VfsError::S3(S3Error::Config(format!(
        "somebody has created a database at '{to_prefix}' while the copy was made, or is about to. It was not changed. Try again, or clone to another name"
    )))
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

    // A manifest without commits is what an encrypted copy leaves if it dies right before its commit.
    let empty = match nothing_there(store.as_ref(), &dst_ps) {
        Ok(empty) => Some(empty),
        Err(VfsError::Fenced) if force => None,
        Err(VfsError::Fenced) => {
            return Err(VfsError::S3(S3Error::Config(format!(
                "destination prefix '{to_prefix}' already exists. If a clone to this name has broken off, it can be older than its source. --force replaces it, with all its rows"
            ))));
        }
        Err(e) => return Err(e),
    };

    // The source's manifest, if the clone gets all that is in there now.
    let mut whole = None;
    if !has_redact && pin_txid.is_none() && same_key
        && let Ok(m_obj) = store.get_object(&format!("{src_ps}manifest.json"))
        && let Ok(src_manifest) = serde_json::from_slice::<SnapshotManifest>(&m_obj.body)
        && validate_snapshot_manifest(&src_manifest, &src_ps, src_encryption_key.is_some()).is_ok()
    {
        let encrypted = src_encryption_key.is_some();
        // A manifest without commits says that the main key counts there. The pages of a source with a key of its own don't fit then.
        if let Some(empty) = empty
            && (empty.is_none() || src_manifest.wrapped_dek.is_none())
            && !src_manifest.chunks.is_empty()
            && src_manifest.chunks.iter().all(|c| c.encrypted == encrypted)
        {
            // A wrong key says so here, before anything is copied.
            let dek = rewrap_dek(&src_manifest, from_prefix, to_prefix, &src_encryption_key, &dst_encryption_key)?;
            let keys = (src_encryption_key.clone(), dek);
            match clone_in_bucket(&store, (from_prefix, &src_ps), (to_prefix, &dst_ps), &src_manifest, keys, empty, false) {
                // A cleanup of the source was faster. The streaming clone reads it anew.
                Err(VfsError::S3(S3Error::NotFound(_))) => {}
                done => return done,
            }
        }
        whole = Some(src_manifest);
    }

    if force {
        // Branches of the destination would keep what is to be erased.
        ensure_no_active_child_branch_pins(&store, &dst_ps, to_prefix)?;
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

    // As above, a clone keeps the fork fields, unless the source was replaced before it was read.
    let fork = match whole {
        Some(m) if same_life(Some(&m), read_manifest(store.as_ref(), &src_ps)?.as_ref()) => {
            (m.fork_parent_prefix, m.fork_txid)
        }
        _ => (None, None),
    };

    if has_redact {
        redact(&tmp_path, redact_sql.unwrap_or_default())?;
    }

    let opts = PushOptions { force, encryption_key: dst_encryption_key, ..Default::default() };
    let push = push_sqlite_file_with_fork(Arc::clone(&store), to_prefix, &tmp_path, opts, fork).map_err(|e| match e {
        VfsError::Fenced if !force => somebody_was_faster(to_prefix),
        e => e,
    })?;
    // Cleanup keeps what it is not sure about. Here that may be the unredacted copy, and so may a file whose name has no
    // txid. Only the list that a cleanup leaves if it dies holds no data, and nothing ever deletes it.
    if force {
        let old = |key: &str| !key.contains("/.retiring/") && txid_in_name(key).is_none_or(|t| t < push.txid);
        for sub in ["ltx/", "snapshots/"] {
            let objs = list_own_files(store.as_ref(), &format!("{dst_ps}{sub}"))?;
            if objs.iter().any(|o| old(&o.key)) {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "'{to_prefix}' now has the clone, but parts of the database it replaced are still in the bucket. Run the clone again"
                ))));
            }
        }
    }

    let source_ts = list_ltx_history_with_store(store, from_prefix)
        .ok()
        .and_then(|h| h.into_iter().find(|f| f.txid == pull.txid))
        .map(|f| f.timestamp_iso);

    Ok(CloneReport {
        source_prefix: from_prefix.to_string(),
        dest_prefix: to_prefix.to_string(),
        source_txid: pull.txid,
        source_timestamp_iso: source_ts,
        redacted: has_redact,
        zero_copy: false,
        virtual_branch: false,
        commit_pages: push.commit_pages,
        bytes_uploaded: push.bytes_uploaded,
        dest_txid: push.txid,
        integrity_check: pull.integrity_check,
    })
}

/// For `restore` and `rekey`, which check the whole database first. That follows every index and so jumps around the file: with the
/// usual 4 MB they download the same pages again and again.
///
/// All of them share 256 MB, however many run at once, and let go of it after the check. Half of that is too little for 800 MB with
/// indexes in random order. `promote`, `merge` and `repair` don't use it: they need a lot of memory themselves later on, and with this
/// on top some would no longer fit into a container with 512 MB.
fn cache_for_a_whole_check() -> SharedRamCache {
    static CACHE: PerProcess<SharedRamCache> = PerProcess::new();
    CACHE.get_or_init(|| SharedRamCache::new(256 << 20)).clone()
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
    old_opts.shared_ram_cache = Some(cache_for_a_whole_check());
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

    let ps = canonical_prefix_slash(prefix, true)?;
    let (next_txid, old_commit_pages, uploaded) = with_kept_lease(&store, &ps, "restore", |lease| {
        // 2. Discover current head txid so restore appends monotonically as `head + 1`
        let mut head_opts = S3VfsOptions::new(prefix);
        head_opts.encryption_key = encryption_key.clone();
        let head_db = S3SqliteDb::open_with_store(Arc::clone(&store), head_opts)?;
        let next_txid = head_db.current_txid() + 1;
        drop(head_db);

        let (commit_pages, uploaded) = if old_db.commit_pages_count() <= DEFAULT_SNAPSHOT_CHUNK_PAGES {
            let (page_size, cp, pages) = old_db.snapshot_all_pages()?;
            let data_key = old_db.data_key();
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
                data_key.as_ref(),
            )?;
            let len = ltx_bytes.len();
            lease.is_still_ours(&[])?;
            commit_version(store.as_ref(), &ps, (next_txid, None), ltx_bytes, None, &[], LOOK_FOR_THE_NEW_VERSION)?;
            lease.has_landed(next_txid - 1, next_txid);
            (cp, len)
        } else {
            // Large DB (> 16 MB): stream 16 MB chunks directly into immutable snapshot chunks
            // and commit atomically via `LTX_FLAG_CHUNK_COMMIT` + manifest CAS (O(16 MB) peak RAM!).
            let manifest = old_db.stream_snapshot_to(&ps, next_txid)?;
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
            lease.is_still_ours(&written_for(&manifest))?;
            commit_version(store.as_ref(), &ps, (next_txid, None), ltx_bytes, Some(&manifest), &written_for(&manifest), LOOK_FOR_THE_NEW_VERSION)?;
            lease.has_landed(next_txid - 1, next_txid);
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
                        let mut manifest = manifest.clone();
                        if let Ok(cur) = serde_json::from_slice::<SnapshotManifest>(&existing.body) {
                            if cur.snapshot_txid >= next_txid {
                                break;
                            }
                            manifest.keep_from(&cur);
                            // This is the only place that has the key of an envelope-encrypted database.
                            manifest.wrapped_dek = cur.wrapped_dek;
                        }
                        let manifest_json = serde_json::to_vec(&manifest).unwrap();
                        if restore_base::keep(store.as_ref(), &mkey, &existing).is_ok()
                            && store.put_if_match(&mkey, manifest_json, &existing.etag).is_ok()
                        {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
            (manifest.commit_pages, len)
        };
        Ok((next_txid, commit_pages, uploaded))
    })?;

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
    opts.create_bucket = false;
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

/// For a command that puts another version in the place of the newest one. The history can't tell: the file of a commit
/// that worked may be gone, and without it, the snapshot at its txid can be somebody else's.
const LOOK_FOR_THE_NEW_VERSION: &str = ": is something there that only the new version has, for example a row? Then it \
     worked, and a second run would throw away what has been written since. `litebucket history` doesn't always show it.";

/// The chunks that were uploaded for `manifest`, without the ones that it has taken over.
pub(crate) fn written_for(manifest: &SnapshotManifest) -> Vec<String> {
    let new = manifest.chunks.iter().filter(|c| c.published_at() == manifest.snapshot_txid);
    new.map(|c| c.key.clone()).chain(manifest.boot_pack_key.clone()).collect()
}

/// Re-encrypts a database under a new key, with its write lease. Stop the writes of apps that don't use that first: opens `prefix` with `new_key` (attached with
/// `previous_key` fallback if provided), verifies `PRAGMA integrity_check == ok`, streams ALL
/// chunks re-encrypted under `new_key` at `head + 1`, commits atomically via
/// `LTX_FLAG_CHUNK_COMMIT` + `manifest.json`, and returns a `RekeyReport`.
/// Points in time from before it still need the old key. Refuses a database that has a key of its own: see
/// [`rekey_envelope_with_store`].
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
    rekey_prefix_wrapped(store, prefix, new_key, previous_key, mutant_hooks, None)
}

/// `wrapped_dek` is `new_key` in wrapped form, for a database that keeps its key in the manifest. It is
/// published in the same PUT as the chunks it encrypts: nobody else knows the key yet.
fn rekey_prefix_wrapped(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    new_key: EncryptionKey,
    previous_key: Option<EncryptionKey>,
    mutant_hooks: crate::vfs::VfsMutantHooks,
    wrapped_dek: Option<crate::crypto::WrappedDek>,
) -> Result<RekeyReport, VfsError> {
    let migrating_from_plaintext = previous_key.is_none();
    let reader_key = match previous_key {
        Some(prev) => new_key.clone().with_previous(prev),
        None => new_key.clone(),
    };
    let ps = canonical_prefix_slash(prefix, true)?;
    let before = read_manifest(store.as_ref(), &ps)?;
    let takes_own_key = |own: bool| match own && wrapped_dek.is_none() {
        true => Err(VfsError::S3(S3Error::Config(format!(
            "'{prefix}' has a key of its own, and `rekey` without --envelope can't replace that yet. Nothing was changed. \
             To change the main key, use `litebucket rekey --envelope` with the same two keys. But not if this is a \
             backup that a replicator writes (`litebucket replicate`): start that one under a new name, with the new key"
        )))),
        false => Ok(()),
    };
    takes_own_key(before.as_ref().is_some_and(|m| m.wrapped_dek.is_some()))?;
    let existing_chunk_pages = before.map(|m| m.chunk_pages).filter(|&cp| cp > 0);
    let mut opts = S3VfsOptions::new(prefix);
    opts.shared_ram_cache = Some(cache_for_a_whole_check());
    opts.encryption_key = Some(reader_key);
    opts.create_bucket = false;
    opts.allow_plaintext_read = migrating_from_plaintext;
    opts.mutant_hooks = mutant_hooks;
    if let Some(cp) = existing_chunk_pages {
        opts.snapshot_chunk_pages = cp;
    }
    let mut db = S3SqliteDb::open_with_store(Arc::clone(&store), opts)?;
    // A `rekey --envelope` that was killed can have left it in a commit only.
    takes_own_key(db.has_own_key())?;
    let what = format!("'{prefix}'");
    if db.current_txid() == 0 {
        // Or we would make the first commit, and what an app or a replicator begins there later couldn't be restored.
        return Err(VfsError::S3(S3Error::Config(format!("there is no database at {what}. Nothing was changed"))));
    }
    let is_sound = |db: &S3SqliteDb| {
        let (txid, check) = check_integrity_at_one_txid(db, &what)?;
        match check == "ok" {
            true => Ok(txid),
            false => Err(VfsError::S3(S3Error::Config(format!("refusing to rekey corrupt DB ({check})")))),
        }
    };
    let checked = is_sound(&db)?;
    // All pieces are made from the newest state, so nobody else may write until the end.
    with_kept_lease(&store, &ps, "rekey", |lease| {
        db.catch_up()?;
        let prev_txid = if db.current_txid() == checked { checked } else { is_sound(&db)? };
        let next_txid = prev_txid + 1;
        let manifest = db.stream_rekey_all_chunks_to_txid(next_txid, &new_key)?;
        still_at(prev_txid, db.current_txid(), &what)?;
        drop(db);

        let mut manifest = SnapshotManifest { wrapped_dek, ..manifest };
        let manifest_json = serde_json::to_vec(&manifest).unwrap();
        let ltx_bytes = encode_chunk_commit_ltx(
            manifest.page_size,
            manifest.commit_pages,
            next_txid,
            manifest.updated_at_ms,
            &manifest_json,
        );
        let if_unclear = ": is `litebucket verify --deep` fine with only the new key? Then it worked. Keep the old key until it \
                          has said OK.";
        lease.is_still_ours(&written_for(&manifest))?;
        commit_version(store.as_ref(), &ps, (next_txid, None), ltx_bytes, Some(&manifest), &written_for(&manifest), if_unclear)?;
        lease.has_landed(prev_txid, next_txid);
        let mkey = format!("{ps}manifest.json");
        for _ in 0..4 {
            match store.get_object(&mkey) {
                Err(S3Error::NotFound(_)) => {
                    if store.put_if_none_match(&mkey, manifest_json.clone()).is_ok() {
                        break;
                    }
                }
                Ok(existing) => {
                    if let Ok(cur) = serde_json::from_slice::<SnapshotManifest>(&existing.body) {
                        if cur.snapshot_txid >= next_txid {
                            break;
                        }
                        manifest.keep_from(&cur);
                    }
                    let body = serde_json::to_vec(&manifest).unwrap();
                    if restore_base::keep(store.as_ref(), &mkey, &existing).is_ok()
                        && store.put_if_match(&mkey, body, &existing.etag).is_ok()
                    {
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
        Ok(RekeyReport {
            prefix: prefix.to_string(),
            previous_txid: prev_txid,
            new_txid: next_txid,
            chunks_reencrypted: manifest.chunks.len(),
            commit_pages: manifest.commit_pages,
            integrity_check: "ok".to_string(),
        })
    })
}

/// Runs SQLite's integrity check and returns the txid it is about. A handle can move to a newer version
/// while it reads, when another process compacts and cleans up what it was reading. Then the verdict
/// covers neither version, so that is an error.
fn check_integrity_at_one_txid(db: &S3SqliteDb, what: &str) -> Result<(u64, String), VfsError> {
    let txid = db.current_txid();
    let verdict: String = db.conn().query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    still_at(txid, db.current_txid(), what)?;
    Ok((txid, verdict))
}

fn still_at(checked: u64, now: u64, what: &str) -> Result<(), VfsError> {
    if checked == now {
        return Ok(());
    }
    Err(overtaken_in_the_bucket(format!("{what} moved from txid {checked} to {now} after it was checked; nothing was published, run it again")))
}

/// Rich Litestream-style diagnostic inspection of an S3/R2 database prefix (O(1) S3 GETs, zero page downloads!).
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
    let valid_manifest = manifest
        .as_ref()
        .filter(|m| validate_snapshot_manifest(m, &ps, false).is_ok());

    let ltx_prefix = format!("{ps}ltx/");
    let mut ltx_by_txid: BTreeMap<u64, String> = BTreeMap::new();
    for obj in &all_objs {
        if obj.key.starts_with(&ltx_prefix)
            && database_of(&obj.key).unwrap_or("") == ps
            && let Some(txid) = parse_txid_from_key_pub(&obj.key)
        {
            ltx_by_txid.insert(txid, obj.key.clone());
        }
    }

    let mut distinct_txids: std::collections::BTreeSet<u64> =
        ltx_by_txid.keys().copied().collect();
    if let Some(m) = valid_manifest
        && (!m.chunks.is_empty() || !m.snapshot_key.is_empty())
    {
        distinct_txids.insert(m.snapshot_txid);
    }

    let oldest_txid = distinct_txids.first().copied();
    let newest_txid = distinct_txids.last().copied();

    // Fetch at most 2 LTX headers (oldest + newest) instead of downloading headers for
    // every historical LTX file in the prefix.
    let mut header_keys: Vec<String> = Vec::new();
    for txid in [oldest_txid, newest_txid].into_iter().flatten() {
        let key_opt = if let Some(k) = ltx_by_txid.get(&txid) {
            Some(k.clone())
        } else if let Some(m) = valid_manifest
            && m.snapshot_txid == txid
            && m.chunks.is_empty()
            && !m.snapshot_key.is_empty()
        {
            Some(m.snapshot_key.clone())
        } else {
            None
        };
        if let Some(k) = key_opt
            && !header_keys.contains(&k)
        {
            header_keys.push(k);
        }
    }

    let mut fetched_headers: BTreeMap<String, crate::ltx::LtxHeader> = BTreeMap::new();
    if !header_keys.is_empty() {
        let fetched = fetch_ltx_headers_batch_pub(&store, &header_keys)?;
        for (k, (hdr, _)) in header_keys.into_iter().zip(fetched) {
            fetched_headers.insert(k, hdr);
        }
    }

    let resolve_point = |txid: u64| -> Option<(String, u32, bool)> {
        if let Some(k) = ltx_by_txid.get(&txid)
            && let Some(hdr) = fetched_headers.get(k)
        {
            return Some((
                format_ts_iso(hdr.timestamp_ms),
                hdr.commit_pages,
                hdr.is_encrypted(),
            ));
        }
        if let Some(m) = valid_manifest
            && m.snapshot_txid == txid
        {
            if !m.chunks.is_empty() {
                return Some((
                    format_ts_iso(m.updated_at_ms),
                    m.commit_pages,
                    m.chunks.iter().any(|c| c.encrypted),
                ));
            }
            if !m.snapshot_key.is_empty()
                && let Some(hdr) = fetched_headers.get(&m.snapshot_key)
            {
                return Some((
                    format_ts_iso(hdr.timestamp_ms),
                    hdr.commit_pages,
                    hdr.is_encrypted(),
                ));
            }
        }
        None
    };

    let oldest_point = oldest_txid.and_then(resolve_point);
    let newest_point = newest_txid.and_then(resolve_point);

    let snapshot_txid = manifest.as_ref().map(|m| m.snapshot_txid).unwrap_or(0);
    let head_txid = newest_txid.unwrap_or(snapshot_txid).max(snapshot_txid);
    let commit_pages = newest_point
        .as_ref()
        .map(|(_, cp, _)| *cp)
        .or_else(|| manifest.as_ref().map(|m| m.commit_pages))
        .unwrap_or(0);
    let page_size = manifest
        .as_ref()
        .map(|m| m.page_size as u64)
        .unwrap_or(4096);
    let chunk_count = manifest.as_ref().map(|m| m.chunks.len()).unwrap_or(0);
    let uncompacted_ltx_count = distinct_txids.iter().filter(|&&t| t > snapshot_txid).count();
    let encrypted = oldest_point.as_ref().map(|(_, _, e)| *e).unwrap_or(false)
        || newest_point.as_ref().map(|(_, _, e)| *e).unwrap_or(false)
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
        total_history_points: distinct_txids.len(),
        oldest_pitr_iso: oldest_point.map(|(iso, _, _)| iso),
        newest_pitr_iso: newest_point.map(|(iso, _, _)| iso),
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
    let mut objs = list_own_files_after(store.as_ref(), &ltx_prefix, start_after.as_deref())?;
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
    out.push_str("# HELP litebucket_unflushed_age_ms For how many milliseconds the oldest commit has waited that said OK and isn't in S3/R2 yet. 0: none waits.\n");
    out.push_str("# TYPE litebucket_unflushed_age_ms gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_unflushed_age_ms{{prefix=\"{p}\"}} {}\n", s.unflushed_age_ms));
    }
    out.push_str("# HELP litebucket_unsaved_commits Batched commits that said OK and aren't in S3/R2 yet.\n");
    out.push_str("# TYPE litebucket_unsaved_commits gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_unsaved_commits{{prefix=\"{p}\"}} {}\n", s.unsaved_commits));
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
    out.push_str("# HELP litebucket_lease_wait_ms For how long writes here have been waiting for the write lease of another process.\n");
    out.push_str("# TYPE litebucket_lease_wait_ms gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_lease_wait_ms{{prefix=\"{p}\"}} {}\n", s.lease_wait_ms));
    }
    out.push_str("# HELP litebucket_lease_wanted_ms For how long another process has been waiting for the write lease that is held here.\n");
    out.push_str("# TYPE litebucket_lease_wanted_ms gauge\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_lease_wanted_ms{{prefix=\"{p}\"}} {}\n", s.lease_wanted_ms));
    }
    out.push_str("# HELP litebucket_batched_fences_total How often batched commits that had said OK were lost to another writer.\n");
    out.push_str("# TYPE litebucket_batched_fences_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        out.push_str(&format!("litebucket_batched_fences_total{{prefix=\"{p}\"}} {}\n", s.batched_fences));
    }
    out.push_str("# HELP litebucket_lost_commits_total Batched commits that had said OK and were lost to another writer.\n");
    out.push_str("# TYPE litebucket_lost_commits_total counter\n");
    for s in stats {
        let p = escape_prom_label(&s.prefix);
        let lost = crate::vfs::number_of_lost_commits(&s.prefix);
        out.push_str(&format!("litebucket_lost_commits_total{{prefix=\"{p}\"}} {lost}\n"));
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

pub(crate) fn escape_prom_label(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

/// The branch behind a marker, and the database it still needs. `chunk` and `parent` say which chunks and which parents count.
/// `None`: nothing reads this marker any more. Whatever can't be read counts as needed: without a name if it is the marker, and
/// without a database if it is the manifest of whoever has that name now.
fn who_needs(
    store: &Arc<dyn BlockingObjectStore>,
    marker: &str,
    chunk: impl Fn(&str) -> bool,
    parent: impl Fn(&str) -> bool,
) -> Option<(String, Option<String>)> {
    let pin = store.get_object(marker).ok().and_then(|o| serde_json::from_slice::<BranchPinRecord>(&o.body).ok());
    let Some(pin) = pin.filter(|pin| !pin.branch_prefix.trim_matches('/').is_empty()) else {
        return Some(Default::default());
    };
    let name = name_in_bucket(&pin.branch_prefix).trim_matches('/').to_string();
    let needs = match store.get_object(&format!("{name}/manifest.json")) {
        Ok(manifest) => match serde_json::from_slice::<SnapshotManifest>(&manifest.body) {
            Ok(m) => {
                // Without the boot pack, an app only starts a little slower.
                let read = m.chunks.iter().map(|c| &c.key).find(|key| chunk(key));
                // A marker without chunks only helps to merge the child. Nothing it reads is here.
                let parents = m.parent_prefixes.iter().filter(|_| !pin.pinned_keys.is_empty());
                let needs = read.and_then(|key| database_of(key)).or(parents.map(String::as_str).find(|p| parent(p.trim_matches('/'))))?;
                Some(needs.trim_matches('/').to_string())
            }
            Err(_) => None,
        },
        // Only a manifest can say that a database reads pieces of another one. Without it, the branch is gone, and files under its
        // name belong to a small new database, or to one below.
        Err(S3Error::NotFound(_)) => return None,
        Err(_) => None,
    };
    Some((name, needs))
}

/// The markers directly in this folder. It can be called `db-branches/`, too.
fn markers_in(folder: &str, files: Vec<ListedObject>) -> Result<Vec<ListedObject>, S3Error> {
    keep_files(folder, files, |name| is_marker(&format!("/branches/{}", &name[folder.len()..])))
}

/// The branches that still read pieces of `ps`, and which pieces, if an older version has put their marker into a wrong folder:
/// see [`misplaced_folder`](crate::vfs::overlay::publish::misplaced_folder). Nobody may delete one there. The folder can belong
/// to another database, as `prod/branches/` does for `prod/snapshots/x`, and the marker can hold pieces of more than one. Without a
/// name: a branch that is just being made.
pub(crate) fn held_from_elsewhere(store: &Arc<dyn BlockingObjectStore>, ps: &str) -> Result<BTreeMap<String, Vec<String>>, VfsError> {
    let mut held: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let Some(folder) = crate::vfs::overlay::publish::misplaced_folder(ps) else { return Ok(held) };
    let ours = |key: &str| database_of(key) == Some(ps);
    for marker in markers_in(&folder, store.list_prefix(&folder)?)? {
        let pin = match store.get_object(&marker.key) {
            Ok(pin) => serde_json::from_slice::<BranchPinRecord>(&pin.body)
                .map_err(|e| VfsError::S3(S3Error::Config(format!("{}: {e}", marker.key))))?,
            Err(S3Error::NotFound(_)) => continue,
            Err(e) => return Err(e.into()),
        };
        // `branch` writes the marker before the manifest, and an older version may be just between the two.
        let is_new = pin.created_at_ms > Utc::now().timestamp_millis() - 3_600_000;
        let keys: Vec<_> = pin.pinned_keys.into_iter().filter(|key| ours(key)).collect();
        if keys.is_empty() {
            continue;
        }
        let branch = who_needs(store, &marker.key, ours, |parent| parent == ps.trim_end_matches('/')).map(|(branch, _)| branch);
        if let Some(branch) = branch.or(is_new.then(String::new)) {
            held.entry(branch).or_default().extend(keys);
        }
    }
    Ok(held)
}

/// Not before it is clear that the caller goes ahead: until then `merge`, or a branch that is just being created, still needs
/// them.
fn delete_markers(store: &dyn BlockingObjectStore, retired: &[String]) {
    for marker in retired {
        let _ = store.delete_object(marker);
    }
}

/// Fail closed if any live child virtual CoW branch still holds a `{ps}branches/*.json` pin
/// marker referencing snapshot chunks under `ps`.
fn ensure_no_active_child_branch_pins(
    store: &Arc<dyn BlockingObjectStore>,
    ps: &str,
    display_prefix: &str,
) -> Result<(), VfsError> {
    let snaps_prefix = format!("{ps}snapshots/");
    let (mut alive, mut names, mut retired) = (0, Vec::new(), Vec::new());
    for pin in crate::vfs::overlay::publish::pins(store.as_ref(), ps)?.into_iter().filter(|o| o.key.ends_with(".json")) {
        match who_needs(store, &pin.key, |chunk| chunk.starts_with(&snaps_prefix), |parent| parent == ps.trim_end_matches('/')) {
            None => retired.push(pin.key),
            Some((name, _)) => {
                alive += 1;
                if names.len() < 4 && !name.is_empty() {
                    names.push(name);
                }
            }
        }
    }
    for branch in held_from_elsewhere(store, ps)?.into_keys() {
        if !branch.is_empty() && !names.contains(&branch) {
            alive += 1;
            names.push(branch);
        }
    }
    if alive > 0 {
        let detail = if names.is_empty() {
            format!("{alive} active child branch pin(s)")
        } else {
            format!("{alive} active child branch(es): {}", names.join(", "))
        };
        return Err(VfsError::S3(S3Error::Config(format!(
            "cannot shred or overwrite prefix '{display_prefix}': {detail} still pin its snapshot chunks (shred or compact child branches first)"
        ))));
    }
    delete_markers(store.as_ref(), &retired);
    Ok(())
}

/// `shred` deletes every database below a name. A branch that lies elsewhere can need any of them, not only the one with exactly
/// this name. `files` is everything that goes. Returns the markers for them that lie somewhere else.
fn ensure_no_branch_elsewhere_needs(
    store: &Arc<dyn BlockingObjectStore>,
    ps: &str,
    display_prefix: &str,
    files: &[ListedObject],
) -> Result<Vec<String>, VfsError> {
    use crate::vfs::overlay::publish::{misplaced_folder, pin_root, pins};
    let databases: BTreeSet<&str> = files.iter().filter_map(|o| database_of(&o.key)).filter(|db| db.starts_with(ps)).collect();
    let list = |folder: &str| {
        store.list_prefix(folder).map_err(|e| match e {
            S3Error::Status { status: 403, .. } => S3Error::Config(format!(
                "nothing was deleted. This key may not list '{folder}'. A marker in there can say that a branch still needs what is in \
                 '{display_prefix}'"
            )),
            e => e,
        })
    };
    // MinIO doesn't list what lies below a file, so it is asked for the folder itself, too.
    let mut markers: BTreeSet<String> = pins(store.as_ref(), ps)?.into_iter().map(|o| o.key).collect();
    markers.extend(files.iter().filter(|o| is_marker(&o.key)).map(|o| o.key.clone()));
    // Those of overlays are in a folder of their own for each database. A key that sees one customer may not list those of all.
    for db in databases.iter().filter(|db| **db != ps) {
        markers.extend(list(&format!("{}branches/", pin_root(db)))?.into_iter().map(|o| o.key));
    }
    // Some are in the folder of another database, next to that one's.
    let elsewhere: BTreeSet<String> = databases.iter().filter_map(|db| misplaced_folder(db)).filter(|folder| !folder.starts_with(ps)).collect();
    let mut misplaced = BTreeSet::new();
    for folder in &elsewhere {
        misplaced.extend(markers_in(folder, list(folder)?)?.into_iter().map(|o| o.key));
    }

    let goes = |name: &str| format!("{name}/").starts_with(ps);
    let chunk_goes = |key: &str| database_of(key).is_some_and(|owner| owner.starts_with(ps));
    // A branch can have more than one marker.
    let (mut needed, mut unclear, mut retired) = (BTreeSet::new(), BTreeSet::new(), Vec::new());
    for marker in markers.union(&misplaced) {
        match who_needs(store, marker, chunk_goes, goes) {
            Some((name, _)) if name.is_empty() => unclear.insert(format!("'{marker}'")),
            Some((name, Some(needs))) if !goes(&name) => needed.insert(format!("'{name}' needs '{needs}'")),
            Some((name, None)) if !goes(&name) => unclear.insert(format!("'{name}/manifest.json'")),
            _ if misplaced.contains(marker) || marker.starts_with(ps) => continue,
            _ => {
                retired.push(marker.clone());
                continue;
            }
        };
    }
    if needed.is_empty() && unclear.is_empty() {
        return Ok(retired);
    }
    let first = |found: BTreeSet<String>| {
        let more = if found.len() > 4 { format!(", and {} more", found.len() - 4) } else { String::new() };
        (found.len(), found.into_iter().take(4).collect::<Vec<_>>().join(", ") + &more)
    };
    let mut why = "nothing was deleted".to_string();
    if let (count @ 1.., some) = first(needed) {
        why += &format!(
            ". {count} branch(es) elsewhere still need what is in '{display_prefix}': {some}. To keep a branch, copy it first: \
             `litebucket clone --from <branch> --to <new name>`. Then shred the branch, and after that '{display_prefix}'"
        );
    }
    // The name of a branch that is gone can belong to somebody else by now. So here, nobody is told to shred anything.
    if let (1.., some) = first(unclear) {
        why += &format!(". Nobody can say whether a branch still needs what is in '{display_prefix}', because these can't be read: {some}");
    }
    Err(VfsError::S3(S3Error::Config(why)))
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
        let mut seen_parents = BTreeSet::new();
        for parent in manifest
            .parent_prefixes
            .iter()
            .chain(manifest.fork_parent_prefix.iter())
        {
            if !seen_parents.insert(parent.trim_matches('/').to_string()) {
                continue;
            }
            if let Ok(parent_ps) = canonical_prefix_slash(parent, false) {
                let pin_key =
                    crate::vfs::overlay::publish::pin_key(store.as_ref(), &parent_ps, branch_ps)?;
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
    for _ in 0..8 {
        if let Some(report) = try_branch(
            &store,
            from_prefix,
            to_prefix,
            pin_txid,
            force,
            src_encryption_key.clone(),
            dst_encryption_key.clone(),
            same_key,
            ttl_secs,
        )? {
            return Ok(report);
        }
    }
    Err(VfsError::S3(S3Error::Config(format!(
        "'{from_prefix}' was compacted each time while it was being branched, try again"
    ))))
}

/// `None`: the source's manifest changed before our pins were there. Its cleanup may not have seen
/// them, and may have deleted chunks that they name.
#[allow(clippy::too_many_arguments)]
fn try_branch(
    store: &Arc<dyn BlockingObjectStore>,
    from_prefix: &str,
    to_prefix: &str,
    pin_txid: Option<u64>,
    force: bool,
    src_encryption_key: Option<EncryptionKey>,
    dst_encryption_key: Option<EncryptionKey>,
    same_key: bool,
    ttl_secs: Option<u64>,
) -> Result<Option<CloneReport>, VfsError> {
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
            let folder = format!("{src_ps}ltx/");
            let (src_ltx, others) = own_files_and_others(&folder, store.list_prefix(&folder)?)?;
            if !others.is_empty() {
                refuse_a_mix(store, from_prefix, &src_encryption_key)?;
            }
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

        // An app that still has the replaced database open goes on with its next number, and the bucket only refuses that if the new
        // one is past it. A branch that shares the pieces has the numbers of its source. Too low: a full copy begins above the old one.
        if can_virtual && force {
            let old = read_manifest(store.as_ref(), &dst_ps)?.map_or(0, |m| m.snapshot_txid);
            let old = list_own_files(store.as_ref(), &format!("{dst_ps}ltx/"))?.iter().filter_map(|o| parse_txid_from_key_pub(&o.key)).fold(old, u64::max);
            can_virtual = old < tail_objs.iter().map(|(t, _)| *t).fold(src_manifest.snapshot_txid, u64::max);
        }

        if can_virtual {
            // First what can fail without the destination being touched, such as a wrong key.
            let wrapped_dek = rewrap_dek(&src_manifest, from_prefix, to_prefix, &src_encryption_key, &dst_encryption_key)?;
            // Single S3 LIST instead of 3 serial LIST/GET calls to check if destination prefix exists!
            let dst_existing = store.list_prefix(&dst_ps)?;
            let dst_exists = dst_existing.iter().filter(|o| database_of(&o.key) == Some(dst_ps.as_str())).any(|o| {
                o.key == format!("{dst_ps}manifest.json")
                    || o.key.starts_with(&format!("{dst_ps}ltx/"))
                    || o.key.starts_with(&format!("{dst_ps}snapshots/"))
            });
            if dst_exists {
                if !force {
                    return Err(VfsError::S3(S3Error::Config(format!(
                        "destination prefix '{to_prefix}' already exists (pass --force to overwrite)"
                    ))));
                }
                ensure_no_active_child_branch_pins(store, &dst_ps, to_prefix)?;
                release_branch_pins(store, &dst_ps)?;
                // A commit of the old branch that stays would be applied on top of the new one.
                store.delete_object(&format!("{dst_ps}manifest.json"))?;
                for sub in ["ltx/", "snapshots/"] {
                    for o in list_own_files(store.as_ref(), &format!("{dst_ps}{sub}"))? {
                        store.delete_object(&o.key)?;
                    }
                }
                fence_write_lock_epoch(store, &dst_ps);
            }

            // 1. Fail-closed ordering: write branch pin markers under each owning ancestor prefix
            //    BEFORE publishing the branch manifest so parent compaction GC can never reclaim
            //    any referenced snapshot chunk or boot pack.
            let mut pins_by_owner: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for c in &src_manifest.chunks {
                if let Some((owner_ps, _)) = c.key.rsplit_once("snapshots/") {
                    pins_by_owner
                        .entry(owner_ps.to_string())
                        .or_default()
                        .push(c.key.clone());
                }
            }
            if let Some(ref bp) = src_manifest.boot_pack_key
                && let Some((owner_ps, _)) = bp.rsplit_once("snapshots/")
            {
                pins_by_owner
                    .entry(owner_ps.to_string())
                    .or_default()
                    .push(bp.clone());
            }
            let fork_head_txid = tail_objs
                .iter()
                .map(|(t, _)| *t)
                .max()
                .unwrap_or(src_manifest.snapshot_txid)
                .max(src_manifest.snapshot_txid);
            // The direct parent always gets one, also a branch that has no chunks of its own yet: `merge` needs
            // its state at the fork, and after its next compaction only this marker still has it.
            pins_by_owner.entry(src_ps.clone()).or_default();
            let mut written_pin_keys: Vec<String> = Vec::new();
            for (owner_ps, pinned_keys) in pins_by_owner {
                let pin_key = branch_pin_object_key(&owner_ps, &dst_ps);
                let pin_rec = BranchPinRecord {
                    branch_prefix: dst_ps.trim_end_matches('/').to_string(),
                    manifest_txid: src_manifest.snapshot_txid,
                    pinned_keys,
                    created_at_ms: now_ms,
                    expires_at_ms,
                    fork_txid: Some(fork_head_txid),
                    fork_manifest: (owner_ps == src_ps).then(|| src_manifest.clone()),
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
            // From here on every cleanup sees our pins. One that didn't had replaced the manifest first.
            let now = store.get_object(&format!("{src_ps}manifest.json"));
            if !now.as_ref().is_ok_and(|m| m.etag == m_obj.etag) {
                for k in &written_pin_keys {
                    for _ in 0..16 {
                        if matches!(store.delete_object(k), Ok(()) | Err(S3Error::NotFound(_))) {
                            break;
                        }
                    }
                }
                return now.map(|_| None).map_err(VfsError::S3);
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
            dst_manifest.life = new_life();
            dst_manifest.wrapped_dek = wrapped_dek;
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

            return Ok(Some(CloneReport {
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
            }));
        }
    }

    let rep = clone_sqlite_prefix_with_store_keys(
        Arc::clone(store),
        from_prefix,
        to_prefix,
        pin_txid,
        None,
        force,
        src_encryption_key,
        dst_encryption_key.clone(),
        same_key,
    )?;
    // Record fork lineage (and optional TTL) on the cloned branch manifest so 3-way SQL `merge`
    // can automatically resolve the common ancestor `parent@fork_txid` even on full/--at branches.
    let mark = || -> Result<(), VfsError> {
        let dst_manifest_key = format!("{}manifest.json", canonical_prefix_slash(to_prefix, false)?);
        if let Err(S3Error::NotFound(_)) = store.get_object(&dst_manifest_key) {
            // A small copy without a key has no manifest until its first compaction. With a key, it has an empty one.
            let mut opts = S3VfsOptions::new(to_prefix);
            opts.disk_cache_bytes = 0;
            opts.encryption_key = dst_encryption_key;
            S3SqliteDb::open_with_store(Arc::clone(store), opts)?.compact()?;
        }
        let m_obj = store.get_object(&dst_manifest_key)?;
        let mut m: SnapshotManifest = serde_json::from_slice(&m_obj.body)
            .map_err(|e| VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}"))))?;
        m.expires_at_ms = expires_at_ms;
        m.fork_parent_prefix = Some(src_ps.trim_end_matches('/').to_string());
        m.fork_txid = Some(rep.source_txid);
        m.life = new_life();
        store.put_object(&dst_manifest_key, serde_json::to_vec(&m).unwrap())?;
        Ok(())
    };
    if let Err(e) = mark() {
        // Without it this would pass for a database of its own, and never expire.
        let _ = shred(store, to_prefix, Shred::OnlyThisOne);
        return Err(e);
    }
    Ok(Some(rep))
}

/// The data key of `src`, wrapped for `to_prefix`. The prefix is part of what is signed, so the copy in the
/// source's manifest only opens the source.
fn rewrap_dek(
    src: &SnapshotManifest,
    from_prefix: &str,
    to_prefix: &str,
    src_key: &Option<EncryptionKey>,
    dst_key: &Option<EncryptionKey>,
) -> Result<Option<crate::crypto::WrappedDek>, VfsError> {
    let Some(wrapped) = &src.wrapped_dek else { return Ok(None) };
    let crypto = |e: String| VfsError::Ltx(crate::ltx::LtxError::Crypto(e));
    let src_kek = src_key.as_ref().ok_or_else(|| crypto("encryption key required to re-wrap envelope DEK".into()))?;
    let dek = src_kek.unwrap_dek(wrapped, from_prefix).map_err(crypto)?;
    let dst_kek = dst_key.as_ref().unwrap_or(src_kek);
    dst_kek.wrap_dek(&dek, to_prefix, wrapped.kek_id.clone()).map(Some).map_err(crypto)
}

/// `{prefix}/shredding.json`: the files of the branches that `shred` is deleting, each with its ETag. It comes before the first
/// deletion and goes last. The manifests go first, and without them nothing else says that these are branches.
const SHREDDING: &str = "shredding.json";

/// First the databases below `ps` that aren't its branches, or branches of those. Only a database's own manifest says that, never
/// its name. A small one has no manifest yet, so it counts as another one. Then those that came from somewhere and need nothing of
/// it any more: a `clone` of a branch looks the same as such a branch.
fn databases_below(
    store: &dyn BlockingObjectStore,
    ps: &str,
    objs: &[ListedObject],
    going: &BTreeMap<String, String>,
) -> Result<(Vec<String>, Vec<String>), VfsError> {
    let mut came_from: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let (mut has_new_files, mut on_their_own) = (BTreeSet::new(), BTreeSet::new());
    for o in objs {
        // A lock without any rows is no database. Neither is what other programs have put there.
        let has_rows = ["/manifest.json", ".ltx", ".lbp", ".manifest"].iter().any(|end| o.key.ends_with(end));
        let Some(db) = database_of(&o.key).filter(|db| has_rows && *db != ps && db.starts_with(ps)) else { continue };
        let parents = came_from.entry(db).or_default();
        if going.get(&o.key) != Some(&o.etag) {
            has_new_files.insert(db);
        }
        if o.key.ends_with("/manifest.json") {
            match store.get_object(&o.key).map(|m| serde_json::from_slice::<SnapshotManifest>(&m.body)) {
                Ok(Ok(m)) => {
                    let names = m.fork_parent_prefix.iter().chain(&m.parent_prefixes);
                    parents.extend(names.map(|name| format!("{}/", name_in_bucket(name).trim_matches('/'))));
                    if m.parent_prefixes.is_empty() {
                        on_their_own.insert(db);
                    }
                }
                Ok(Err(_)) | Err(S3Error::NotFound(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    let mut ours = BTreeSet::from([ps.to_string()]);
    // What a deletion that broke off has left. Whoever has used the name since then has a file that isn't in the note.
    came_from.retain(|db, _| has_new_files.contains(db) || !ours.insert(db.to_string()));
    loop {
        let before = ours.len();
        came_from.retain(|db, parents| {
            let is_branch = parents.iter().any(|parent| ours.contains(parent));
            if is_branch {
                ours.insert(db.to_string());
            }
            !is_branch
        });
        if ours.len() == before {
            let names = |dbs: Vec<&str>| dbs.iter().map(|db| db.trim_end_matches('/').to_string()).collect();
            return Ok((names(came_from.into_keys().collect()), names(on_their_own.into_iter().collect())));
        }
    }
}

/// The first ten names, and how many more there are.
pub(crate) fn first_names(names: &[String]) -> String {
    let some = names.iter().take(10).map(|name| in_quotes(name)).collect::<Vec<_>>().join(", ");
    if names.len() > 10 { format!("{some}, and {} more", names.len() - 10) } else { some }
}

/// Delete the database at `prefix` with its branches below that name (snapshots, LTX history, manifest, write lease), and count
/// what is there afterwards. If there are other databases below the name, it deletes nothing and names them. If there is nothing
/// with that name, it says so on stderr.
/// Close the database in every process first: an app that still has it open can write all of
/// the old rows into the bucket again, without a message. Old versions that the bucket keeps, and copies, stay.
pub fn shred_prefix_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
) -> Result<ShredReport, VfsError> {
    shred(&store, prefix, Shred::WithItsBranches)
}

/// [`shred_prefix_with_store`], and every other database below that name goes as well.
pub fn shred_prefix_with_databases_below(store: Arc<dyn BlockingObjectStore>, prefix: &str) -> Result<ShredReport, VfsError> {
    shred(&store, prefix, Shred::WithDatabasesBelow)
}

/// What goes. Never a file of the database above.
#[derive(Clone, Copy, PartialEq)]
enum Shred {
    /// Nothing below its name, not even its branches.
    OnlyThisOne,
    WithItsBranches,
    WithDatabasesBelow,
}

fn shred(store: &Arc<dyn BlockingObjectStore>, prefix: &str, what: Shred) -> Result<ShredReport, VfsError> {
    let only_this_one = what == Shred::OnlyThisOne;
    let ps = canonical_prefix_slash(prefix, false)?;
    // The pins in `branches/` are none of its files: those of dead branches are gone by now, and one that comes later is
    // somebody's.
    let meant = |o: &ListedObject| {
        if only_this_one { database_of(&o.key) == Some(ps.as_str()) } else { of_the_one_above(&o.key, &ps).is_none() }
    };
    let note = format!("{ps}{SHREDDING}");
    // The note first: if it isn't there any more, neither is what it names.
    let look = || -> Result<_, VfsError> {
        let going: BTreeMap<String, String> = match store.get_object(&note) {
            Ok(note) => serde_json::from_slice(&note.body).unwrap_or_default(),
            Err(S3Error::NotFound(_)) => BTreeMap::new(),
            Err(e) => return Err(e.into()),
        };
        let mut objs = keep_files(&ps, store.list_prefix(&ps)?, |_| true)?;
        objs.retain(meant);
        Ok((going, objs))
    };
    let (mut going, mut objs) = look()?;
    // Fail closed if live child virtual CoW branches still pin snapshot chunks under this prefix!
    if only_this_one {
        ensure_no_active_child_branch_pins(store, &ps, prefix)?;
    } else {
        if objs.is_empty() {
            // No error: whoever has to prove that it is gone runs it twice, and nothing tells the two apart.
            let line = format!("There is nothing named '{prefix}' in this bucket, so nothing was deleted. If you expected a database, check the name");
            crate::vfs::say_on_stderr(&line, std::time::Instant::now() + std::time::Duration::from_secs(1));
        }
        let mut copies = Vec::new();
        if what == Shred::WithItsBranches {
            let mut others;
            (others, copies) = databases_below(store.as_ref(), &ps, &objs, &going)?;
            if !others.is_empty() {
                // Another `shred` can have begun between our requests. Now its note is there, or everything is gone.
                (going, objs) = look()?;
                (others, copies) = databases_below(store.as_ref(), &ps, &objs, &going)?;
            }
            if !others.is_empty() {
                return Err(VfsError::DatabasesBelow { prefix: prefix.trim_matches('/').to_string(), others });
            }
        }
        let retired = ensure_no_branch_elsewhere_needs(store, &ps, prefix, &objs)?;
        let of_a_branch = |o: &&ListedObject| database_of(&o.key).is_some_and(|db| db != ps && db.starts_with(&ps));
        let going: BTreeMap<_, _> = objs.iter().filter(of_a_branch).map(|o| (&o.key, &o.etag)).collect();
        if what == Shred::WithItsBranches && !going.is_empty() {
            let etag = store.put_object(&note, serde_json::to_vec(&going).unwrap()).map_err(|e| {
                S3Error::Config(match e {
                    S3Error::Status { status: 403, .. } => format!(
                        "nothing was deleted. This key may not write '{note}' (s3:PutObject). That file says which branches are being \
                         deleted, so that the next run can finish if this one breaks off"
                    ),
                    e => format!("nothing was deleted, because '{note}' can't be written: {e}"),
                })
            })?;
            objs.retain(|o| o.key != note);
            objs.push(ListedObject { key: note.clone(), size: 0, etag }); // so it goes last
        }
        if !copies.is_empty() {
            let (count, some) = (copies.len(), first_names(&copies));
            let line = format!("Below '{prefix}', this also deletes databases that came from it and stand on their own, such as a clone of a branch ({count}): {some}");
            crate::vfs::say_on_stderr(&line, std::time::Instant::now() + std::time::Duration::from_secs(1));
        }
        delete_markers(store.as_ref(), &retired);
    }
    crate::vfs::invalidate_prefetched_prefix(prefix);
    // Release any parent virtual-branch GC pin markers BEFORE deleting our manifest.json.
    release_branch_pins(store, &ps)?;
    // The manifest goes first: whoever still finds it after their last read has read all of it. Then
    // the commits, oldest first: without its first commit nothing opens as a database.
    objs.sort_by_key(|o| !o.key.ends_with("/manifest.json"));
    let total = objs.len();
    let mut deleted_objects = 0usize;
    let mut deleted_bytes = 0u64;
    for obj in objs {
        if let Err(e) = store.delete_object(&obj.key) {
            let e = VfsError::S3(S3Error::Config(format!(
                "'{prefix}' is NOT fully deleted, only {deleted_objects} of {total} objects ({e}). Run shred again until it reports success"
            )));
            crate::vfs::set_last_vfs_error(e.to_string());
            return Err(e);
        }
        deleted_objects += 1;
        deleted_bytes += obj.size;
    }
    let (mut remaining_objects, mut left_for_others, mut unclear) = (0, BTreeMap::new(), Vec::new());
    for o in store.list_prefix(&ps)? {
        match of_the_one_above(&o.key, &ps) {
            _ if meant(&o) => remaining_objects += 1,
            Some((owner, true)) => *left_for_others.entry(owner.trim_end_matches('/').to_string()).or_default() += 1,
            Some((_, false)) => unclear.push(in_quotes(&o.key)),
            None => {}
        }
    }
    if !unclear.is_empty() && !only_this_one {
        let (count, some) = (unclear.len(), unclear.into_iter().take(4).collect::<Vec<_>>().join(", "));
        let e = VfsError::S3(S3Error::Config(format!(
            "'{prefix}' is NOT fully deleted: {count} file(s) are left that may belong to the database above it, such as {some}. LiteBucket \
             gives no such names. If nobody needs them, delete them with a tool for your bucket"
        )));
        crate::vfs::set_last_vfs_error(e.to_string());
        return Err(e);
    }
    Ok(ShredReport { prefix: prefix.to_string(), deleted_objects, deleted_bytes, remaining_objects, left_for_others })
}

/// `a/snapshots` can be a database, and it is also a folder of `a`. If `key`, a file below `ps`, belongs to such a database above:
/// which one, and whether that is certain. Whatever else lies there, such as somebody's exports, is no file of `a`.
fn of_the_one_above<'k>(key: &'k str, ps: &str) -> Option<(&'k str, bool)> {
    if is_marker(key) {
        return key.rsplit_once("branches/").map(|(owner, _)| (owner, true)).filter(|(owner, _)| !owner.starts_with(ps));
    }
    let owner = database_of(key).filter(|owner| !owner.starts_with(ps))?;
    let (_, name) = key[owner.len()..].split_once('/')?;
    if name.starts_with(".retiring/") {
        return Some((owner, true));
    }
    if name.contains('/') || ![".ltx", ".lbp", ".manifest"].iter().any(|end| name.ends_with(end)) {
        return None;
    }
    // `000000000000002a`, `c00000000`, or one of these words, and the 16 digits of a commit.
    let start = name.split(['-', '.']).next().unwrap_or_default();
    let ours = ["chunk", "boot", "base"].contains(&start) || start.len() >= 9 && start.bytes().all(|b| b.is_ascii_hexdigit());
    Some((owner, ours && crate::vfs::txid_in_name(key).is_some()))
}

/// The prefix, with a slash, of the database that a file belongs to. `None`: it is no file of one.
///
/// `lease.json` is what `litebucket run` writes.
pub(crate) fn database_of(key: &str) -> Option<&str> {
    for name in ["manifest.json", "write_lock.json", "lease.json", SHREDDING] {
        if let Some(ps) = key.strip_suffix(name).filter(|ps| ps.ends_with('/')) {
            return Some(ps);
        }
    }
    if is_marker(key) {
        return None;
    }
    let end = ["/ltx/", "/snapshots/"].iter().filter_map(|dir| key.rfind(dir)).max()?;
    Some(&key[..=end])
}

/// `{prefix}/branches/{16 hex digits}.json`: another database, a branch, still needs files of `prefix`. A database can be called
/// `a/branches/b`, too.
pub(crate) fn is_marker(key: &str) -> bool {
    key.rsplit_once('/').is_some_and(|(folder, name)| {
        let id = name.strip_suffix(".json").unwrap_or_default();
        folder.ends_with("/branches") && id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit())
    })
}

/// Lists `folder`, the `ltx/` or `snapshots/` of a database, without the files of other databases below it, such as
/// `a/snapshots/b` below `a`. Whoever reads or deletes what a listing finds has to use this one.
pub(crate) fn list_own_files(store: &dyn BlockingObjectStore, folder: &str) -> Result<Vec<ListedObject>, S3Error> {
    own_files(folder, store.list_prefix(folder)?)
}

/// [`list_own_files`], only what comes after `start_after`.
pub(crate) fn list_own_files_after(
    store: &dyn BlockingObjectStore,
    folder: &str,
    start_after: Option<&str>,
) -> Result<Vec<ListedObject>, S3Error> {
    own_files(folder, store.list_prefix_after(folder, start_after.map(name_in_bucket).as_deref())?)
}

fn own_files(folder: &str, files: Vec<ListedObject>) -> Result<Vec<ListedObject>, S3Error> {
    own_files_and_others(folder, files).map(|(own, _)| own)
}

pub(crate) fn own_files_and_others(folder: &str, files: Vec<ListedObject>) -> Result<(Vec<ListedObject>, Vec<ListedObject>), S3Error> {
    let folder = name_in_bucket(folder);
    let owner = database_of(&folder);
    let files = keep_files(&folder, files, |_| true)?;
    Ok(files.into_iter().partition(|file| database_of(&name_in_bucket(&file.key)) == owner))
}

/// For whoever copies `prefix` without opening it: opening refuses what v0.8.1 or older has mixed with a database below.
fn refuse_a_mix(store: &Arc<dyn BlockingObjectStore>, prefix: &str, key: &Option<EncryptionKey>) -> Result<(), VfsError> {
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = key.clone();
    S3SqliteDb::open_with_store(Arc::clone(store), opts).map(drop)
}

/// The files in a listing of `folder` whose name `wanted` takes. A file from somewhere else is an error: otherwise a listing
/// that doesn't fit would make a full database look like an empty one, or a branch like one that nobody has.
pub(crate) fn keep_files(
    folder: &str,
    files: Vec<ListedObject>,
    wanted: impl Fn(&str) -> bool,
) -> Result<Vec<ListedObject>, S3Error> {
    let mut kept = Vec::with_capacity(files.len());
    for file in files {
        let name = name_in_bucket(&file.key);
        if !name.starts_with(folder) {
            return Err(S3Error::Config(format!("asked for the files in '{folder}', and the bucket answered with '{}'", file.key)));
        }
        if wanted(&name) {
            kept.push(file);
        }
    }
    Ok(kept)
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
                    let pins = crate::vfs::overlay::publish::pins(store.as_ref(), &ps)?
                        .into_iter()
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
                        if is_marker(&o.key) {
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
                    if is_marker(&o.key) {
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
                // The branch is gone, only its pin is left. Objects under its name belong to a small
                // database without a key that was put there since: it has no manifest before its first compaction.
                if !dry_run {
                    match store.delete_object(&pin_key) {
                        Ok(()) => deleted_objects += 1,
                        Err(S3Error::NotFound(_)) => {}
                        Err(e) => return Err(VfsError::S3(e)),
                    }
                }
                continue;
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

        let shred_rep = shred(&store, &branch_pfx, Shred::OnlyThisOne)?;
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
        let shred_rep = shred(&store, &branch_pfx, Shred::OnlyThisOne)?;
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
    // A run that was killed may have left the database under `new_kek` already. Running it again then
    // has to work.
    let current_kek = current_kek.with_previous(new_kek.clone());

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
                    can_be_read(&store, prefix, &current_kek)?;
                    let next_wd = new_kek
                        .wrap_dek(&dek, prefix, new_kek_id.clone())
                        .map_err(|e| VfsError::Ltx(crate::ltx::LtxError::Crypto(e)))?;
                    manifest.wrapped_dek = Some(next_wd);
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
                        Err(e) if e.is_refused_for_now() => continue,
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
    let wrapped = new_kek
        .wrap_dek(&dek, prefix, new_kek_id.clone())
        .map_err(|e| VfsError::Ltx(crate::ltx::LtxError::Crypto(e)))?;
    let rekey_rep = rekey_prefix_wrapped(
        Arc::clone(&store),
        prefix,
        dek,
        Some(current_kek),
        crate::vfs::VfsMutantHooks::default(),
        Some(wrapped.clone()),
    )?;

    // The commit above carries the key. `branch` and `promote` read it from `manifest.json`, so make
    // sure that it is there too.
    for _ in 0..4 {
        let existing = store.get_object(&mkey)?;
        let mut manifest: SnapshotManifest =
            serde_json::from_slice(&existing.body).map_err(|e| {
                VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
            })?;
        let written = if manifest.wrapped_dek.is_some() {
            Ok(String::new())
        } else {
            manifest.wrapped_dek = Some(wrapped.clone());
            let body = serde_json::to_vec(&manifest).unwrap();
            store.put_if_match(&mkey, body, &existing.etag)
        };
        match written {
            Ok(_) => {
                crate::vfs::invalidate_prefetched_prefix(prefix);
                return Ok(EnvelopeRekeyReport {
                    prefix: prefix.to_string(),
                    mode: "migrated_to_envelope".to_string(),
                    txid: rekey_rep.new_txid,
                    chunks_rewritten: rekey_rep.chunks_reencrypted,
                    s3_puts: rekey_rep.chunks_reencrypted + 2,
                    kek_id: new_kek_id,
                });
            }
            Err(e) if e.is_refused_for_now() => continue,
            Err(e) => return Err(VfsError::S3(e)),
        }
    }
    Err(VfsError::Fenced)
}

/// Whether the newest state is under the database's own key. It isn't after an interrupted `rekey` without `--envelope` by an
/// older version, or if a replicator has gone on after `rekey --envelope`. To wrap only the own key anew would then lock out
/// everybody.
fn can_be_read(store: &Arc<dyn BlockingObjectStore>, prefix: &str, kek: &EncryptionKey) -> Result<(), VfsError> {
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = Some(kek.clone());
    let read = S3SqliteDb::open_with_store(Arc::clone(store), opts)
        .and_then(|db| Ok(db.conn().query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?));
    let Err(e) = read else { return Ok(()) };
    if matches!(&e, VfsError::S3(e) if e.is_retryable()) {
        return Err(e);
    }
    let commits = list_own_files(store.as_ref(), &format!("{}ltx/", canonical_prefix_slash(prefix, true)?))?;
    let newest = commits.iter().filter_map(|commit| parse_txid_from_key_pub(&commit.key)).max().unwrap_or(0);
    Err(VfsError::S3(S3Error::Config(format!(
        "'{prefix}' can't be read with its own key ({e}), so nothing was changed. That happens if a `rekey` without \
         --envelope was interrupted, or if a replicator (`litebucket replicate`) went on after `rekey --envelope`. This \
         gets everything back, with both keys set: `litebucket pull --prefix {prefix} --txid {newest} -o <file>`. Then \
         use that file under a new name: `litebucket push` it, or start the replicator with it"
    ))))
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
        parent_prefixes = manifest.parent_prefixes.clone();
        // Once a branch is compacted, it isn't in there any more. Its marker stays with the parent for `merge`.
        parent_prefixes.extend(manifest.fork_parent_prefix.clone().filter(|p| !manifest.parent_prefixes.contains(p)));
        let body = serde_json::to_vec(&manifest).unwrap();
        match store.put_if_match(&mkey, body, &existing.etag) {
            Ok(_) => {
                committed = true;
                break;
            }
            Err(e) if e.is_refused_for_now() => continue,
            Err(e) => return Err(VfsError::S3(e)),
        }
    }
    if !committed {
        return Err(VfsError::Fenced);
    }

    let mut updated_parent_pins = 0usize;
    for parent in &parent_prefixes {
        if let Ok(parent_ps) = canonical_prefix_slash(parent, false) {
            let pin_key = crate::vfs::overlay::publish::pin_key(store.as_ref(), &parent_ps, &ps)?;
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

pub(crate) fn deleted_meanwhile(ps: &str) -> VfsError {
    overtaken_in_the_bucket(format!("'{}' was deleted or replaced while it was read; nothing was changed", ps.trim_end_matches('/')))
}

pub(crate) fn read_manifest(
    store: &dyn BlockingObjectStore,
    ps: &str,
) -> Result<Option<SnapshotManifest>, VfsError> {
    match store.get_object(&format!("{ps}manifest.json")) {
        Ok(obj) => serde_json::from_slice(&obj.body)
            .map(Some)
            .map_err(|e| VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))),
        Err(S3Error::NotFound(_)) => Ok(None),
        Err(e) => Err(VfsError::S3(e)),
    }
}

/// Whether nobody has deleted or replaced a database between two reads of its manifest. Compactions are
/// fine. The txid alone doesn't tell: a new branch under the name can have the same one.
fn same_life(before: Option<&SnapshotManifest>, now: Option<&SnapshotManifest>) -> bool {
    match (before, now) {
        (Some(b), Some(n)) => b.life == n.life && b.snapshot_txid <= n.snapshot_txid,
        // The first compaction of a small database.
        (None, Some(n)) => n.life.is_none(),
        (Some(_), None) => false,
        (None, None) => true,
    }
}

/// Call this after the last read from `ps` and before using what was read, with the manifest from before
/// the first read. Whoever deletes or replaces a database deletes its manifest first. So if there is one
/// from the same life, nothing was missing meanwhile.
pub(crate) fn ensure_same_life(
    store: &dyn BlockingObjectStore,
    ps: &str,
    before: Option<&SnapshotManifest>,
) -> Result<(), VfsError> {
    let now = read_manifest(store, ps)?;
    if same_life(before, now.as_ref()) { Ok(()) } else { Err(deleted_meanwhile(ps)) }
}

type PrefixHeadMeta = (Option<SnapshotManifest>, u64, Vec<(u64, u64)>);

fn read_prefix_head_meta(
    store: &Arc<dyn BlockingObjectStore>,
    ps: &str,
) -> Result<PrefixHeadMeta, VfsError> {
    let manifest = read_manifest(store.as_ref(), ps)?;
    let snap_txid = manifest.as_ref().map(|m| m.snapshot_txid).unwrap_or(0);
    let mut head_txid = snap_txid;
    let mut tail_ltx = Vec::new();
    for obj in list_own_files(store.as_ref(), &format!("{ps}ltx/"))? {
        if let Some(t) = parse_txid_from_key_pub(&obj.key) {
            if t > head_txid {
                head_txid = t;
            }
            if t > snap_txid {
                tail_ltx.push((t, obj.size));
            }
        }
    }
    // A branch that shares chunks has every commit up to its fork. If some are missing, what the parent
    // did in them would look deleted.
    if let Some(m) = &manifest
        && !m.parent_prefixes.is_empty()
        && m.fork_txid.is_some_and(|fork| head_txid < fork)
    {
        return Err(deleted_meanwhile(ps));
    }
    Ok((manifest, head_txid, tail_ltx))
}

fn open_pinned_readonly_db_with_manifest(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    pin_txid: u64,
    key: Option<EncryptionKey>,
    base_manifest_override: Option<SnapshotManifest>,
) -> Result<Option<S3SqliteDb>, VfsError> {
    if pin_txid == 0 {
        return Ok(None);
    }
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = key;
    opts.pin_txid = Some(pin_txid);
    opts.base_manifest_override = base_manifest_override;
    opts.disk_cache_bytes = 0;
    let db = S3SqliteDb::open_with_store(store, opts)?;
    let reached = db.current_txid();
    if reached != pin_txid {
        return Err(VfsError::S3(S3Error::Config(format!(
            "txid {pin_txid} of '{prefix}' can't be read, only {reached} before it (is it being deleted?)"
        ))));
    }
    Ok(Some(db))
}

fn open_pinned_readonly_db(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    pin_txid: u64,
    key: Option<EncryptionKey>,
) -> Result<Option<S3SqliteDb>, VfsError> {
    open_pinned_readonly_db_with_manifest(store, prefix, pin_txid, key, None)
}

/// Whether the frames after `base_txid` on both sides are everything that changed since `base_txid`
/// of `parent`. Equal txids can't show that: a full copy counts from 1 again, and two compactions
/// can happen at the same number. Both sides must be built on the same snapshot objects (a chunk key
/// is never used twice), and `branch` must have been forked from `parent` at or after `base_txid`.
fn shares_history(
    parent_prefix: &str,
    parent: Option<&SnapshotManifest>,
    branch: Option<&SnapshotManifest>,
    base_txid: u64,
) -> bool {
    let (Some(p), Some(b)) = (parent, branch) else {
        return false;
    };
    let forked_from = b.fork_parent_prefix.as_deref().map(|p| p.trim_matches('/'));
    !p.chunks.is_empty()
        && p.snapshot_txid == b.snapshot_txid
        && p.chunks.iter().map(|c| &c.key).eq(b.chunks.iter().map(|c| &c.key))
        && forked_from == Some(parent_prefix.trim_matches('/'))
        && b.fork_txid
            .is_some_and(|fork| (p.snapshot_txid..=fork).contains(&base_txid))
}

/// Collect modified 1-based SQLite page numbers from incremental LTX frames in `(after_txid, up_to_txid]`.
/// Returns `None`, which callers must answer with a full scan, if the range is impossible, if the
/// frames do not cover all of it, or if one is a `CHUNK_COMMIT` or snapshot. Only meaningful between
/// prefixes that [`shares_history`].
fn collect_ltx_modified_pages_range(
    store: &Arc<dyn BlockingObjectStore>,
    ps: &str,
    after_txid: u64,
    up_to_txid: u64,
) -> Option<BTreeSet<u32>> {
    if up_to_txid < after_txid {
        return None;
    }
    if up_to_txid == after_txid {
        return Some(BTreeSet::new());
    }
    let ltx_objs = list_own_files(store.as_ref(), &format!("{ps}ltx/")).ok()?;
    let keys: Vec<String> = ltx_objs
        .into_iter()
        .filter(|o| {
            parse_txid_from_key_pub(&o.key)
                .map(|t| t > after_txid && t <= up_to_txid)
                .unwrap_or(false)
        })
        .map(|o| o.key)
        .collect();
    let mut pages = BTreeSet::new();
    let mut decoded = fetch_ltx_headers_batch_pub(store, &keys).ok()?;
    decoded.sort_by_key(|(hdr, _)| hdr.min_txid);
    let mut covered = after_txid;
    for (hdr, pgnos) in decoded {
        if hdr.is_chunk_commit() || hdr.is_snapshot() || hdr.min_txid > covered + 1 {
            return None;
        }
        covered = covered.max(hdr.max_txid);
        pages.extend(pgnos);
    }
    (covered >= up_to_txid).then_some(pages)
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
/// (`include_rows = true`, capped at `max_rows_per_table` changed rows emitted per table) and
/// O(changed tables) B-tree interior-spine table skipping via the shared [`crate::logical`] engine.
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
    if branch_txid == 0 {
        return Err(VfsError::S3(S3Error::NotFound(format!(
            "branch prefix '{branch_prefix}' has no committed data"
        ))));
    }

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

    let logical = if include_tables || include_rows {
        let base_db = open_pinned_readonly_db(Arc::clone(&store), base_prefix, base_txid, base_key)?;
        let branch_db =
            open_pinned_readonly_db(Arc::clone(&store), branch_prefix, branch_txid, branch_key)?;

        // Sound O(changed tables + modified leaf rowid ranges) optimization: when branch shares
        // all chunks with base (0 divergent chunks) and we have incremental LTX frames since
        // `fork_txid`, compute the exact modified page set, skip untouched tables in O(1), AND
        // narrow dirty rowid tables to ONLY their modified leaf-page `[lo, hi]` rowid intervals!
        let dirty_scope: Option<DirtyScopeHint> = if let (Some(ftx), Some(bdb), Some(brdb)) =
            (fork_txid, &base_db, &branch_db)
            && shares_history(&base_ps, base_manifest.as_ref(), branch_manifest.as_ref(), ftx)
        {
            let p_base = collect_ltx_modified_pages_range(&store, &base_ps, ftx, base_txid);
            let p_br = collect_ltx_modified_pages_range(&store, &branch_ps, ftx, branch_txid);
            if let (Some(mut mod_pages), Some(br_pages)) = (p_base, p_br) {
                mod_pages.extend(br_pages);
                compute_dirty_scope_from_modified_pages(
                    bdb.conn(),
                    brdb.conn(),
                    &mod_pages,
                    |pg| bdb.read_page_raw(pg).ok(),
                    |pg| brdb.read_page_raw(pg).ok(),
                )
            } else {
                None
            }
        } else {
            None
        };

        diff_connections_scoped(
            base_db.as_ref().map(|d| d.conn()),
            branch_db.as_ref().map(|d| d.conn()),
            include_tables,
            include_rows,
            max_rows_per_table,
            dirty_scope.as_ref().map(|s| &s.dirty_tables),
            dirty_scope.as_ref().map(|s| &s.row_scopes),
        )?
    } else {
        LogicalDiffResult {
            schema_changes: Vec::new(),
            total_tables_compared: 0,
            tables_skipped: 0,
            changed_tables: Vec::new(),
            row_diffs: Vec::new(),
        }
    };

    ensure_same_life(store.as_ref(), &base_ps, base_manifest.as_ref())?;
    ensure_same_life(store.as_ref(), &branch_ps, branch_manifest.as_ref())?;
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
        total_tables_compared: logical.total_tables_compared,
        tables_skipped: logical.tables_skipped,
        changed_tables: logical.changed_tables,
        fork_txid,
        row_diffs: logical.row_diffs,
        schema_changes: logical.schema_changes,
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
    promote_branch_at(
        store, branch_prefix, target_prefix, expect_target_txid, force, branch_key, target_key, None, None,
    )
}

/// [`promote_branch_with_store`], but only the version that was `planned`, if given: the branch at this
/// txid, and still the one with this manifest. `lease`: the target's, if the caller has it already.
#[allow(clippy::too_many_arguments)]
fn promote_branch_at(
    store: Arc<dyn BlockingObjectStore>,
    branch_prefix: &str,
    target_prefix: &str,
    expect_target_txid: Option<u64>,
    force: bool,
    branch_key: Option<EncryptionKey>,
    target_key: Option<EncryptionKey>,
    planned: Option<(u64, Option<&SnapshotManifest>)>,
    lease: Option<&KeptLease>,
) -> Result<PromoteReport, VfsError> {
    let branch_ps = canonical_prefix_slash(branch_prefix, false)?;
    let target_ps = canonical_prefix_slash(target_prefix, false)?;
    if branch_ps == target_ps {
        return Err(VfsError::S3(S3Error::Config(format!(
            "refusing to promote prefix '{branch_prefix}' onto itself"
        ))));
    }

    let read_target = || {
        let (manifest, head_txid, _) = read_prefix_head_meta(&store, &target_ps)?;
        match expect_target_txid {
            Some(exp) if !force && head_txid != exp => Err(overtaken_in_the_bucket(format!(
                "target '{target_prefix}' diverged: expected txid {exp}, live head is {head_txid} (re-branch or pass --force)"
            ))),
            _ => Ok((manifest, head_txid)),
        }
    };
    let (target_manifest_opt, _) = read_target()?;

    let (branch_manifest_pre, branch_head_txid, _) = read_prefix_head_meta(&store, &branch_ps)?;
    if branch_head_txid == 0 {
        return Err(VfsError::S3(S3Error::NotFound(format!(
            "branch prefix '{branch_prefix}' has no committed data"
        ))));
    }

    if planned.is_some_and(|(_, manifest)| !same_life(manifest, branch_manifest_pre.as_ref())) {
        return Err(deleted_meanwhile(&branch_ps));
    }

    // Verify integrity on `branch_prefix` and materialize any uncompacted tail LTX into dirty
    // branch chunks (preserving untouched `{target_ps}snapshots/` chunks for zero-copy reuse!).
    let what = format!("branch '{branch_prefix}'");
    let checked_txid = {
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
        if b_db.current_txid() < branch_head_txid {
            return Err(deleted_meanwhile(&branch_ps));
        }
        if let Some((txid, _)) = planned {
            still_at(txid, b_db.current_txid(), &what)?;
        }
        let (txid, check) = check_integrity_at_one_txid(&b_db, &what)?;
        if check != "ok" {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing to promote corrupt branch '{branch_prefix}' ({check})"
            ))));
        }
        let already_compacted = branch_manifest_pre
            .as_ref()
            .is_some_and(|m| !m.chunks.is_empty() && m.snapshot_txid == txid);
        if !already_compacted {
            b_db.compact_and_gc()?;
        }
        txid
    };

    let branch_manifest_obj = store.get_object(&format!("{branch_ps}manifest.json"))?;
    let branch_manifest: SnapshotManifest =
        serde_json::from_slice(&branch_manifest_obj.body).map_err(|e| {
            VfsError::S3(S3Error::Config(format!("invalid branch manifest: {e}")))
        })?;
    if !same_life(branch_manifest_pre.as_ref(), Some(&branch_manifest)) {
        return Err(deleted_meanwhile(&branch_ps));
    }
    // Publish what was checked, or nothing. Commits that came later and are not compacted yet are not in
    // this manifest: they stay on the branch.
    still_at(checked_txid, branch_manifest.snapshot_txid, &what)?;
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

    let publish = |lease: &KeptLease| {
        // The checks above took a while, and until now the app could write.
        let own_key = |m: &Option<SnapshotManifest>| m.as_ref().and_then(|m| Some(serde_json::to_string(m.wrapped_dek.as_ref()?).unwrap()));
        let before = own_key(&target_manifest_opt);
        let (target_manifest_opt, target_head_txid) = read_target()?;
        if own_key(&target_manifest_opt) != before {
            return Err(overtaken_in_the_bucket(format!("'{target_prefix}' got another key meanwhile. Nothing was changed. Run it again")));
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
            // Not one of `a/snapshots/b`, if that is promoted into `a`: it would go with its database.
            if database_of(&chunk.key) == Some(target_ps.as_str()) {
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
            last_ltx: None,
            life: None,
        };

        let manifest_json = serde_json::to_vec(&promoted_manifest).unwrap();
        let ltx_bytes = encode_chunk_commit_ltx(
            promoted_manifest.page_size,
            promoted_manifest.commit_pages,
            next_txid,
            now_ms,
            &manifest_json,
        );
        lease.is_still_ours(&copied_keys)?;
        commit_version(store.as_ref(), &target_ps, (next_txid, None), ltx_bytes, Some(&promoted_manifest), &copied_keys, LOOK_FOR_THE_NEW_VERSION)?;
        lease.has_landed(target_head_txid, next_txid);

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
                        cas_manifest.keep_from(&prev);
                    }
                    let cas_bytes = serde_json::to_vec(&cas_manifest).unwrap();
                    if crate::restore_base::keep(store.as_ref(), &mkey, &existing).is_ok()
                        && store.put_if_match(&mkey, cas_bytes, &existing.etag).is_ok()
                    {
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
    };
    match lease {
        Some(lease) => publish(lease),
        None => with_kept_lease(&store, &target_ps, "promote", publish),
    }
}

/// **Logical SQL 3-Way Branch Merge** (`litebucket merge`):
///
/// Reconciles a diverged branch (`branch_prefix`) back onto `target_prefix` using the shared
/// backend-agnostic [`crate::logical`] 3-way merge engine and the immutable common ancestor
/// `target@base_txid` (automatically discovered from the branch manifest's `fork_txid`, or
/// supplied via `base_txid_override`).
///
/// Supports column-level 3-way merging (default), per-conflict overrides, custom SQL invariant
/// validators, zero-copy CAS fast-forward promotion, and `--dry-run`.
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
    let opts = LogicalMergeOptions {
        policy: conflict_policy,
        granularity: MergeGranularity::Column,
        dry_run,
        ..Default::default()
    };
    merge_branch_with_store_opts(
        store,
        branch_prefix,
        target_prefix,
        base_txid_override,
        None,
        &opts,
        branch_key,
        target_key,
    )
}

/// Full-featured logical SQL 3-way merge supporting [`MergeGranularity::Column`] /
/// [`MergeGranularity::Row`], per-conflict overrides, post-merge SQL invariant validators,
/// and `expect_branch_txid` approval binding (for Data Pull Requests).
#[allow(clippy::too_many_arguments)]
pub fn merge_branch_with_store_opts(
    store: Arc<dyn BlockingObjectStore>,
    branch_prefix: &str,
    target_prefix: &str,
    base_txid_override: Option<u64>,
    expect_branch_txid: Option<u64>,
    merge_opts: &LogicalMergeOptions,
    branch_key: Option<EncryptionKey>,
    target_key: Option<EncryptionKey>,
) -> Result<MergeReport, VfsError> {
    merge_branch_at(
        store, branch_prefix, target_prefix, base_txid_override, expect_branch_txid, merge_opts, branch_key, target_key, None,
    )
}

/// `lease`: the target's. It's only taken once there is something to write, and if others have written until then, the plan is made anew with it.
#[allow(clippy::too_many_arguments)]
fn merge_branch_at(
    store: Arc<dyn BlockingObjectStore>,
    branch_prefix: &str,
    target_prefix: &str,
    base_txid_override: Option<u64>,
    expect_branch_txid: Option<u64>,
    merge_opts: &LogicalMergeOptions,
    branch_key: Option<EncryptionKey>,
    target_key: Option<EncryptionKey>,
    lease: Option<&KeptLease>,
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
    if let Some(exp_br) = expect_branch_txid
        && branch_head_txid != exp_br
    {
        return Err(overtaken_in_the_bucket(format!("branch '{branch_prefix}' changed since review (expected txid {exp_br}, live head is {branch_head_txid})")));
    }

    let base_txid = match base_txid_override {
        Some(t) => t,
        None => {
            let inferred = branch_manifest_opt.as_ref().and_then(|m| {
                // `fork_txid` is a txid of the direct parent. For a branch of a branch, the target
                // may be in `parent_prefixes` too, but there the same number is another commit.
                let matches_target = match m.fork_parent_prefix.as_deref() {
                    Some(p) => p.trim_matches('/') == target_clean,
                    None => m.parent_prefixes.iter().any(|p| p.trim_matches('/') == target_clean),
                };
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

    // Look up pinned `fork_manifest` from `{target}/branches/{hash}.json` so reconstructing
    // `target@base_txid` works in O(1) even if `target/manifest.json` has since compacted past
    // `base_txid` and older LTX frames were GC'd!
    let base_manifest_override = store
        .get_object(&crate::vfs::overlay::publish::pin_key(
            store.as_ref(),
            &target_ps,
            &branch_ps,
        )?)
        .ok()
        .and_then(|o| serde_json::from_slice::<BranchPinRecord>(&o.body).ok())
        .and_then(|rec| rec.fork_manifest)
        .filter(|fm| fm.snapshot_txid <= base_txid);

    let base_db = open_pinned_readonly_db_with_manifest(
        Arc::clone(&store),
        target_prefix,
        base_txid,
        target_key.clone(),
        base_manifest_override,
    )?
    .ok_or_else(|| VfsError::S3(S3Error::NotFound("base snapshot unavailable".into())))?;
    let target_ro_db = if target_head_txid == base_txid {
        None
    } else {
        open_pinned_readonly_db(
            Arc::clone(&store),
            target_prefix,
            target_head_txid,
            target_key.clone(),
        )?
    };
    let branch_db = open_pinned_readonly_db(
        Arc::clone(&store),
        branch_prefix,
        branch_head_txid,
        branch_key.clone(),
    )?
    .ok_or_else(|| VfsError::S3(S3Error::NotFound("branch snapshot unavailable".into())))?;

    // Compute sound O(changed tables) dirty hint when target & branch share their history
    let mut plan_opts = merge_opts.clone();
    if plan_opts.dirty_tables_hint.is_none()
        && shares_history(
            &target_ps,
            target_manifest_opt.as_ref(),
            branch_manifest_opt.as_ref(),
            base_txid,
        )
    {
        let p_tgt = collect_ltx_modified_pages_range(&store, &target_ps, base_txid, target_head_txid);
        let p_br = collect_ltx_modified_pages_range(&store, &branch_ps, base_txid, branch_head_txid);
        if let (Some(t_pages), Some(br_pages)) = (p_tgt, p_br) {
            let ok_br = compute_dirty_scope_from_modified_pages(
                base_db.conn(),
                branch_db.conn(),
                &br_pages,
                |pg| base_db.read_page_raw(pg).ok(),
                |pg| branch_db.read_page_raw(pg).ok(),
            );
            let ok_tgt = match &target_ro_db {
                Some(tdb) => compute_dirty_scope_from_modified_pages(
                    base_db.conn(),
                    tdb.conn(),
                    &t_pages,
                    |pg| base_db.read_page_raw(pg).ok(),
                    |pg| tdb.read_page_raw(pg).ok(),
                ),
                None => Some(DirtyScopeHint::default()),
            };
            if let (Some(s1), Some(s2)) = (ok_br, ok_tgt) {
                let merged = merge_dirty_scopes(s1, s2);
                plan_opts.dirty_tables_hint = Some(merged.dirty_tables);
                plan_opts.dirty_row_scopes_hint = Some(merged.row_scopes);
            }
        }
    }

    let target_conn_ro = target_ro_db.as_ref().unwrap_or(&base_db).conn();
    let mut plan = plan_three_way_merge(base_db.conn(), target_conn_ro, branch_db.conn(), &plan_opts)?;
    // The bucket has the target's older commits, and `checkpoint` is for local databases.
    for detail in plan.conflicts.iter_mut().filter_map(|c| c.detail.as_mut()) {
        *detail = detail.replace(NOT_IN_A_COPY, "");
    }
    ensure_same_life(store.as_ref(), &branch_ps, branch_manifest_opt.as_ref())?;
    let tables_created = plan.tables_created_names();
    let policy_str = merge_opts.policy.as_str().to_string();
    let gran_str = merge_opts.granularity.as_str().to_string();

    drop(base_db);
    drop(target_ro_db);
    drop(branch_db);

    if plan.has_schema_conflict || plan.has_unresolved_conflict {
        return Ok(MergeReport {
            schema_changes: plan.schema_changes(),
            gone_with_tables: plan.goes_along.clone(),
            branch_prefix: branch_prefix.to_string(),
            target_prefix: target_prefix.to_string(),
            base_txid,
            previous_target_txid: target_head_txid,
            branch_txid: branch_head_txid,
            new_target_txid: target_head_txid,
            mode: "conflict".into(),
            applied: false,
            dry_run: merge_opts.dry_run,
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

    if merge_opts.dry_run {
        return Ok(MergeReport {
            schema_changes: plan.schema_changes(),
            gone_with_tables: plan.goes_along.clone(),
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
        return Ok(MergeReport {
            schema_changes: Vec::new(),
            gone_with_tables: Vec::new(),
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

    let write = |lease: &KeptLease| {
        // Fast-forward shortcut: when target hasn't moved since base_txid and no custom SQL invariant
        // validators need transactional evaluation on target, try zero-copy CAS promote!
        let target_opts = || {
            let mut opts = S3VfsOptions::new(target_prefix);
            opts.sync_mode = crate::vfs::SyncMode::Strict;
            opts.encryption_key = target_key.clone();
            opts.disk_cache_bytes = 0;
            if let Some(ref m) = target_manifest_opt
                && m.chunk_pages > 0
            {
                opts.snapshot_chunk_pages = m.chunk_pages;
            }
            opts
        };
        if target_head_txid == base_txid && merge_opts.validate_sql.is_empty() {
            match promote_branch_at(
                Arc::clone(&store),
                branch_prefix,
                target_prefix,
                Some(target_head_txid),
                false,
                branch_key.clone(),
                target_key.clone(),
                // The version the plan above is about, and the caller approved.
                Some((branch_head_txid, branch_manifest_opt.as_ref())),
                Some(lease),
            ) {
                Ok(mut promo) => {
                    // `sqlite_sequence` is that of the branch now. With a lower number there, `AUTOINCREMENT` would give an id again.
                    if !plan.higher_on_target.is_empty() {
                        let numbers = LogicalMergePlan { sequences: plan.higher_on_target.clone(), ..Default::default() };
                        // The only second commit under one lease. All other commands make one.
                        let raise = || {
                            let db = S3SqliteDb::open_with_store(Arc::clone(&store), target_opts())?;
                            lease.covers(&db);
                            let raised_from = db.stats().current_txid;
                            apply_merge_plan_if(db.conn(), &numbers, &[], || lease.is_still_ours(&[]))?;
                            let txid = db.stats().current_txid;
                            lease.has_landed(raised_from, txid);
                            Ok::<_, VfsError>(txid)
                        };
                        match raise() {
                            Ok(txid) => promo.new_target_txid = txid,
                            Err(e) => {
                                let numbers: Vec<_> = numbers.sequences.iter().map(|(table, seq)| format!("{seq} for {table}")).collect();
                                let line = format!(
                                    "'{branch_prefix}' is merged, but AUTOINCREMENT can give an id again: in sqlite_sequence of '{target_prefix}', set seq to at least {}. {e}",
                                    numbers.join(", ")
                                );
                                crate::vfs::say_on_stderr(&line, std::time::Instant::now() + std::time::Duration::from_secs(1));
                            }
                        }
                        crate::vfs::invalidate_prefetched_prefix(target_prefix);
                    }
                    return Ok(MergeReport {
                        schema_changes: plan.schema_changes(),
                        gone_with_tables: plan.goes_along.clone(),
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
                Err(VfsError::S3(S3Error::PreconditionFailed(msg))) => {
                    return Err(VfsError::S3(S3Error::PreconditionFailed(msg)));
                }
                Err(_) => {}
            }
        }

        let target_db = S3SqliteDb::open_with_store(Arc::clone(&store), target_opts())?;
        let live_txid = target_db.stats().current_txid;
        if live_txid != target_head_txid {
            return Err(overtaken_in_the_bucket(format!(
                "target '{target_prefix}' advanced concurrently during 3-way merge (expected txid {target_head_txid}, live head is {live_txid}); retry merge"
            )));
        }

        lease.covers(&target_db);
        apply_merge_plan_if(target_db.conn(), &plan, &merge_opts.validate_sql, || lease.is_still_ours(&[]))?;
        let new_target_txid = target_db.stats().current_txid;
        lease.has_landed(live_txid, new_target_txid);
        crate::vfs::invalidate_prefetched_prefix(target_prefix);

        Ok(MergeReport {
            schema_changes: plan.schema_changes(),
            gone_with_tables: plan.goes_along.clone(),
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
    };
    if let Some(lease) = lease {
        return write(lease);
    }
    with_kept_lease(&store, &target_ps, "merge", |lease| {
        // If it has moved although nobody had the lease, an app writes without it, and may have more in memory. Then `write` refuses.
        if !lease.had_an_owner() || read_prefix_head_meta(&store, &target_ps)?.1 == target_head_txid {
            return write(lease);
        }
        merge_branch_at(
            Arc::clone(&store), branch_prefix, target_prefix, base_txid_override, expect_branch_txid, merge_opts, branch_key.clone(), target_key.clone(), Some(lease),
        )
    })
}

/// Runs a redaction script on a copy of the database.
pub(crate) fn redact(copy: &Path, sql: &str) -> Result<(), VfsError> {
    let conn = open_own_sqlite(copy)?;
    // Prevent redaction SQL from attaching external local DBs or other S3 tenant prefixes.
    let _ = conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_ATTACHED, 0);
    let _ = conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true);
    conn.execute_batch(sql)?;
    // SQLite's `VACUUM` internally attaches a temporary database; re-allow 1 attachment for it.
    let _ = conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_ATTACHED, 1);
    conn.execute_batch("VACUUM;")?;
    let check: String = conn.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    if check != "ok" {
        return Err(VfsError::S3(S3Error::Config(format!("redaction script left corrupt DB ({check})"))));
    }
    Ok(())
}

pub fn read_redact_sql(path: &Path) -> Result<String, VfsError> {
    std::fs::read_to_string(path).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whoever clears up one database deletes exactly what this says.
    #[test]
    fn it_knows_which_database_a_file_belongs_to() {
        for (key, db) in [
            ("a/manifest.json", Some("a/")),
            ("a/write_lock.json", Some("a/")),
            ("a/lease.json", Some("a/")),
            ("a/ltx/b/shredding.json", Some("a/ltx/b/")),
            ("a/ltx/0000000000000001.ltx", Some("a/")),
            ("a/snapshots/c00000000-0000000000000001-0123456789ab.ltx", Some("a/")),
            ("a/snapshots/boot-0000000000000001-0123456789ab.lbp", Some("a/")),
            // One below another, also with such a name itself.
            ("a/b/ltx/0000000000000001.ltx", Some("a/b/")),
            ("a/b/manifest.json", Some("a/b/")),
            ("a/ltx/ltx/0000000000000001.ltx", Some("a/ltx/")),
            ("a/snapshots/b/ltx/0000000000000001.ltx", Some("a/snapshots/b/")),
            ("a/ltx/b/snapshots/c00000000-0000000000000001-0123456789ab.ltx", Some("a/ltx/b/")),
            // A pin says that another branch still needs files of `a`.
            ("a/branches/0123456789abcdef.json", None),
            ("a/ltx/b/branches/0123456789abcdef.json", None),
            ("a/branches/b/ltx/0000000000000001.ltx", Some("a/branches/b/")),
            ("a/branches/b/manifest.json", Some("a/branches/b/")),
            ("a/branches/manifest.json", Some("a/branches/")),
            ("a/my-manifest.json", None),
            ("a/notes.txt", None),
        ] {
            assert_eq!(database_of(key), db, "{key}");
        }
    }

    /// Every open comes by here. Otherwise the line would fill an app's log.
    #[test]
    fn it_says_once_that_a_name_is_another_one_in_the_bucket() {
        let said = another_name("once//only", "once/only").unwrap();
        assert!(said.contains("'once//only' is 'once/only' in the bucket"), "{said}");
        assert_eq!(another_name("once//only", "once/only"), None);
        assert!(another_name("once//other", "once/other").is_some());
    }

    #[test]
    fn a_listing_knows_its_own_files_under_every_spelling() {
        let store = OpsMemStore::default();
        for key in ["x/y/ltx/0000000000000001.ltx", "x/y/ltx/0000000000000002.ltx", "x/y/ltx/z/ltx/0000000000000001.ltx"] {
            store.put_object(key, vec![1]).unwrap();
        }
        for folder in ["x/y/ltx/", "x//y/ltx/", "/x/y//ltx/"] {
            assert_eq!(list_own_files(&store, folder).unwrap().len(), 2, "{folder}");
            assert_eq!(list_own_files_after(&store, folder, Some("x//y/ltx/0000000000000001.ltx")).unwrap().len(), 1, "{folder}");
        }
    }

    /// The functions that delete objects, and why they can't hit another database. If this fails because of a new one:
    /// deleting what a listing finds takes `list_own_files`, or the files of databases below this one go too.
    ///
    /// It's a reminder and no proof. It doesn't see another call in a function that is here already, a call over two lines, a
    /// second function with the same name, or a delete that is passed on as a value. `tests/only_its_own_files.rs` tests what
    /// the commands do.
    #[test]
    fn everybody_who_deletes_is_on_this_list() {
        let own = "a file that this database has listed with `list_own_files`";
        let marker = "the marker of a branch, by its full name";
        let mine = "a file that this call has just written, by its full name";
        let known = BTreeMap::from([
            ("delete_keys_batch", "does it for the ones below"),
            ("delete_or_note", "does it for the ones below"),
            ("gc_and_rollup_ltx_history_with_config", own),
            ("merge_and_write_rollup_window", own),
            ("rollup_l0_batch_into_l1", own),
            ("replace_with", own),
            ("try_branch", own),
            ("shred", "everything below the name, as documented, or `database_of` for `gc-branches`"),
            ("delete_markers", marker),
            ("release_branch_pins", marker),
            ("release_retired_branch_pins", marker),
            ("gc_expired_branches_with_store", marker),
            ("check_not_behind_compacted_snapshot", mine),
            ("clone_in_bucket", mine),
            ("commit_version", mine),
            ("is_still_ours", mine),
            ("promote_branch_at", mine),
            ("drop", mine),
        ]);
        let mut found = BTreeSet::new();
        let mut folders = vec![std::path::PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/src"))];
        while let Some(folder) = folders.pop() {
            for file in std::fs::read_dir(folder).unwrap() {
                let path = file.unwrap().path();
                if path.is_dir() {
                    folders.push(path);
                    continue;
                }
                if path.extension().is_none_or(|e| e != "rs") || path.to_str().unwrap().ends_with("_tests.rs") {
                    continue;
                }
                let text = std::fs::read_to_string(&path).unwrap();
                let mut function = String::new();
                for line in text.split("\nmod tests {").next().unwrap().lines().map(str::trim) {
                    if line.starts_with("//") {
                        continue;
                    }
                    if ["fn ", "pub", "async ", "unsafe "].iter().any(|start| line.starts_with(start))
                        && let Some((_, name)) = line.split_once("fn ")
                    {
                        function = name.split(['(', '<']).next().unwrap().to_string();
                    } else if ["delete_object(", "delete_objects(", "delete_keys_batch("].iter().any(|call| line.contains(call)) {
                        found.insert(function.clone());
                    }
                }
            }
        }
        assert_eq!(found, known.keys().map(|name| name.to_string()).collect());
    }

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

        // Somebody has the write lease, and doesn't give it back: they still count on it, so nothing may change.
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
        let lock = || serde_json::from_slice::<serde_json::Value>(&store.get_object("prod/src/write_lock.json").unwrap().body).unwrap();
        let commits = || store.list_prefix("prod/src/ltx/").unwrap().len();
        let before = commits();
        let e = rekey_prefix_with_store(Arc::clone(&store), "prod/src", new_key.clone(), None).unwrap_err().to_string();
        assert!(e.contains("another process (stale-pod) has the write lease of 'prod/src'"), "{e}");
        assert_eq!((lock()["owner"].as_str(), lock()["epoch"].as_u64(), commits()), (Some("stale-pod"), Some(7), before));
        // Once that pod has stopped, we get it, and give it back.
        let mut over = lock();
        over["expires_at_ms"] = 0.into();
        store.put_object("prod/src/write_lock.json", serde_json::to_vec(&over).unwrap()).unwrap();
        rekey_prefix_with_store(Arc::clone(&store), "prod/src", new_key.clone(), None).unwrap();
        assert_eq!((lock()["owner"].as_str(), lock()["epoch"].as_u64(), commits()), (Some(""), Some(9), before + 1));

        // Empty prefix repair must fail closed (`ok == false`, `action == "empty_prefix"`).
        let empty_rep =
            repair_prefix_with_store_opts(Arc::clone(&store), "does-not-exist", None, None)
                .unwrap();
        assert!(!empty_rep.ok);
        assert_eq!(empty_rep.action, "empty_prefix");

        // HIGH-5: `prod/src` now has an `LTX_FLAG_CHUNK_COMMIT` frame at head (written by rekey)!
        // The paths in the clone's own one MUST belong to `prod/dst`!
        clone_sqlite_prefix_with_store(
            Arc::clone(&store),
            "prod/src",
            "prod/dst",
            None,
            None,
            false,
            Some(new_key.clone()),
        )
        .unwrap();
        let frame = store.get_object("prod/dst/ltx/0000000000000001.ltx").unwrap().body;
        assert!(!frame.windows(9).any(|w| w == b"prod/src/"));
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

        // After 120s on parent DB `ttl/main`: dry-run sees ALL 3 expired children (including
        // `ttl/pr-detached` whose `fork_manifest` ancestor pin stayed alive across child compaction!)
        // and skips `ttl/pr-2` due to its live grandchild!
        let dry = gc_expired_branches_with_store(
            Arc::clone(&store),
            Some("ttl/main"),
            Some(now_ms + 120_000),
            true,
        )
        .unwrap();
        assert_eq!(dry.expired_branches, 3);
        assert_eq!(
            dry.reaped_prefixes,
            vec!["ttl/pr-1".to_string(), "ttl/pr-detached".to_string()]
        );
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
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

        /// The upload of a snapshot stands still until the test lets it go on.
        #[derive(Default)]
        struct HeldSnapPutStore {
            inner: OpsMemStore,
            is_there: AtomicBool,
            may_go_on: AtomicBool,
        }
        impl HeldSnapPutStore {
            fn hold(&self, key: &str) {
                if key.contains("/snapshots/") {
                    self.is_there.store(true, SeqCst);
                    wait_until(|| self.may_go_on.load(SeqCst));
                }
            }
        }
        fn wait_until(is_so: impl Fn() -> bool) {
            while !is_so() {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        impl BlockingObjectStore for HeldSnapPutStore {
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
                self.hold(key);
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                self.hold(key);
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

        let store = Arc::new(HeldSnapPutStore::default());
        let mut opts = S3VfsOptions::new("nonblock/compact");
        opts.sync_mode = crate::vfs::SyncMode::Strict;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE k (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO k VALUES (1, 'ok');")
            .unwrap();
        // Warm L1 cache
        let _: i64 = db.conn().query_row("SELECT COUNT(*) FROM k", [], |r| r.get(0)).unwrap();

        let h = std::thread::spawn(move || {
            db.compact_and_gc().unwrap();
            db
        });
        wait_until(|| store.is_there.load(SeqCst) || h.is_finished());

        // While compact_and_gc stands still inside its snapshot PUT, `effective_txid_for_prefix` (which locks
        // `DbInner` via the VFS registry) MUST NOT stall! No stopwatch: if it waits for the PUT, it never ends.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || tx.send(crate::vfs::effective_txid_for_prefix(Some("nonblock/compact"))));
        let txid = rx.recv_timeout(std::time::Duration::from_secs(60));
        assert!(!h.is_finished(), "compact_and_gc ended without uploading a snapshot");
        store.may_go_on.store(true, SeqCst);
        let txid = txid.expect("explicit compact_and_gc stalled concurrent DbInner lock acquisition");
        assert!(txid.unwrap_or(0) >= 1);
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
        let why = bad.map(|_| ()).expect_err("stale expect_target_txid must fail closed").to_string();
        // `with_retry` in Ruby and Laravel looks for this number.
        assert!(why.starts_with("target 'git/main' diverged") && why.ends_with("(412)"), "{why}");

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
        assert_eq!(conflict_rep.conflicts[0].kind, "column_update_update");
        assert_eq!(conflict_rep.conflicts[0].conflicting_columns, vec!["status"]);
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

    #[test]
    fn parent_ltx_gc_preserves_fork_txid_ancestor_and_column_merge_succeeds_after_parent_compactions()
    {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(OpsMemStore::default());

        // 1. Seed parent with aggressive GC settings (`retain_txids = 1`, `retain_duration_secs = 0`)!
        {
            let mut opts = S3VfsOptions::new("gc-anc/main");
            opts.sync_mode = crate::vfs::SyncMode::Strict;
            opts.snapshot_chunk_pages = 4;
            opts.retain_txids = 1;
            opts.retain_duration_secs = 0;
            let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
            db.conn()
                .execute_batch(
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, title TEXT, status TEXT, untouched TEXT);
                     CREATE TABLE big_untouched (id INTEGER PRIMARY KEY, body TEXT);
                     INSERT INTO items VALUES (1, 'v0', 'open', 'keep');
                     INSERT INTO big_untouched VALUES (1, 'never-changed'), (2, 'still-same');",
                )
                .unwrap();
            db.compact_and_gc().unwrap();
            // Add an uncompacted tail commit before forking so `fork_txid > snapshot_txid`!
            db.conn()
                .execute("UPDATE items SET title = 'v1-before-fork' WHERE id = 1", [])
                .unwrap();
        }

        // 2. Fork a virtual CoW branch (pins both snapshot chunks AND `fork_txid` ancestor floor!)
        branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&store),
            "gc-anc/main",
            "gc-anc/worker",
            None,
            false,
            None,
            None,
            true,
            None,
        )
        .unwrap();

        // 3. Parent advances 6 commits AND compacts + GCs aggressively (`retain_txids = 1, retain_duration = 0`)!
        //    Without Phase 0 `fork_txid` protection, `main@fork_txid` would be deleted by GC!
        {
            let mut opts = S3VfsOptions::new("gc-anc/main");
            opts.sync_mode = crate::vfs::SyncMode::Strict;
            opts.snapshot_chunk_pages = 4;
            opts.retain_txids = 1;
            opts.retain_duration_secs = 0;
            let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
            for i in 2..=7 {
                db.conn()
                    .execute(
                        "UPDATE items SET title = ?1 WHERE id = 1",
                        rusqlite::params![format!("v{i}-from-main")],
                    )
                    .unwrap();
                if i == 4 || i == 7 {
                    db.compact_and_gc().unwrap();
                }
            }
        }

        // 4. Worker updates a DISJOINT column (`status`) on the SAME row id=1!
        {
            let mut opts = S3VfsOptions::new("gc-anc/worker");
            opts.sync_mode = crate::vfs::SyncMode::Strict;
            let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
            db.conn()
                .execute("UPDATE items SET status = 'approved' WHERE id = 1", [])
                .unwrap();
        }

        // 5. 3-way column-level merge MUST reconstruct `main@fork_txid` cleanly AND merge disjoint columns!
        let rep = merge_branch_with_store(
            Arc::clone(&store),
            "gc-anc/worker",
            "gc-anc/main",
            None,
            MergeConflictPolicy::Fail,
            false,
            None,
            None,
        )
        .unwrap();
        assert_eq!(rep.mode, "three_way");
        assert!(rep.applied);
        assert!(rep.conflicts.is_empty());
        assert_eq!(rep.columns_merged, 1);

        let verify = S3SqliteDb::open_with_store(
            Arc::clone(&store),
            S3VfsOptions::new("gc-anc/main"),
        )
        .unwrap();
        let (title, status): (String, String) = verify
            .conn()
            .query_row("SELECT title, status FROM items WHERE id = 1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(title, "v7-from-main");
        assert_eq!(status, "approved");
    }

    #[test]
    fn inspect_prefix_fetches_o1_ltx_headers_across_large_history() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingStore {
            inner: Arc<OpsMemStore>,
            range_gets: AtomicUsize,
        }
        impl BlockingObjectStore for CountingStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
                self.inner.get_object(key)
            }
            fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
                self.range_gets.fetch_add(1, Ordering::Relaxed);
                self.inner.get_range(key, start, end_inclusive)
            }
            fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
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

        let inner = Arc::new(OpsMemStore::default());
        let counting = Arc::new(CountingStore {
            inner: Arc::clone(&inner),
            range_gets: AtomicUsize::new(0),
        });
        let store: Arc<dyn BlockingObjectStore> = counting.clone();

        {
            let mut opts = S3VfsOptions::new("fast-inspect");
            opts.sync_mode = crate::vfs::SyncMode::Strict;
            let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
            db.conn()
                .execute_batch("CREATE TABLE log (id INTEGER PRIMARY KEY, n INT);")
                .unwrap();
            for i in 1..=40 {
                db.conn()
                    .execute("INSERT INTO log VALUES (?1, ?1)", [i])
                    .unwrap();
            }
        }

        counting.range_gets.store(0, Ordering::Relaxed);
        let report = inspect_prefix_with_store(Arc::clone(&store), "fast-inspect").unwrap();
        let gets = counting.range_gets.load(Ordering::Relaxed);

        assert!(
            report.total_history_points >= 40,
            "expected >= 40 history points, got {}",
            report.total_history_points
        );
        assert_eq!(report.head_txid, report.total_history_points as u64);
        assert!(report.oldest_pitr_iso.is_some());
        assert!(report.newest_pitr_iso.is_some());
        assert!(
            gets <= 2,
            "inspect_prefix_with_store must be O(1) Range GETs (<= 2), performed {gets}"
        );
    }
}
