//! High-level operational capabilities for LiteBucket:
//! - Timestamp-based Point-in-Time Recovery (`resolve_txid_at_timestamp`, `list_ltx_history`)
//! - One-command `clone` ("Seed from Prod") with optional SQL redaction & `restore`
//! - Passive Change-Data-Capture (`poll_cdc_events`)
//! - Prometheus metrics exposition (`format_prometheus_metrics`)

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, Utc};
use litebucket_cas::{BlockingObjectStore, BlockingS3Client, S3Config, S3Error};
use serde::Serialize;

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
    if !pins.is_empty() {
        let mut names = Vec::new();
        for p in pins.iter().take(4) {
            if let Ok(obj) = store.get_object(&p.key)
                && let Ok(rec) = serde_json::from_slice::<BranchPinRecord>(&obj.body)
            {
                names.push(rec.branch_prefix);
            }
        }
        let detail = if names.is_empty() {
            format!("{} active child branch pin(s)", pins.len())
        } else {
            format!("{} active child branch(es): {}", pins.len(), names.join(", "))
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

/// Instant 1-PUT virtual Copy-on-Write database branch (Neon-style branching on S3/R2).
///
/// When branching live head with the same encryption key and a valid chunked `manifest.json`:
/// - Writes a fail-closed pin marker (`{parent}/branches/{hash}.json`) BEFORE publishing the
///   branch `manifest.json` so parent compaction GC never deletes chunks still needed by this branch.
/// - Copies **0 snapshot chunks** and **0 boot packs** (only copying any uncompacted tail LTX frames
///   if present), publishing the branch in ~1 metadata PUT regardless of database size (even 50 GB+).
/// - Subsequent branch writes land under `to_prefix/ltx/` and branch compactions only rewrite dirty
///   chunks under `to_prefix/snapshots/`, while `shred_prefix_with_store` cleans up parent pins.
///
/// Falls back transparently to [`clone_sqlite_prefix_with_store_keys`] for PITR (`pin_txid`),
/// cross-key re-encryption, or uncompacted databases without a chunked manifest.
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
    let src_ps = canonical_prefix_slash(from_prefix, false)?;
    let dst_ps = canonical_prefix_slash(to_prefix, false)?;
    if src_ps == dst_ps {
        return Err(VfsError::S3(S3Error::Config(format!(
            "refusing to branch prefix '{from_prefix}' onto itself ('{to_prefix}')"
        ))));
    }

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
            let now_ms = Utc::now().timestamp_millis();
            let mut written_pin_keys: Vec<String> = Vec::new();
            for (owner_ps, pinned_keys) in pins_by_owner {
                let pin_key = branch_pin_object_key(&owner_ps, &dst_ps);
                let pin_rec = BranchPinRecord {
                    branch_prefix: dst_ps.trim_end_matches('/').to_string(),
                    manifest_txid: src_manifest.snapshot_txid,
                    pinned_keys,
                    created_at_ms: now_ms,
                };
                let pin_bytes = serde_json::to_vec(&pin_rec).unwrap();
                // Track BEFORE PUT so even an ambiguous 503 (object landed, response lost) is rolled back!
                written_pin_keys.push(pin_key.clone());
                if let Err(e) = store.put_object(&pin_key, pin_bytes) {
                    for k in &written_pin_keys {
                        for _ in 0..5 {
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
                        for _ in 0..5 {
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
            dst_manifest.parent_prefixes = parent_prefixes;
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
                    for _ in 0..5 {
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

    clone_sqlite_prefix_with_store_keys(
        store,
        from_prefix,
        to_prefix,
        pin_txid,
        None,
        force,
        src_encryption_key,
        dst_encryption_key,
        same_key,
    )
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
}
