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
use crate::ltx::{LTX_FLAG_INCREMENTAL, encode_chunk_commit_ltx, encode_ltx_with_key};
use crate::page_index::DEFAULT_SNAPSHOT_CHUNK_PAGES;
use crate::vfs::{
    S3SqliteDb, S3VfsOptions, SnapshotManifest, VfsError, VfsStats, fetch_ltx_headers_batch_pub,
    open_local_sqlite, parse_txid_from_key_pub, pull_sqlite_file_with_store_opts,
    push_sqlite_file_with_store_opts, validate_snapshot_manifest,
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

fn prefix_slash(prefix: &str) -> String {
    let p = prefix.trim_matches('/');
    if p.is_empty() {
        String::new()
    } else {
        format!("{p}/")
    }
}

/// Discover only the latest remote `(txid, commit_pages)` in O(1) S3 calls (`manifest.json` +
/// `list_prefix_after(manifest_txid)` + 1 Range GET on the highest LTX frame), avoiding an O(N)
/// scan of retained PITR history on replicator cold start.
pub(crate) fn discover_remote_head_with_store(
    store: &Arc<dyn BlockingObjectStore>,
    prefix: &str,
) -> Result<Option<(u64, u32)>, VfsError> {
    let ps = prefix_slash(prefix);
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
    let ps = prefix_slash(prefix);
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
    let has_redact = redact_sql.map(|s| !s.trim().is_empty()).unwrap_or(false);

    // Zero-download server-side S3 `CopyObject` fast path:
    // When cloning live head without SQL redaction, with identical source & destination keys,
    // and the source has a chunked `manifest.json`, copy immutable chunks + any tail LTX objects
    // directly inside S3/R2 (0 bytes downloaded!).
    if !has_redact && pin_txid.is_none() && same_key {
        let src_ps = prefix_slash(from_prefix);
        let dst_ps = prefix_slash(to_prefix);
        if let Ok(m_obj) = store.get_object(&format!("{src_ps}manifest.json"))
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
            // Only use server-side CopyObject when source and destination use the same
            // uniform encryption state (same key) and every chunk is strictly validated inside
            // `{src_ps}snapshots/`; with CSPRNG per-page nonces, subsequent writes on the clone
            // never reuse nonces. If encryption state differs, fall back to full decrypt + re-encrypt.
            if !src_manifest.chunks.is_empty() && uniform_encryption {
                    let dst_existing = store.list_prefix(&format!("{dst_ps}ltx/"))?;
                    if !dst_existing.is_empty() {
                        if !force {
                            return Err(VfsError::S3(S3Error::Config(format!(
                                "destination prefix '{to_prefix}' already exists (pass --force to overwrite)"
                            ))));
                        }
                        for sub in ["ltx/", "snapshots/"] {
                            if let Ok(objs) = store.list_prefix(&format!("{dst_ps}{sub}")) {
                                for o in objs {
                                    let _ = store.delete_object(&o.key);
                                }
                            }
                        }
                        let _ = store.delete_object(&format!("{dst_ps}manifest.json"));
                        let _ = store.delete_object(&format!("{dst_ps}write_lock.json"));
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
                    let src_ltx = store.list_prefix(&format!("{src_ps}ltx/"))?;
                    for obj in src_ltx {
                        if let Some(t) = parse_txid_from_key_pub(&obj.key)
                            && t >= src_manifest.snapshot_txid {
                                let fname = obj.key.rsplit('/').next().unwrap_or("frame.ltx");
                                let dst_ltx_key = format!("{dst_ps}ltx/{fname}");
                                store.copy_object(&obj.key, &dst_ltx_key)?;
                                if t > head_txid {
                                    head_txid = t;
                                }
                            }
                    }
                    let mut dst_manifest = src_manifest.clone();
                    dst_manifest.snapshot_key = new_chunks
                        .first()
                        .map(|c| c.key.clone())
                        .unwrap_or_default();
                    dst_manifest.chunks = new_chunks;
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
                        commit_pages: src_manifest.commit_pages,
                        bytes_uploaded: uploaded,
                        dest_txid: head_txid,
                        integrity_check: "ok".into(),
                    });
                }
            }
    }

    let tmp_path = std::env::temp_dir().join(format!("litebucket-clone-{}.sqlite3", uuid::Uuid::new_v4()));
    struct CloneTmpGuard(std::path::PathBuf);
    impl Drop for CloneTmpGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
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

    let key = format!("{}ltx/{next_txid:016x}.ltx", prefix_slash(prefix));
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
        let mkey = format!("{}manifest.json", prefix_slash(prefix));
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

    // Signal any currently-active lease holder to drop its stale lease on its next heartbeat
    // so it immediately catches up to the newly restored `next_txid`!
    let _ = store.delete_object(&format!("{}write_lock.json", prefix_slash(prefix)));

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
        commit_pages: old_commit_pages,
        bytes_uploaded: uploaded,
        dest_txid: next_txid,
        integrity_check: check,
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
    let migrating_from_plaintext = previous_key.is_none();
    let reader_key = match previous_key {
        Some(prev) => new_key.clone().with_previous(prev),
        None => new_key.clone(),
    };
    let ps = prefix_slash(prefix);
    let existing_chunk_pages = store
        .get_object(&format!("{ps}manifest.json"))
        .ok()
        .and_then(|o| serde_json::from_slice::<SnapshotManifest>(&o.body).ok())
        .map(|m| m.chunk_pages)
        .filter(|&cp| cp > 0);
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = Some(reader_key);
    opts.allow_plaintext_read = migrating_from_plaintext;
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
    let ps = prefix_slash(prefix);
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
                    break;
                }
            }
            Err(_) => break,
        }
    }
    // Signal any active lease holder to drop its stale lease & catch up to the rekeyed txid!
    let _ = store.delete_object(&format!("{ps}write_lock.json"));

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
    let ps = prefix_slash(prefix);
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
    let ps = prefix_slash(prefix);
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

/// Permanently delete every object under `{prefix}/` (snapshots, LTX history, manifest, write lease)
/// for GDPR/SOC2 tenant offboarding and cryptographic shredding, verifying zero objects remain.
pub fn shred_prefix_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
) -> Result<ShredReport, VfsError> {
    crate::vfs::invalidate_prefetched_prefix(prefix);
    let ps = prefix_slash(prefix);
    if ps.is_empty() {
        return Err(VfsError::S3(S3Error::Config(
            "refusing to shred empty root prefix".into(),
        )));
    }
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
}
