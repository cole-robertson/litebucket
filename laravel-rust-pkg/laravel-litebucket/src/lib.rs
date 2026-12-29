//! First-class `laravel-rust` integration for **LiteBucket** — durable SQLite on S3, Cloudflare R2,
//! and Laravel Cloud Object Storage with zero sidecars and zero proxies.
//!
//! # Quick Start (1 Line)
//!
//! ```rust,ignore
//! use laravel_litebucket::prelude::*;
//!
//! laravel::Application::configure()
//!     .with_litebucket()
//!     .with_routing(...)
//!     .run();
//! ```
//!
//! Or customize fluently in a closure:
//!
//! ```rust,ignore
//! use laravel_litebucket::prelude::*;
//!
//! laravel::Application::configure()
//!     .with_litebucket_using(|b| {
//!         b.sync_mode(SyncMode::Batched)
//!             .disk_cache_mb(64)
//!             .write_lease(true)
//!             .compact_every(32);
//!     })
//!     .with_routing(...)
//!     .run();
//! ```
//!
//! # Multi-Tenant Pairing (`laravel-tenanted` + LiteBucket in 1 Line)
//!
//! ```rust,ignore
//! use laravel_litebucket::prelude::*;
//! use laravel_tenanted::WithTenancy;
//!
//! laravel::Application::configure()
//!     .with_litebucket()
//!     .with_tenancy_using(|t| {
//!         t.litebucket()
//!             .subdomain("example.com");
//!     })
//!     .with_routing(...)
//!     .run();
//! ```
//!
//! `t.litebucket()` automatically wires [`tenanted_database_url`], [`s3_tenant_exists`],
//! [`s3_discover_tenants`], and [`s3_shred_tenant`] for `"tenants/{tenant}/main"`.
//! Use `t.litebucket_from_env()` to keep local SQLite in dev/tests and activate Cloud VFS
//! whenever `DATABASE_URL=litebucket://...` (or `DB_CONNECTION=litebucket`) is set.

use std::collections::BTreeSet;
use std::sync::Arc;

use laravel::config::{Config, Env};
use laravel::console::{Console, clap};
use laravel::container::Registrar;
use laravel::foundation::{ApplicationBuilder, ServiceProvider};
use litebucket_cas::{BlockingObjectStore, BlockingS3Client, FencedLease, S3Client, S3Config};
use litebucket_vfs::{DefaultVfsDefaults, S3SqliteDb, S3VfsOptions};

pub use litebucket_vfs::{
    BranchRepository, CdcCommitEvent, ChangesetValidationReport, CloneReport, CompactGcReport,
    DataPullRequest, EncryptionKey, InspectReport, LocalAuditEntry, LocalBranchInfo,
    LocalBranchRepo, LocalChangesetRecord, LocalDiffReport, LocalGcReport, LocalMergeReport,
    LocalRepoInitReport, LocalRevisionInfo, LocalVerifyReport, LogicalChangeset,
    LogicalMergeOptions, LtxFrameInfo, MergeConflict, MergeConflictPolicy, MergeGranularity,
    MergeReport, OpenDbsStats, OutboxDispatchReport, OutboxEffect, OverlayOptions, OverlaySession, OverlayStore,
    PullReport, ReadOnlyQueryResult, RecoverSelectiveReport, RecoverSelectiveRequest, RepairReport,
    SharedRamCache, ShredReport, SnapshotStrategy, SpeculativeRunner, SqliteSandboxMode, SyncMode,
    VfsError, VfsStats, WarmupMode, all_open_dbs_prometheus_metrics, all_open_dbs_stats,
    all_open_dbs_stats_within,
    begin_shutdown_drain, bookmark_prefix_hash, branch_sqlite_prefix_with_store_keys,
    catch_up_to_bookmark, catch_up_to_txid, current_write_owner_addr,
    current_write_owner_addr_or_probe, decode_bookmark, default_disk_cache_dir,
    effective_txid_for_prefix, encode_bookmark, flush_all_open_dbs, flush_prefix, flush_staged_dbs,
    install_query_budget, install_sqlite_authorizer, invalidate_cached_write_owner, is_draining,
    merge_branch_with_store_opts, notify_remote_commit, number_of_lost_commits, parse_litebucket_url,
    pull_sqlite_file,
    record_deferred_side_effect, record_deferred_side_effect_with_key, repair_prefix_with_store,
    repair_prefix_with_store_opts, sanitize_tenant_id, set_commit_push_hook,
    set_global_ram_cache_mb, stream_sha256_file, sweep_orphaned_caches, try_flush_all_open_dbs,
    validate_local_branch_name,
};

tokio::task_local! {
    static CURRENT_BRANCH: String;
}

/// Async task-local branch execution scope for `laravel-rust` HTTP requests, jobs, and AI agents.
///
/// Any nested call to [`current_branch()`] inside `fut` resolves to `branch` without threading
/// branch parameters through models or controllers.
pub async fn with_branch<F, T>(branch: impl Into<String>, fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    let raw = branch.into();
    let trimmed = raw.trim();
    let clean = if trimmed.is_empty() {
        "main".to_string()
    } else {
        trimmed.to_string()
    };
    CURRENT_BRANCH.scope(clean, fut).await
}

/// Return the active branch name in the current Tokio task (defaults to `"main"`).
pub fn current_branch() -> String {
    CURRENT_BRANCH
        .try_with(|b| b.clone())
        .unwrap_or_else(|_| "main".to_string())
}

/// Authorize a requested branch name (e.g. from an HTTP header or AI agent tool call) against
/// an authenticated tenant namespace so a caller can never traverse across tenants or into
/// unauthorized prefixes.
///
/// Returns the validated branch name (for `"main"` or `"{tenant}/<slug>"` / `"<slug>"` when
/// `require_tenant_prefix` is false) or an explicit `Err` on traversal / cross-tenant mismatch.
pub fn authorize_tenant_branch(
    tenant_id: &str,
    requested_branch: &str,
    require_tenant_prefix: bool,
) -> Result<String, String> {
    let clean_tenant = sanitize_tenant_id(tenant_id).map_err(|e| e.to_string())?;
    let trimmed = requested_branch.trim();
    if trimmed.is_empty() || trimmed == "main" {
        return Ok("main".to_string());
    }
    let validated = validate_local_branch_name(trimmed).map_err(|e| e.to_string())?;
    if require_tenant_prefix {
        let required_prefix = format!("{clean_tenant}-");
        if !validated.starts_with(&required_prefix) {
            return Err(format!(
                "branch '{validated}' is not authorized for tenant '{clean_tenant}' (must start with '{required_prefix}')"
            ));
        }
    }
    Ok(validated)
}

/// Common imports for 1-line LiteBucket setup (`use laravel_litebucket::prelude::*;`).
pub mod prelude {
    pub use crate::{
        LiteBucketBuilder, OverlayOptions, OverlaySession, SpeculativeRunner, SyncMode, WarmupMode,
        WithLiteBucket,
    };
    #[cfg(feature = "tenanted")]
    pub use crate::LiteBucketTenancy;
}

fn parse_optional_bool_str(val: &str) -> Option<bool> {
    match val.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "y" | "on" | "enabled" => Some(true),
        "0" | "false" | "no" | "n" | "off" | "disabled" => Some(false),
        _ => None,
    }
}

/// With a typo it's strict, as in the library: that one loses nothing.
fn parse_optional_sync_mode(val: &str) -> Option<SyncMode> {
    (!val.trim().is_empty()).then(|| SyncMode::parse(val))
}

fn std_env_non_empty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_non_empty(env: &Env, key: &str) -> Option<String> {
    match env.get::<String>(key) {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        None => std_env_non_empty(key),
    }
}

fn is_litebucket_scheme(url: &str) -> bool {
    let trimmed = url.trim();
    trimmed.len() >= 13 && trimmed[..13].eq_ignore_ascii_case("litebucket://")
}

/// Returns `true` when Cloud VFS is configured via `DATABASE_URL=litebucket://<prefix>` or
/// `DB_CONNECTION=litebucket`.
pub fn is_cloud_mode() -> bool {
    std_env_non_empty("DATABASE_URL")
        .is_some_and(|u| is_litebucket_scheme(&u))
        || std_env_non_empty("DB_CONNECTION")
            .is_some_and(|v| v.eq_ignore_ascii_case("litebucket"))
}

fn is_cloud_mode_from_env(env: &Env) -> bool {
    env_non_empty(env, "DATABASE_URL").is_some_and(|u| is_litebucket_scheme(&u))
        || env_non_empty(env, "DB_CONNECTION").is_some_and(|v| v.eq_ignore_ascii_case("litebucket"))
}

/// Returns `true` when running on an ephemeral cloud pod (such as Laravel Cloud where
/// `LARAVEL_CLOUD_DISK_CONFIG` or `LARAVEL_CLOUD` is present) without an explicitly configured
/// persistent cache directory (`LITEBUCKET_DISK_CACHE_DIR`).
fn is_ephemeral_cloud_env_from_std() -> bool {
    let on_cloud = std_env_non_empty("LARAVEL_CLOUD_DISK_CONFIG").is_some()
        || std_env_non_empty("LARAVEL_CLOUD").is_some();
    on_cloud && std_env_non_empty("LITEBUCKET_DISK_CACHE_DIR").is_none()
}

fn is_ephemeral_cloud_env(env: &Env) -> bool {
    let on_cloud = env_non_empty(env, "LARAVEL_CLOUD_DISK_CONFIG").is_some()
        || env_non_empty(env, "LARAVEL_CLOUD").is_some();
    on_cloud && env_non_empty(env, "LITEBUCKET_DISK_CACHE_DIR").is_none()
}

/// Parse and translate a `litebucket://<prefix>[?sync=strict&...]` URL into a
/// `sqlx-sqlite`-compatible LiteBucket RFC 3986 matrix URL
/// (`sqlite://<prefix>;prefix=...;...?mode=rwc&vfs=litebucket`).
///
/// - Returns `Ok(None)` when `url` does not use the `litebucket://` scheme.
/// - Returns `Err(reason)` when `url` uses `litebucket://` (case-insensitive) but is malformed
///   (empty/traversal prefix, `#fragment`, whitespace, forbidden characters, or unknown query param).
pub fn try_translate_litebucket_url(url: &str) -> Result<Option<String>, String> {
    let trimmed = url.trim();
    if !is_litebucket_scheme(trimmed) {
        return Ok(None);
    }
    if trimmed.contains('#') {
        return Err(format!(
            "invalid litebucket:// URL {trimmed:?}: URL fragments ('#') are not allowed"
        ));
    }
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(format!(
            "invalid litebucket:// URL {trimmed:?}: whitespace and control characters are not allowed"
        ));
    }

    let rest = &trimmed[13..];
    let (raw_prefix, raw_query) = match rest.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (rest, None),
    };
    let trimmed_prefix = raw_prefix.trim_matches('/');
    if trimmed_prefix.is_empty()
        || trimmed_prefix
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(format!(
            "invalid litebucket:// URL {trimmed:?}: prefix must be non-empty without empty/dot/traversal segments"
        ));
    }
    let clean = validate_prefix_template(trimmed_prefix)?;
    let encoded_prefix = percent_encode_query_value(&clean);

    let mut deduped: Vec<(String, String)> = Vec::new();
    if let Some(q) = raw_query {
        if q.contains('?') {
            return Err(format!(
                "invalid litebucket:// URL {trimmed:?}: unexpected extra '?' in query string"
            ));
        }
        for pair in q.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (raw_k, raw_v) = match pair.split_once('=') {
                Some((k, v)) => (k.trim(), v.trim()),
                None => (pair.trim(), "1"),
            };
            if raw_k.is_empty() {
                continue;
            }
            let lower_key = raw_k.to_ascii_lowercase();
            let canonical_key = match lower_key.as_str() {
                "sync" | "sync_mode" => "sync",
                "write_lease" => "write_lease",
                "refresh_ms" => "refresh_ms",
                "flush_ms" => "flush_ms",
                "ram_cache_mb" => "ram_cache_mb",
                "disk_cache_mb" => "disk_cache_mb",
                "disk_cache_dir" => "disk_cache_dir",
                "disk_cache_persistent" => "disk_cache_persistent",
                "warmup" => "warmup",
                "hotlist" => "hotlist",
                "compact_every" => "compact_every",
                "retain_txids" => "retain_txids",
                "retain_hours" => "retain_hours",
                "readahead" => "readahead",
                "max_unflushed_mb" => "max_unflushed_mb",
                "tenant_key_id" => "tenant_key_id",
                "pin_txid" => "pin_txid",
                "overlay" | "overlay_create" | "base" | "txid" | "at" => lower_key.as_str(),
                "shared" => "shared",
                "isolated" => "isolated",
                "cache_pages" => "cache_pages",
                "flush_max_pages" => "flush_max_pages",
                "auto_refresh" => "auto_refresh",
                _ => {
                    return Err(format!(
                        "invalid litebucket:// URL {trimmed:?}: unknown query parameter {raw_k:?}"
                    ));
                }
            };
            if raw_v.is_empty()
                || raw_v.contains(';')
                || raw_v.contains('&')
                || raw_v.contains('?')
                || raw_v.contains('#')
                || raw_v.contains('%')
                || raw_v.contains('\0')
            {
                return Err(format!(
                    "invalid litebucket:// URL {trimmed:?}: invalid value {raw_v:?} for parameter {canonical_key:?}"
                ));
            }
            // Dedupe case-insensitive query keys (last wins, no duplicate matrix params).
            if let Some(pos) = deduped.iter().position(|(k, _)| k == canonical_key) {
                if matches!(
                    canonical_key,
                    "overlay" | "overlay_create" | "base" | "txid" | "pin_txid" | "at"
                ) {
                    return Err(format!("duplicate pin parameter {canonical_key}"));
                }
                deduped.remove(pos);
            }
            deduped.push((canonical_key.to_string(), raw_v.to_string()));
        }
    }

    let has = |key: &str| deduped.iter().any(|(k, _)| k == key);
    if (has("base") || has("at") || has("txid") || has("overlay_create")) && !has("overlay") {
        return Err("overlay options require an overlay path".into());
    }
    let pins = ["at", "txid", "pin_txid"]
        .iter()
        .filter(|key| has(key))
        .count();
    if has("overlay") && pins > 1 {
        return Err("ambiguous overlay pin".into());
    }
    let mut matrix = vec![format!("prefix={encoded_prefix}")];
    for (k, v) in deduped {
        matrix.push(matrix_parameter(&k, &v)?);
    }
    Ok(Some(format!(
        "sqlite://{clean};{}?mode=rwc&vfs=litebucket",
        matrix.join(";")
    )))
}

// The router gets literal matrix values after the framework drops the query.
// Preserve paths and timestamps across repeated provider normalization.
fn matrix_parameter(key: &str, value: &str) -> Result<String, String> {
    if matches!(key, "overlay" | "base") && !std::path::Path::new(value).is_absolute() {
        return Err(format!("{key} must be an absolute path"));
    }
    if matches!(key, "overlay" | "base" | "at") {
        if value.contains(['%', ';', '?', '&', '#', '\\']) {
            return Err(format!("invalid overlay parameter {key}"));
        }
        Ok(format!("{key}={value}"))
    } else {
        Ok(format!("{key}={}", percent_encode_query_value(value)))
    }
}

/// Normalize legacy `0.4.x` `sqlite://...?vfs=litebucket` URLs (which relied on `sqlx`'s
/// `SQLITE_OPEN_URI` query parsing) into canonical matrix `;prefix=...` URLs so `laravel-rust 0.3`
/// (`rusqlite`) + `"litebucket-router"` never silently drops `?vfs=litebucket` or query-string
/// LiteBucket knobs onto the local OS filesystem!
fn normalize_legacy_sqlite_vfs_url(url: &str) -> Result<Option<String>, String> {
    let trimmed = url.trim();
    if !trimmed.to_ascii_lowercase().contains("vfs=litebucket") {
        return Ok(None);
    }
    let after_scheme = if let Some(rest) = trimmed.strip_prefix("sqlite://") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("sqlite:") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("file://") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("file:") {
        rest
    } else {
        return Ok(None);
    };
    let after_file = after_scheme
        .strip_prefix("file://")
        .or_else(|| after_scheme.strip_prefix("file:"))
        .unwrap_or(after_scheme);
    let (path_and_matrix, raw_query) = match after_file.split_once('?') {
        Some((p, q)) => (p, Some(q.split('#').next().unwrap_or(q))),
        None => (after_file, None),
    };
    let (raw_path, raw_matrix) = match path_and_matrix.split_once(';') {
        Some((p, m)) => (p, Some(m)),
        None => (path_and_matrix, None),
    };

    let mut lb_params: Vec<(String, String)> = Vec::new();
    let mut sqlite_query_params: Vec<(String, String)> = Vec::new();
    let mut explicit_prefix: Option<String> = None;

    let mut push_param = |raw_k: &str, raw_v: &str, from_query: bool| {
        let k = raw_k.trim();
        let v = raw_v.trim();
        if k.is_empty() {
            return;
        }
        let lower = k.to_ascii_lowercase();
        if lower == "prefix" {
            if !v.is_empty() {
                explicit_prefix = Some(v.to_string());
            }
            return;
        }
        if matches!(
            lower.as_str(),
            "mode" | "cache" | "vfs" | "journal_mode" | "synchronous" | "busy_timeout" | "foreign_keys"
        ) {
            if from_query {
                if let Some(pos) = sqlite_query_params
                    .iter()
                    .position(|(ek, _)| ek.eq_ignore_ascii_case(k))
                {
                    sqlite_query_params.remove(pos);
                }
                sqlite_query_params.push((lower, v.to_string()));
            }
            return;
        }
        let canonical = match lower.as_str() {
            "sync_mode" => "sync".to_string(),
            other => other.to_string(),
        };
        if let Some(pos) = lb_params.iter().position(|(ek, _)| ek == &canonical) {
            lb_params.remove(pos);
        }
        lb_params.push((canonical, v.to_string()));
    };

    if let Some(m) = raw_matrix {
        for seg in m.split(';') {
            if seg.is_empty() {
                continue;
            }
            let (k, v) = seg.split_once('=').unwrap_or((seg, "1"));
            push_param(k, v, false);
        }
    }
    if let Some(q) = raw_query {
        for pair in q.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (k, v) = pair.split_once('=').unwrap_or((pair, "1"));
            push_param(k, v, true);
        }
    }

    if !sqlite_query_params
        .iter()
        .any(|(k, v)| k == "vfs" && v.eq_ignore_ascii_case("litebucket"))
    {
        return Ok(None);
    }

    let raw_prefix = explicit_prefix.unwrap_or_else(|| raw_path.to_string());
    let clean_prefix = validate_prefix_template(raw_prefix.trim_matches('/'))?;
    let mut matrix = vec![format!("prefix={}", percent_encode_query_value(&clean_prefix))];
    for (k, v) in lb_params {
        matrix.push(matrix_parameter(&k, &v)?);
    }
    if !sqlite_query_params.iter().any(|(k, _)| k == "mode") {
        sqlite_query_params.insert(0, ("mode".to_string(), "rwc".to_string()));
    }
    if !sqlite_query_params.iter().any(|(k, _)| k == "vfs") {
        sqlite_query_params.push(("vfs".to_string(), "litebucket".to_string()));
    }
    let query_str: Vec<String> = sqlite_query_params
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    let normalized = format!(
        "sqlite://{clean_prefix};{}?{}",
        matrix.join(";"),
        query_str.join("&")
    );
    if normalized == trimmed {
        Ok(None)
    } else {
        Ok(Some(normalized))
    }
}

/// Translate a `litebucket://<prefix>[?sync=strict&...]` URL into a `sqlx-sqlite`-compatible
/// LiteBucket RFC 3986 matrix URL (`sqlite://<prefix>;prefix=...;...?mode=rwc&vfs=litebucket`).
///
/// Returns `None` if `url` is not a valid `litebucket://` URL.
pub fn translate_litebucket_url(url: &str) -> Option<String> {
    try_translate_litebucket_url(url).ok().flatten()
}

fn default_prefix(cli_prefix: Option<String>) -> Result<String, String> {
    if let Some(prefix) = cli_prefix.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
        return Ok(prefix);
    }
    // An address for many databases names none. Then the next variable does.
    let named = std_env_non_empty("LITEBUCKET_PREFIX").or_else(|| std_env_non_empty("S3_PREFIX"));
    if let Some(url) = std_env_non_empty("DATABASE_URL")
        && !(named.is_some() && litebucket_vfs::is_for_many_databases(&url))
        && let Some(prefix) = litebucket_vfs::prefix_in_database_url(&url, std_env_non_empty("LITEBUCKET_PREFIX").as_deref()).map_err(litebucket_vfs::nothing_was_done)?
    {
        return Ok(prefix);
    }
    Ok(named.unwrap_or_else(|| "app/db".to_string()))
}

fn default_prefix_from_env(env: &Env, cli_prefix: Option<String>) -> String {
    cli_prefix
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            env_non_empty(env, "DATABASE_URL")
                .and_then(|u| {
                    try_translate_litebucket_url(&u)
                        .ok()
                        .flatten()
                        .and_then(|_| parse_litebucket_url_ci(&u).map(|(p, _)| p))
                })
        })
        .or_else(|| env_non_empty(env, "LITEBUCKET_PREFIX"))
        .or_else(|| env_non_empty(env, "S3_PREFIX"))
        .unwrap_or_else(|| "app/db".to_string())
}

fn parse_litebucket_url_ci(url: &str) -> Option<(String, Vec<(String, String)>)> {
    let trimmed = url.trim();
    if !is_litebucket_scheme(trimmed) {
        return None;
    }
    let normalized = format!("litebucket://{}", &trimmed[13..]);
    parse_litebucket_url(&normalized)
}

fn percent_encode_query_value(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/' | b'{' | b'}') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

fn validate_prefix_template(raw: &str) -> Result<String, String> {
    if raw.contains('\0')
        || raw.contains('\\')
        || raw.contains('?')
        || raw.contains('#')
        || raw.contains('&')
        || raw.contains(';')
        || raw.contains('%')
        || raw.chars().any(|c| {
            c.is_control()
                || !(c.is_ascii_alphanumeric()
                    || matches!(c, '/' | '-' | '_' | '.' | '{' | '}'))
        })
    {
        return Err(format!(
            "invalid LiteBucket prefix template {:?}: only [a-zA-Z0-9._/{{}}-] allowed (percent-encoding, query, matrix, and control characters are forbidden)",
            raw
        ));
    }
    let mut segments = Vec::new();
    for seg in raw.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return Err(format!(
                "invalid LiteBucket prefix template {:?}: '..' traversal is forbidden",
                raw
            ));
        }
        segments.push(seg);
    }
    if segments.is_empty() {
        return Err("LiteBucket prefix template cannot be empty".to_string());
    }
    Ok(segments.join("/"))
}

fn build_sqlx_litebucket_url(
    clean_prefix: &str,
    sync: Option<&str>,
    tenant_key_id: Option<&str>,
) -> String {
    let encoded_prefix = percent_encode_query_value(clean_prefix);
    // Embed only identity/mode overrides as RFC 3986 matrix parameters (`;k=v`) inside the path
    // so `sqlx-sqlite` (which strictly whitelists `?mode`, `?cache`, `?immutable`, `?vfs`) parses
    // the URL cleanly, while all tuning knobs (`sync`, `write_lease`, `refresh_ms`,
    // `ram_cache_mb`, `disk_cache_mb`, `disk_cache_persistent`, `warmup`, `hotlist`,
    // `compact_every`, `retain_txids`, `retain_hours`) resolve dynamically in
    // `open_dynamic_uri_state()` from `LITEBUCKET_*` env vars -> `DefaultVfsDefaults`
    // (configured via `LiteBucketBuilder`).
    let mut matrix = vec![format!("prefix={encoded_prefix}")];
    if let Some(s) = sync {
        matrix.push(format!("sync={s}"));
    }
    if let Some(tid) = tenant_key_id {
        matrix.push(format!("tenant_key_id={tid}"));
    }
    format!("sqlite://{clean_prefix};{}?mode=rwc&vfs=litebucket", matrix.join(";"))
}

/// Build a `sqlx-sqlite` / `laravel-rust`-compatible LiteBucket URL for a single database
/// (e.g. `"central/main"` or `"app/main"`). Tuning knobs (`sync`, `write_lease`, `refresh_ms`,
/// `ram_cache_mb`, `disk_cache_mb`, `warmup`, `hotlist`, `compact_every`, `retain_txids`,
/// `retain_hours`) resolve dynamically from `LITEBUCKET_*` env vars and [`LiteBucketBuilder`]
/// defaults.
pub fn database_url(prefix: &str) -> String {
    let clean = validate_prefix_template(prefix).expect("invalid LiteBucket prefix");
    build_sqlx_litebucket_url(&clean, None, None)
}

/// Build a `sqlx-sqlite` / `laravel-rust`-compatible LiteBucket URL using synchronous `SyncMode::Strict`
/// (`RPO = 0` on every commit — ideal for central auth/organization registries and billing ledgers).
pub fn database_url_strict(prefix: &str) -> String {
    let clean = validate_prefix_template(prefix).expect("invalid LiteBucket prefix");
    build_sqlx_litebucket_url(&clean, Some("strict"), None)
}

/// Build a drop-in LiteBucket SQLite URL template for `laravel-tenanted` (exact mirror of
/// Rails' `LiteBucket.tenanted_database_uri("tenants/%{tenant}/main")`).
///
/// - 100% compatible with `sqlx-sqlite 0.9+` (`?mode=rwc&vfs=litebucket` query string, with
///   LiteBucket options carried as RFC 3986 matrix parameters `;k=v`).
/// - Emits an explicit `prefix=<clean>` parameter so global `LITEBUCKET_PREFIX`/`S3_PREFIX`
///   can never override or alias a tenant database.
/// - Automatically enables per-tenant HKDF-SHA256 AES-256-GCM encryption (`tenant_key_id={tenant}`)
///   when `LITEBUCKET_ENCRYPTION_KEY` is set.
pub fn tenanted_database_url(prefix_template: &str) -> String {
    tenanted_database_url_with_opts(prefix_template, true)
}

/// Variant of [`tenanted_database_url`] allowing explicit toggle of per-tenant HKDF encryption.
///
/// # Panics
/// Panics if `prefix_template` is empty or contains forbidden characters (`..`, `?`, `#`, `&`, `;`, `\`).
pub fn tenanted_database_url_with_opts(prefix_template: &str, per_tenant_key: bool) -> String {
    let clean = validate_prefix_template(prefix_template)
        .expect("invalid LiteBucket prefix_template");
    build_sqlx_litebucket_url(&clean, None, per_tenant_key.then_some("{tenant}"))
}

/// Run a synchronous `BlockingS3Client` operation safely even when called from inside a Tokio
/// worker thread (where creating/dropping `reqwest::blocking::Client` inline would panic).
fn run_blocking_s3<T: Send + 'static>(
    f: impl FnOnce(Arc<dyn BlockingObjectStore>) -> Result<T, String> + Send + 'static,
) -> laravel::Result<T> {
    run_blocking_s3_with_bucket(move |store, _bucket| f(store))
}

fn run_blocking_s3_with_bucket<T: Send + 'static>(
    f: impl FnOnce(Arc<dyn BlockingObjectStore>, String) -> Result<T, String> + Send + 'static,
) -> laravel::Result<T> {
    let run = move || -> Result<T, String> {
        let s3_cfg = S3Config::from_env().map_err(|e| e.to_string())?;
        let bucket = s3_cfg.bucket.clone();
        let store: Arc<dyn BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        f(store, bucket)
    };
    if tokio::runtime::Handle::try_current().is_ok() {
        let handle = std::thread::Builder::new()
            .name("litebucket-s3-hook".into())
            .spawn(run)
            .map_err(|e| laravel::Error::msg(format!("failed spawning S3 hook thread: {e}")))?;
        match handle.join() {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(e)) => Err(laravel::Error::msg(e)),
            Err(_) => Err(laravel::Error::msg("litebucket S3 hook thread panicked")),
        }
    } else {
        run().map_err(laravel::Error::msg)
    }
}

fn render_tenant_prefix(template: &str, tenant_id: &str) -> Result<String, String> {
    let clean_tid = sanitize_tenant_id(tenant_id)?;
    let normalized_tpl = template.replace("%{tenant}", "{tenant}");
    let clean_tpl = validate_prefix_template(&normalized_tpl)?;
    Ok(clean_tpl.replace("{tenant}", &clean_tid))
}

/// Plug-and-play `laravel-tenanted` `check_exists` hook backed by S3/R2!
///
/// Checks whether any LTX or manifest objects exist under the tenant's prefix (e.g.
/// `"tenants/{tenant}/main"`) and stashes the discovered `ltx/` listing for a single-use
/// zero-RTT handoff into the immediately-following VFS `open()`. Ideal when paired with
/// `auto_create(false)`.
pub fn s3_tenant_exists(
    prefix_template: impl Into<String>,
) -> impl Fn(&str) -> laravel::Result<bool> + Send + Sync + 'static {
    let template = prefix_template.into();
    move |tenant_id: &str| {
        let prefix = render_tenant_prefix(&template, tenant_id).map_err(laravel::Error::msg)?;
        run_blocking_s3_with_bucket(move |store, bucket| {
            litebucket_vfs::s3_prefix_exists_and_prefetch(store.as_ref(), &bucket, &prefix)
                .map_err(|e| e.to_string())
        })
    }
}

/// Plug-and-play `laravel-tenanted` `discover_tenants` hook backed by S3/R2!
///
/// Scans `root_prefix` (e.g. `"tenants/"`) in S3/R2 and returns the sorted list of unique
/// tenant IDs (first path segment immediately beneath `root_prefix`).
pub fn s3_discover_tenants(
    root_prefix: impl Into<String>,
) -> impl Fn() -> laravel::Result<Vec<String>> + Send + Sync + 'static {
    let raw = root_prefix.into();
    let trimmed = raw.trim_matches('/');
    let root = if trimmed.is_empty() {
        String::new()
    } else {
        format!("{trimmed}/")
    };
    move || {
        let search = root.clone();
        run_blocking_s3(move |store| {
            let objs = store.list_prefix(&search).map_err(|e| e.to_string())?;
            let mut ids = BTreeSet::new();
            for obj in objs {
                if let Some(rest) = obj.key.strip_prefix(&search)
                    && let Some(seg) = rest.split('/').next()
                    && let Ok(clean) = sanitize_tenant_id(seg)
                {
                    ids.insert(clean);
                }
            }
            Ok(ids.into_iter().collect())
        })
    }
}

/// Plug-and-play `laravel-tenanted` `on_delete` hook backed by S3/R2!
///
/// Deletes every LTX, snapshot, manifest, and lease object under the deleted tenant's prefix.
/// Close the database in every process first: an app that still has it open can write all of
/// the old rows into the bucket again, without a message. Old versions that the bucket keeps, and copies, stay.
pub fn s3_shred_tenant(
    prefix_template: impl Into<String>,
) -> impl Fn(&str) -> laravel::Result<()> + Send + Sync + 'static {
    let template = prefix_template.into();
    move |tenant_id: &str| {
        let prefix = render_tenant_prefix(&template, tenant_id).map_err(laravel::Error::msg)?;
        run_blocking_s3(move |store| {
            let rep = litebucket_vfs::shred_prefix_with_store(store, &prefix)
                .map_err(|e| why_not_shredded(&prefix, e))?;
            if rep.remaining_objects > 0 {
                return Err(format!(
                    "failed to shred all objects under {prefix}: {} remaining",
                    rep.remaining_objects
                ));
            }
            Ok(())
        })
    }
}

#[cfg(feature = "tenanted")]
fn discovery_prefix_from_template(prefix_template: &str) -> String {
    let before = prefix_template
        .split("{tenant}")
        .next()
        .unwrap_or("")
        .trim_matches('/');
    if before.is_empty() {
        String::new()
    } else {
        format!("{before}/")
    }
}

#[cfg(feature = "tenanted")]
fn template_from_prefix(prefix: &str) -> String {
    let trimmed = prefix.trim().trim_matches('/');
    if trimmed.is_empty() {
        "{tenant}/main".to_string()
    } else {
        format!("{trimmed}/{{tenant}}/main")
    }
}

/// Extension trait adding 1-line LiteBucket storage wiring onto `laravel_tenanted::TenancyBuilder`.
///
/// Enabled by default via the `tenanted` Cargo feature (`use laravel_litebucket::prelude::*;`).
///
/// ```rust,ignore
/// use laravel_litebucket::prelude::*;
/// use laravel_tenanted::WithTenancy;
///
/// laravel::Application::configure()
///     .with_litebucket()
///     .with_tenancy_using(|t| {
///         t.litebucket()
///             .subdomain("example.com");
///     })
///     .with_routing(...)
///     .run();
/// ```
#[cfg(feature = "tenanted")]
pub trait LiteBucketTenancy {
    /// Store every tenant SQLite database on LiteBucket under `tenants/{tenant}/main`.
    ///
    /// Wires the `sqlx-sqlite`-compatible LiteBucket URL (with per-tenant HKDF `tenant_key_id`),
    /// `check_exists`, `discover_tenants`, and an `on_delete` hook that deletes the tenant's database ([`s3_shred_tenant`]).
    fn litebucket(&mut self) -> &mut Self;

    /// Store every tenant SQLite database on LiteBucket under `<prefix>/{tenant}/main`
    /// (e.g. `"orgs"` → `"orgs/{tenant}/main"`).
    fn litebucket_prefix(&mut self, prefix: &str) -> &mut Self;

    /// Store every tenant SQLite database on LiteBucket using an explicit prefix template
    /// containing `{tenant}` (e.g. `"apps/prod/{tenant}/db"`).
    fn litebucket_template(&mut self, prefix_template: &str) -> &mut Self;

    /// Wire LiteBucket Cloud VFS tenant storage (`tenants/{tenant}/main`) when
    /// `DATABASE_URL=litebucket://...` or `DB_CONNECTION=litebucket` ([`is_cloud_mode`]); otherwise
    /// leaves `laravel-tenanted`'s local SQLite storage untouched (dev, tests, or VPS Disk setups).
    fn litebucket_from_env(&mut self) -> &mut Self;

    /// Like [`Self::litebucket_from_env`], using a custom prefix (e.g. `"orgs"`).
    fn litebucket_prefix_from_env(&mut self, prefix: &str) -> &mut Self;
}

#[cfg(feature = "tenanted")]
impl LiteBucketTenancy for laravel_tenanted::TenancyBuilder {
    fn litebucket(&mut self) -> &mut Self {
        self.litebucket_template("tenants/{tenant}/main")
    }

    fn litebucket_prefix(&mut self, prefix: &str) -> &mut Self {
        let tpl = template_from_prefix(prefix);
        self.litebucket_template(&tpl)
    }

    fn litebucket_template(&mut self, prefix_template: &str) -> &mut Self {
        let discover_root = discovery_prefix_from_template(prefix_template);
        self.database(tenanted_database_url(prefix_template))
            .check_exists(s3_tenant_exists(prefix_template))
            .discover_tenants(s3_discover_tenants(discover_root))
            .on_delete(s3_shred_tenant(prefix_template))
    }

    fn litebucket_from_env(&mut self) -> &mut Self {
        if is_cloud_mode() {
            self.litebucket()
        } else {
            self
        }
    }

    fn litebucket_prefix_from_env(&mut self, prefix: &str) -> &mut Self {
        if is_cloud_mode() {
            self.litebucket_prefix(prefix)
        } else {
            self
        }
    }
}

/// Render Prometheus metrics (`text/plain; version=0.0.4`) for every open LiteBucket database
/// in this `laravel-rust` process — wire directly into a `GET /metrics` route in 1 line.
pub fn metrics_prometheus() -> String {
    all_open_dbs_prometheus_metrics()
}

/// Fast (~50 ns) lookup returning the private LAN URL of the peer replica currently holding
/// `write_lock.json`, or `None` if this replica owns the write lease locally.
pub fn write_owner_addr() -> Option<String> {
    current_write_owner_addr(None)
}

/// Scoped variant of [`write_owner_addr`] filtering to a specific database prefix.
pub fn write_owner_addr_for(prefix: Option<&str>) -> Option<String> {
    current_write_owner_addr(prefix)
}

type PinnedForwardClientCache =
    std::collections::HashMap<(String, Vec<std::net::SocketAddr>), reqwest::Client>;
type CachedColdStandbyClient = Option<(String, Arc<BlockingS3Client>)>;

static FORWARD_CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
static PINNED_FORWARD_CLIENTS: std::sync::OnceLock<std::sync::Mutex<PinnedForwardClientCache>> =
    std::sync::OnceLock::new();
static COLD_STANDBY_CLIENT: std::sync::OnceLock<std::sync::Mutex<CachedColdStandbyClient>> =
    std::sync::OnceLock::new();
static COLD_STANDBY_SEMAPHORE: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> =
    std::sync::OnceLock::new();

const MAX_CONCURRENT_COLD_STANDBY_WAITS: usize = 16;
const MAX_PINNED_CLIENT_CACHE_ENTRIES: usize = 64;
const TXID_COOKIE_TTL_SECS: u64 = 15;

fn build_forward_client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        // Never follow 3xx redirects server-side: prevents SSRF via app `Location` headers
        // AND preserves `Set-Cookie` / `Location` on Laravel/Inertia POST-Redirect-GET flows!
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(16)
        .connect_timeout(std::time::Duration::from_secs(3))
        .timeout(std::time::Duration::from_secs(30))
}

fn forward_http_client() -> &'static reqwest::Client {
    FORWARD_CLIENT.get_or_init(|| {
        build_forward_client_builder()
            .build()
            .expect("reqwest forward client")
    })
}

fn pinned_forward_http_client(
    host: &str,
    validated_addrs: &[std::net::SocketAddr],
) -> Result<reqwest::Client, &'static str> {
    let cache = PINNED_FORWARD_CLIENTS
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    let key = (host.to_string(), validated_addrs.to_vec());
    if let Ok(guard) = cache.lock()
        && let Some(existing) = guard.get(&key)
    {
        return Ok(existing.clone());
    }
    let client = build_forward_client_builder()
        .resolve_to_addrs(host, validated_addrs)
        .build()
        .map_err(|_| "failed to build pinned forward client")?;
    if let Ok(mut guard) = cache.lock() {
        if guard.len() >= MAX_PINNED_CLIENT_CACHE_ENTRIES {
            guard.clear();
        }
        guard.insert(key, client.clone());
    }
    Ok(client)
}

fn is_dev_defaults_enabled() -> bool {
    std_env_non_empty("LITEBUCKET_DEV_DEFAULTS")
        .and_then(|v| parse_optional_bool_str(&v))
        .unwrap_or(false)
}

fn is_blocked_peer_ipv4(v4: std::net::Ipv4Addr, allow_loopback: bool) -> bool {
    v4.octets()[0] == 0
        || (!allow_loopback && v4.is_loopback())
        || v4.is_link_local()
        || v4 == std::net::Ipv4Addr::new(100, 100, 100, 200)
        || v4.is_multicast()
        || v4.is_broadcast()
}

fn is_blocked_peer_ipv6(v6: std::net::Ipv6Addr, allow_loopback: bool) -> bool {
    let segs = v6.segments();
    if v6.is_unspecified()
        || (!allow_loopback && v6.is_loopback())
        || v6.is_multicast()
        || (segs[0] & 0xffc0) == 0xfe80
        || v6 == std::net::Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)
        // NAT64 well-known prefix 64:ff9b::/96
        || (segs[0] == 0x0064
            && segs[1] == 0xff9b
            && segs[2] == 0
            && segs[3] == 0
            && segs[4] == 0
            && segs[5] == 0)
        // SIIT IPv4-mapped ::ffff:0:0/96
        || v6.to_ipv4_mapped().is_some()
        // SIIT IPv4-translated ::ffff:0:0:0/96
        || (segs[0] == 0
            && segs[1] == 0
            && segs[2] == 0
            && segs[3] == 0
            && segs[4] == 0xffff
            && segs[5] == 0)
    {
        return true;
    }
    #[allow(deprecated)]
    if !v6.is_loopback()
        && let Some(v4) = v6.to_ipv4()
        && is_blocked_peer_ipv4(v4, allow_loopback)
    {
        return true;
    }
    false
}

fn is_blocked_peer_ip(ip: std::net::IpAddr, allow_loopback: bool) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => is_blocked_peer_ipv4(v4, allow_loopback),
        std::net::IpAddr::V6(v6) => is_blocked_peer_ipv6(v6, allow_loopback),
    }
}

fn validate_peer_base_url_inner(
    raw: &str,
    allow_loopback_in_tests: bool,
) -> Result<(reqwest::Url, bool), &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err("invalid peer URL");
    }
    let (scheme, rest) = if let Some(r) = trimmed.strip_prefix("http://") {
        ("http", r)
    } else if let Some(r) = trimmed.strip_prefix("https://") {
        ("https", r)
    } else if trimmed.len() >= 8 && trimmed[..8].eq_ignore_ascii_case("https://") {
        ("https", &trimmed[8..])
    } else if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("http://") {
        ("http", &trimmed[7..])
    } else {
        return Err("peer URL must use http or https scheme");
    };
    if rest.contains('?') || rest.contains('#') || rest.contains('\\') {
        return Err("peer URL must not contain query, fragment, or backslash");
    }
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if !path.is_empty() && path != "/" {
        return Err("peer URL must not contain a non-empty path");
    }
    if authority.is_empty() || authority.contains('@') {
        return Err("peer URL must not contain userinfo or empty host");
    }

    let (raw_host, port_opt, bracketed) = if let Some(after_open) = authority.strip_prefix('[') {
        let close = after_open
            .find(']')
            .ok_or("malformed IPv6 host in peer URL")?;
        let ipv6_str = &after_open[..close];
        let tail = &after_open[close + 1..];
        let port = if tail.is_empty() {
            None
        } else if let Some(p_str) = tail.strip_prefix(':') {
            let p: u16 = p_str.parse().map_err(|_| "invalid port in peer URL")?;
            if p == 0 {
                return Err("peer URL port must be non-zero");
            }
            Some(p)
        } else {
            return Err("invalid IPv6 authority in peer URL");
        };
        (ipv6_str, port, true)
    } else if let Some((h, p_str)) = authority.rsplit_once(':') {
        if h.contains(':') {
            return Err("unbracketed IPv6 host in peer URL");
        }
        let p: u16 = p_str.parse().map_err(|_| "invalid port in peer URL")?;
        if p == 0 {
            return Err("peer URL port must be non-zero");
        }
        (h, Some(p), false)
    } else {
        (authority, None, false)
    };

    if raw_host.is_empty() {
        return Err("peer URL missing host");
    }
    let host_lc = raw_host.trim_end_matches('.').to_ascii_lowercase();
    if host_lc.is_empty() {
        return Err("peer URL missing host");
    }
    if matches!(
        host_lc.as_str(),
        "169.254.169.254"
            | "169.254.170.2"
            | "metadata.google.internal"
            | "metadata.goog"
            | "metadata"
            | "instance-data"
            | "100.100.100.200"
            | "fd00:ec2::254"
    ) {
        return Err("peer URL targets blocked metadata host");
    }

    let formatted_host = if bracketed {
        format!("[{host_lc}]")
    } else {
        host_lc.clone()
    };
    let origin = match port_opt {
        Some(p) => format!("{scheme}://{formatted_host}:{p}"),
        None => format!("{scheme}://{formatted_host}"),
    };

    let mut explicitly_allowed = false;
    if let Ok(allow) = std::env::var("LITEBUCKET_ALLOWED_PEERS") {
        let entries: Vec<&str> = allow
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if !entries.is_empty() {
            let host_port = match port_opt {
                Some(p) => format!("{formatted_host}:{p}"),
                None => formatted_host.clone(),
            };
            let plain_host_port = match port_opt {
                Some(p) => format!("{host_lc}:{p}"),
                None => host_lc.clone(),
            };
            let matched = entries.iter().any(|e| {
                let elc = e.trim_end_matches('/').to_ascii_lowercase();
                elc == host_lc
                    || elc == formatted_host
                    || elc == host_port
                    || elc == plain_host_port
                    || elc == origin
            });
            if !matched {
                return Err("peer URL host is not in LITEBUCKET_ALLOWED_PEERS");
            }
            explicitly_allowed = true;
        }
    }

    let allow_loopback =
        explicitly_allowed || is_dev_defaults_enabled() || allow_loopback_in_tests;

    if bracketed {
        let v6: std::net::Ipv6Addr = host_lc
            .parse()
            .map_err(|_| "invalid IPv6 literal in peer URL")?;
        if is_blocked_peer_ipv6(v6, allow_loopback) {
            return Err("peer URL targets blocked IPv6 address");
        }
    } else if let Ok(v4) = host_lc.parse::<std::net::Ipv4Addr>() {
        if is_blocked_peer_ipv4(v4, allow_loopback) {
            return Err("peer URL targets blocked IPv4 address");
        }
    } else {
        let last_label = host_lc.rsplit('.').next().unwrap_or("");
        let looks_numeric_ip = !last_label.is_empty()
            && (last_label.bytes().all(|b| b.is_ascii_digit())
                || (last_label.starts_with("0x")
                    && last_label.len() > 2
                    && last_label[2..].bytes().all(|b| b.is_ascii_hexdigit())));
        if looks_numeric_ip {
            return Err("peer URL uses disallowed numeric/obfuscated IP host");
        }
        if !host_lc
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
        {
            return Err("peer URL contains invalid hostname characters");
        }
        if !allow_loopback && (host_lc == "localhost" || host_lc.ends_with(".localhost")) {
            return Err("peer URL targets blocked loopback host");
        }
    }

    let url = reqwest::Url::parse(&origin).map_err(|_| "invalid peer URL")?;
    Ok((url, allow_loopback))
}

#[cfg(test)]
fn validate_peer_base_url(raw: &str) -> Result<reqwest::Url, &'static str> {
    validate_peer_base_url_inner(raw, cfg!(test)).map(|(u, _)| u)
}

async fn resolve_and_validate_peer_addrs(
    host: &str,
    port: u16,
    allow_loopback: bool,
) -> Result<Vec<std::net::SocketAddr>, &'static str> {
    let bare_host = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare_host.parse::<std::net::IpAddr>() {
        if is_blocked_peer_ip(ip, allow_loopback) {
            return Err("peer URL resolves to blocked IP address");
        }
        return Ok(vec![std::net::SocketAddr::new(ip, port)]);
    }
    let resolved: Vec<std::net::SocketAddr> = tokio::net::lookup_host((bare_host, port))
        .await
        .map_err(|_| "peer DNS resolution failed")?
        .collect();
    if resolved.is_empty() {
        return Err("peer DNS returned no addresses");
    }
    for addr in &resolved {
        if is_blocked_peer_ip(addr.ip(), allow_loopback) {
            return Err("peer DNS resolved to blocked IP address");
        }
    }
    Ok(resolved)
}

fn base_cluster_secret() -> Option<String> {
    for key in [
        "LITEBUCKET_FORWARD_SECRET",
        "APP_KEY",
        "LITEBUCKET_ENCRYPTION_KEY",
        "LITEBUCKET_SECRET_ACCESS_KEY",
        "S3_SECRET_ACCESS_KEY",
        "LITESTREAM_SECRET_ACCESS_KEY",
        "FILESYSTEM_SECRET_ACCESS_KEY",
        "AWS_SECRET_ACCESS_KEY",
    ] {
        if let Some(trimmed) = std_env_non_empty(key) {
            return Some(trimmed);
        }
    }
    // Fall back to resolved S3 config secret (e.g. `LARAVEL_CLOUD_DISK_CONFIG` JSON credentials).
    S3Config::from_env()
        .ok()
        .map(|c| c.secret_key.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn forward_loop_token() -> Option<String> {
    let secret = base_cluster_secret()?;
    let mac = litebucket_cas::sigv4::hmac_sha256_hex(
        secret.as_bytes(),
        b"litebucket-forward-header-v1",
    );
    Some(mac[..32].to_string())
}

fn txid_cookie_key() -> Option<String> {
    let secret = base_cluster_secret()?;
    Some(litebucket_cas::sigv4::hmac_sha256_hex(
        secret.as_bytes(),
        b"litebucket-txid-cookie-key-v1",
    ))
}

fn horizontal_mode_enabled() -> bool {
    std::env::var("LITEBUCKET_ADVERTISE_ADDR")
        .map(|v| !v.trim().is_empty())
        .unwrap_or(false)
}

fn is_safe_cookie_prefix(p: &str) -> bool {
    !p.is_empty()
        && p.len() <= 192
        && p.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-'))
        && !p
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
}

fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn txid_cookie_sig(key: &str, txid: u64, exp: u64, prefix: Option<&str>) -> String {
    let msg = match prefix {
        Some(p) if !p.is_empty() => format!("lb-txid-v2:{txid}:{exp}@{p}"),
        _ => format!("lb-txid-v2:{txid}:{exp}"),
    };
    let mac = litebucket_cas::sigv4::hmac_sha256_hex(key.as_bytes(), msg.as_bytes());
    mac[..32].to_string()
}

fn allow_unsigned_cluster_tokens() -> bool {
    if is_dev_defaults_enabled() {
        return true;
    }
    std::env::var("APP_ENV")
        .ok()
        .map(|v| v.trim().to_ascii_lowercase())
        .is_some_and(|env| matches!(env.as_str(), "local" | "testing" | "dev" | "development"))
}

fn forwarded_header_is_https(header_val: &str) -> bool {
    let first_hop = header_val.split(',').next().unwrap_or("");
    for param in first_hop.split(';') {
        if let Some((k, v)) = param.split_once('=')
            && k.trim().eq_ignore_ascii_case("proto")
        {
            let cleaned = v.trim().trim_matches('"');
            return cleaned.eq_ignore_ascii_case("https");
        }
    }
    false
}

fn should_set_secure_cookie_from_headers(
    headers: &laravel::http::HeaderMap,
    uri_scheme: Option<&str>,
) -> bool {
    if let Some(explicit) = std_env_non_empty("SESSION_SECURE_COOKIE")
        .and_then(|v| parse_optional_bool_str(&v))
    {
        return explicit;
    }
    if uri_scheme.is_some_and(|s| s.eq_ignore_ascii_case("https")) {
        return true;
    }
    if headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .next()
                .is_some_and(|first| first.trim().eq_ignore_ascii_case("https"))
        })
    {
        return true;
    }
    if headers
        .get("x-forwarded-ssl")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("on"))
    {
        return true;
    }
    if headers
        .get("forwarded")
        .and_then(|v| v.to_str().ok())
        .is_some_and(forwarded_header_is_https)
    {
        return true;
    }
    std_env_non_empty("APP_URL")
        .is_some_and(|v| v.to_ascii_lowercase().starts_with("https://"))
}

#[cfg(test)]
fn build_txid_set_cookie(txid: u64, prefix: Option<&str>, key: Option<&str>) -> String {
    build_txid_set_cookie_at(txid, prefix, key, false, unix_now_secs())
}

fn build_txid_set_cookie_with_secure(
    txid: u64,
    prefix: Option<&str>,
    key: Option<&str>,
    secure: bool,
) -> String {
    build_txid_set_cookie_at(txid, prefix, key, secure, unix_now_secs())
}

fn build_txid_set_cookie_at(
    txid: u64,
    prefix: Option<&str>,
    key: Option<&str>,
    secure: bool,
    now_secs: u64,
) -> String {
    let exp = now_secs.saturating_add(TXID_COOKIE_TTL_SECS);
    let clean_prefix = prefix
        .map(|p| p.trim_matches('/'))
        .filter(|p| is_safe_cookie_prefix(p));
    let val = match (key, clean_prefix) {
        (Some(k), Some(p)) => format!("{txid}.{exp}.{}@{p}", txid_cookie_sig(k, txid, exp, Some(p))),
        (Some(k), None) => format!("{txid}.{exp}.{}", txid_cookie_sig(k, txid, exp, None)),
        (None, Some(p)) => format!("{txid}.{exp}@{p}"),
        (None, None) => format!("{txid}.{exp}"),
    };
    if secure {
        format!("_lb_txid={val}; Path=/; Max-Age=10; HttpOnly; SameSite=Lax; Secure")
    } else {
        format!("_lb_txid={val}; Path=/; Max-Age=10; HttpOnly; SameSite=Lax")
    }
}

fn parse_txid_cookie(cookie_header: &str, key: Option<&str>) -> Option<(u64, Option<String>)> {
    parse_txid_cookie_at(cookie_header, key, unix_now_secs())
}

fn parse_txid_cookie_at(
    cookie_header: &str,
    key: Option<&str>,
    now_secs: u64,
) -> Option<(u64, Option<String>)> {
    for part in cookie_header.split(';') {
        let trimmed = part.trim();
        let Some(raw) = trimmed.strip_prefix("_lb_txid=") else {
            continue;
        };
        let (head, prefix_opt) = match raw.split_once('@') {
            Some((h, p)) => {
                let clean = p.trim_matches('/');
                if !is_safe_cookie_prefix(clean) {
                    continue;
                }
                (h, Some(clean.to_string()))
            }
            None => (raw, None),
        };
        let mut fields = head.split('.');
        let Some(txid) = fields.next().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        let Some(exp) = fields.next().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        let sig_opt = fields.next();
        if fields.next().is_some() {
            continue;
        }
        if txid == 0 || exp == 0 || now_secs > exp {
            continue;
        }
        if let Some(k) = key {
            let Some(sig) = sig_opt else {
                continue;
            };
            let expected = txid_cookie_sig(k, txid, exp, prefix_opt.as_deref());
            if !ct_eq_str(sig, &expected) {
                continue;
            }
        } else if exp > now_secs.saturating_add(TXID_COOKIE_TTL_SECS + 5) {
            continue;
        }
        return Some((txid, prefix_opt));
    }
    None
}

fn append_txid_cookie_header(
    headers: &mut laravel::http::HeaderMap,
    txid: u64,
    prefix: Option<&str>,
    secure: bool,
) {
    if txid == 0 {
        return;
    }
    let key = txid_cookie_key();
    if key.is_none() && !allow_unsigned_cluster_tokens() {
        // Fail closed unless an explicit dev/test opt-in is configured.
        return;
    }
    let cookie = build_txid_set_cookie_with_secure(txid, prefix, key.as_deref(), secure);
    if let Ok(hv) = laravel::http::HeaderValue::from_str(&cookie) {
        headers.append(laravel::http::header::SET_COOKIE, hv);
    }
}

fn cached_cold_standby_s3_client(s3_cfg: &S3Config) -> Option<Arc<BlockingS3Client>> {
    let cache_key = format!(
        "{}|{}|{}|{}",
        s3_cfg.endpoint, s3_cfg.bucket, s3_cfg.region, s3_cfg.access_key
    );
    let slot = COLD_STANDBY_CLIENT.get_or_init(|| std::sync::Mutex::new(None));
    if let Ok(guard) = slot.lock()
        && let Some((k, client)) = guard.as_ref()
        && k == &cache_key
    {
        return Some(Arc::clone(client));
    }
    let client = Arc::new(BlockingS3Client::new(s3_cfg.clone()).ok()?);
    if let Ok(mut guard) = slot.lock() {
        *guard = Some((cache_key, Arc::clone(&client)));
    }
    Some(client)
}

fn parse_ltx_txid_from_key(key: &str) -> Option<u64> {
    let fname = key.rsplit('/').next()?;
    let stem = fname.strip_suffix(".ltx")?;
    if !stem.contains('-') {
        return u64::from_str_radix(stem, 16).ok();
    }
    let mut best: Option<u64> = None;
    for part in stem.split('-') {
        if part.len() == 16
            && part.bytes().all(|b| b.is_ascii_hexdigit())
            && let Ok(tx) = u64::from_str_radix(part, 16)
        {
            best = Some(best.map_or(tx, |prev| prev.max(tx)));
        }
    }
    best
}

fn discover_remote_head_txid_with_store(
    store: &dyn BlockingObjectStore,
    prefix: &str,
) -> Result<u64, litebucket_cas::S3Error> {
    let clean = prefix.trim_matches('/');
    if !is_safe_cookie_prefix(clean) {
        return Ok(0);
    }
    let ps = format!("{clean}/");
    let mut head_txid: u64 = 0;
    let mut start_after: Option<String> = None;
    match store.get_object(&format!("{ps}manifest.json")) {
        Ok(obj) => {
            if let Ok(m) = serde_json::from_slice::<litebucket_vfs::SnapshotManifest>(&obj.body) {
                head_txid = m.snapshot_txid;
                if m.snapshot_txid > 0 {
                    start_after = Some(format!("{ps}ltx/{:016x}.ltx", m.snapshot_txid));
                }
            }
        }
        Err(litebucket_cas::S3Error::NotFound(_)) => {}
        Err(e) => return Err(e),
    }
    let folder = format!("{ps}ltx/");
    for obj in store.list_prefix_after(&folder, start_after.as_deref())? {
        // Not the commits of a database below it, such as `a/ltx/b`.
        if !obj.key[folder.len()..].contains('/')
            && let Some(tx) = parse_ltx_txid_from_key(&obj.key)
        {
            head_txid = head_txid.max(tx);
        }
    }
    Ok(head_txid)
}

fn wait_cold_standby_for_txid_with_store(
    store: &dyn BlockingObjectStore,
    bucket: &str,
    prefix: &str,
    target_txid: u64,
    max_wait_ms: u64,
) -> u32 {
    const BACKOFF_MS: [u64; 3] = [50, 150, 300];
    let deadline =
        std::time::Instant::now() + std::time::Duration::from_millis(max_wait_ms.min(2000));
    let mut polls = 0u32;
    for (attempt, &delay_ms) in BACKOFF_MS.iter().enumerate() {
        if let Some(eff) = effective_txid_for_prefix(Some(prefix)) {
            if eff < target_txid {
                let rem = deadline
                    .saturating_duration_since(std::time::Instant::now())
                    .as_millis() as u64;
                let _ = catch_up_to_txid(Some(prefix), target_txid, rem);
            }
            return polls;
        }
        polls += 1;
        match discover_remote_head_txid_with_store(store, prefix) {
            Ok(head_txid) if head_txid >= target_txid => {
                // Stash manifest + ltx listing for zero-RTT open by the handler.
                let _ = litebucket_vfs::s3_prefix_exists_and_prefetch(store, bucket, prefix);
                return polls;
            }
            Ok(_) => {}
            Err(_) => return polls,
        }
        if attempt + 1 >= BACKOFF_MS.len() {
            return polls;
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            return polls;
        }
        let sleep_for = (deadline - now).min(std::time::Duration::from_millis(delay_ms));
        std::thread::sleep(sleep_for);
    }
    polls
}

fn wait_cold_standby_for_txid(prefix: &str, target_txid: u64, max_wait_ms: u64) {
    let Ok(s3_cfg) = S3Config::from_env() else {
        return;
    };
    let bucket = s3_cfg.bucket.clone();
    let Some(client) = cached_cold_standby_s3_client(&s3_cfg) else {
        return;
    };
    let _ = wait_cold_standby_for_txid_with_store(
        client.as_ref(),
        &bucket,
        prefix,
        target_txid,
        max_wait_ms,
    );
}

fn prefixes_match_exact(active_prefix: Option<&str>, cookie_prefix: Option<&str>) -> bool {
    let norm_active = active_prefix
        .map(|p| p.trim_matches('/'))
        .filter(|p| !p.is_empty());
    let norm_cookie = cookie_prefix
        .map(|p| p.trim_matches('/'))
        .filter(|p| !p.is_empty());
    norm_active == norm_cookie
}

async fn maybe_catch_up_from_txid_cookies<'a>(
    cookie_headers: impl Iterator<Item = &'a str>,
    active_prefix: Option<&str>,
) {
    if !horizontal_mode_enabled() {
        return;
    }
    let key = txid_cookie_key();
    if key.is_none() && !allow_unsigned_cluster_tokens() {
        // Fail closed unless an explicit dev/test opt-in is configured.
        return;
    }
    let mut parsed: Option<(u64, Option<String>)> = None;
    for raw_cookie in cookie_headers {
        if let Some(hit) = parse_txid_cookie(raw_cookie, key.as_deref())
            && prefixes_match_exact(active_prefix, hit.1.as_deref())
        {
            parsed = Some(hit);
            break;
        }
    }
    let Some((target_txid, cookie_prefix)) = parsed else {
        return;
    };
    let lookup_prefix: Option<String> = active_prefix.map(|s| s.to_string()).or(cookie_prefix);
    // ~50 ns RAM fast path: skip spawn_blocking & S3 entirely when already caught up!
    match effective_txid_for_prefix(lookup_prefix.as_deref()) {
        Some(eff) if eff >= target_txid => {}
        Some(_) => {
            let _ = tokio::task::spawn_blocking(move || {
                catch_up_to_txid(lookup_prefix.as_deref(), target_txid, 500)
            })
            .await;
        }
        None if target_txid > 0 => {
            // Cold standby: DB is not open locally yet — wait briefly for Primary's batched flush
            // to land in S3 so the handler's cold open observes at least `target_txid`.
            let cold_prefix = lookup_prefix
                .or_else(|| default_prefix(None).ok().filter(|_| is_cloud_mode()))
                .filter(|p| is_safe_cookie_prefix(p.trim_matches('/')));
            if let Some(p) = cold_prefix {
                let sem = COLD_STANDBY_SEMAPHORE
                    .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_COLD_STANDBY_WAITS)));
                let Ok(permit) = Arc::clone(sem).try_acquire_owned() else {
                    return;
                };
                let _ = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    wait_cold_standby_for_txid(&p, target_txid, 500);
                })
                .await;
            }
        }
        None => {}
    }
}

fn ct_eq_str(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn is_valid_forwarded_header(val: Option<&str>) -> bool {
    let Some(v) = val else {
        return false;
    };
    match forward_loop_token() {
        Some(expected) => ct_eq_str(v.trim(), &expected),
        // Fail closed whenever no cluster secret is configured unless explicit dev/test opt-in.
        None if allow_unsigned_cluster_tokens() => v.trim() == "1",
        None => false,
    }
}

fn forward_max_body_bytes() -> usize {
    std::env::var("LITEBUCKET_FORWARD_MAX_BODY_BYTES")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(8 * 1024 * 1024)
}

fn is_mutating_method(m: &laravel::http::Method) -> bool {
    matches!(
        *m,
        laravel::http::Method::POST
            | laravel::http::Method::PUT
            | laravel::http::Method::PATCH
            | laravel::http::Method::DELETE
    )
}

fn is_hop_by_hop_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
    )
}

/// Internal helper returning `Err(original_req)` ONLY when connecting to the peer failed before
/// sending the request (`e.is_connect()`), allowing callers to fall back to local execution and
/// claim an expired write lease seamlessly during primary pod SIGKILL/restart (zero 502s!).
async fn try_forward_to_write_owner(
    req: laravel::axum::extract::Request,
    owner_base_url: &str,
) -> Result<(laravel::axum::response::Response, Option<u64>), Box<laravel::axum::extract::Request>> {
    use laravel::axum::body::Body;
    use laravel::axum::response::IntoResponse;
    use laravel::http::{HeaderValue, StatusCode};

    let (base_url, allow_loopback) = match validate_peer_base_url_inner(owner_base_url, cfg!(test))
    {
        Ok(v) => v,
        Err(_) => {
            return Ok((
                (
                    StatusCode::BAD_GATEWAY,
                    "litebucket write-forwarding rejected invalid peer address",
                )
                    .into_response(),
                None,
            ));
        }
    };

    let Some(peer_host) = base_url.host_str() else {
        return Ok((
            (
                StatusCode::BAD_GATEWAY,
                "litebucket write-forwarding rejected invalid peer address",
            )
                .into_response(),
            None,
        ));
    };
    let peer_port = base_url.port_or_known_default().unwrap_or(80);
    let validated_addrs =
        match resolve_and_validate_peer_addrs(peer_host, peer_port, allow_loopback).await {
            Ok(addrs) => addrs,
            Err("peer DNS resolution failed" | "peer DNS returned no addresses") => {
                // Scaled-down / recycled pod DNS NXDOMAIN: fall back to local execution and let
                // `WriteForwardingMiddleware` invalidate the cached write owner!
                return Err(Box::new(req));
            }
            Err(_) => {
                return Ok((
                    (
                        StatusCode::BAD_GATEWAY,
                        "litebucket write-forwarding rejected invalid peer address",
                    )
                        .into_response(),
                    None,
                ));
            }
        };

    let (parts, body) = req.into_parts();
    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    if !path_and_query.starts_with('/') || path_and_query.starts_with("//") {
        return Ok((
            (StatusCode::BAD_REQUEST, "invalid request path").into_response(),
            None,
        ));
    }
    let normalized_base = base_url.as_str().trim_end_matches('/');
    let target_str = format!("{normalized_base}{path_and_query}");
    let target_url = match reqwest::Url::parse(&target_str) {
        Ok(u)
            if u.scheme() == base_url.scheme()
                && u.host_str() == base_url.host_str()
                && u.port_or_known_default() == base_url.port_or_known_default() =>
        {
            u
        }
        _ => {
            return Ok((
                (StatusCode::BAD_REQUEST, "invalid forwarded target URL").into_response(),
                None,
            ));
        }
    };

    let body_bytes = match laravel::axum::body::to_bytes(body, forward_max_body_bytes()).await {
        Ok(b) => b,
        Err(_) => {
            return Ok((
                (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "request body exceeds litebucket forward limit",
                )
                    .into_response(),
                None,
            ));
        }
    };
    // Something in front of us has read it. The other server would save an empty form.
    let length = parts.headers.get(laravel::http::header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.trim().parse::<usize>().ok());
    if length.is_some_and(|length| body_bytes.len() < length) {
        return Ok((
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "litebucket couldn't forward this request: its body was read before",
            )
                .into_response(),
            None,
        ));
    }

    let method = match reqwest::Method::from_bytes(parts.method.as_str().as_bytes()) {
        Ok(m) => m,
        Err(_) => return Ok((StatusCode::METHOD_NOT_ALLOWED.into_response(), None)),
    };

    let bare_host = peer_host.trim_start_matches('[').trim_end_matches(']');
    let pinned_client;
    let client_ref: &reqwest::Client = if bare_host.parse::<std::net::IpAddr>().is_ok() {
        forward_http_client()
    } else {
        match pinned_forward_http_client(bare_host, &validated_addrs) {
            Ok(c) => {
                pinned_client = c;
                &pinned_client
            }
            Err(_) => {
                return Ok((
                    (
                        StatusCode::BAD_GATEWAY,
                        "litebucket write-forwarding to primary failed",
                    )
                        .into_response(),
                    None,
                ));
            }
        }
    };

    let mut out = client_ref.request(method, target_url);
    let has_host_header = parts.headers.contains_key(laravel::http::header::HOST);
    for (k, v) in &parts.headers {
        let name = k.as_str();
        // Strip ONLY static RFC 9110 hop-by-hop headers (never honor untrusted client `Connection`
        // lists to strip proxy-injected headers like `X-Forwarded-For`, `X-Real-IP`, or `Host`!).
        if is_hop_by_hop_header(name)
            || name.eq_ignore_ascii_case("content-length")
            || name.eq_ignore_ascii_case("x-litebucket-forwarded")
            || name.eq_ignore_ascii_case("x-litebucket-peer")
        {
            continue;
        }
        if let Ok(val) = v.to_str() {
            out = out.header(name, val);
        }
    }
    if !has_host_header
        && let Some(authority) = parts.uri.authority()
    {
        out = out.header("host", authority.as_str());
    }
    let Some(fwd_val) = forward_loop_token()
        .or_else(|| allow_unsigned_cluster_tokens().then(|| "1".to_string()))
    else {
        // Never send unsigned `"1"` in non-dev mode (the peer would reject it and loop);
        // fall back cleanly to local execution instead.
        return Err(Box::new(laravel::axum::extract::Request::from_parts(
            parts,
            Body::from(body_bytes),
        )));
    };
    out = out.header("x-litebucket-forwarded", fwd_val);
    if let Some(my_addr) = std_env_non_empty("LITEBUCKET_ADVERTISE_ADDR")
        && let Some(signed_peer) = sign_standby_peer_header(&my_addr)
    {
        out = out.header("x-litebucket-peer", signed_peer);
    }
    if !body_bytes.is_empty() {
        out = out.body(body_bytes.clone());
    }

    match out.send().await {
        Ok(mut resp) => {
            let status = StatusCode::from_u16(resp.status().as_u16())
                .unwrap_or(StatusCode::BAD_GATEWAY);
            let upstream_txid = resp
                .headers()
                .get("x-litebucket-txid")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok());
            let mut builder = laravel::axum::response::Response::builder().status(status);
            for (k, v) in resp.headers() {
                let name = k.as_str();
                if is_hop_by_hop_header(name)
                    || name.eq_ignore_ascii_case("content-length")
                    || name.eq_ignore_ascii_case("x-litebucket-txid")
                {
                    continue;
                }
                if let Ok(hv) = HeaderValue::from_bytes(v.as_bytes()) {
                    builder = builder.header(name, hv);
                }
            }
            // Signal forwarding occurred without leaking internal peer pod IP/URL to public clients.
            builder = builder.header("x-litebucket-forwarded", HeaderValue::from_static("1"));
            const MAX_FORWARD_RESP_BYTES: usize = 64 * 1024 * 1024;
            if resp
                .content_length()
                .is_some_and(|cl| cl as usize > MAX_FORWARD_RESP_BYTES)
            {
                return Ok((
                    (
                        StatusCode::BAD_GATEWAY,
                        "litebucket upstream write-owner response too large",
                    )
                        .into_response(),
                    None,
                ));
            }
            let mut resp_buf: Vec<u8> = Vec::new();
            loop {
                match resp.chunk().await {
                    Ok(Some(chunk)) => {
                        if resp_buf.len().saturating_add(chunk.len()) > MAX_FORWARD_RESP_BYTES {
                            return Ok((
                                (
                                    StatusCode::BAD_GATEWAY,
                                    "litebucket upstream write-owner response too large",
                                )
                                    .into_response(),
                                None,
                            ));
                        }
                        resp_buf.extend_from_slice(&chunk);
                    }
                    Ok(None) => break,
                    Err(_) => {
                        return Ok((
                            (
                                StatusCode::BAD_GATEWAY,
                                "litebucket upstream write-owner body read failed",
                            )
                                .into_response(),
                            None,
                        ));
                    }
                }
            }
            let bytes = resp_buf;
            Ok((
                builder
                    .body(Body::from(bytes))
                    .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response()),
                upstream_txid,
            ))
        }
        Err(e) if e.is_connect() => Err(Box::new(laravel::axum::extract::Request::from_parts(
            parts,
            Body::from(body_bytes),
        ))),
        Err(e) => Ok((
            (
                if e.is_timeout() { StatusCode::GATEWAY_TIMEOUT } else { StatusCode::BAD_GATEWAY },
                "The server that writes gave no answer. This may have been done or not, so look before you send it again.",
            )
                .into_response(),
            None,
        )),
    }
}

/// Forward an incoming Axum request over private LAN to the replica currently holding
/// `write_lock.json`, tagging `X-LiteBucket-Forwarded` to prevent forwarding loops.
pub async fn forward_to_write_owner(
    req: laravel::axum::extract::Request,
    owner_base_url: &str,
) -> laravel::axum::response::Response {
    use laravel::axum::response::IntoResponse;
    use laravel::http::StatusCode;
    match try_forward_to_write_owner(req, owner_base_url).await {
        Ok((resp, _)) => resp,
        Err(_) => (
            StatusCode::BAD_GATEWAY,
            "litebucket write-forwarding to primary failed",
        )
            .into_response(),
    }
}

/// First-class `laravel::http::Middleware` for zero-config multi-replica horizontal scaling!
///
/// Auto-registered globally by [`LiteBucketServiceProvider`] whenever `LITEBUCKET_ADVERTISE_ADDR`
/// is set (and can also be registered manually via `middleware.prepend(WriteForwardingMiddleware::default())`).
/// - `GET` / `HEAD` / `OPTIONS` always run locally at L1 RAM speed (< 1 ms).
/// - `POST` / `PUT` / `PATCH` / `DELETE` check `write_owner_addr_for(prefix)` (~50 ns in-memory)
///   and transparently forward to the peer holding `write_lock.json` over private LAN with
///   `X-LiteBucket-Forwarded: 1` loop protection.
#[cfg(feature = "tenanted")]
fn percent_decode_simple(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            )
        {
            out.push(((hi << 4) | lo) as u8);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(feature = "tenanted")]
fn extract_prefix_from_sqlite_url(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("sqlite://")
        .or_else(|| url.strip_prefix("sqlite:"))
        .or_else(|| url.strip_prefix("file:"))
        .unwrap_or(url);
    let before_query = rest.split('?').next().unwrap_or(rest);
    let mut parts = before_query.split(';');
    let base_path = parts.next().unwrap_or("");
    for seg in parts {
        if let Some(val) = seg.strip_prefix("prefix=") {
            let decoded = percent_decode_simple(val);
            let clean = decoded.trim_matches('/');
            if !clean.is_empty() {
                return Some(clean.to_string());
            }
        }
    }
    let clean = base_path.trim_matches('/');
    (!clean.is_empty()).then(|| clean.to_string())
}

#[derive(Debug, Clone, Default)]
pub struct WriteForwardingMiddleware {
    prefix: Option<String>,
}

impl WriteForwardingMiddleware {
    /// Scope write-forwarding to a specific database prefix (recommended when multiple
    /// LiteBucket databases are open in the same process).
    pub fn for_prefix(prefix: impl Into<String>) -> Self {
        Self {
            prefix: Some(prefix.into()),
        }
    }

    async fn resolve_active_prefix(&self) -> Option<String> {
        #[cfg(feature = "tenanted")]
        if let Some(tid) = laravel_tenanted::current()
            .and_then(|raw| sanitize_tenant_id(&raw).ok())
        {
            if let Some(ref p) = self.prefix
                && (p.contains("{tenant}") || p.contains("%{tenant}"))
            {
                return Some(p.replace("%{tenant}", &tid).replace("{tenant}", &tid));
            }
            let from_mgr = match laravel_tenanted::manager().await {
                Ok(mgr) => mgr
                    .config
                    .render_url(&tid)
                    .ok()
                    .and_then(|url| extract_prefix_from_sqlite_url(&url)),
                Err(_) => None,
            };
            return Some(from_mgr.unwrap_or_else(|| format!("tenants/{tid}/main")));
        }

        self.prefix
            .as_ref()
            .filter(|p| !p.contains("{tenant}") && !p.contains("%{tenant}"))
            .cloned()
    }
}

const COMMIT_NOTIFY_PATH: &str = "/_litebucket/notify";
const COMMIT_NOTIFY_REPLAY_WINDOW_SECS: u64 = 60;
const MAX_KNOWN_STANDBY_PEERS: usize = 32;
const STANDBY_PEER_TTL_SECS: u64 = 300;
const COMMIT_PUSH_DEBOUNCE_MS: u64 = 25;

static KNOWN_STANDBY_PEERS: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>,
> = std::sync::OnceLock::new();
static LAST_PUSH_BY_PREFIX: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>,
> = std::sync::OnceLock::new();

fn notify_hmac_key() -> Option<String> {
    let secret = base_cluster_secret()?;
    Some(litebucket_cas::sigv4::hmac_sha256_hex(
        secret.as_bytes(),
        b"litebucket-notify-v1",
    ))
}

fn sign_standby_peer_header(peer_url: &str) -> Option<String> {
    let key = notify_hmac_key()?;
    let trimmed = peer_url.trim().trim_end_matches('/');
    let mac = litebucket_cas::sigv4::hmac_sha256_hex(
        key.as_bytes(),
        format!("peer:{trimmed}").as_bytes(),
    );
    Some(format!("{trimmed}|{}", &mac[..32]))
}

fn verify_and_extract_standby_peer(header: Option<&str>) -> Option<String> {
    let raw = header?.trim();
    let (url, sig) = raw.rsplit_once('|')?;
    let key = notify_hmac_key()?;
    let expected = litebucket_cas::sigv4::hmac_sha256_hex(
        key.as_bytes(),
        format!("peer:{url}").as_bytes(),
    );
    if !ct_eq_str(sig, &expected[..32]) {
        return None;
    }
    let (parsed, _) = validate_peer_base_url_inner(url, false).ok()?;
    Some(parsed.as_str().trim_end_matches('/').to_string())
}

fn record_standby_peer(peer_url: String) {
    if let Some(my_addr) = std_env_non_empty("LITEBUCKET_ADVERTISE_ADDR")
        && my_addr.trim_end_matches('/').eq_ignore_ascii_case(&peer_url)
    {
        return;
    }
    let map = KNOWN_STANDBY_PEERS
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    let mut g = map.lock().unwrap_or_else(|e| e.into_inner());
    let ttl = std::time::Duration::from_secs(STANDBY_PEER_TTL_SECS);
    g.retain(|_, seen| seen.elapsed() < ttl);
    if g.len() >= MAX_KNOWN_STANDBY_PEERS
        && !g.contains_key(&peer_url)
        && let Some(oldest) = g
            .iter()
            .min_by_key(|(_, seen)| *seen)
            .map(|(k, _)| k.clone())
    {
        g.remove(&oldest);
    }
    g.insert(peer_url, std::time::Instant::now());
}

fn collect_standby_peers() -> Vec<String> {
    let my_addr = std_env_non_empty("LITEBUCKET_ADVERTISE_ADDR")
        .map(|s| s.trim_end_matches('/').to_string());
    let mut out = Vec::new();
    if let Some(raw) = std_env_non_empty("LITEBUCKET_STANDBY_PEERS") {
        for part in raw.split(',') {
            let trimmed = part.trim().trim_end_matches('/');
            if trimmed.is_empty() {
                continue;
            }
            if my_addr
                .as_deref()
                .is_some_and(|m| m.eq_ignore_ascii_case(trimmed))
            {
                continue;
            }
            if validate_peer_base_url_inner(trimmed, false).is_ok()
                && !out.iter().any(|x: &String| x.eq_ignore_ascii_case(trimmed))
            {
                out.push(trimmed.to_string());
            }
        }
    }
    if let Some(map) = KNOWN_STANDBY_PEERS.get() {
        let mut g = map.lock().unwrap_or_else(|e| e.into_inner());
        let ttl = std::time::Duration::from_secs(STANDBY_PEER_TTL_SECS);
        g.retain(|_, seen| seen.elapsed() < ttl);
        for k in g.keys() {
            if !out.iter().any(|x| x.eq_ignore_ascii_case(k)) {
                out.push(k.clone());
            }
        }
    }
    out
}

fn sign_commit_notify_at(key: &str, prefix: &str, txid: u64, ts_secs: u64) -> String {
    let msg = format!("notify:{ts_secs}:{txid}:{prefix}");
    let mac = litebucket_cas::sigv4::hmac_sha256_hex(key.as_bytes(), msg.as_bytes());
    format!("{ts_secs}.{}", &mac[..32])
}

fn verify_commit_notify_at(
    key: &str,
    sig_header: &str,
    prefix: &str,
    txid: u64,
    now_secs: u64,
) -> bool {
    if !is_safe_cookie_prefix(prefix) || txid == 0 {
        return false;
    }
    let Some((ts_str, mac)) = sig_header.trim().split_once('.') else {
        return false;
    };
    let Ok(ts) = ts_str.parse::<u64>() else {
        return false;
    };
    if now_secs.abs_diff(ts) > COMMIT_NOTIFY_REPLAY_WINDOW_SECS {
        return false;
    }
    let expected = sign_commit_notify_at(key, prefix, txid, ts);
    let expected_mac = expected.split_once('.').map(|(_, m)| m).unwrap_or("");
    ct_eq_str(mac, expected_mac)
}

fn install_standby_push_hook() {
    static INSTALLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if !horizontal_mode_enabled() {
        return;
    }
    if INSTALLED
        .compare_exchange(
            false,
            true,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        )
        .is_err()
    {
        return;
    }
    let handle = tokio::runtime::Handle::try_current().ok();
    litebucket_vfs::set_commit_push_hook(Some(Arc::new(move |prefix: &str, txid: u64| {
        if !is_safe_cookie_prefix(prefix) || txid == 0 {
            return;
        }
        let peers = collect_standby_peers();
        if peers.is_empty() {
            return;
        }
        let Some(key) = notify_hmac_key() else {
            return;
        };
        {
            let debounce = LAST_PUSH_BY_PREFIX
                .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
            let mut g = debounce.lock().unwrap_or_else(|e| e.into_inner());
            let min_gap = std::time::Duration::from_millis(COMMIT_PUSH_DEBOUNCE_MS);
            if g.get(prefix).is_some_and(|t| t.elapsed() < min_gap) {
                return;
            }
            g.insert(prefix.to_string(), std::time::Instant::now());
        }
        let Some(rt) = handle.as_ref().cloned().or_else(|| tokio::runtime::Handle::try_current().ok()) else {
            return;
        };
        let pfx = prefix.to_string();
        let sig = sign_commit_notify_at(&key, &pfx, txid, unix_now_secs());
        let payload = serde_json::json!({ "prefix": pfx, "txid": txid }).to_string();
        rt.spawn(async move {
            for peer in peers {
                let Ok((base_url, allow_loopback)) = validate_peer_base_url_inner(&peer, false) else {
                    continue;
                };
                let Some(host) = base_url.host_str().map(str::to_string) else {
                    continue;
                };
                let Some(port) = base_url.port_or_known_default() else {
                    continue;
                };
                let Ok(addrs) = resolve_and_validate_peer_addrs(&host, port, allow_loopback).await else {
                    continue;
                };
                let Ok(url) = base_url.join(COMMIT_NOTIFY_PATH) else {
                    continue;
                };
                let bare_host = host.trim_start_matches('[').trim_end_matches(']');
                let pinned;
                let client = if bare_host.parse::<std::net::IpAddr>().is_ok() {
                    forward_http_client()
                } else if let Ok(c) = pinned_forward_http_client(bare_host, &addrs) {
                    pinned = c;
                    &pinned
                } else {
                    continue;
                };
                let _ = client
                    .post(url)
                    .header("content-type", "application/json")
                    .header("x-litebucket-notify-sig", &sig)
                    .timeout(std::time::Duration::from_millis(500))
                    .body(payload.clone())
                    .send()
                    .await;
            }
        });
    })));
}

fn overlay_execution() -> bool {
    std_env_non_empty("LITEBUCKET_SPECULATIVE").as_deref() == Some("1")
        || std_env_non_empty("DATABASE_URL").is_some_and(|url| {
            is_litebucket_scheme(&url) && extract_url_param(&url, &["overlay"]).is_some()
        })
}

impl laravel::http::Middleware for WriteForwardingMiddleware {
    async fn handle(
        &self,
        request: laravel::http::Request,
        next: laravel::http::Next,
    ) -> laravel::Result<laravel::http::Response> {
        if overlay_execution() {
            return Ok(next.run(request).await);
        }
        // Intercept signed Primary -> Standby commit invalidation pushes for sub-RTT freshness!
        // Completely inert when `LITEBUCKET_ADVERTISE_ADDR` is unset.
        if horizontal_mode_enabled()
            && *request.method() == laravel::http::Method::POST
            && request.uri().path() == COMMIT_NOTIFY_PATH
        {
            use laravel::http::{IntoResponse, StatusCode};
            let sig = request
                .header("x-litebucket-notify-sig")
                .map(str::to_string);
            let Some(key) = notify_hmac_key() else {
                return Ok(StatusCode::FORBIDDEN.into_response());
            };
            let Some(sig_val) = sig else {
                return Ok(StatusCode::FORBIDDEN.into_response());
            };
            let body_bytes =
                match laravel::axum::body::to_bytes(request.into_http().into_body(), 4096).await {
                    Ok(b) => b,
                    Err(_) => return Ok(StatusCode::BAD_REQUEST.into_response()),
                };
            let Ok(v) = serde_json::from_slice::<serde_json::Value>(&body_bytes) else {
                return Ok(StatusCode::BAD_REQUEST.into_response());
            };
            let Some(prefix) = v.get("prefix").and_then(|x| x.as_str()) else {
                return Ok(StatusCode::BAD_REQUEST.into_response());
            };
            let Some(txid) = v.get("txid").and_then(|x| x.as_u64()) else {
                return Ok(StatusCode::BAD_REQUEST.into_response());
            };
            if !verify_commit_notify_at(&key, &sig_val, prefix, txid, unix_now_secs()) {
                return Ok(StatusCode::FORBIDDEN.into_response());
            }
            let _ = litebucket_vfs::notify_remote_commit(prefix, txid);
            return Ok(StatusCode::NO_CONTENT.into_response());
        }

        let is_precognitive = request.is_precognitive();
        let is_mut = is_mutating_method(request.method()) && !is_precognitive;
        let is_read = is_precognitive
            || matches!(
                *request.method(),
                laravel::http::Method::GET | laravel::http::Method::HEAD
            );
        let is_secure_req =
            should_set_secure_cookie_from_headers(request.headers(), request.uri().scheme_str());
        let is_forwarded_in = is_valid_forwarded_header(request.header("x-litebucket-forwarded"));
        if is_forwarded_in
            && let Some(peer) = verify_and_extract_standby_peer(request.header("x-litebucket-peer"))
        {
            record_standby_peer(peer);
        }
        let active_prefix_owned = self.resolve_active_prefix().await;

        // Cross-replica read-your-writes for GET/HEAD carrying signed `_lb_txid` watermark cookie
        // (100% inert when LITEBUCKET_ADVERTISE_ADDR is unset; ~50 ns RAM fast path when warm!).
        // Scan ALL `Cookie` headers (HTTP/2 RFC 9113 allows split `cookie:` header frames!).
        if is_read {
            let cookie_iter = request
                .headers()
                .get_all(laravel::http::header::COOKIE)
                .iter()
                .filter_map(|v| v.to_str().ok());
            maybe_catch_up_from_txid_cookies(cookie_iter, active_prefix_owned.as_deref()).await;
        }

        let owner_opt = if is_mut && !is_forwarded_in {
            match write_owner_addr_for(active_prefix_owned.as_deref())
                .map(|a| a.trim().to_string())
                .filter(|a| !a.is_empty())
            {
                Some(addr) => Some(addr),
                None => {
                    // Cold multi-tenant DB not yet open locally: probe `write_lock.json` via
                    // 3s RAM cache (inert when LITEBUCKET_ADVERTISE_ADDR is unset).
                    if horizontal_mode_enabled()
                        && let Some(ref p) = active_prefix_owned
                        && effective_txid_for_prefix(Some(p)).is_none()
                    {
                        let p_clone = p.clone();
                        tokio::task::spawn_blocking(move || {
                            current_write_owner_addr_or_probe(&p_clone)
                        })
                        .await
                        .ok()
                        .flatten()
                        .map(|a| a.trim().to_string())
                        .filter(|a| !a.is_empty())
                    } else {
                        None
                    }
                }
            }
        } else {
            None
        };

        let request = if let Some(owner_url) = owner_opt {
            let http_req = request.into_http();
            match try_forward_to_write_owner(http_req, &owner_url).await {
                Ok((mut resp, upstream_txid)) => {
                    let code = resp.status().as_u16();
                    if (200..400).contains(&code) {
                        // Read-your-writes across horizontally scaled replicas: catch up our local L1
                        // index from S3/R2 right after the primary committed so an immediate browser
                        // `302 -> GET` landing back on this replica observes the fresh write in <1 ms!
                        let p = active_prefix_owned.clone();
                        let caught = tokio::task::spawn_blocking(move || {
                            litebucket_vfs::catch_up_prefix(p.as_deref())
                        })
                        .await
                        .ok()
                        .and_then(|r| r.ok())
                        .unwrap_or(0);
                        if horizontal_mode_enabled() {
                            let mark = upstream_txid.unwrap_or(0).max(caught);
                            append_txid_cookie_header(
                                resp.headers_mut(),
                                mark,
                                active_prefix_owned.as_deref(),
                                is_secure_req,
                            );
                        }
                    }
                    return Ok(laravel::http::Response::from_http(resp));
                }
                Err(rebuilt_req) => {
                    // Dead primary pod refused connection before receiving the request: invalidate
                    // any cached cold-owner entry and fall back to local execution seamlessly!
                    if let Some(ref p) = active_prefix_owned {
                        invalidate_cached_write_owner(p);
                    }
                    laravel::http::Request::from_http(*rebuilt_req)
                }
            }
        } else {
            request
        };

        let resp = next.run(request).await;
        if is_mut {
            let mut http_resp = resp.into_http();
            let code = http_resp.status().as_u16();
            if (200..400).contains(&code) {
                if is_forwarded_in {
                    // Primary handling a forwarded write: flush staged writes to S3/R2 (without
                    // releasing our hot write lease) so the forwarding replica's read-your-writes
                    // catch-up sees the brand-new LTX frame immediately!
                    let p = active_prefix_owned.clone();
                    if let Ok(Ok(txid)) = tokio::task::spawn_blocking(move || {
                        litebucket_vfs::flush_staged_prefix_or_all(p.as_deref())
                    })
                    .await
                        && txid > 0
                        && let Ok(hv) = laravel::http::HeaderValue::from_str(&txid.to_string())
                    {
                        http_resp.headers_mut().insert("x-litebucket-txid", hv);
                    }
                } else if horizontal_mode_enabled() {
                    // Direct Primary write in multi-replica mode: stamp effective txid (~50 ns RAM,
                    // zero R2 blocking!) so a follow-up GET hitting ANY Standby catches up!
                    if let Some(eff) = effective_txid_for_prefix(active_prefix_owned.as_deref()) {
                        append_txid_cookie_header(
                            http_resp.headers_mut(),
                            eff,
                            active_prefix_owned.as_deref(),
                            is_secure_req,
                        );
                    }
                }
            }
            return Ok(laravel::http::Response::from_http(http_resp));
        }
        Ok(resp)
    }
}

/// Native in-process Axum middleware for horizontal multi-replica scaling!
///
/// Wire directly into any Axum router:
/// ```rust,ignore
/// router.layer(laravel::axum::middleware::from_fn(laravel_litebucket::write_forwarding_middleware))
/// ```
pub async fn write_forwarding_middleware(
    req: laravel::axum::extract::Request,
    next: laravel::axum::middleware::Next,
) -> laravel::axum::response::Response {
    write_forwarding_middleware_with_resolver(req, next, write_owner_addr).await
}

/// Variant of [`write_forwarding_middleware`] accepting a custom `owner_resolver` (useful for
/// multi-DB prefixes or deterministic testing).
pub async fn write_forwarding_middleware_with_resolver<F>(
    req: laravel::axum::extract::Request,
    next: laravel::axum::middleware::Next,
    owner_resolver: F,
) -> laravel::axum::response::Response
where
    F: FnOnce() -> Option<String>,
{
    if overlay_execution() {
        return next.run(req).await;
    }
    let is_mut = is_mutating_method(req.method());
    let is_read = matches!(
        *req.method(),
        laravel::http::Method::GET | laravel::http::Method::HEAD
    );
    let is_secure_req =
        should_set_secure_cookie_from_headers(req.headers(), req.uri().scheme_str());
    if is_read {
        let cookie_iter = req
            .headers()
            .get_all(laravel::http::header::COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok());
        maybe_catch_up_from_txid_cookies(cookie_iter, None).await;
    }
    let fwd_hdr = req
        .headers()
        .get("x-litebucket-forwarded")
        .and_then(|v| v.to_str().ok());
    let is_forwarded_in = is_valid_forwarded_header(fwd_hdr);
    let req = if is_mut
        && !is_forwarded_in
        && let Some(owner_url) = owner_resolver()
            .map(|a| a.trim().to_string())
            .filter(|a| !a.is_empty())
    {
        match try_forward_to_write_owner(req, &owner_url).await {
            Ok((mut resp, upstream_txid)) => {
                if (200..400).contains(&resp.status().as_u16()) {
                    let caught =
                        tokio::task::spawn_blocking(|| litebucket_vfs::catch_up_prefix(None))
                            .await
                            .ok()
                            .and_then(|r| r.ok())
                            .unwrap_or(0);
                    if horizontal_mode_enabled() {
                        let mark = upstream_txid.unwrap_or(0).max(caught);
                        append_txid_cookie_header(resp.headers_mut(), mark, None, is_secure_req);
                    }
                }
                return resp;
            }
            Err(rebuilt_req) => *rebuilt_req,
        }
    } else {
        req
    };
    let mut resp = next.run(req).await;
    if is_mut && (200..400).contains(&resp.status().as_u16()) {
        if is_forwarded_in {
            if let Ok(Ok(txid)) =
                tokio::task::spawn_blocking(|| litebucket_vfs::flush_staged_prefix_or_all(None))
                    .await
                && txid > 0
                && let Ok(hv) = laravel::http::HeaderValue::from_str(&txid.to_string())
            {
                resp.headers_mut().insert("x-litebucket-txid", hv);
            }
        } else if horizontal_mode_enabled()
            && let Some(eff) = effective_txid_for_prefix(None)
        {
            append_txid_cookie_header(resp.headers_mut(), eff, None, is_secure_req);
        }
    }
    resp
}

/// Force an immediate S3/R2 durability barrier (`PRAGMA litebucket_flush`) on the active
/// `laravel-rust` database connection — gives `RPO = 0` on critical transactions (e.g.,
/// payments/checkouts) while keeping sub-millisecond `SyncMode::Batched` everywhere else.
pub async fn flush_db() -> laravel::Result<()> {
    laravel::db::query!("PRAGMA litebucket_flush").statement().await?;
    Ok(())
}

/// Execute an async write operation and immediately flush staged LiteBucket frames for `prefix`
/// to S3/R2 before returning (without releasing the active distributed write lease!).
///
/// Gives `RPO = 0` durability on critical operations (checkout, billing, org creation) while
/// keeping sub-millisecond `SyncMode::Batched` speed everywhere else. If `f` returns `Err`, no
/// flush is performed.
///
/// Returns `Err` with a text that starts with `LITEBUCKET_LOST_COMMIT` if a commit to `prefix` was lost to
/// another writer in the meantime. It may have been another request's commit: check before you repeat a
/// write that must not happen twice. [`with_retry`] doesn't repeat it.
pub async fn with_durable_commit<T, F, Fut>(
    prefix: impl Into<String>,
    f: F,
) -> laravel::Result<T>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = laravel::Result<T>>,
{
    let target = prefix.into();
    // `f` commits on a pool thread and other requests flush too, so the flush can't tell which commits
    // were ours. It can tell whether any was lost since now.
    let losses = litebucket_vfs::lost_commits_for_prefix(&target);
    let result = f().await?;
    tokio::task::spawn_blocking(move || litebucket_vfs::flush_prefix_since(&target, losses))
        .await
        .map_err(|e| laravel::Error::msg(format!("litebucket flush task failed: {e}")))?
        // Not `{e}`: it says "412" for a lost commit, so `with_retry` would run `f` again, whose own
        // commits may be safe.
        .map_err(|e| laravel::Error::msg(litebucket_vfs::flush_error_message(&e)))?;
    Ok(result)
}

/// Multi-writer optimistic concurrency helper for `SyncMode::Strict`:
/// runs an async write closure and automatically catches up (`PRAGMA litebucket_catch_up`) and
/// retries with brief backoff if another container won the S3 `If-None-Match: *` race
/// (`SQLITE_BUSY` / `database is locked`).
pub async fn with_retry<T, F, Fut>(max_retries: usize, mut f: F) -> laravel::Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = laravel::Result<T>>,
{
    for attempt in 0..=max_retries {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) if attempt < max_retries => {
                let msg = e.to_string().to_ascii_lowercase();
                if msg.contains("locked") || msg.contains("busy") || msg.contains("412") {
                    if let Ok(fut) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        laravel::db::query!("PRAGMA litebucket_catch_up").statement()
                    })) {
                        let _ = fut.await;
                    }
                    let delay_ms = 15u64.saturating_mul((attempt as u64) + 1);
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                    continue;
                }
                return Err(e);
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!()
}

#[derive(Debug, Clone, Default)]
struct BuilderOverrides {
    sync_mode: bool,
    write_lease: bool,
    ram_cache_mb: bool,
    disk_cache_mb: bool,
    disk_cache_persistent: bool,
    warmup: bool,
    hotlist: bool,
    refresh_interval_ms: bool,
    compact_every_txids: bool,
    retain_txids: bool,
    retain_hours: bool,
    write_forwarding_prefix: bool,
}

#[derive(Debug, Default)]
struct ResolvedProviderState {
    overlay: bool,
    advertise_addr_present: bool,
    write_forwarding_prefix: Option<String>,
    cloud_mode_detected: bool,
    config_error: Option<String>,
}

/// Fluent configuration builder passed to [`WithLiteBucket::with_litebucket_using`].
#[derive(Debug, Clone)]
pub struct LiteBucketBuilder {
    defaults: DefaultVfsDefaults,
    overrides: BuilderOverrides,
    default_vfs: Option<bool>,
    write_forwarding: Option<bool>,
    write_forwarding_prefix: Option<String>,
    write_forwarding_on_web: bool,
    write_forwarding_on_api: bool,
    write_forwarding_registered: bool,
    install_shutdown_flush: bool,
}

impl Default for LiteBucketBuilder {
    fn default() -> Self {
        Self::from_env()
    }
}

impl LiteBucketBuilder {
    /// Start with production-ready defaults (activate Cloud VFS via `DATABASE_URL=litebucket://<prefix>`
    /// or `DB_CONNECTION=litebucket`; for VPS persistent-disk replication run `litebucket replicate`):
    /// - `retain_hours = 168` (7-day wall-clock PITR with 5m L1 / 1h L2 rollup)
    /// - `SyncMode::Batched`, `shared_pool = true`, `write_lease = true`
    /// - Process-wide shared L1 RAM cache `64 MB` (`LITEBUCKET_RAM_CACHE_MB`) across all DBs/tenants
    /// - Process-wide shared L2 `disk_cache_mb = 64` on persistent hosts, or **`0` (RAM-first)** on
    ///   ephemeral cloud pods (such as Laravel Cloud when `LARAVEL_CLOUD_DISK_CONFIG` is set without
    ///   `LITEBUCKET_DISK_CACHE_DIR`) so `/tmp` is never exhausted across multi-process pods
    /// - `WarmupMode::Auto` (`LITEBUCKET_WARMUP`): parallel full-DB L1 warmup when DB fits in L1,
    ///   otherwise selective manifest `hot_page_ranges` warmup into L1 (`LITEBUCKET_HOTLIST=1`)
    pub fn from_env() -> Self {
        let ephemeral_cloud = is_ephemeral_cloud_env_from_std();
        let sync_mode = std_env_non_empty("LITEBUCKET_SYNC_MODE")
            .and_then(|s| parse_optional_sync_mode(&s))
            .unwrap_or(SyncMode::Batched);
        let write_lease = std_env_non_empty("LITEBUCKET_WRITE_LEASE")
            .and_then(|v| parse_optional_bool_str(&v))
            .unwrap_or(true);
        let ram_cache_mb = std_env_non_empty("LITEBUCKET_RAM_CACHE_MB")
            .and_then(|s| s.parse().ok())
            .unwrap_or(64);
        let default_disk_cache_mb = if ephemeral_cloud { 0 } else { 64 };
        let disk_cache_mb = std_env_non_empty("LITEBUCKET_DISK_CACHE_MB")
            .and_then(|s| s.parse().ok())
            .unwrap_or(default_disk_cache_mb);
        let disk_cache_persistent = std_env_non_empty("LITEBUCKET_DISK_CACHE_PERSISTENT")
            .and_then(|v| parse_optional_bool_str(&v))
            .unwrap_or(false);
        let warmup_mode = std_env_non_empty("LITEBUCKET_WARMUP")
            .and_then(|v| WarmupMode::parse(&v))
            .unwrap_or(WarmupMode::Auto);
        let hotlist = std_env_non_empty("LITEBUCKET_HOTLIST")
            .and_then(|v| parse_optional_bool_str(&v))
            .unwrap_or(true);
        let refresh_interval_ms = std_env_non_empty("LITEBUCKET_REFRESH_MS")
            .and_then(|s| s.parse().ok())
            .unwrap_or(500);
        let compact_every_txids = std_env_non_empty("LITEBUCKET_COMPACT_EVERY")
            .and_then(|s| s.parse().ok())
            .unwrap_or(16);
        let retain_txids = std_env_non_empty("LITEBUCKET_RETAIN_TXIDS")
            .and_then(|s| s.parse().ok());
        let retain_hours = std_env_non_empty("LITEBUCKET_RETAIN_HOURS")
            .and_then(|s| s.parse().ok())
            .unwrap_or(168);

        Self {
            defaults: DefaultVfsDefaults {
                sync_mode: Some(sync_mode),
                shared_pool: true,
                write_lease,
                refresh_interval_ms,
                ram_cache_mb,
                disk_cache_mb,
                disk_cache_persistent,
                warmup_mode,
                hotlist,
                compact_every_txids,
                retain_txids,
                retain_hours,
            },
            overrides: BuilderOverrides::default(),
            default_vfs: None,
            write_forwarding: None,
            write_forwarding_prefix: std_env_non_empty("DATABASE_URL")
                .and_then(|u| parse_litebucket_url_ci(&u).map(|(p, _)| p))
                .or_else(|| std_env_non_empty("LITEBUCKET_PREFIX"))
                .or_else(|| std_env_non_empty("S3_PREFIX")),
            write_forwarding_on_web: false,
            write_forwarding_on_api: false,
            write_forwarding_registered: false,
            install_shutdown_flush: true,
        }
    }

    fn resolve_defaults_with_env(&self, env: &Env) -> DefaultVfsDefaults {
        let mut d = self.defaults;
        let ephemeral_cloud = is_ephemeral_cloud_env(env);
        if !self.overrides.sync_mode
            && let Some(mode) =
                env_non_empty(env, "LITEBUCKET_SYNC_MODE").and_then(|s| parse_optional_sync_mode(&s))
        {
            d.sync_mode = Some(mode);
        }
        if !self.overrides.write_lease
            && let Some(wl) =
                env_non_empty(env, "LITEBUCKET_WRITE_LEASE").and_then(|v| parse_optional_bool_str(&v))
        {
            d.write_lease = wl;
        }
        if !self.overrides.ram_cache_mb
            && let Some(mb) =
                env_non_empty(env, "LITEBUCKET_RAM_CACHE_MB").and_then(|s| s.parse().ok())
        {
            d.ram_cache_mb = mb;
        }
        if !self.overrides.disk_cache_mb {
            if let Some(mb) =
                env_non_empty(env, "LITEBUCKET_DISK_CACHE_MB").and_then(|s| s.parse().ok())
            {
                d.disk_cache_mb = mb;
            } else if ephemeral_cloud && std_env_non_empty("LITEBUCKET_DISK_CACHE_MB").is_none() {
                d.disk_cache_mb = 0;
            }
        }
        let env_persistent = env_non_empty(env, "LITEBUCKET_DISK_CACHE_PERSISTENT")
            .and_then(|v| parse_optional_bool_str(&v));
        if !self.overrides.disk_cache_persistent
            && let Some(p) = env_persistent
        {
            d.disk_cache_persistent = p;
        }
        if ephemeral_cloud && env_persistent != Some(true) {
            // On ephemeral cloud pods (e.g. Laravel Cloud) without an explicit persistent volume
            // (`LITEBUCKET_DISK_CACHE_DIR`) or explicit `LITEBUCKET_DISK_CACHE_PERSISTENT=1`, keep
            // L2 cache ephemeral so `/tmp` never accumulates persistent + sibling fallback rings.
            d.disk_cache_persistent = false;
        }
        if !self.overrides.warmup
            && let Some(w) =
                env_non_empty(env, "LITEBUCKET_WARMUP").and_then(|v| WarmupMode::parse(&v))
        {
            d.warmup_mode = w;
        }
        if !self.overrides.hotlist
            && let Some(h) =
                env_non_empty(env, "LITEBUCKET_HOTLIST").and_then(|v| parse_optional_bool_str(&v))
        {
            d.hotlist = h;
        }
        if !self.overrides.refresh_interval_ms
            && let Some(ms) =
                env_non_empty(env, "LITEBUCKET_REFRESH_MS").and_then(|s| s.parse().ok())
        {
            d.refresh_interval_ms = ms;
        }
        if !self.overrides.compact_every_txids
            && let Some(c) =
                env_non_empty(env, "LITEBUCKET_COMPACT_EVERY").and_then(|s| s.parse().ok())
        {
            d.compact_every_txids = c;
        }
        if !self.overrides.retain_txids
            && let Some(r) =
                env_non_empty(env, "LITEBUCKET_RETAIN_TXIDS").and_then(|s| s.parse().ok())
        {
            d.retain_txids = Some(r);
        }
        if !self.overrides.retain_hours
            && let Some(h) =
                env_non_empty(env, "LITEBUCKET_RETAIN_HOURS").and_then(|s| s.parse().ok())
        {
            d.retain_hours = h;
        }
        if d.refresh_interval_ms == 0 {
            d.refresh_interval_ms = u64::MAX; // somebody has said 0. In these defaults, that would be "not set".
        }
        d
    }

    /// Set the default sync mode (`SyncMode::Batched` or `SyncMode::Strict`).
    pub fn sync_mode(&mut self, mode: SyncMode) -> &mut Self {
        self.defaults.sync_mode = Some(mode);
        self.overrides.sync_mode = true;
        self
    }

    /// Enable or disable the distributed `write_lock.json` lease (default `true`).
    pub fn write_lease(&mut self, enabled: bool) -> &mut Self {
        self.defaults.write_lease = enabled;
        self.overrides.write_lease = true;
        self
    }

    /// Set the process-wide shared L1 RAM page cache budget in megabytes across all LiteBucket
    /// databases and tenants in this process (default `64`; `0` disables shared L1).
    /// Env: `LITEBUCKET_RAM_CACHE_MB`.
    pub fn ram_cache_mb(&mut self, mb: usize) -> &mut Self {
        self.defaults.ram_cache_mb = mb;
        self.overrides.ram_cache_mb = true;
        self
    }

    /// Set the process-wide shared L2 SSD page cache budget in megabytes across all LiteBucket
    /// databases in this process (default `64` on persistent hosts, `0` RAM-first on ephemeral
    /// cloud pods; automatically clamped by filesystem `statvfs` free-space headroom).
    /// Env: `LITEBUCKET_DISK_CACHE_MB`.
    pub fn disk_cache_mb(&mut self, mb: usize) -> &mut Self {
        self.defaults.disk_cache_mb = mb;
        self.overrides.disk_cache_mb = true;
        self
    }

    /// Persist the L2 SSD page cache across restarts on persistent volumes (default `false`).
    /// Env: `LITEBUCKET_DISK_CACHE_PERSISTENT`.
    pub fn disk_cache_persistent(&mut self, enabled: bool) -> &mut Self {
        self.defaults.disk_cache_persistent = enabled;
        self.overrides.disk_cache_persistent = true;
        self
    }

    /// Set the background startup warmup mode: [`WarmupMode::Auto`] (default — warms full DB into
    /// L1 RAM when `logical_bytes <= ram_cache_mb`, otherwise selectively warms `manifest.json`'s
    /// `hot_page_ranges`), [`WarmupMode::Full`], [`WarmupMode::Hotlist`], or [`WarmupMode::Off`].
    /// Env: `LITEBUCKET_WARMUP`.
    pub fn warmup(&mut self, mode: WarmupMode) -> &mut Self {
        self.defaults.warmup_mode = mode;
        self.overrides.warmup = true;
        self
    }

    /// Enable or disable persisting B-tree interior + hot L1 working-set `hot_page_ranges` in
    /// `manifest.json` during compaction and graceful shutdown (default `true`).
    /// Env: `LITEBUCKET_HOTLIST`.
    pub fn hotlist(&mut self, enabled: bool) -> &mut Self {
        self.defaults.hotlist = enabled;
        self.overrides.hotlist = true;
        self
    }

    /// Set the background catch-up refresh interval in milliseconds (default `500`). `0`: never with `SyncMode::Batched`, and before each
    /// query with `SyncMode::Strict`.
    pub fn refresh_interval_ms(&mut self, ms: u64) -> &mut Self {
        self.defaults.refresh_interval_ms = ms;
        self.overrides.refresh_interval_ms = true;
        self
    }

    /// Set auto-compaction frequency in transactions (default `16`, `0` disables).
    pub fn compact_every(&mut self, txids: u64) -> &mut Self {
        self.defaults.compact_every_txids = txids;
        self.overrides.compact_every_txids = true;
        self
    }

    /// Set the time-based PITR history retention window in hours (e.g. `168` for 7 days; `0`
    /// disables time-based retention and uses only `retain_txids`).
    pub fn retain_hours(&mut self, hours: u64) -> &mut Self {
        self.defaults.retain_hours = hours;
        self.overrides.retain_hours = true;
        self
    }

    /// Set the minimum number of historical LTX transactions retained across compaction GC
    /// (default `32`).
    pub fn retain_txids(&mut self, txids: u64) -> &mut Self {
        self.defaults.retain_txids = Some(txids);
        self.overrides.retain_txids = true;
        self
    }

    /// Share L1/L2 page caches across pooled connections in the same process (default `true`).
    pub fn shared_pool(&mut self, enabled: bool) -> &mut Self {
        self.defaults.shared_pool = enabled;
        self
    }

    /// Force-enable or disable Cloud VFS mode for the default database connection.
    /// When unset, activates automatically when `DATABASE_URL=litebucket://<prefix>` or
    /// `DB_CONNECTION=litebucket` is configured. The named `?vfs=litebucket` URI VFS is ALWAYS
    /// registered (without hijacking the process-default SQLite VFS for local `sqlite://` DBs).
    pub fn default_vfs(&mut self, enabled: bool) -> &mut Self {
        self.default_vfs = Some(enabled);
        self
    }

    /// Enable or disable `WriteForwardingMiddleware` (default: enabled when
    /// `LITEBUCKET_ADVERTISE_ADDR` is set).
    pub fn write_forwarding(&mut self, enabled: bool) -> &mut Self {
        self.write_forwarding = Some(enabled);
        self
    }

    /// Scope `WriteForwardingMiddleware` to a specific LiteBucket database prefix.
    pub fn write_forwarding_prefix(&mut self, prefix: impl Into<String>) -> &mut Self {
        self.write_forwarding_prefix = Some(prefix.into());
        self.overrides.write_forwarding_prefix = true;
        self
    }

    /// Attach [`WriteForwardingMiddleware`] to the `web` middleware group (appended after session
    /// and `laravel-tenanted` `.on_web_middleware()` / `.session()` tenant resolution) instead of
    /// global `prepend`.
    ///
    /// Recommended whenever tenants are resolved inside the `web` middleware group (e.g. via
    /// session-based org switchers) so `laravel_tenanted::current()` is already populated when
    /// `WriteForwardingMiddleware` looks up the tenant's write-lease owner.
    pub fn write_forwarding_on_web(&mut self) -> &mut Self {
        self.write_forwarding_on_web = true;
        self
    }

    /// Attach [`WriteForwardingMiddleware`] to BOTH the `web` and `api` middleware groups
    /// (pairing with `laravel-tenanted`'s `.on_web_and_api_middleware()` so both browser and API
    /// mutations are forwarded to the active tenant write-lease holder).
    pub fn write_forwarding_on_web_and_api(&mut self) -> &mut Self {
        self.write_forwarding_on_web = true;
        self.write_forwarding_on_api = true;
        self
    }

    /// Disable installing the `SIGTERM` background flush listener (enabled by default).
    pub fn without_shutdown_flush(&mut self) -> &mut Self {
        self.install_shutdown_flush = false;
        self
    }

    /// Apply this configuration onto a `laravel::foundation::ApplicationBuilder`.
    pub fn apply(mut self, app: ApplicationBuilder) -> ApplicationBuilder {
        let register_web_via_apply = self.write_forwarding_on_web;
        let register_api_via_apply = self.write_forwarding_on_api;
        let enable_fwd_opt = self.write_forwarding;
        let explicit_fwd_prefix = self
            .overrides
            .write_forwarding_prefix
            .then(|| self.write_forwarding_prefix.clone())
            .flatten();
        let fallback_fwd_prefix = self.write_forwarding_prefix.clone();
        if register_web_via_apply || register_api_via_apply {
            self.write_forwarding_registered = true;
        }
        let state = Arc::new(std::sync::Mutex::new(ResolvedProviderState::default()));
        let builder_for_config = self.clone();
        let state_for_config = Arc::clone(&state);
        let state_for_mw = Arc::clone(&state);

        let provider = LiteBucketServiceProvider::with_builder_and_state(self, state);
        let app = app
            .with_providers(move |providers| {
                providers.add(provider);
            })
            // Run after `config.discover("app", &env)` so apps with a custom `src/config/database.rs`
            // still get `litebucket://` URLs translated and `DB_CONNECTION=litebucket` wired cleanly!
            .with_config(move |config, env| {
                apply_litebucket_config(&builder_for_config, &state_for_config, config, env);
            });

        if register_web_via_apply || register_api_via_apply {
            // Register via `with_middleware` so `WriteForwardingMiddleware` is appended AFTER all
            // service providers (including `TenantedServiceProvider::register`'s tenant resolver),
            // regardless of provider order!
            app.with_middleware(move |middleware, _config| {
                let (overlay, adv_from_env, prefix_from_env) = {
                    let g = state_for_mw.lock().unwrap_or_else(|e| e.into_inner());
                    (
                        g.overlay,
                        g.advertise_addr_present,
                        g.write_forwarding_prefix.clone(),
                    )
                };
                let enable_fwd =
                    enable_fwd_opt.unwrap_or_else(|| adv_from_env || horizontal_mode_enabled());
                if enable_fwd && !overlay {
                    let resolved_prefix = explicit_fwd_prefix
                        .clone()
                        .or(prefix_from_env)
                        .or_else(|| fallback_fwd_prefix.clone());
                    let mw = match resolved_prefix {
                        Some(p) => WriteForwardingMiddleware::for_prefix(p),
                        None => WriteForwardingMiddleware::default(),
                    };
                    if register_web_via_apply {
                        let mw_web = mw.clone();
                        middleware.web(move |web| {
                            web.append(mw_web);
                        });
                    }
                    if register_api_via_apply {
                        middleware.api(move |api| {
                            api.append(mw);
                        });
                    }
                }
            })
        } else {
            app
        }
    }
}

/// Extension trait adding 1-line `.with_litebucket()` and `.with_litebucket_using(|b| ...)`
/// directly onto `laravel::Application::configure()`.
pub trait WithLiteBucket {
    /// Enable zero-config LiteBucket SQLite-on-S3/R2 support from environment variables &
    /// production-ready defaults.
    fn with_litebucket(self) -> Self;

    /// Enable LiteBucket with fluent customization in a closure — exact sibling of
    /// `with_routing`, `with_middleware`, and `with_tenancy_using`.
    fn with_litebucket_using(self, configure: impl FnOnce(&mut LiteBucketBuilder)) -> Self;
}

impl WithLiteBucket for ApplicationBuilder {
    fn with_litebucket(self) -> Self {
        LiteBucketBuilder::from_env().apply(self)
    }

    fn with_litebucket_using(self, configure: impl FnOnce(&mut LiteBucketBuilder)) -> Self {
        let mut builder = LiteBucketBuilder::from_env();
        configure(&mut builder);
        builder.apply(self)
    }
}

/// Drop-in `laravel-rust` ServiceProvider:
/// - **Always** registers `"litebucket"` as a named SQLite URI VFS (`?vfs=litebucket`) without
///   hijacking the process-default SQLite VFS, so secondary local `sqlite://` DBs (such as
///   `cache.sqlite3`) and central Postgres/local SQLite DBs remain untouched.
/// - When `DATABASE_URL=litebucket://<prefix>` or `DB_CONNECTION=litebucket` (or
///   [`LiteBucketBuilder::default_vfs`]`(true)`): translates `litebucket://` URLs into
///   `sqlx-sqlite`-compatible matrix URIs (`?mode=rwc&vfs=litebucket`), configures
///   `PRAGMA busy_timeout`, and fails fast at boot if URLs are malformed or S3/R2 bucket
///   credentials are missing.
/// - Otherwise on local SQLite connections (`sqlite:` URLs only; never Postgres/MySQL):
///   configures WAL + `synchronous=NORMAL` + `busy_timeout=5000` + `foreign_keys=ON`.
/// - Registers all 12 `sqlite:*` Artisan commands and installs a `SIGTERM` flush hook calling
///   [`begin_shutdown_drain`], so an ordinary stop uploads the last batched writes. It can't if the
///   bucket is out of reach until the end, or if the process is killed first.
pub struct LiteBucketServiceProvider {
    builder: LiteBucketBuilder,
    state: Arc<std::sync::Mutex<ResolvedProviderState>>,
}

impl Default for LiteBucketServiceProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl LiteBucketServiceProvider {
    pub fn new() -> Self {
        Self {
            builder: LiteBucketBuilder::from_env(),
            state: Arc::new(std::sync::Mutex::new(ResolvedProviderState::default())),
        }
    }

    pub fn with_builder(builder: LiteBucketBuilder) -> Self {
        Self {
            builder,
            state: Arc::new(std::sync::Mutex::new(ResolvedProviderState::default())),
        }
    }

    fn with_builder_and_state(
        builder: LiteBucketBuilder,
        state: Arc<std::sync::Mutex<ResolvedProviderState>>,
    ) -> Self {
        Self { builder, state }
    }
}

fn is_sqlite_url(url: &str) -> bool {
    let lower = url.trim().to_ascii_lowercase();
    lower.starts_with("sqlite:") || lower.starts_with("file:") || lower.ends_with(".sqlite") || lower.ends_with(".sqlite3")
}

fn is_sqlite_source(source: &laravel::config::database::Source) -> bool {
    match source {
        laravel::config::database::Source::Sqlite(_) => true,
        laravel::config::database::Source::Url(url) => is_sqlite_url(url),
        _ => false,
    }
}

fn source_uses_litebucket_vfs(source: &laravel::config::database::Source) -> bool {
    match source {
        laravel::config::database::Source::Url(url) => {
            url.to_ascii_lowercase().contains("vfs=litebucket")
        }
        _ => false,
    }
}

/// Extract a parameter value from either RFC 3986 matrix parameters (`;k=v`) or query parameters
/// (`?k=v&...`) in a SQLite / LiteBucket URL. Case-insensitive key lookup; last occurrence wins.
fn extract_url_param(url: &str, keys: &[&str]) -> Option<String> {
    let mut found = None;
    let (before_q, after_q) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };
    for seg in before_q.split(';').skip(1) {
        if let Some((k, v)) = seg.split_once('=')
            && keys.iter().any(|target| k.trim().eq_ignore_ascii_case(target))
        {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                found = Some(trimmed.to_string());
            }
        }
    }
    if let Some(q) = after_q {
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=')
                && keys.iter().any(|target| k.trim().eq_ignore_ascii_case(target))
            {
                let trimmed = v.trim();
                if !trimmed.is_empty() {
                    found = Some(trimmed.to_string());
                }
            }
        }
    }
    found
}

fn push_pragma_idempotent(
    init_sql: &mut Vec<laravel::db::SqlStr>,
    pragma: &'static str,
    replace_prefix: Option<&str>,
) {
    if let Some(pfx) = replace_prefix {
        let lower_pfx = pfx.to_ascii_lowercase();
        init_sql.retain(|s| !s.as_str().trim().to_ascii_lowercase().starts_with(&lower_pfx));
    }
    if !init_sql
        .iter()
        .any(|s| s.as_str().trim().eq_ignore_ascii_case(pragma))
    {
        init_sql.push(laravel::db::SqlSafeStr::into_sql_str(pragma));
    }
}

fn compute_litebucket_busy_pragma(
    conn_url: Option<&str>,
    env: &Env,
    defaults: DefaultVfsDefaults,
) -> &'static str {
    let write_lease = conn_url
        .and_then(|u| extract_url_param(u, &["write_lease"]))
        .and_then(|v| parse_optional_bool_str(&v))
        .or_else(|| {
            env_non_empty(env, "LITEBUCKET_WRITE_LEASE").and_then(|v| parse_optional_bool_str(&v))
        })
        .unwrap_or(defaults.write_lease);

    let sync_mode = conn_url
        .and_then(|u| extract_url_param(u, &["sync", "sync_mode"]))
        .and_then(|v| parse_optional_sync_mode(&v))
        .or_else(|| {
            env_non_empty(env, "LITEBUCKET_SYNC_MODE").and_then(|v| parse_optional_sync_mode(&v))
        })
        .or(defaults.sync_mode)
        .unwrap_or(SyncMode::Batched);

    if write_lease || sync_mode == SyncMode::Batched {
        "PRAGMA busy_timeout = 15000"
    } else {
        "PRAGMA busy_timeout = 0"
    }
}

fn apply_litebucket_config(
    builder: &LiteBucketBuilder,
    state: &Arc<std::sync::Mutex<ResolvedProviderState>>,
    config: &mut Config,
    env: &Env,
) {
    // Resolve VFS defaults using `env: &Env` (includes `.env` before `dotenv::export`) merged under
    // explicit `LiteBucketBuilder` overrides, and register the selective `"litebucket-router"`
    // default VFS (plus named `"litebucket"` URI VFS) so `laravel-rust 0.3`'s `rusqlite` driver
    // routes LiteBucket `;prefix=` URIs to S3/R2 while passing plain local SQLite files directly
    // to the native OS VFS without ever hijacking them into S3!
    let resolved_defaults = builder.resolve_defaults_with_env(env);
    litebucket_vfs::set_global_ram_cache_mb(resolved_defaults.ram_cache_mb);
    litebucket_vfs::register_router_default_vfs_with_defaults(resolved_defaults);

    let mut config_error: Option<String> = None;
    let mut translated_any_connection = false;
    for conn in config.database.connections.values_mut() {
        if let laravel::config::database::Source::Url(url) = &conn.source {
            match try_translate_litebucket_url(url)
                .and_then(|opt| match opt {
                    Some(t) => Ok(Some(t)),
                    None => normalize_legacy_sqlite_vfs_url(url),
                }) {
                Ok(Some(translated)) => {
                    conn.source = laravel::config::database::Source::Url(translated);
                    translated_any_connection = true;
                }
                Ok(None) => {}
                Err(e) => {
                    if config_error.is_none() {
                        config_error = Some(e);
                    }
                }
            }
        }
    }

    let env_url_translated = match env_non_empty(env, "DATABASE_URL") {
        Some(raw) => match try_translate_litebucket_url(&raw)
            .and_then(|opt| match opt {
                Some(t) => Ok(Some(t)),
                None => normalize_legacy_sqlite_vfs_url(&raw),
            }) {
            Ok(opt) => opt,
            Err(e) => {
                if config_error.is_none() {
                    config_error = Some(e);
                }
                None
            }
        },
        None => None,
    };

    let default_name = config.database.default.clone();
    let default_is_litebucket = default_name.eq_ignore_ascii_case("litebucket");

    // The injected overlay must win even if a custom app config pre-populated
    // the default connection with a live SQLite or cloud URL.
    if let Some(url) = env_url_translated.as_ref()
        && extract_url_param(url, &["overlay"]).is_some()
        && let Some(conn) = config.database.connections.get_mut(&default_name)
    {
        conn.source = laravel::config::database::Source::Url(url.clone());
    }

    // When `DB_CONNECTION=litebucket`, ensure the `"litebucket"` connection is configured as a
    // LiteBucket VFS URL even if a leftover non-litebucket `DATABASE_URL` (e.g. local SQLite)
    // existed in `.env` or the process environment.
    if default_is_litebucket {
        let already_lb = config
            .database
            .connections
            .get(&default_name)
            .is_some_and(|c| source_uses_litebucket_vfs(&c.source));
        if !already_lb {
            let lb_url = env_url_translated.clone().unwrap_or_else(|| {
                let prefix = default_prefix_from_env(env, None);
                database_url(&prefix)
            });
            match config.database.connections.get_mut(&default_name) {
                Some(conn) => {
                    conn.source = laravel::config::database::Source::Url(lb_url);
                }
                None => {
                    config.database.add_connection(
                        default_name.clone(),
                        laravel::config::database::ConnectionConfig::new(lb_url),
                    );
                }
            }
        }
    }

    let default_conn_uses_lb = config
        .database
        .connections
        .get(&default_name)
        .is_some_and(|c| source_uses_litebucket_vfs(&c.source));

    let vfs_mode = builder.default_vfs.unwrap_or_else(|| {
        translated_any_connection
            || default_is_litebucket
            || default_conn_uses_lb
            || is_cloud_mode_from_env(env)
    });

    if vfs_mode && !config.database.connections.contains_key(&default_name) {
        let lb_url = env_url_translated.unwrap_or_else(|| {
            let prefix = default_prefix_from_env(env, None);
            database_url(&prefix)
        });
        config.database.add_connection(
            default_name.clone(),
            laravel::config::database::ConnectionConfig::new(lb_url),
        );
    }

    let advertise_addr_present = env_non_empty(env, "LITEBUCKET_ADVERTISE_ADDR").is_some();
    let resolved_fwd_prefix = if builder.overrides.write_forwarding_prefix {
        builder.write_forwarding_prefix.clone()
    } else {
        env_non_empty(env, "DATABASE_URL")
            .and_then(|u| parse_litebucket_url_ci(&u).map(|(p, _)| p))
            .or_else(|| env_non_empty(env, "LITEBUCKET_PREFIX"))
            .or_else(|| env_non_empty(env, "S3_PREFIX"))
            .or_else(|| builder.write_forwarding_prefix.clone())
    };
    {
        let mut g = state.lock().unwrap_or_else(|e| e.into_inner());
        g.overlay = config
            .database
            .connections
            .get(&default_name)
            .is_some_and(|conn| {
                matches!(&conn.source, laravel::config::database::Source::Url(url)
                if extract_url_param(url, &["overlay"]).is_some())
            });
        g.advertise_addr_present = advertise_addr_present;
        g.write_forwarding_prefix = resolved_fwd_prefix;
        g.cloud_mode_detected |= vfs_mode;
        if config_error.is_some() {
            g.config_error = config_error;
        }
    }

    let role = env_non_empty(env, "SQLITE_ROLE").unwrap_or_else(|| "primary".to_string());
    for (conn_name, conn) in config.database.connections.iter_mut() {
        if !is_sqlite_source(&conn.source) {
            continue;
        }
        let conn_url = match &conn.source {
            laravel::config::database::Source::Url(u) => Some(u.as_str()),
            _ => None,
        };
        let is_lb_conn = conn_url
            .map(|u| {
                u.contains("vfs=litebucket")
                    || u.starts_with("litebucket://")
                    || u.starts_with("s3ltx://")
            })
            .unwrap_or(false)
            || (vfs_mode && *conn_name == default_name);
        if is_lb_conn {
            let busy_pragma = compute_litebucket_busy_pragma(conn_url, env, resolved_defaults);
            push_pragma_idempotent(&mut conn.init_sql, busy_pragma, Some("PRAGMA busy_timeout"));
            push_pragma_idempotent(&mut conn.init_sql, "PRAGMA foreign_keys = ON", None);
        } else if !role.eq_ignore_ascii_case("standby") && *conn_name == default_name {
            // Guard Tier-1 PRAGMAs strictly on local SQLite URLs so Postgres/MySQL connections never fail!
            for pragma in [
                "PRAGMA journal_mode = WAL",
                "PRAGMA synchronous = NORMAL",
                "PRAGMA busy_timeout = 5000",
                "PRAGMA foreign_keys = ON",
            ] {
                push_pragma_idempotent(&mut conn.init_sql, pragma, None);
            }
        }
    }
}

impl ServiceProvider for LiteBucketServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        apply_litebucket_config(&self.builder, &self.state, config, env);
    }

    fn register(&self, app: &mut Registrar) {
        if !self.builder.write_forwarding_registered {
            let (overlay, adv_from_env, prefix_from_env) = {
                let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
                (
                    g.overlay,
                    g.advertise_addr_present,
                    g.write_forwarding_prefix.clone(),
                )
            };
            let enable_fwd = self
                .builder
                .write_forwarding
                .unwrap_or_else(|| adv_from_env || horizontal_mode_enabled());
            if enable_fwd && !overlay {
                let resolved_prefix = if self.builder.overrides.write_forwarding_prefix {
                    self.builder.write_forwarding_prefix.clone()
                } else {
                    prefix_from_env.or_else(|| self.builder.write_forwarding_prefix.clone())
                };
                let mw = match resolved_prefix {
                    Some(p) => WriteForwardingMiddleware::for_prefix(p),
                    None => WriteForwardingMiddleware::default(),
                };
                if self.builder.write_forwarding_on_web || self.builder.write_forwarding_on_api {
                    if self.builder.write_forwarding_on_web {
                        let mw_web = mw.clone();
                        app.middleware().web(move |web| {
                            web.append(mw_web);
                        });
                    }
                    if self.builder.write_forwarding_on_api {
                        app.middleware().api(move |api| {
                            api.append(mw);
                        });
                    }
                } else {
                    app.middleware().prepend(mw);
                }
            }
        }
        app.commands()
            .add::<SqliteDoctor>()
            .add::<SqliteStatus>()
            .add::<SqliteInspect>()
            .add::<SqliteVerify>()
            .add::<SqliteRepair>()
            .add::<SqliteCompact>()
            .add::<SqliteHistory>()
            .add::<SqlitePitr>()
            .add::<SqliteRestore>()
            .add::<SqlitePull>()
            .add::<SqliteRekey>()
            .add::<SqliteClone>()
            .add::<SqliteBranch>()
            .add::<SqliteShred>();
    }

    async fn boot(&self, app: &laravel::container::Container) -> laravel::Result<()> {
        // Reclaim any orphaned ephemeral `l2-*.bin` files left behind by prior `SIGKILL`'d /
        // OOM-killed processes (advisory flock ensures live sibling processes are never touched).
        let cache_dir = std_env_non_empty("LITEBUCKET_DISK_CACHE_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(litebucket_vfs::default_disk_cache_dir);
        let _ = litebucket_vfs::sweep_orphaned_caches(&cache_dir);
        install_standby_push_hook();

        // Install a cooperative SIGTERM listener to flush all open LiteBucket DBs & release
        // write leases cleanly on container stop/redeploy/hibernation.
        #[cfg(unix)]
        if self.builder.install_shutdown_flush {
            static SIGTERM_INSTALLED: std::sync::atomic::AtomicBool =
                std::sync::atomic::AtomicBool::new(false);
            if SIGTERM_INSTALLED
                .compare_exchange(
                    false,
                    true,
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                )
                .is_ok()
                && let Ok(held) = laravel_console::console::signals::Listener::new(
                    laravel::console::Signal::Terminate,
                )
                && let Ok(mut sigterm) =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                // Laravel lets `SIGTERM` end the process at once when its last listener is gone, and
                // its server drops its own while the signal is still being handled. With one held for
                // good, the process always gets to upload its last commits.
                std::mem::forget(held);
                tokio::spawn(async move {
                    if sigterm.recv().await.is_some() {
                        let _ = tokio::task::spawn_blocking(begin_shutdown_drain).await;
                    }
                });
            }
        }

        let (config_err, cloud_from_config) = {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            (g.config_error.clone(), g.cloud_mode_detected)
        };
        if let Some(err) = config_err {
            return Err(laravel::Error::msg(err));
        }

        // Inspect resolved `app.config().database` so any raw/untranslated `litebucket://` URL
        // (for instance added by a later `with_config` callback) fails fast with an actionable error.
        let db_cfg = &app.config().database;
        let mut any_lb_vfs_connection = false;
        let mut all_local_overlays = true;
        for (name, conn) in &db_cfg.connections {
            if let laravel::config::database::Source::Url(url) = &conn.source {
                if is_litebucket_scheme(url) {
                    if let Err(e) = try_translate_litebucket_url(url) {
                        return Err(laravel::Error::msg(format!(
                            "database connection {name:?} has {e}"
                        )));
                    }
                    return Err(laravel::Error::msg(format!(
                        "database connection {name:?} still contains an untranslated litebucket:// URL ({url:?}); \
                         call `.with_litebucket()` after `.with_config(...)` or translate it with `laravel_litebucket::translate_litebucket_url(...)`"
                    )));
                }
                if url.to_ascii_lowercase().contains("vfs=litebucket") {
                    any_lb_vfs_connection = true;
                    all_local_overlays &= extract_url_param(url, &["prefix"]).as_deref()
                        == Some("local")
                        && extract_url_param(url, &["overlay"]).is_some();
                }
            }
        }

        let vfs_mode = self.builder.default_vfs.unwrap_or_else(|| {
            any_lb_vfs_connection
                || db_cfg.default.eq_ignore_ascii_case("litebucket")
                || cloud_from_config
                || is_cloud_mode()
        });
        if vfs_mode && (!any_lb_vfs_connection || !all_local_overlays) {
            S3Config::from_env().map_err(|e| {
                laravel::Error::msg(format!(
                    "LiteBucket Cloud VFS (DATABASE_URL=litebucket://...) requires valid S3/R2 bucket credentials: {e}"
                ))
            })?;
            let _ = laravel::db::query!("SELECT 1").select().await;
        }
        Ok(())
    }
}

/// Live S3/R2 doctor check: verifies bucket access, `If-None-Match: *` 412 fencing,
/// `If-Match` ETag CAS, HTTP Range 206 reads, DELETE, and measures RTT.
#[derive(clap::Parser)]
#[command(name = "sqlite:doctor", about = "Verify S3/R2 bucket access, 412 CAS fencing, and RTT")]
pub struct SqliteDoctor;

#[laravel::console::command]
impl SqliteDoctor {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let s3 = S3Client::new(s3_cfg).map_err(|e| laravel::Error::msg(e.to_string()))?;
        let report = s3.doctor_check().await;
        console.line(serde_json::to_string_pretty(&report).unwrap_or_default());
        Ok(if report.ok { 0 } else { 1 })
    }
}

fn resolve_tenant_key_id(cli_tid: Option<String>) -> Option<String> {
    cli_tid
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("LITEBUCKET_TENANT_KEY_ID")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
}

fn resolve_prefix_and_tenant(
    cli_prefix: Option<String>,
    cli_tenant: Option<String>,
    cli_tid: Option<String>,
) -> Result<(String, Option<String>), String> {
    let clean_prefix = cli_prefix.filter(|s| !s.trim().is_empty());
    let clean_tid = cli_tid.filter(|s| !s.trim().is_empty());
    if let Some(raw_tenant) = cli_tenant.filter(|s| !s.trim().is_empty()) {
        let slug = sanitize_tenant_id(&raw_tenant)?;
        let prefix = clean_prefix.unwrap_or_else(|| format!("tenants/{slug}/main"));
        let tid = clean_tid.or(Some(slug));
        Ok((prefix, tid))
    } else {
        Ok((default_prefix(clean_prefix)?, resolve_tenant_key_id(clean_tid)))
    }
}

fn resolve_compact_retention(
    cli_retain: Option<u64>,
    cli_retain_hours: Option<u64>,
) -> (u64, u64) {
    let defaults = litebucket_vfs::default_vfs_defaults();
    let retain_txids = cli_retain
        .or_else(|| {
            std::env::var("LITEBUCKET_RETAIN_TXIDS")
                .ok()
                .and_then(|s| s.trim().parse().ok())
        })
        .or(defaults.retain_txids)
        .unwrap_or(32);
    let retain_hours = cli_retain_hours
        .or_else(|| {
            std::env::var("LITEBUCKET_RETAIN_HOURS")
                .ok()
                .and_then(|s| s.trim().parse().ok())
        })
        .unwrap_or(defaults.retain_hours);
    (retain_txids, retain_hours)
}

fn apply_history_limit<T>(mut frames: Vec<T>, limit: Option<usize>) -> Vec<T> {
    if let Some(n) = limit {
        if n == 0 {
            frames.clear();
        } else if frames.len() > n {
            let drain_end = frames.len() - n;
            frames.drain(..drain_end);
        }
    }
    frames
}

/// Print live S3/R2 lease status and LiteBucket LTX chain status.
#[derive(clap::Parser)]
#[command(name = "sqlite:status", about = "Show LiteBucket lease and LTX chain status")]
pub struct SqliteStatus {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main` and `--tenant-key-id <slug>`.
    #[arg(long)]
    pub tenant: Option<String>,
    #[arg(long)]
    pub lease_key: Option<String>,
    #[arg(long)]
    pub tenant_key_id: Option<String>,
}

fn parse_status_lease_json(body: &[u8]) -> Option<serde_json::Value> {
    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(body)
        && let Some(obj) = val.as_object()
        && let Some(owner) = obj.get("owner").and_then(|v| v.as_str())
        && let Some(epoch) = obj.get("epoch").and_then(|v| v.as_u64())
        && let Some(expires_at_ms) = obj.get("expires_at_ms").and_then(|v| v.as_i64())
    {
        let yield_to = obj
            .get("yield_to")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let owner_addr = obj
            .get("owner_addr")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        return Some(serde_json::json!({
            "owner": owner,
            "epoch": epoch,
            "expires_at_ms": expires_at_ms,
            "yield_to": yield_to,
            "owner_addr": owner_addr,
        }));
    }
    serde_json::from_slice::<litebucket_cas::LeaseRecord>(body)
        .ok()
        .and_then(|rec| serde_json::to_value(rec).ok())
}

#[laravel::console::command]
impl SqliteStatus {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let (prefix, tid) = resolve_prefix_and_tenant(self.prefix, self.tenant, self.tenant_key_id)
            .map_err(laravel::Error::msg)?;
        let lease_key = self
            .lease_key
            .or_else(|| std::env::var("LEASE_KEY").ok())
            .unwrap_or_else(|| format!("{}/write_lock.json", prefix.trim_end_matches('/')));

        let s3 = S3Client::new(s3_cfg.clone()).map_err(|e| laravel::Error::msg(e.to_string()))?;
        let lease_snap = match s3.get_object(&lease_key).await {
            Ok(obj) => parse_status_lease_json(&obj.body),
            Err(_) => None,
        };

        let vfs_stats = tokio::task::spawn_blocking(move || {
            let mut opts = S3VfsOptions::new(&prefix);
            opts.tenant_key_id = tid;
            S3SqliteDb::open(s3_cfg, opts).map(|d| d.stats())
        })
        .await
        .ok()
        .and_then(|r| r.ok());

        console.line(
            serde_json::json!({
                "lease": lease_snap,
                "litebucket": vfs_stats,
            })
            .to_string(),
        );
        Ok(0)
    }
}

/// Cold-boot verify a LiteBucket database in S3/R2: checks `PRAGMA integrity_check` and full CRC64 LTX chain.
#[derive(clap::Parser)]
#[command(name = "sqlite:verify", about = "Verify SQLite integrity_check and CRC64 LTX chain in S3/R2")]
pub struct SqliteVerify {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main` and `--tenant-key-id <slug>`.
    #[arg(long)]
    pub tenant: Option<String>,
    #[arg(long)]
    pub tenant_key_id: Option<String>,
}

#[laravel::console::command]
impl SqliteVerify {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let (prefix, tid) = resolve_prefix_and_tenant(self.prefix, self.tenant, self.tenant_key_id)
            .map_err(laravel::Error::msg)?;

        let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
            let mut opts = S3VfsOptions::new(&prefix);
            opts.tenant_key_id = tid;
            let db = S3SqliteDb::open(s3_cfg, opts).map_err(|e| e.to_string())?;
            let rows: Vec<String> = {
                let mut stmt = db
                    .conn()
                    .prepare("PRAGMA integrity_check;")
                    .map_err(|e| e.to_string())?;
                stmt.query_map([], |r| r.get::<_, String>(0))
                    .map_err(|e| e.to_string())?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| e.to_string())?
            };
            let ok = rows.len() == 1 && rows[0] == "ok";
            let check = if ok {
                "ok".to_string()
            } else {
                rows.join("; ")
            };
            let max_txid = db.verify_ltx_chain().map_err(|e| e.to_string())?;
            let commit_pages = db.stats().commit_pages;
            let non_empty = max_txid > 0 && commit_pages > 0;
            let final_ok = ok && non_empty;
            let final_check = if !non_empty {
                "empty prefix (no database found)".to_string()
            } else {
                check
            };
            Ok(serde_json::json!({
                "ok": final_ok,
                "prefix": prefix,
                "integrity_check": final_check,
                "verified_ltx_max_txid": max_txid,
                "commit_pages": commit_pages,
            }))
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;

        console.line(report.to_string());
        Ok(if report["ok"].as_bool().unwrap_or(false) { 0 } else { 1 })
    }
}

/// Self-healing SQLite index/freelist repair (`REINDEX;` + optional `VACUUM;`) for a live LiteBucket database.
#[derive(clap::Parser)]
#[command(name = "sqlite:repair", about = "Check integrity and auto-repair corrupt SQLite indexes via REINDEX / VACUUM")]
pub struct SqliteRepair {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main` and `--tenant-key-id <slug>`.
    #[arg(long)]
    pub tenant: Option<String>,
    #[arg(long)]
    pub tenant_key_id: Option<String>,
}

#[laravel::console::command]
impl SqliteRepair {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let (prefix, tid) = resolve_prefix_and_tenant(self.prefix, self.tenant, self.tenant_key_id)
            .map_err(laravel::Error::msg)?;

        let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
            let store: Arc<dyn BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
            let enc_key = EncryptionKey::from_env().map_err(|e| e.to_string())?;
            let rep = repair_prefix_with_store_opts(store, &prefix, enc_key, tid)
                .map_err(|e| e.to_string())?;
            serde_json::to_value(rep).map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;

        console.line(report.to_string());
        Ok(if report["ok"].as_bool().unwrap_or(false) { 0 } else { 1 })
    }
}

/// Compact the LiteBucket LTX history into a snapshot via monotonic CAS on `manifest.json`
/// and garbage-collect superseded LTX/snapshot files outside `--retain` / `--retain-hours`.
#[derive(clap::Parser)]
#[command(name = "sqlite:compact", about = "Compact LTX history into snapshot chunks and GC old frames")]
pub struct SqliteCompact {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main` and `--tenant-key-id <slug>`.
    #[arg(long)]
    pub tenant: Option<String>,
    /// Minimum historical LTX transactions to retain (defaults to `LITEBUCKET_RETAIN_TXIDS` / builder / 32).
    #[arg(long)]
    pub retain: Option<u64>,
    /// Minimum PITR retention window in hours (defaults to `LITEBUCKET_RETAIN_HOURS` / builder / 0).
    #[arg(long)]
    pub retain_hours: Option<u64>,
    #[arg(long)]
    pub tenant_key_id: Option<String>,
}

#[laravel::console::command]
impl SqliteCompact {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let (prefix, tid) = resolve_prefix_and_tenant(self.prefix, self.tenant, self.tenant_key_id)
            .map_err(laravel::Error::msg)?;
        let (retain_txids, retain_hours) = resolve_compact_retention(self.retain, self.retain_hours);

        let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
            let mut opts = S3VfsOptions::new(&prefix);
            opts.retain_txids = retain_txids;
            opts.retain_duration_secs = retain_hours.saturating_mul(3_600);
            opts.tenant_key_id = tid;
            let db = S3SqliteDb::open(s3_cfg, opts).map_err(|e| e.to_string())?;
            let r = db.compact_and_gc().map_err(|e| e.to_string())?;
            Ok(serde_json::to_value(r).unwrap())
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;

        console.line(report.to_string());
        Ok(0)
    }
}

/// Run a read-only point-in-time recovery (PITR) query pinned at a historical `--txid` or `--at` timestamp.
#[derive(clap::Parser)]
#[command(name = "sqlite:pitr", about = "Run a read-only time-travel query pinned to a historical txid or timestamp")]
pub struct SqlitePitr {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main` and `--tenant-key-id <slug>`.
    #[arg(long)]
    pub tenant: Option<String>,
    #[arg(long)]
    pub txid: Option<u64>,
    #[arg(long, allow_hyphen_values = true)]
    pub at: Option<String>,
    #[arg(long)]
    pub tenant_key_id: Option<String>,
    #[arg(long, default_value = "SELECT COUNT(*) FROM sqlite_master")]
    pub sql: String,
}

#[laravel::console::command]
impl SqlitePitr {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let (prefix, tid) = resolve_prefix_and_tenant(self.prefix, self.tenant, self.tenant_key_id)
            .map_err(laravel::Error::msg)?;
        let txid_opt = self.txid;
        let at_opt = self.at;
        let sql = self.sql;

        let res = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
            let resolved_txid = match (txid_opt, at_opt) {
                (Some(t), _) => t,
                (None, Some(at)) => {
                    let ts_ms = litebucket_vfs::parse_pitr_timestamp(&at, FencedLease::now_ms())?;
                    let store: Arc<dyn BlockingObjectStore> =
                        Arc::new(BlockingS3Client::new(s3_cfg.clone()).map_err(|e| e.to_string())?);
                    litebucket_vfs::resolve_txid_at_timestamp_with_store(store, &prefix, ts_ms)
                        .map_err(|e| e.to_string())?
                        .ok_or_else(|| format!("no transaction found at or before {at:?}"))?
                        .txid
                }
                (None, None) => return Err("provide either --txid <N> or --at <timestamp|-10m>".into()),
            };
            let mut opts = S3VfsOptions::new(&prefix);
            opts.pin_txid = Some(resolved_txid);
            opts.tenant_key_id = tid;
            let db = S3SqliteDb::open(s3_cfg, opts).map_err(|e| e.to_string())?;
            // Lockdown PITR inspection query: prevent ATTACH DATABASE from reaching local DBs or
            // other tenant prefixes and enforce SQLite defensive/read-only mode.
            let _ = db
                .conn()
                .set_limit(litebucket_vfs::rusqlite::limits::Limit::SQLITE_LIMIT_ATTACHED, 0);
            let _ = db.conn().set_db_config(
                litebucket_vfs::rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE,
                true,
            );
            let _ = db.conn().execute_batch("PRAGMA query_only = ON;");
            let val: String = db
                .conn()
                .query_row(&sql, [], |r| {
                    if let Ok(n) = r.get::<_, i64>(0) {
                        Ok(n.to_string())
                    } else {
                        r.get::<_, String>(0)
                    }
                })
                .map_err(|e| e.to_string())?;
            Ok(serde_json::json!({
                "prefix": prefix,
                "pin_txid": resolved_txid,
                "sql": sql,
                "result": val,
            }))
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;

        console.line(res.to_string());
        Ok(0)
    }
}

/// `sqlite:restore` — non-destructive in-place PITR rollback (appends historical state at `head + 1`).
#[derive(clap::Parser)]
#[command(name = "sqlite:restore", about = "Non-destructive in-place PITR restore to a historical --txid or --at timestamp")]
pub struct SqliteRestore {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main` and `--tenant-key-id <slug>`.
    #[arg(long)]
    pub tenant: Option<String>,
    #[arg(long)]
    pub txid: Option<u64>,
    #[arg(long, allow_hyphen_values = true)]
    pub at: Option<String>,
    #[arg(long)]
    pub tenant_key_id: Option<String>,
}

#[laravel::console::command]
impl SqliteRestore {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let (prefix, tid) = resolve_prefix_and_tenant(self.prefix, self.tenant, self.tenant_key_id)
            .map_err(laravel::Error::msg)?;
        let txid_opt = self.txid;
        let at_opt = self.at;

        let rep = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let store: Arc<dyn BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
            let resolved_txid = match (txid_opt, at_opt) {
                (Some(t), _) => t,
                (None, Some(at)) => {
                    let ts_ms = litebucket_vfs::parse_pitr_timestamp(&at, FencedLease::now_ms())?;
                    litebucket_vfs::resolve_txid_at_timestamp_with_store(Arc::clone(&store), &prefix, ts_ms)
                        .map_err(|e| e.to_string())?
                        .ok_or_else(|| format!("no transaction found at or before {at:?}"))?
                        .txid
                }
                (None, None) => return Err("provide either --txid <N> or --at <timestamp|-10m>".into()),
            };
            let base_key = EncryptionKey::from_env()?;
            let key = match (base_key, tid) {
                (Some(k), Some(t)) => Some(k.derive_for_tenant(&t)?),
                (Some(k), None) => Some(k),
                (None, _) => None,
            };
            litebucket_vfs::restore_in_place_with_store(store, &prefix, resolved_txid, key)
                .map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;
        console.line(serde_json::to_string_pretty(&rep).unwrap_or_default());
        Ok(0)
    }
}

/// `sqlite:pull` — materialize a LiteBucket S3/R2 database (live head or historical `--txid`/`--at`
/// PITR snapshot) to a local `.sqlite3` file and verify `PRAGMA integrity_check == ok`.
#[derive(clap::Parser)]
#[command(name = "sqlite:pull", about = "Download a LiteBucket S3/R2 database to a local .sqlite3 file")]
pub struct SqlitePull {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main` and `--tenant-key-id <slug>`.
    #[arg(long)]
    pub tenant: Option<String>,
    #[arg(short = 'o', long, default_value = "pulled.sqlite3")]
    pub out: std::path::PathBuf,
    #[arg(long)]
    pub txid: Option<u64>,
    #[arg(long, allow_hyphen_values = true)]
    pub at: Option<String>,
    #[arg(long)]
    pub tenant_key_id: Option<String>,
}

#[laravel::console::command]
impl SqlitePull {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let (prefix, tid) = resolve_prefix_and_tenant(self.prefix, self.tenant, self.tenant_key_id)
            .map_err(laravel::Error::msg)?;
        let out_path = self.out;
        let txid_opt = self.txid;
        let at_opt = self.at;

        let rep = tokio::task::spawn_blocking(move || -> Result<PullReport, String> {
            let store: Arc<dyn BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
            let pin_txid = match (txid_opt, at_opt) {
                (Some(t), _) => Some(t),
                (None, Some(at)) => {
                    let ts_ms = litebucket_vfs::parse_pitr_timestamp(&at, FencedLease::now_ms())?;
                    let frame = litebucket_vfs::resolve_txid_at_timestamp_with_store(
                        Arc::clone(&store),
                        &prefix,
                        ts_ms,
                    )
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("no transaction found at or before {at:?}"))?;
                    Some(frame.txid)
                }
                (None, None) => None,
            };
            let base_key = EncryptionKey::from_env()?;
            let key = match (base_key, tid) {
                (Some(k), Some(t)) => Some(k.derive_for_tenant(&t)?),
                (Some(k), None) => Some(k),
                (None, _) => None,
            };
            litebucket_vfs::pull_sqlite_file_with_store_opts(
                store,
                &prefix,
                &out_path,
                pin_txid,
                key,
            )
            .map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;

        console.line(serde_json::to_string_pretty(&rep).unwrap_or_default());
        Ok(if rep.integrity_check == "ok" { 0 } else { 1 })
    }
}

/// `sqlite:rekey` — re-encrypts a database under a new key (`LITEBUCKET_PREVIOUS_ENCRYPTION_KEY` -> `LITEBUCKET_ENCRYPTION_KEY`).
#[derive(clap::Parser)]
#[command(name = "sqlite:rekey", about = "Re-encrypt a LiteBucket prefix under a new key. Stop the app's writes first")]
pub struct SqliteRekey {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main` and `--tenant-key-id <slug>`.
    #[arg(long)]
    pub tenant: Option<String>,
    #[arg(long)]
    pub tenant_key_id: Option<String>,
}

#[laravel::console::command]
impl SqliteRekey {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let (prefix, tid) = resolve_prefix_and_tenant(self.prefix, self.tenant, self.tenant_key_id)
            .map_err(laravel::Error::msg)?;
        let new_raw = std::env::var("LITEBUCKET_ENCRYPTION_KEY")
            .map_err(|_| laravel::Error::msg("LITEBUCKET_ENCRYPTION_KEY must be set"))?;
        let prev_raw = std::env::var("LITEBUCKET_PREVIOUS_ENCRYPTION_KEY")
            .ok()
            .filter(|s| !s.trim().is_empty());

        let rep = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let store: Arc<dyn BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
            let base_new = EncryptionKey::parse(&new_raw)?;
            let new_key = match &tid {
                Some(t) => base_new.derive_for_tenant(t)?,
                None => base_new,
            };
            let prev_key = match prev_raw {
                Some(raw) => {
                    let base_prev = EncryptionKey::parse(&raw)?;
                    Some(match &tid {
                        Some(t) => base_prev.derive_for_tenant(t)?,
                        None => base_prev,
                    })
                }
                None => None,
            };
            litebucket_vfs::rekey_prefix_with_store(store, &prefix, new_key, prev_key)
                .map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;
        console.line(serde_json::to_string_pretty(&rep).unwrap_or_default());
        Ok(0)
    }
}

/// `sqlite:history` — list restorable PITR transactions and ISO-8601 timestamps in S3/R2.
#[derive(clap::Parser)]
#[command(name = "sqlite:history", about = "List restorable PITR transactions & timestamps in S3/R2")]
pub struct SqliteHistory {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main`.
    #[arg(long)]
    pub tenant: Option<String>,
    /// Show only the most recent N history entries.
    #[arg(long)]
    pub limit: Option<usize>,
}

#[laravel::console::command]
impl SqliteHistory {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let (prefix, _) =
            resolve_prefix_and_tenant(self.prefix, self.tenant, None).map_err(laravel::Error::msg)?;
        let limit = self.limit;
        let frames = tokio::task::spawn_blocking(move || {
            litebucket_vfs::list_ltx_history(s3_cfg, &prefix).map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;
        let frames = apply_history_limit(frames, limit);
        console.line(serde_json::to_string_pretty(&frames).unwrap_or_default());
        Ok(0)
    }
}

/// `sqlite:inspect` — inspect bucket health, size, chunks, PITR window, encryption, and active lease.
#[derive(clap::Parser)]
#[command(name = "sqlite:inspect", about = "Inspect LiteBucket S3/R2 database health, chunks, and PITR window")]
pub struct SqliteInspect {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main`.
    #[arg(long)]
    pub tenant: Option<String>,
}

#[laravel::console::command]
impl SqliteInspect {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let (prefix, _) =
            resolve_prefix_and_tenant(self.prefix, self.tenant, None).map_err(laravel::Error::msg)?;
        let rep = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let store: Arc<dyn BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
            litebucket_vfs::inspect_prefix_with_store(store, &prefix).map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;
        console.line(serde_json::to_string_pretty(&rep).unwrap_or_default());
        Ok(0)
    }
}

/// `sqlite:clone` — clone an S3/R2 prefix (zero-download S3 CopyObject or redacted/re-keyed SQL clone).
#[derive(clap::Parser)]
#[command(name = "sqlite:clone", about = "Clone a LiteBucket S3/R2 prefix (zero-copy, cross-tenant re-key, or redacted)")]
pub struct SqliteClone {
    #[arg(long)]
    pub from: String,
    #[arg(long)]
    pub to: String,
    #[arg(long)]
    pub redact: Option<String>,
    /// Shared tenant key ID (used for both source and destination unless overridden below).
    #[arg(long)]
    pub tenant_key_id: Option<String>,
    /// Source tenant key ID for cross-tenant HKDF cloning (decrypts source with this tenant key).
    #[arg(long)]
    pub from_tenant_key_id: Option<String>,
    /// Destination tenant key ID for cross-tenant HKDF cloning (re-encrypts clone with this tenant key).
    #[arg(long)]
    pub to_tenant_key_id: Option<String>,
    /// Replace a database that is there already. Stop every app that has it open first, and start it again
    /// afterwards: a running app can write its old database back over the new one, without an error.
    #[arg(long)]
    pub force: bool,
}

#[laravel::console::command]
impl SqliteClone {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let from = self.from;
        let to = self.to;
        let redact = self.redact;
        let default_tid = resolve_tenant_key_id(self.tenant_key_id);
        let src_tid = self
            .from_tenant_key_id
            .filter(|s| !s.trim().is_empty())
            .or_else(|| default_tid.clone());
        let dst_tid = self
            .to_tenant_key_id
            .filter(|s| !s.trim().is_empty())
            .or(default_tid);
        let force = self.force;
        let rep = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let store: Arc<dyn BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
            let base_key = EncryptionKey::from_env()?;
            let src_key = match (&base_key, &src_tid) {
                (Some(k), Some(t)) => Some(k.derive_for_tenant(t)?),
                (Some(k), None) => Some(k.clone()),
                (None, _) => None,
            };
            let dst_key = match (&base_key, &dst_tid) {
                (Some(k), Some(t)) => Some(k.derive_for_tenant(t)?),
                (Some(k), None) => Some(k.clone()),
                (None, _) => None,
            };
            let same_key = base_key.is_none() || src_tid == dst_tid;
            let sql = match redact {
                Some(path) => Some(std::fs::read_to_string(path).map_err(|e| e.to_string())?),
                None => None,
            };
            litebucket_vfs::clone_sqlite_prefix_with_store_keys(
                store,
                &from,
                &to,
                None,
                sql.as_deref(),
                force,
                src_key,
                dst_key,
                same_key,
            )
            .map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;
        console.line(serde_json::to_string_pretty(&rep).unwrap_or_default());
        Ok(0)
    }
}

/// `sqlite:branch` — instant 1-PUT virtual CoW S3/R2 database branch (zero chunk copies from live
/// head; pass `--copy` to materialize an independent `CopyObject` clone, or `--txid`/`--at` for PITR).
#[derive(clap::Parser)]
#[command(name = "sqlite:branch", about = "Create an instant S3/R2 database branch (1-PUT virtual CoW, --copy, or PITR)")]
pub struct SqliteBranch {
    #[arg(long)]
    pub from: String,
    #[arg(long)]
    pub to: String,
    #[arg(long)]
    pub txid: Option<u64>,
    #[arg(long, allow_hyphen_values = true)]
    pub at: Option<String>,
    #[arg(long)]
    pub tenant_key_id: Option<String>,
    /// Materialize independent server-side `CopyObject` chunks instead of a 1-PUT virtual CoW branch.
    #[arg(long)]
    pub copy: bool,
    /// Replace a database that is there already. Stop every app that has it open first, and start it again
    /// afterwards: a running app can write its old database back over the new one, without an error.
    #[arg(long)]
    pub force: bool,
}

#[laravel::console::command]
impl SqliteBranch {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let from = self.from;
        let to = self.to;
        let txid_opt = self.txid;
        let at_opt = self.at;
        let tid = resolve_tenant_key_id(self.tenant_key_id);
        let copy = self.copy;
        let force = self.force;
        let rep = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let store: Arc<dyn BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
            let pin_txid = match (txid_opt, at_opt) {
                (Some(t), _) => Some(t),
                (None, Some(at)) => {
                    let ts_ms = litebucket_vfs::parse_pitr_timestamp(&at, FencedLease::now_ms())?;
                    let frame = litebucket_vfs::resolve_txid_at_timestamp_with_store(
                        Arc::clone(&store),
                        &from,
                        ts_ms,
                    )
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("no transaction found at or before {at:?}"))?;
                    Some(frame.txid)
                }
                (None, None) => None,
            };
            let base_key = EncryptionKey::from_env()?;
            let key = match (base_key, tid) {
                (Some(k), Some(t)) => Some(k.derive_for_tenant(&t)?),
                (Some(k), None) => Some(k),
                (None, _) => None,
            };
            if copy {
                litebucket_vfs::clone_sqlite_prefix_with_store_keys(
                    store,
                    &from,
                    &to,
                    pin_txid,
                    None,
                    force,
                    key.clone(),
                    key,
                    true,
                )
            } else {
                litebucket_vfs::branch_sqlite_prefix_with_store_keys(
                    store,
                    &from,
                    &to,
                    pin_txid,
                    force,
                    key.clone(),
                    key,
                    true,
                )
            }
            .map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;
        console.line(serde_json::to_string_pretty(&rep).unwrap_or_default());
        Ok(0)
    }
}

fn why_not_shredded(prefix: &str, e: VfsError) -> String {
    match e {
        VfsError::DatabasesBelow { .. } => {
            let prefix = litebucket_vfs::in_quotes(prefix);
            format!("{e}. To delete them as well: cargo run -- sqlite:shred --prefix {prefix} --yes --with-databases-below")
        }
        e => e.to_string(),
    }
}

/// `sqlite:shred` — delete the database at `--prefix` or of `--tenant`, and its branches below that name.
#[derive(clap::Parser)]
#[command(name = "sqlite:shred", about = "Delete the LiteBucket database at --prefix from the bucket, and its branches below that name. If other databases lie below it, nothing is deleted, and the error names them. Old versions that the bucket keeps, and copies, stay")]
pub struct SqliteShred {
    #[arg(long)]
    pub prefix: Option<String>,
    /// Tenant slug shortcut: auto-wires `--prefix tenants/<slug>/main`.
    #[arg(long)]
    pub tenant: Option<String>,
    /// Really delete it. Stop every app that has the database open first, or it can write all of the old rows back, without a message.
    #[arg(long)]
    pub yes: bool,
    /// Delete the other databases below that name as well.
    #[arg(long)]
    pub with_databases_below: bool,
}

#[laravel::console::command]
impl SqliteShred {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        use litebucket_vfs::{shred_prefix_with_databases_below, shred_prefix_with_store};
        let shred = if self.with_databases_below { shred_prefix_with_databases_below } else { shred_prefix_with_store };
        if !self.yes {
            return Err(laravel::Error::msg("refusing to shred prefix without --yes"));
        }
        let prefix = if let Some(p) = self.prefix.filter(|s| !s.trim().is_empty()) {
            p
        } else if let Some(t) = self.tenant.filter(|s| !s.trim().is_empty()) {
            let slug = sanitize_tenant_id(&t).map_err(laravel::Error::msg)?;
            format!("tenants/{slug}/main")
        } else {
            return Err(laravel::Error::msg(
                "provide either --prefix <prefix> or --tenant <slug>",
            ));
        };
        let s3_cfg = S3Config::from_env().map_err(|e| laravel::Error::msg(e.to_string()))?;
        let rep = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let store: Arc<dyn BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
            shred(store, &prefix).map_err(|e| why_not_shredded(&prefix, e))
        })
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?
        .map_err(laravel::Error::msg)?;
        console.line(serde_json::to_string_pretty(&rep).unwrap_or_default());
        Ok(if rep.remaining_objects == 0 { 0 } else { 1 })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yes_no_and_the_mode_are_read_as_in_the_library() {
        for text in ["1", "true", "YES", "y", " on ", "Enabled", "0", "False", "no", "n", "off", "disabled", "sure", ""] {
            assert_eq!(parse_optional_bool_str(text), litebucket_cas::settings::yes_or_no(text), "{text}");
        }
        // It used to be batched, and then a commit that said OK can be lost.
        assert!(matches!(parse_optional_sync_mode("stict"), Some(SyncMode::Strict)));
        assert!(matches!(parse_optional_sync_mode("write_back"), Some(SyncMode::Batched)));
        assert!(parse_optional_sync_mode(" ").is_none());
    }
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn with_retry_retries_busy_and_412_then_succeeds() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let a = Arc::clone(&attempts);
        let res = with_retry(4, move || {
            let a = Arc::clone(&a);
            async move {
                let n = a.fetch_add(1, Ordering::SeqCst);
                match n {
                    0 => Err(laravel::Error::msg("SQLITE_BUSY: database is locked")),
                    1 => Err(laravel::Error::msg("fenced by S3 412 Precondition Failed")),
                    _ => Ok(42usize),
                }
            }
        })
        .await;
        assert_eq!(res.unwrap(), 42);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn with_retry_does_not_retry_constraint_or_syntax_errors() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let a = Arc::clone(&attempts);
        let res: laravel::Result<()> = with_retry(5, move || {
            let a = Arc::clone(&a);
            async move {
                a.fetch_add(1, Ordering::SeqCst);
                Err(laravel::Error::msg("UNIQUE constraint failed: users.email"))
            }
        })
        .await;
        assert!(res.is_err());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn write_forwarding_middleware_routes_writes_to_primary_and_hides_internal_url() {
        use laravel::axum::{Router, routing::{get, post}};

        let _env_lock = env_test_mutex().lock().await;
        const KEYS: &[&str] = &[
            "APP_ENV",
            "LITEBUCKET_DEV_DEFAULTS",
            "LITEBUCKET_FORWARD_SECRET",
            "APP_KEY",
            "LITEBUCKET_ENCRYPTION_KEY",
            "LITEBUCKET_SECRET_ACCESS_KEY",
            "S3_SECRET_ACCESS_KEY",
            "LITESTREAM_SECRET_ACCESS_KEY",
            "FILESYSTEM_SECRET_ACCESS_KEY",
            "AWS_SECRET_ACCESS_KEY",
            "LITEBUCKET_ALLOWED_PEERS",
        ];
        struct Restore(Vec<(&'static str, Option<String>)>);
        impl Drop for Restore {
            fn drop(&mut self) {
                for (k, v) in &self.0 {
                    unsafe {
                        match v {
                            Some(val) => std::env::set_var(k, val),
                            None => std::env::remove_var(k),
                        }
                    }
                }
            }
        }
        let saved: Vec<_> = KEYS.iter().map(|&k| (k, std::env::var(k).ok())).collect();
        let _guard = Restore(saved);
        for &k in KEYS {
            unsafe {
                std::env::remove_var(k);
            }
        }
        unsafe {
            std::env::set_var("APP_ENV", "testing");
        }

        let primary_app = Router::new().route(
            "/posts",
            post(|headers: laravel::http::HeaderMap, body: String| async move {
                let fwd = headers
                    .get("x-litebucket-forwarded")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                (
                    laravel::http::StatusCode::CREATED,
                    format!("primary:fwd={fwd}:body={body}"),
                )
            }),
        );
        let primary_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_addr = primary_listener.local_addr().unwrap();
        let primary_url = format!("http://{primary_addr}");
        let primary_task = tokio::spawn(async move {
            let _ = laravel::axum::serve(primary_listener, primary_app).await;
        });

        let owner_for_mw = primary_url.clone();
        let replica_app = Router::new()
            .route("/posts", get(|| async { "local-read" }))
            .route("/posts", post(|| async { "local-write" }))
            .layer(laravel::axum::middleware::from_fn(move |req, next| {
                let owner = owner_for_mw.clone();
                write_forwarding_middleware_with_resolver(req, next, move || Some(owner))
            }));
        let replica_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let replica_addr = replica_listener.local_addr().unwrap();
        let replica_url = format!("http://{replica_addr}");
        let replica_task = tokio::spawn(async move {
            let _ = laravel::axum::serve(replica_listener, replica_app).await;
        });

        let client = reqwest::Client::new();
        let r_get = client.get(format!("{replica_url}/posts")).send().await.unwrap();
        assert_eq!(r_get.text().await.unwrap(), "local-read");

        let r_post = client
            .post(format!("{replica_url}/posts"))
            .body("hello-world")
            .send()
            .await
            .unwrap();
        assert_eq!(r_post.status().as_u16(), 201);
        assert_eq!(
            r_post.headers().get("x-litebucket-forwarded").unwrap().to_str().unwrap(),
            "1"
        );
        // Never leak internal pod IP/URL in response headers!
        assert!(r_post.headers().get("x-litebucket-forwarded-to").is_none());
        assert_eq!(r_post.text().await.unwrap(), "primary:fwd=1:body=hello-world");

        let r_loop = client
            .post(format!("{replica_url}/posts"))
            .header("x-litebucket-forwarded", "1")
            .body("loop")
            .send()
            .await
            .unwrap();
        assert_eq!(r_loop.text().await.unwrap(), "local-write");

        primary_task.abort();
        replica_task.abort();
    }

    #[cfg(feature = "tenanted")]
    #[test]
    fn tenanted_database_url_emits_sqlx_compatible_matrix_url_and_rejects_injection() {
        let tpl = tenanted_database_url("tenants/{tenant}/main");
        let cfg = laravel_tenanted::TenantConfig::new(tpl);
        let rendered = cfg.render_url("Acme_01").unwrap();
        assert_eq!(
            rendered,
            "sqlite://tenants/acme_01/main;prefix=tenants/acme_01/main;tenant_key_id=acme_01?mode=rwc&vfs=litebucket"
        );
        // Must NOT hardcode tuning knobs so LITEBUCKET_* env vars and LiteBucketBuilder defaults work!
        for forbidden in [
            "write_lease=",
            "refresh_ms=",
            "ram_cache_mb=",
            "disk_cache_mb=",
            "compact_every=",
            "retain_txids=",
            "retain_hours=",
            "disk_cache_persistent=",
            "warmup=",
            "hotlist=",
            "sync=",
        ] {
            assert!(
                !rendered.contains(forbidden),
                "URL must not hardcode {forbidden}: {rendered}"
            );
        }

        // Must preserve matrix parameters inside the path segment for `laravel-rust 0.3` / `rusqlite`!
        let path_part = rendered
            .strip_prefix("sqlite://")
            .unwrap()
            .split('?')
            .next()
            .unwrap();
        assert!(path_part.contains("prefix=tenants/acme_01/main"));
        assert!(path_part.contains("tenant_key_id=acme_01"));

        let app_db = database_url("app/main");
        assert_eq!(
            app_db,
            "sqlite://app/main;prefix=app/main?mode=rwc&vfs=litebucket"
        );

        let central = database_url_strict("central/main");
        assert_eq!(
            central,
            "sqlite://central/main;prefix=central/main;sync=strict?mode=rwc&vfs=litebucket"
        );

        let no_key = tenanted_database_url_with_opts("tenants/{tenant}/main", false);
        assert_eq!(
            no_key,
            "sqlite://tenants/{tenant}/main;prefix=tenants/{tenant}/main?mode=rwc&vfs=litebucket"
        );

        assert!(cfg.render_url("../evil").is_err());
        assert!(validate_prefix_template("tenants/../evil").is_err());
        assert!(validate_prefix_template("tenants/{tenant}?injected=1").is_err());
        assert!(validate_prefix_template("tenants/{tenant}&evil=1").is_err());
        assert!(validate_prefix_template("tenants/{tenant};evil=1").is_err());
        assert!(validate_prefix_template("tenants/%3Bendpoint=https://evil.tld").is_err());
        assert!(validate_prefix_template("tenants/%2E%2E/victim").is_err());
    }

    #[test]
    fn peer_base_url_validation_blocks_ssrf_and_metadata() {
        // Another test temporarily restricts LITEBUCKET_ALLOWED_PEERS to loopback.
        let _env_lock = env_test_mutex().blocking_lock();
        assert!(validate_peer_base_url("http://10.0.1.42:8080").is_ok());
        assert!(validate_peer_base_url("https://pod-2.internal:8443").is_ok());
        assert!(validate_peer_base_url("http://169.254.169.254").is_err());
        assert!(validate_peer_base_url("http://169.254.169.254/latest/meta-data").is_err());
        assert!(validate_peer_base_url("http://metadata.google.internal").is_err());
        assert!(validate_peer_base_url("http://user:pass@10.0.1.42:8080").is_err());
        assert!(validate_peer_base_url("file:///etc/passwd").is_err());
        assert!(validate_peer_base_url("http://10.0.1.42:8080?foo=bar").is_err());
    }

    #[test]
    fn with_litebucket_builder_and_sqlite_pragma_guard() {
        assert!(is_sqlite_url("sqlite://database/app.sqlite3?mode=rwc"));
        assert!(is_sqlite_url("sqlite://file:tenants/acme/main?vfs=litebucket"));
        assert!(!is_sqlite_url("postgres://user:pass@localhost:5432/app"));
        assert!(!is_sqlite_url("mysql://user:pass@localhost:3306/app"));

        let mut b = LiteBucketBuilder::from_env();
        b.sync_mode(SyncMode::Strict)
            .ram_cache_mb(160)
            .disk_cache_mb(128)
            .disk_cache_persistent(true)
            .warmup(WarmupMode::Hotlist)
            .hotlist(false)
            .write_lease(true)
            .compact_every(16)
            .retain_hours(168)
            .retain_txids(64)
            .write_forwarding_prefix("prod/main")
            .write_forwarding_on_web();
        assert_eq!(b.defaults.sync_mode, Some(SyncMode::Strict));
        assert_eq!(b.defaults.ram_cache_mb, 160);
        assert_eq!(b.defaults.disk_cache_mb, 128);
        assert!(b.defaults.disk_cache_persistent);
        assert_eq!(b.defaults.warmup_mode, WarmupMode::Hotlist);
        assert!(!b.defaults.hotlist);
        assert_eq!(b.defaults.compact_every_txids, 16);
        assert_eq!(b.defaults.retain_hours, 168);
        assert_eq!(b.defaults.retain_txids, Some(64));
        assert_eq!(b.write_forwarding_prefix.as_deref(), Some("prod/main"));
        assert!(b.write_forwarding_on_web);

        b.warmup(WarmupMode::Off).hotlist(true);
        assert_eq!(b.defaults.warmup_mode, WarmupMode::Off);
        assert!(b.defaults.hotlist);
    }

    #[test]
    fn sqlite_commands_refuse_an_unusable_database_url() {
        const EXPECTED: &str = "LITEBUCKET_TEST_EXPECTED_NAME";
        if let Ok(expected) = std::env::var(EXPECTED) {
            let name = |typed: Option<&str>| resolve_prefix_and_tenant(typed.map(String::from), None, None).map(|(name, _)| name);
            assert_eq!(name(Some("shop/typed")).as_deref(), Ok("shop/typed"));
            match name(None) {
                Ok(name) => assert_eq!(name, expected),
                Err(why) => assert!(expected.is_empty() && why.contains("nothing was done"), "{why}"),
            }
            return;
        }
        // Each in a process of its own: other tests read the same variable.
        for (url, also, expected) in [
            ("litebucket://x//y", "", ""),
            ("litebucket://shop/main?sync=strict", "", "shop/main"),
            ("sqlite://database/local.sqlite3", "", "app/db"),
            // `litebucket run` gives its child both.
            ("litebucket://50% off/main?sync=batched", "50% off/main", "50% off/main"),
            ("litebucket://50% off/main?sync=batched", "other", ""),
            // For many databases, so it names none.
            ("litebucket://tenants/%{tenant}/main", "shop/main", "shop/main"),
            ("litebucket://tenants/%{tenant}/main", "", ""),
        ] {
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "tests::sqlite_commands_refuse_an_unusable_database_url"])
                .env("DATABASE_URL", url)
                .env(EXPECTED, expected)
                .env("LITEBUCKET_PREFIX", also)
                .env_remove("S3_PREFIX")
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&child.stdout);
            assert!(child.status.success() && said.contains("1 passed"), "{url}: {said}");
        }
    }

    #[test]
    fn artisan_cli_tenant_shortcut_pitr_hyphens_limit_compact_and_pull() {
        use clap::Parser;

        // 1. `--tenant` auto-wires prefix + tenant_key_id and rejects traversal.
        let (p, tid) = resolve_prefix_and_tenant(None, Some("Acme_Corp".into()), None).unwrap();
        assert_eq!(p, "tenants/acme_corp/main");
        assert_eq!(tid.as_deref(), Some("acme_corp"));

        // Explicit --prefix / --tenant-key-id override tenant defaults cleanly.
        let (p2, tid2) = resolve_prefix_and_tenant(
            Some("orgs/acme_corp/db".into()),
            Some("acme_corp".into()),
            Some("custom-key".into()),
        )
        .unwrap();
        assert_eq!(p2, "orgs/acme_corp/db");
        assert_eq!(tid2.as_deref(), Some("custom-key"));

        assert!(resolve_prefix_and_tenant(None, Some("../escape".into()), None).is_err());

        // 2. `sqlite:compact` parses `--retain-hours`, `--retain`, `--tenant`.
        let compact = SqliteCompact::try_parse_from([
            "sqlite:compact",
            "--tenant",
            "acme",
            "--retain",
            "64",
            "--retain-hours",
            "168",
        ])
        .unwrap();
        assert_eq!(compact.tenant.as_deref(), Some("acme"));
        assert_eq!(compact.retain, Some(64));
        assert_eq!(compact.retain_hours, Some(168));
        assert_eq!(resolve_compact_retention(Some(64), Some(168)), (64, 168));
        assert_eq!(resolve_compact_retention(Some(0), Some(0)), (0, 0));

        // 3. `sqlite:pitr` & `sqlite:restore` accept negative relative durations (`--at -5m`, `--at -2h`).
        let pitr = SqlitePitr::try_parse_from([
            "sqlite:pitr",
            "--tenant",
            "acme",
            "--at",
            "-5m",
            "--sql",
            "SELECT 1",
        ])
        .unwrap();
        assert_eq!(pitr.tenant.as_deref(), Some("acme"));
        assert_eq!(pitr.at.as_deref(), Some("-5m"));

        let restore = SqliteRestore::try_parse_from([
            "sqlite:restore",
            "--tenant",
            "acme",
            "--at",
            "-2h",
        ])
        .unwrap();
        assert_eq!(restore.tenant.as_deref(), Some("acme"));
        assert_eq!(restore.at.as_deref(), Some("-2h"));

        // 4. `sqlite:history` supports `--tenant` and `--limit`.
        let history = SqliteHistory::try_parse_from([
            "sqlite:history",
            "--tenant",
            "acme",
            "--limit",
            "10",
        ])
        .unwrap();
        assert_eq!(history.tenant.as_deref(), Some("acme"));
        assert_eq!(history.limit, Some(10));
        assert_eq!(apply_history_limit(vec![1, 2, 3, 4, 5], Some(2)), vec![4, 5]);
        assert_eq!(apply_history_limit(vec![1, 2, 3], Some(10)), vec![1, 2, 3]);
        assert_eq!(apply_history_limit(vec![1, 2, 3], Some(0)), Vec::<i32>::new());
        assert_eq!(apply_history_limit(vec![1, 2, 3], None), vec![1, 2, 3]);

        // 5. `sqlite:pull` supports `--tenant`, `--at -1d`, `-o /tmp/out.sqlite3`.
        let pull = SqlitePull::try_parse_from([
            "sqlite:pull",
            "--tenant",
            "acme",
            "--at",
            "-1d",
            "-o",
            "/tmp/out.sqlite3",
        ])
        .unwrap();
        assert_eq!(pull.tenant.as_deref(), Some("acme"));
        assert_eq!(pull.at.as_deref(), Some("-1d"));
        assert_eq!(pull.out, std::path::PathBuf::from("/tmp/out.sqlite3"));

        // 6. `sqlite:shred` supports `--tenant acme --yes`.
        let shred = SqliteShred::try_parse_from([
            "sqlite:shred",
            "--tenant",
            "acme",
            "--yes",
        ])
        .unwrap();
        assert_eq!(shred.tenant.as_deref(), Some("acme"));
        assert!(shred.prefix.is_none());
        assert!(shred.yes && !shred.with_databases_below);
        // What the error says can be typed as it is.
        let others = VfsError::DatabasesBelow { prefix: "app".into(), others: vec!["app/queue".into()] };
        let said = why_not_shredded("app", others);
        let typed = said.split("cargo run -- ").nth(1).unwrap().replace('\'', "");
        let shred = SqliteShred::try_parse_from(typed.split(' ')).unwrap();
        assert!(said.contains("'app/queue'") && shred.prefix.as_deref() == Some("app") && shred.yes && shred.with_databases_below);
    }

    #[test]
    fn compact_retention_falls_back_to_env_and_builder_defaults() {
        const KEYS: &[&str] = &[
            "LITEBUCKET_RETAIN_HOURS",
            "LITEBUCKET_RETAIN_TXIDS",
        ];
        struct Restore(Vec<(&'static str, Option<String>)>, DefaultVfsDefaults);
        impl Drop for Restore {
            fn drop(&mut self) {
                for (k, v) in &self.0 {
                    unsafe {
                        match v {
                            Some(val) => std::env::set_var(k, val),
                            None => std::env::remove_var(k),
                        }
                    }
                }
                litebucket_vfs::register_uri_vfs_with_defaults(self.1);
            }
        }
        let saved: Vec<_> = KEYS.iter().map(|&k| (k, std::env::var(k).ok())).collect();
        let prev_defaults = litebucket_vfs::default_vfs_defaults();
        let _guard = Restore(saved, prev_defaults);
        for &k in KEYS {
            unsafe {
                std::env::remove_var(k);
            }
        }

        // Builder defaults take effect when CLI & env are unset.
        litebucket_vfs::register_uri_vfs_with_defaults(DefaultVfsDefaults {
            retain_hours: 168,
            retain_txids: Some(48),
            ..DefaultVfsDefaults::default()
        });
        assert_eq!(resolve_compact_retention(None, None), (48, 168));

        // Env vars override builder defaults.
        unsafe {
            std::env::set_var("LITEBUCKET_RETAIN_HOURS", "72");
            std::env::set_var("LITEBUCKET_RETAIN_TXIDS", "20");
        }
        assert_eq!(resolve_compact_retention(None, None), (20, 72));

        // Explicit CLI flags override env vars (including 0).
        assert_eq!(resolve_compact_retention(Some(12), Some(0)), (12, 0));
    }

    #[cfg(feature = "tenanted")]
    #[test]
    fn write_forwarding_on_web_runs_after_tenancy_session_middleware() {
        use laravel_tenanted::WithTenancy;
        use std::sync::Mutex;

        // 1. Register LiteBucket BEFORE tenancy (the documented order) — `write_forwarding_on_web()`
        //    must still land AFTER `ResolveTenantMiddleware` in the `web` middleware group!
        let captured_web: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_web_clone = Arc::clone(&captured_web);
        let _app = laravel::Application::configure()
            .with_litebucket_using(|b| {
                b.default_vfs(false)
                    .without_shutdown_flush()
                    .write_forwarding(true)
                    .write_forwarding_on_web();
            })
            .with_tenancy_using(|t| {
                t.session("active_org");
            })
            .with_middleware(move |middleware, _| {
                middleware.web(|web| {
                    *captured_web_clone.lock().unwrap() = web.names().collect();
                });
            })
            .create();

        let names = captured_web.lock().unwrap();
        let tenant_pos = names
            .iter()
            .position(|n| n.contains("ResolveTenantMiddleware"))
            .expect("ResolveTenantMiddleware should be in web group");
        let fwd_pos = names
            .iter()
            .position(|n| n.contains("WriteForwardingMiddleware"))
            .expect("WriteForwardingMiddleware should be in web group");
        assert!(
            tenant_pos < fwd_pos,
            "WriteForwardingMiddleware must run AFTER ResolveTenantMiddleware in web group: {names:?}"
        );
    }

    #[test]
    fn write_forwarding_on_web_and_api_registers_both_groups() {
        use std::sync::Mutex;

        let captured_web: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_api: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let web_clone = Arc::clone(&captured_web);
        let api_clone = Arc::clone(&captured_api);
        let _app = laravel::Application::configure()
            .with_litebucket_using(|b| {
                b.default_vfs(false)
                    .without_shutdown_flush()
                    .write_forwarding(true)
                    .write_forwarding_on_web_and_api();
            })
            .with_middleware(move |middleware, _| {
                middleware.web(|web| {
                    *web_clone.lock().unwrap() = web.names().collect();
                });
                middleware.api(|api| {
                    *api_clone.lock().unwrap() = api.names().collect();
                });
            })
            .create();

        assert!(
            captured_web
                .lock()
                .unwrap()
                .iter()
                .any(|n| n.contains("WriteForwardingMiddleware")),
            "WriteForwardingMiddleware should be in web group"
        );
        assert!(
            captured_api
                .lock()
                .unwrap()
                .iter()
                .any(|n| n.contains("WriteForwardingMiddleware")),
            "WriteForwardingMiddleware should be in api group"
        );
    }

    #[cfg(feature = "tenanted")]
    #[test]
    fn litebucket_tenancy_extension_wires_prefix_and_discovery() {
        assert_eq!(discovery_prefix_from_template("tenants/{tenant}/main"), "tenants/");
        assert_eq!(discovery_prefix_from_template("/orgs/{tenant}/main"), "orgs/");
        assert_eq!(discovery_prefix_from_template("apps/prod/{tenant}/db"), "apps/prod/");
        assert_eq!(discovery_prefix_from_template("{tenant}/main"), "");

        assert_eq!(template_from_prefix("orgs"), "orgs/{tenant}/main");
        assert_eq!(template_from_prefix("/orgs/"), "orgs/{tenant}/main");
        assert_eq!(template_from_prefix(""), "{tenant}/main");

        let mut builder = laravel_tenanted::TenancyBuilder::from_env();
        builder.litebucket();
        let rendered = builder.config_mut().render_url("acme").unwrap();
        assert!(rendered.starts_with("sqlite://tenants/acme/main;"));
        assert!(rendered.contains("tenant_key_id=acme"));
        assert!(rendered.ends_with("?mode=rwc&vfs=litebucket"));

        builder.litebucket_prefix("orgs");
        let rendered_orgs = builder.config_mut().render_url("globex").unwrap();
        assert!(rendered_orgs.starts_with("sqlite://orgs/globex/main;"));
        assert!(rendered_orgs.contains("tenant_key_id=globex"));
    }

    #[test]
    fn txid_cookie_signs_parses_and_rejects_forgery() {
        let _env_lock = env_test_mutex().blocking_lock(); // another test sets SESSION_SECURE_COOKIE
        let secret = "test-cluster-secret-key";
        let c1 = build_txid_set_cookie(42, None, Some(secret));
        assert!(c1.starts_with("_lb_txid=42."));
        assert!(c1.contains("HttpOnly"));
        assert!(c1.contains("SameSite=Lax"));
        assert!(c1.contains("Max-Age=10"));

        let cookie_pair = c1.split(';').next().unwrap();
        let hdr = format!("session=abc; {cookie_pair}; theme=dark");
        assert_eq!(parse_txid_cookie(&hdr, Some(secret)), Some((42, None)));

        // Multi-tenant prefix cookie
        let c2 = build_txid_set_cookie(99, Some("tenants/acme/main"), Some(secret));
        let pair2 = c2.split(';').next().unwrap();
        assert_eq!(
            parse_txid_cookie(pair2, Some(secret)),
            Some((99, Some("tenants/acme/main".to_string())))
        );

        // Forged / tampered cookies MUST be rejected (prevents forged high-txid DoS!)
        assert_eq!(parse_txid_cookie("_lb_txid=999999999", Some(secret)), None);
        assert_eq!(
            parse_txid_cookie("_lb_txid=999999999.0000000000000000", Some(secret)),
            None
        );
        assert_eq!(parse_txid_cookie(pair2, Some("wrong-secret")), None);
        assert_eq!(parse_txid_cookie("_lb_txid=0", None), None);

        // HTTPS requests stamp the `Secure` attribute on `_lb_txid` cookies.
        let secure_cookie = build_txid_set_cookie_with_secure(42, None, Some(secret), true);
        assert!(secure_cookie.ends_with("; Secure"));
        let mut https_hdrs = laravel::http::HeaderMap::new();
        https_hdrs.insert("x-forwarded-proto", "https".parse().unwrap());
        assert!(should_set_secure_cookie_from_headers(
            &https_hdrs,
            Some("http")
        ));
        assert!(should_set_secure_cookie_from_headers(
            &laravel::http::HeaderMap::new(),
            Some("https")
        ));
        assert!(!should_set_secure_cookie_from_headers(
            &laravel::http::HeaderMap::new(),
            Some("http")
        ));
    }

    #[test]
    fn security_hmac_sha256_and_ssrf_bypasses_blocked() {
        let _env_lock = env_test_mutex().blocking_lock();
        // Verify txid_cookie_sig uses real cryptographic HMAC-SHA256 (32 hex chars = 128-bit tag)
        // with server-side expiry `exp`, matching litebucket_cas::sigv4::hmac_sha256_hex deterministically.
        let sig = txid_cookie_sig("my-secret", 42, 1_700_000_015, Some("tenants/acme/main"));
        let expected = litebucket_cas::sigv4::hmac_sha256_hex(
            b"my-secret",
            b"lb-txid-v2:42:1700000015@tenants/acme/main",
        );
        assert_eq!(sig, &expected[..32]);

        // Verify SSRF bypass vectors are all rejected (including 0.0.0.0/8, loopback, NAT64, SIIT)
        for bad in [
            "http://[::ffff:169.254.169.254]",
            "http://[::ffff:100.100.100.200]",
            "http://[::ffff:0.0.0.0]",
            "http://[::ffff:10.0.1.10]",
            "http://[::ffff:0:10.0.1.10]",
            "http://[64:ff9b::169.254.169.254]",
            "http://[64:ff9b::a9fe:a9fe]",
            "http://0.0.0.0:8080",
            "http://0.0.0.1:8080",
            "http://127.0.0.1:8080",
            "http://127.0.0.2:8080",
            "http://[::1]:8080",
            "http://localhost:8080",
            "http://sub.localhost:8080",
            "http://[::]:8080",
            "http://[fd00:0ec2::254]",
            "http://[fd00:ec2:0:0:0:0:0:254]",
            "http://[fe80::1]:8080",
            "http://224.0.0.1:8080",
            "http://[ff02::1]:8080",
            "http://metadata.goog",
            "http://2852039166",
            "http://0xa9fea9fe",
            "http://0251.0376.0251.0376",
            "http://10.0.1.10:8080/admin",
            "http://user:pass@10.0.1.10:8080",
        ] {
            assert!(
                validate_peer_base_url_inner(bad, false).is_err(),
                "expected SSRF URL to be rejected: {bad}"
            );
        }
        assert!(validate_peer_base_url_inner("http://10.0.1.10:8080", false).is_ok());

        // Verify exact prefix extraction avoids tenant slug `main` colliding with `tenants/victim/main`
        #[cfg(feature = "tenanted")]
        {
            let url = tenanted_database_url("tenants/{tenant}/main")
                .replace("{tenant}", "main");
            assert_eq!(
                extract_prefix_from_sqlite_url(&url).as_deref(),
                Some("tenants/main/main")
            );
            let custom = tenanted_database_url("{tenant}/main")
                .replace("{tenant}", "acme");
            assert_eq!(
                extract_prefix_from_sqlite_url(&custom).as_deref(),
                Some("acme/main")
            );
        }
    }

    #[test]
    fn translate_litebucket_url_rewrites_scheme_and_rejects_traversal() {
        assert_eq!(translate_litebucket_url("sqlite://storage/dev.sqlite3"), None);
        assert_eq!(translate_litebucket_url("litebucket://../secret"), None);
        assert_eq!(
            translate_litebucket_url("litebucket://prod/main").as_deref(),
            Some("sqlite://prod/main;prefix=prod/main?mode=rwc&vfs=litebucket")
        );
        assert_eq!(
            translate_litebucket_url("litebucket://central/main?sync=strict&disk_cache_mb=128").as_deref(),
            Some("sqlite://central/main;prefix=central/main;sync=strict;disk_cache_mb=128?mode=rwc&vfs=litebucket")
        );

        // Supports all VFS query params + sync_mode alias + case-insensitive dedupe (last wins)
        let full = try_translate_litebucket_url(
            "LITEBUCKET://app/main?Sync=batched&sync_mode=strict&pin_txid=9&ram_cache_mb=128&disk_cache_dir=/var/lb&warmup=hotlist&hotlist=1&shared=1&isolated=0&cache_pages=2048&flush_max_pages=128&auto_refresh=1",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            full,
            "sqlite://app/main;prefix=app/main;sync=strict;pin_txid=9;ram_cache_mb=128;disk_cache_dir=/var/lb;warmup=hotlist;hotlist=1;shared=1;isolated=0;cache_pages=2048;flush_max_pages=128;auto_refresh=1?mode=rwc&vfs=litebucket"
        );
        // Never emits duplicate keys
        assert_eq!(full.matches(";sync=").count(), 1);

        // Rejects fragments, empty/double-slash prefixes, whitespace, and unknown/removed query params
        for bad in [
            "litebucket://",
            "litebucket://prod//main",
            "litebucket://prod/main#frag",
            "litebucket://prod/main?sync=strict#frag",
            "litebucket://prod/main?unknown_param=1",
            "litebucket://prod/main?prefetch=full",
            "litebucket://prod/main?prefetch_mb=128",
            "litebucket://prod/main?sync=str ict",
            "litebucket://prod/main?sync=strict;evil=1",
            "litebucket://prod/main?sync=",
        ] {
            assert!(
                try_translate_litebucket_url(bad).is_err(),
                "expected malformed litebucket URL to return Err: {bad}"
            );
            assert_eq!(translate_litebucket_url(bad), None);
        }
    }

    #[test]
    fn render_tenant_prefix_supports_both_placeholder_styles_and_blocks_escapes() {
        assert_eq!(
            render_tenant_prefix("tenants/{tenant}/main", "Acme_1").unwrap(),
            "tenants/acme_1/main"
        );
        assert_eq!(
            render_tenant_prefix("tenants/%{tenant}/main", "Acme_1").unwrap(),
            "tenants/acme_1/main"
        );
        assert!(render_tenant_prefix("tenants/%2E%2E/victim", "acme").is_err());
        assert!(render_tenant_prefix("tenants/%3Bevil=1/{tenant}", "acme").is_err());
    }

    #[cfg(feature = "tenanted")]
    #[tokio::test]
    async fn write_forwarding_middleware_resolves_active_tenant_over_central_prefix() {
        let dir = std::env::temp_dir().join(format!(
            "lb-tenanted-mw-test-{}",
            std::process::id()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let tpl = format!("sqlite://{}/{{tenant}}.sqlite3?mode=rwc", dir.display());
        let db_cfg = laravel::config::database::Database::default();
        let db_mgr = Arc::new(laravel::db::DatabaseManager::new(&db_cfg, &dir));
        let mgr = laravel_tenanted::TenantManager::new(
            db_mgr,
            laravel_tenanted::TenantConfig::new(tpl).auto_create(true),
        );

        // Central prefix from DATABASE_URL=litebucket://prod/main must NOT short-circuit
        // tenant routing when laravel_tenanted::current() is active!
        let mw = WriteForwardingMiddleware::for_prefix("prod/main");
        assert_eq!(mw.resolve_active_prefix().await.as_deref(), Some("prod/main"));

        let resolved_in_tenant = mgr
            .run("acme", async { Ok(mw.resolve_active_prefix().await) })
            .await
            .unwrap();
        assert_eq!(resolved_in_tenant.as_deref(), Some("tenants/acme/main"));

        // Explicit tenant template prefix overrides default tenants/{tenant}/main
        let mw_tpl = WriteForwardingMiddleware::for_prefix("orgs/{tenant}/db");
        let resolved_tpl = mgr
            .run("globex", async { Ok(mw_tpl.resolve_active_prefix().await) })
            .await
            .unwrap();
        assert_eq!(resolved_tpl.as_deref(), Some("orgs/globex/db"));
        // Outside tenant scope, unresolved template returns None instead of literal "{tenant}"
        assert_eq!(mw_tpl.resolve_active_prefix().await, None);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn overlay_url_preserves_pins_and_disables_write_forwarding() {
        let url = "litebucket://local?overlay=/tmp/one+two.lbo";
        let env = Env::from_iter([("DATABASE_URL", url)]);
        let mut config = Config::from_env(&env);
        let provider = LiteBucketServiceProvider::new();
        provider.config(&mut config, &env);
        assert!(provider.state.lock().unwrap().overlay);
        assert_eq!(
            try_translate_litebucket_url(url).unwrap().unwrap(),
            "sqlite://local;prefix=local;overlay=/tmp/one+two.lbo?mode=rwc&vfs=litebucket"
        );
        let matrix = try_translate_litebucket_url(url).unwrap().unwrap();
        assert_eq!(normalize_legacy_sqlite_vfs_url(&matrix).unwrap(), None);
        let pin = "litebucket://prod?overlay=/tmp/a.lbo&overlay_create=1&txid=7";
        let translated = try_translate_litebucket_url(pin).unwrap().unwrap();
        assert!(translated.contains(";overlay=/tmp/a.lbo;overlay_create=1;txid=7"));
        for bad in [
            "overlay=relative",
            "overlay_create=1",
            "txid=1",
            "overlay=/tmp/a&overlay=/tmp/b",
            "overlay=/tmp/a&txid=2&at=-1d",
        ] {
            assert!(try_translate_litebucket_url(&format!("litebucket://prod?{bad}")).is_err());
        }
    }

    #[test]
    fn provider_config_reads_env_handles_db_connection_litebucket_and_busy_timeout() {
        // 1. DB_CONNECTION=litebucket with leftover local DATABASE_URL still configures LiteBucket VFS
        //    AND leaves secondary local sqlite:// connections untouched (no make_default=1 hijacking!).
        let env = Env::from_iter([
            ("DB_CONNECTION", "litebucket"),
            ("DATABASE_URL", "sqlite://database/local-leftover.sqlite3"),
            ("LITEBUCKET_PREFIX", "envapp/primary"),
            ("LITEBUCKET_SYNC_MODE", ""),
            ("LITEBUCKET_WRITE_LEASE", ""),
            ("LITEBUCKET_ADVERTISE_ADDR", "http://10.0.1.5:8080"),
        ]);
        let mut config = Config::from_env(&env);
        config.database.add_connection(
            "cache",
            laravel::config::database::ConnectionConfig::new("sqlite://storage/cache.sqlite3?mode=rwc"),
        );

        let provider = LiteBucketServiceProvider::new();
        provider.config(&mut config, &env);

        let lb_conn = config.database.connections.get("litebucket").unwrap();
        match &lb_conn.source {
            laravel::config::database::Source::Url(u) => {
                assert_eq!(
                    u,
                    "sqlite://envapp/primary;prefix=envapp/primary?mode=rwc&vfs=litebucket"
                );
            }
            other => panic!("expected LiteBucket URL, got {other:?}"),
        }
        // Empty LITEBUCKET_SYNC_MODE / LITEBUCKET_WRITE_LEASE fall back to batched + write_lease=true => 15000
        assert!(
            lb_conn
                .init_sql
                .iter()
                .any(|s| s.as_str() == "PRAGMA busy_timeout = 15000")
        );
        // Secondary local SQLite connection was NOT rewritten or hijacked!
        let cache_conn = config.database.connections.get("cache").unwrap();
        match &cache_conn.source {
            laravel::config::database::Source::Url(u) => {
                assert_eq!(u, "sqlite://storage/cache.sqlite3?mode=rwc");
            }
            other => panic!("expected untouched cache URL, got {other:?}"),
        }
        // Advertise addr from `.env` (`Env`) was captured for `register()` before `dotenv::export`!
        let st = provider.state.lock().unwrap();
        assert!(st.advertise_addr_present);
        assert_eq!(st.write_forwarding_prefix.as_deref(), Some("envapp/primary"));
        drop(st);

        // 2. URL params `?sync=strict&write_lease=0` drive `PRAGMA busy_timeout = 0`!
        let env_strict = Env::from_iter([(
            "DATABASE_URL",
            "litebucket://strictapp/main?sync=strict&write_lease=0",
        )]);
        let mut cfg_strict = Config::from_env(&env_strict);
        let provider2 = LiteBucketServiceProvider::new();
        provider2.config(&mut cfg_strict, &env_strict);
        let strict_conn = cfg_strict
            .database
            .connections
            .get(&cfg_strict.database.default)
            .unwrap();
        assert!(
            strict_conn
                .init_sql
                .iter()
                .any(|s| s.as_str() == "PRAGMA busy_timeout = 0"),
            "strict + write_lease=0 URL must set busy_timeout = 0"
        );
    }

    #[tokio::test]
    async fn provider_boot_fails_fast_on_malformed_litebucket_url() {
        let env = Env::from_iter([(
            "DATABASE_URL",
            "litebucket://prod/main#bad-fragment",
        )]);
        let app = laravel::Application::configure()
            .replace_env(env)
            .with_litebucket_using(|b| {
                b.without_shutdown_flush();
            })
            .create();
        let err = app
            .boot()
            .await
            .expect_err("malformed litebucket:// URL must fail fast on boot");
        assert!(
            err.to_string().contains("fragments"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn secure_cookie_handles_rfc7239_quoted_proto_and_explicit_false_and_secret_parity() {
        let _env_lock = env_test_mutex().blocking_lock();
        const KEYS: &[&str] = &[
            "SESSION_SECURE_COOKIE",
            "APP_URL",
            "LITEBUCKET_FORWARD_SECRET",
            "APP_KEY",
            "LITEBUCKET_ENCRYPTION_KEY",
            "LITEBUCKET_SECRET_ACCESS_KEY",
            "S3_SECRET_ACCESS_KEY",
            "LITESTREAM_SECRET_ACCESS_KEY",
            "FILESYSTEM_SECRET_ACCESS_KEY",
            "AWS_SECRET_ACCESS_KEY",
        ];
        struct Restore(Vec<(&'static str, Option<String>)>);
        impl Drop for Restore {
            fn drop(&mut self) {
                for (k, v) in &self.0 {
                    unsafe {
                        match v {
                            Some(val) => std::env::set_var(k, val),
                            None => std::env::remove_var(k),
                        }
                    }
                }
            }
        }
        let saved: Vec<_> = KEYS.iter().map(|&k| (k, std::env::var(k).ok())).collect();
        let _guard = Restore(saved);
        for &k in KEYS {
            unsafe {
                std::env::remove_var(k);
            }
        }

        // RFC 7239 quoted proto="https" and X-Forwarded-Ssl: on
        let mut hdrs = laravel::http::HeaderMap::new();
        hdrs.insert("forwarded", r#"for=192.0.2.60;proto="https";by=203.0.113.43"#.parse().unwrap());
        assert!(should_set_secure_cookie_from_headers(&hdrs, Some("http")));

        let mut hdrs_http_first = laravel::http::HeaderMap::new();
        hdrs_http_first.insert("forwarded", "for=1.2.3.4;proto=http, proto=https".parse().unwrap());
        assert!(!should_set_secure_cookie_from_headers(&hdrs_http_first, Some("http")));

        let mut hdrs_ssl = laravel::http::HeaderMap::new();
        hdrs_ssl.insert("x-forwarded-ssl", "on".parse().unwrap());
        assert!(should_set_secure_cookie_from_headers(&hdrs_ssl, Some("http")));

        // Explicit SESSION_SECURE_COOKIE=false overrides APP_URL=https://... and headers!
        unsafe {
            std::env::set_var("APP_URL", "https://example.com");
            std::env::set_var("SESSION_SECURE_COOKIE", "false");
        }
        assert!(!should_set_secure_cookie_from_headers(&hdrs, Some("https")));

        // Secret parity: LITEBUCKET_SECRET_ACCESS_KEY / S3_SECRET_ACCESS_KEY / LITESTREAM_SECRET_ACCESS_KEY
        assert!(forward_loop_token().is_none());
        unsafe {
            std::env::set_var("LITESTREAM_SECRET_ACCESS_KEY", "  ls-sec  ");
        }
        let t_ls = forward_loop_token().expect("LITESTREAM_SECRET_ACCESS_KEY should derive token");
        unsafe {
            std::env::set_var("S3_SECRET_ACCESS_KEY", "s3-sec");
        }
        let t_s3 = forward_loop_token().expect("S3_SECRET_ACCESS_KEY should derive token");
        assert_ne!(t_ls, t_s3);
        unsafe {
            std::env::set_var("LITEBUCKET_SECRET_ACCESS_KEY", "lb-sec");
        }
        let t_lb = forward_loop_token().expect("LITEBUCKET_SECRET_ACCESS_KEY should derive token");
        assert_ne!(t_s3, t_lb);
    }

    #[tokio::test]
    async fn forward_to_write_owner_preserves_http2_authority_host_and_trims_owner_url() {
        let _env_lock = env_test_mutex().lock().await;
        let prev_secret = std::env::var("LITEBUCKET_FORWARD_SECRET").ok();
        unsafe { std::env::set_var("LITEBUCKET_FORWARD_SECRET", "test-cluster-secret") };
        struct Restore(Option<String>);
        impl Drop for Restore {
            fn drop(&mut self) {
                match &self.0 {
                    Some(v) => unsafe { std::env::set_var("LITEBUCKET_FORWARD_SECRET", v) },
                    None => unsafe { std::env::remove_var("LITEBUCKET_FORWARD_SECRET") },
                }
            }
        }
        let _restore = Restore(prev_secret);
        use laravel::axum::{Router, routing::post};

        let primary_app = Router::new().route(
            "/items",
            post(|headers: laravel::http::HeaderMap| async move {
                let host = headers
                    .get(laravel::http::header::HOST)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                (laravel::http::StatusCode::OK, format!("host={host}"))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let primary_task = tokio::spawn(async move {
            let _ = laravel::axum::serve(listener, primary_app).await;
        });

        // HTTP/2 style request: authority is in URI, NO `Host` header in HeaderMap;
        // owner_base_url has surrounding whitespace.
        let req = laravel::axum::extract::Request::builder()
            .method(laravel::http::Method::POST)
            .uri("https://acme.example.com/items")
            .body(laravel::axum::body::Body::empty())
            .unwrap();
        let (resp, _) = try_forward_to_write_owner(req, &format!("  http://{addr}  "))
            .await
            .expect("forwarding should succeed");
        assert_eq!(resp.status().as_u16(), 200);
        let bytes = laravel::axum::body::to_bytes(resp.into_body(), 4096)
            .await
            .unwrap();
        assert_eq!(std::str::from_utf8(&bytes).unwrap(), "host=acme.example.com");

        // Somebody has read its body before us. The other server would save an empty form, and say 200.
        let read_before = laravel::axum::extract::Request::builder()
            .method(laravel::http::Method::POST)
            .uri("https://acme.example.com/items")
            .header("content-length", "8")
            .body(laravel::axum::body::Body::empty())
            .unwrap();
        let (resp, _) = try_forward_to_write_owner(read_before, &format!("http://{addr}")).await.expect("an answer");
        assert_eq!(resp.status().as_u16(), 500);

        primary_task.abort();
    }

    fn env_test_mutex() -> &'static tokio::sync::Mutex<()> {
        static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
    }

    #[tokio::test]
    async fn audit_high1_dns_resolution_loopback_policy_and_pinning() {
        let _env_lock = env_test_mutex().lock().await;
        const KEYS: &[&str] = &["LITEBUCKET_ALLOWED_PEERS", "LITEBUCKET_DEV_DEFAULTS"];
        struct Restore(Vec<(&'static str, Option<String>)>);
        impl Drop for Restore {
            fn drop(&mut self) {
                for (k, v) in &self.0 {
                    unsafe {
                        match v {
                            Some(val) => std::env::set_var(k, val),
                            None => std::env::remove_var(k),
                        }
                    }
                }
            }
        }
        let saved: Vec<_> = KEYS.iter().map(|&k| (k, std::env::var(k).ok())).collect();
        let _guard = Restore(saved);
        for &k in KEYS {
            unsafe {
                std::env::remove_var(k);
            }
        }

        // Loopback blocked by default (when not in test-only bypass)
        assert!(validate_peer_base_url_inner("http://127.0.0.1:8080", false).is_err());
        assert!(validate_peer_base_url_inner("http://[::1]:8080", false).is_err());
        assert!(resolve_and_validate_peer_addrs("localhost", 8080, false).await.is_err());

        // Loopback allowed when explicitly listed in LITEBUCKET_ALLOWED_PEERS
        unsafe {
            std::env::set_var("LITEBUCKET_ALLOWED_PEERS", "127.0.0.1:8080,[::1]:8080");
        }
        let (_, allow_lb) = validate_peer_base_url_inner("http://127.0.0.1:8080", false).unwrap();
        assert!(allow_lb);
        assert!(validate_peer_base_url_inner("http://[::1]:8080", false).is_ok());
        // Even with allowlist, IMDS / NAT64 / SIIT / 0.0.0.0/8 remain blocked!
        unsafe {
            std::env::set_var(
                "LITEBUCKET_ALLOWED_PEERS",
                "169.254.169.254,0.0.0.1,[64:ff9b::a9fe:a9fe]",
            );
        }
        assert!(validate_peer_base_url_inner("http://169.254.169.254", false).is_err());
        assert!(validate_peer_base_url_inner("http://0.0.0.1", false).is_err());
        assert!(validate_peer_base_url_inner("http://[64:ff9b::a9fe:a9fe]", false).is_err());

        // Loopback allowed when LITEBUCKET_DEV_DEFAULTS=1
        unsafe {
            std::env::remove_var("LITEBUCKET_ALLOWED_PEERS");
            std::env::set_var("LITEBUCKET_DEV_DEFAULTS", "1");
        }
        assert!(validate_peer_base_url_inner("http://127.0.0.1:8080", false).is_ok());
        let resolved = resolve_and_validate_peer_addrs("localhost", 8080, true)
            .await
            .expect("localhost should resolve when allow_loopback=true");
        assert!(!resolved.is_empty());
        assert!(pinned_forward_http_client("localhost", &resolved).is_ok());
    }

    #[test]
    fn audit_high2_key_separation_expiry_exact_prefix_safe_prefix_and_fail_closed() {
        let _env_lock = env_test_mutex().blocking_lock();
        const KEYS: &[&str] = &[
            "APP_ENV",
            "LITEBUCKET_DEV_DEFAULTS",
            "LITEBUCKET_FORWARD_SECRET",
            "APP_KEY",
            "LITEBUCKET_ENCRYPTION_KEY",
            "LITEBUCKET_SECRET_ACCESS_KEY",
            "S3_SECRET_ACCESS_KEY",
            "LITESTREAM_SECRET_ACCESS_KEY",
            "FILESYSTEM_SECRET_ACCESS_KEY",
            "AWS_SECRET_ACCESS_KEY",
        ];
        struct Restore(Vec<(&'static str, Option<String>)>);
        impl Drop for Restore {
            fn drop(&mut self) {
                for (k, v) in &self.0 {
                    unsafe {
                        match v {
                            Some(val) => std::env::set_var(k, val),
                            None => std::env::remove_var(k),
                        }
                    }
                }
            }
        }
        let saved: Vec<_> = KEYS.iter().map(|&k| (k, std::env::var(k).ok())).collect();
        let _guard = Restore(saved);
        for &k in KEYS {
            unsafe {
                std::env::remove_var(k);
            }
        }

        // 1. Fail-closed when secret is missing and APP_ENV is unset or custom ("live")
        assert!(!allow_unsigned_cluster_tokens());
        assert!(!is_valid_forwarded_header(Some("1")));

        unsafe {
            std::env::set_var("APP_ENV", "live");
        }
        assert!(!allow_unsigned_cluster_tokens());
        assert!(!is_valid_forwarded_header(Some("1")));

        unsafe {
            std::env::set_var("APP_ENV", "local");
        }
        assert!(allow_unsigned_cluster_tokens());
        assert!(is_valid_forwarded_header(Some("1")));

        unsafe {
            std::env::set_var("APP_ENV", "live");
            std::env::set_var("LITEBUCKET_DEV_DEFAULTS", "1");
        }
        assert!(allow_unsigned_cluster_tokens());

        // 2. Domain-separated keys: wire header token MUST NOT equal cookie signing key
        unsafe {
            std::env::remove_var("LITEBUCKET_DEV_DEFAULTS");
            std::env::set_var("LITEBUCKET_FORWARD_SECRET", "cluster-root-secret");
        }
        let fwd_tok = forward_loop_token().unwrap();
        let cookie_key = txid_cookie_key().unwrap();
        assert_ne!(fwd_tok, cookie_key);
        assert_ne!(fwd_tok, &cookie_key[..32]);
        assert!(is_valid_forwarded_header(Some(&fwd_tok)));
        assert!(!is_valid_forwarded_header(Some(&cookie_key)));

        // Signing a cookie with the leaked wire token MUST fail verification against cookie_key
        let forged_with_wire_tok = build_txid_set_cookie_at(55, Some("tenants/a/main"), Some(&fwd_tok), false, 1_700_000_000);
        let forged_pair = forged_with_wire_tok.split(';').next().unwrap();
        assert_eq!(parse_txid_cookie_at(forged_pair, Some(&cookie_key), 1_700_000_001), None);

        // 3. Server-side expiry enforcement
        let valid_cookie = build_txid_set_cookie_at(77, Some("tenants/a/main"), Some(&cookie_key), false, 1_700_000_000);
        let valid_pair = valid_cookie.split(';').next().unwrap();
        assert_eq!(
            parse_txid_cookie_at(valid_pair, Some(&cookie_key), 1_700_000_015),
            Some((77, Some("tenants/a/main".to_string())))
        );
        assert_eq!(
            parse_txid_cookie_at(valid_pair, Some(&cookie_key), 1_700_000_016),
            None,
            "expired _lb_txid cookie must be rejected server-side"
        );

        // 4. Exact prefix matching (rejects Some/None mismatches!)
        assert!(prefixes_match_exact(None, None));
        assert!(prefixes_match_exact(Some("tenants/a/main"), Some("tenants/a/main")));
        assert!(!prefixes_match_exact(Some("tenants/a/main"), None));
        assert!(!prefixes_match_exact(None, Some("tenants/a/main")));
        assert!(!prefixes_match_exact(Some("tenants/a/main"), Some("tenants/b/main")));

        // 5. Reject `.` and `..` path segments in cookie prefix
        for bad_pfx in [".", "..", "tenants/./main", "tenants/../main", "a//b", ""] {
            assert!(!is_safe_cookie_prefix(bad_pfx), "prefix should be rejected: {bad_pfx:?}");
        }
        assert!(is_safe_cookie_prefix("tenants/acme_1/main"));
    }

    /// An empty bucket that accepts every upload until another writer has taken over.
    #[derive(Default)]
    struct TakenOverStore(std::sync::atomic::AtomicBool);

    impl BlockingObjectStore for TakenOverStore {
        fn ensure_bucket(&self) -> Result<(), litebucket_cas::S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, litebucket_cas::S3Error> {
            Err(litebucket_cas::S3Error::NotFound(key.to_string()))
        }
        fn get_range(&self, key: &str, _: u64, _: u64) -> Result<laravel::storage::Bytes, litebucket_cas::S3Error> {
            Err(litebucket_cas::S3Error::NotFound(key.to_string()))
        }
        fn list_prefix(&self, _: &str) -> Result<Vec<litebucket_cas::ListedObject>, litebucket_cas::S3Error> {
            Ok(Vec::new())
        }
        fn put_object(&self, _: &str, _: Vec<u8>) -> Result<String, litebucket_cas::S3Error> {
            Ok("\"e\"".into())
        }
        fn put_if_none_match(&self, key: &str, _: Vec<u8>) -> Result<String, litebucket_cas::S3Error> {
            if self.0.load(std::sync::atomic::Ordering::SeqCst) && key.contains("/ltx/") {
                // Long enough for the second request to commit while the first one's upload runs.
                std::thread::sleep(std::time::Duration::from_millis(200));
                return Err(litebucket_cas::S3Error::PreconditionFailed(key.to_string()));
            }
            Ok("\"e\"".into())
        }
        fn put_if_match(&self, _: &str, _: Vec<u8>, _: &str) -> Result<String, litebucket_cas::S3Error> {
            Ok("\"e\"".into())
        }
        fn delete_object(&self, _: &str) -> Result<(), litebucket_cas::S3Error> {
            Ok(())
        }
        fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
            litebucket_cas::S3Metrics::default().snapshot()
        }
        fn reset_metrics(&self) {}
    }

    /// Two requests commit, and the background uploader finds out that another writer took over. It
    /// drops both commits, so both flushes find nothing left to upload. Neither may call that durable,
    /// also not the second, which asks after the first has been told.
    #[tokio::test(flavor = "multi_thread")]
    async fn requests_that_lost_a_shared_upload_both_fail() {
        const PREFIX: &str = "laravel/lost";
        let store = Arc::new(TakenOverStore::default());
        let mut opts = litebucket_vfs::S3VfsOptions::new(PREFIX);
        opts.sync_mode = litebucket_vfs::SyncMode::Batched;
        opts.flush_interval_ms = 10;
        let db = litebucket_vfs::S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY);").unwrap();
        db.flush().unwrap();
        let conns = [db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap()];

        with_durable_commit(PREFIX, || async { Ok(()) }).await.expect("nobody has taken over yet");
        store.0.store(true, std::sync::atomic::Ordering::SeqCst);
        let requests = conns.map(|conn| {
            tokio::spawn(with_durable_commit(PREFIX, move || async move {
                let committed = tokio::task::spawn_blocking(move || {
                    let committed = conn.execute_batch("INSERT INTO t VALUES (abs(random()));");
                    let fenced = || {
                        let stats = litebucket_vfs::all_open_dbs_stats();
                        stats.iter().any(|s| s.prefix == PREFIX && s.batched_fences > 0)
                    };
                    while !fenced() {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    committed
                });
                committed.await.unwrap().map_err(|e| laravel::Error::msg(e.to_string()))
            }))
        });
        for request in requests {
            assert!(request.await.unwrap().is_err(), "a lost commit was reported as durable");
        }
    }

    /// One request with two transactions: the first is lost, the second arrives.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_later_transaction_does_not_hide_a_lost_one() {
        use std::sync::atomic::Ordering::SeqCst;
        const PREFIX: &str = "laravel/hidden";
        let store = Arc::new(TakenOverStore::default());
        let mut opts = litebucket_vfs::S3VfsOptions::new(PREFIX);
        opts.sync_mode = litebucket_vfs::SyncMode::Batched;
        opts.flush_interval_ms = 10;
        opts.write_lease = true;
        let db = litebucket_vfs::S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY);").unwrap();
        db.flush().unwrap();
        let conn = db.open_pooled_conn().unwrap();
        conn.execute_batch("PRAGMA busy_timeout = 5000;").unwrap();
        let stats = || litebucket_vfs::all_open_dbs_stats().into_iter().find(|s| s.prefix == PREFIX).unwrap();

        store.0.store(true, SeqCst);
        let result = with_durable_commit(PREFIX, || async move {
            let both = tokio::task::spawn_blocking(move || {
                conn.execute_batch("INSERT INTO t VALUES (1);").unwrap();
                while stats().batched_fences == 0 {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                store.0.store(false, SeqCst);
                conn.execute_batch("INSERT INTO t VALUES (2);")
            });
            both.await.unwrap().map_err(|e| laravel::Error::msg(format!("second transaction: {e}")))
        })
        .await;
        let error = result.expect_err("the first transaction is gone").to_string();
        assert!(error.starts_with("LITEBUCKET_LOST_COMMIT: "), "{error}");
        assert!(!["busy", "locked", "412"].iter().any(|text| error.contains(text)), "with_retry repeats on {error}");
    }

    /// A commit that nobody flushed is lost. The next durable request is somebody else's, and its own
    /// commit arrives. An error would make it write twice.
    #[tokio::test]
    async fn an_older_loss_does_not_fail_a_safe_request() {
        use std::sync::atomic::Ordering::SeqCst;
        const PREFIX: &str = "laravel/older-loss";
        let store = Arc::new(TakenOverStore::default());
        let mut opts = litebucket_vfs::S3VfsOptions::new(PREFIX);
        opts.sync_mode = litebucket_vfs::SyncMode::Batched;
        opts.flush_interval_ms = 10;
        opts.write_lease = true;
        let db = litebucket_vfs::S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY);").unwrap();
        db.flush().unwrap();
        let conn = db.open_pooled_conn().unwrap();
        conn.execute_batch("PRAGMA busy_timeout = 5000;").unwrap();

        store.0.store(true, SeqCst);
        conn.execute_batch("INSERT INTO t VALUES (1);").unwrap();
        while litebucket_vfs::lost_commits_for_prefix(PREFIX) == 0 {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        store.0.store(false, SeqCst);
        with_durable_commit(PREFIX, || async move {
            // The database pool has threads of its own. The flush never runs on one of them.
            let commit = std::thread::spawn(move || conn.execute_batch("INSERT INTO t VALUES (2);"));
            commit.join().unwrap().map_err(|e| laravel::Error::msg(e.to_string()))
        })
        .await
        .expect("row 2 is safe");
    }

    #[test]
    fn audit_high2_cold_standby_is_o1_and_bounded_polls() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingMockStore {
            manifest_body: Vec<u8>,
            ltx_keys: Vec<String>,
            get_calls: AtomicUsize,
            range_calls: AtomicUsize,
            list_calls: AtomicUsize,
        }

        impl BlockingObjectStore for CountingMockStore {
            fn ensure_bucket(&self) -> Result<(), litebucket_cas::S3Error> {
                Ok(())
            }
            fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, litebucket_cas::S3Error> {
                self.get_calls.fetch_add(1, Ordering::Relaxed);
                if key.ends_with("manifest.json") {
                    Ok(litebucket_cas::ObjectData {
                        body: self.manifest_body.clone().into(),
                        etag: "\"m1\"".to_string(),
                    })
                } else {
                    Err(litebucket_cas::S3Error::NotFound(key.to_string()))
                }
            }
            fn get_range(
                &self,
                _key: &str,
                _start: u64,
                _end_inclusive: u64,
            ) -> Result<laravel::storage::Bytes, litebucket_cas::S3Error> {
                self.range_calls.fetch_add(1, Ordering::Relaxed);
                Err(litebucket_cas::S3Error::NotFound("unexpected range get".into()))
            }
            fn list_prefix(&self, prefix: &str) -> Result<Vec<litebucket_cas::ListedObject>, litebucket_cas::S3Error> {
                self.list_prefix_after(prefix, None)
            }
            fn list_prefix_after(
                &self,
                _prefix: &str,
                start_after: Option<&str>,
            ) -> Result<Vec<litebucket_cas::ListedObject>, litebucket_cas::S3Error> {
                self.list_calls.fetch_add(1, Ordering::Relaxed);
                Ok(self
                    .ltx_keys
                    .iter()
                    .filter(|k| start_after.is_none_or(|sa| k.as_str() > sa))
                    .map(|k| litebucket_cas::ListedObject {
                        key: k.clone(),
                        size: 4096,
                        etag: "\"e\"".into(),
                    })
                    .collect())
            }
            fn put_object(&self, _key: &str, _body: Vec<u8>) -> Result<String, litebucket_cas::S3Error> {
                Ok("\"e\"".into())
            }
            fn put_if_none_match(&self, _key: &str, _body: Vec<u8>) -> Result<String, litebucket_cas::S3Error> {
                Ok("\"e\"".into())
            }
            fn put_if_match(&self, _key: &str, _body: Vec<u8>, _etag: &str) -> Result<String, litebucket_cas::S3Error> {
                Ok("\"e\"".into())
            }
            fn delete_object(&self, _key: &str) -> Result<(), litebucket_cas::S3Error> {
                Ok(())
            }
            fn copy_object(&self, _src_key: &str, _dst_key: &str) -> Result<String, litebucket_cas::S3Error> {
                Ok("\"e\"".into())
            }
            fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
                litebucket_cas::S3MetricsSnapshot {
                    bytes_downloaded: 0,
                    bytes_uploaded: 0,
                    get_requests: 0,
                    range_requests: 0,
                    put_requests: 0,
                    delete_requests: 0,
                    retries: 0,
                    precondition_failures: 0,
                }
            }
            fn reset_metrics(&self) {}
        }

        // Simulate 100 retained PITR frames with snapshot at txid=95 and tail up to txid=100
        let manifest = serde_json::json!({
            "version": 2,
            "snapshot_txid": 95,
            "page_size": 4096,
            "commit_pages": 10,
            "chunks": []
        });
        let mut ltx_keys: Vec<String> = (1..=100u64)
            .map(|t| format!("app/main/ltx/{t:016x}.ltx"))
            .collect();
        // Another database, `app/main/ltx/b`, has come further. Its commits don't count here.
        ltx_keys.push(format!("app/main/ltx/b/ltx/{:016x}.ltx", 5000));
        let store = CountingMockStore {
            manifest_body: serde_json::to_vec(&manifest).unwrap(),
            ltx_keys,
            get_calls: AtomicUsize::new(0),
            range_calls: AtomicUsize::new(0),
            list_calls: AtomicUsize::new(0),
        };

        let head = discover_remote_head_txid_with_store(&store, "app/main").unwrap();
        assert_eq!(head, 100);
        assert_eq!(store.get_calls.load(Ordering::Relaxed), 1);
        assert_eq!(store.list_calls.load(Ordering::Relaxed), 1);
        assert_eq!(store.range_calls.load(Ordering::Relaxed), 0, "must perform ZERO Range GETs");

        // Waiting for a future txid=999 must cap at max 3 polls (not 20!)
        let polls = wait_cold_standby_for_txid_with_store(&store, "bkt", "app/main", 999, 1000);
        assert_eq!(polls, 3);
        assert_eq!(store.range_calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn audit_low3_status_lease_deserializes_write_lock_and_falls_back_to_lease_record() {
        let write_lock_json = serde_json::json!({
            "owner": "node-abc",
            "epoch": 7,
            "expires_at_ms": 1_700_000_500_000i64,
            "yield_to": "node-def",
            "owner_addr": "http://10.0.1.5:8080"
        });
        let parsed = parse_status_lease_json(write_lock_json.to_string().as_bytes())
            .expect("WriteLockRecord JSON should parse");
        assert_eq!(parsed["owner"], "node-abc");
        assert_eq!(parsed["epoch"], 7);
        assert_eq!(parsed["expires_at_ms"], 1_700_000_500_000i64);
        assert_eq!(parsed["yield_to"], "node-def");
        assert_eq!(parsed["owner_addr"], "http://10.0.1.5:8080");

        let lease_record = litebucket_cas::LeaseRecord {
            holder_id: "proxy-1".into(),
            epoch: 3,
            state: litebucket_cas::LeaseState::Active,
            expires_at_ms: 1_700_000_900_000,
            updated_at_ms: 1_700_000_800_000,
            yield_requested_by: None,
            final_txid: None,
        };
        let lease_bytes = serde_json::to_vec(&lease_record).unwrap();
        let parsed_fallback = parse_status_lease_json(&lease_bytes)
            .expect("LeaseRecord fallback JSON should parse");
        assert_eq!(parsed_fallback["holder_id"], "proxy-1");
        assert_eq!(parsed_fallback["epoch"], 3);

        assert!(parse_status_lease_json(b"not json").is_none());
        assert!(parse_status_lease_json(b"{}").is_none());
    }

    #[test]
    fn ephemeral_cloud_defaults_cap_l2_and_disable_persistent_without_explicit_dir() {
        let _env_lock = env_test_mutex().blocking_lock();
        const KEYS: &[&str] = &[
            "LARAVEL_CLOUD_DISK_CONFIG",
            "LARAVEL_CLOUD",
            "LITEBUCKET_DISK_CACHE_DIR",
            "LITEBUCKET_DISK_CACHE_MB",
            "LITEBUCKET_DISK_CACHE_PERSISTENT",
        ];
        struct Restore(Vec<(&'static str, Option<String>)>);
        impl Drop for Restore {
            fn drop(&mut self) {
                for (k, v) in &self.0 {
                    unsafe {
                        match v {
                            Some(val) => std::env::set_var(k, val),
                            None => std::env::remove_var(k),
                        }
                    }
                }
            }
        }
        let _restore = Restore(KEYS.iter().map(|k| (*k, std::env::var(k).ok())).collect());
        for k in KEYS {
            unsafe {
                std::env::remove_var(k);
            }
        }

        // 1. Standard VPS / local host: defaults to 64 MB and honors `.disk_cache_persistent(true)`.
        let standard_env = Env::default();
        let mut standard_builder = LiteBucketBuilder::from_env();
        assert_eq!(standard_builder.resolve_defaults_with_env(&standard_env).disk_cache_mb, 64);
        standard_builder.disk_cache_persistent(true);
        assert!(
            standard_builder
                .resolve_defaults_with_env(&standard_env)
                .disk_cache_persistent
        );
        assert_eq!(standard_builder.resolve_defaults_with_env(&standard_env).refresh_interval_ms, 500);
        standard_builder.refresh_interval_ms(0);
        assert_eq!(standard_builder.resolve_defaults_with_env(&standard_env).refresh_interval_ms, u64::MAX, "never, not unset");

        // 2. Laravel Cloud (`LARAVEL_CLOUD_DISK_CONFIG` set, no `LITEBUCKET_DISK_CACHE_DIR`):
        //    RAM-first: defaults L2 disk cache to 0 MB (zero `/tmp` usage across multi-process
        //    pods, relying on the 64 MB process-wide shared L1 RAM pool) and keeps
        //    `disk_cache_persistent = false` even when builder requested `.disk_cache_persistent(true)`.
        let cloud_env = Env::from_iter([(
            "LARAVEL_CLOUD_DISK_CONFIG",
            r#"[{"disk":"r2","bucket":"app-bucket"}]"#,
        )]);
        let default_cloud = LiteBucketBuilder::from_env().resolve_defaults_with_env(&cloud_env);
        assert_eq!(default_cloud.disk_cache_mb, 0);
        assert!(!default_cloud.disk_cache_persistent);

        let mut cloud_builder = LiteBucketBuilder::from_env();
        cloud_builder.disk_cache_persistent(true);
        let resolved_cloud = cloud_builder.resolve_defaults_with_env(&cloud_env);
        assert_eq!(resolved_cloud.disk_cache_mb, 0);
        assert!(
            !resolved_cloud.disk_cache_persistent,
            "ephemeral cloud pod without LITEBUCKET_DISK_CACHE_DIR must keep L2 non-persistent"
        );

        // 3. Explicit `LITEBUCKET_DISK_CACHE_DIR` (persistent volume mounted) preserves
        //    `.disk_cache_persistent(true)` and standard 64 MB default.
        let mounted_env = Env::from_iter([
            (
                "LARAVEL_CLOUD_DISK_CONFIG",
                r#"[{"disk":"r2","bucket":"app-bucket"}]"#,
            ),
            ("LITEBUCKET_DISK_CACHE_DIR", "/var/cache/litebucket"),
        ]);
        let resolved_mounted = cloud_builder.resolve_defaults_with_env(&mounted_env);
        assert_eq!(resolved_mounted.disk_cache_mb, 64);
        assert!(resolved_mounted.disk_cache_persistent);

        // 4. Explicit `LITEBUCKET_DISK_CACHE_PERSISTENT=1` and `LITEBUCKET_DISK_CACHE_MB=96`
        //    override the cloud defaults.
        let override_env = Env::from_iter([
            (
                "LARAVEL_CLOUD_DISK_CONFIG",
                r#"[{"disk":"r2","bucket":"app-bucket"}]"#,
            ),
            ("LITEBUCKET_DISK_CACHE_MB", "96"),
            ("LITEBUCKET_DISK_CACHE_PERSISTENT", "1"),
        ]);
        let resolved_override =
            LiteBucketBuilder::from_env().resolve_defaults_with_env(&override_env);
        assert_eq!(resolved_override.disk_cache_mb, 96);
        assert!(resolved_override.disk_cache_persistent);
    }

    #[test]
    fn parse_txid_cookie_skips_expired_entry_and_accepts_subsequent_valid_cookie() {
        let key = "test-cookie-secret";
        let now = 1_800_000_000u64;
        let expired = build_txid_set_cookie_at(10, Some("app/db"), Some(key), false, now - 100);
        let fresh = build_txid_set_cookie_at(42, Some("app/db"), Some(key), false, now);
        let expired_kv = expired.split(';').next().unwrap();
        let fresh_kv = fresh.split(';').next().unwrap();
        let combined = format!("{expired_kv}; other=1; {fresh_kv}");
        assert_eq!(
            parse_txid_cookie_at(&combined, Some(key), now),
            Some((42, Some("app/db".to_string())))
        );
    }

    #[test]
    fn commit_notify_hmac_verifies_fresh_and_rejects_tampered_or_replayed() {
        let key = "test-notify-key";
        let now = 1_800_000_000u64;
        let sig = sign_commit_notify_at(key, "tenants/acme/main", 99, now);
        assert!(verify_commit_notify_at(key, &sig, "tenants/acme/main", 99, now + 5));
        assert!(!verify_commit_notify_at(key, &sig, "tenants/other/main", 99, now + 5));
        assert!(!verify_commit_notify_at(key, &sig, "tenants/acme/main", 100, now + 5));
        assert!(!verify_commit_notify_at(key, &sig, "tenants/acme/main", 99, now + 120));
        assert!(!verify_commit_notify_at(key, &sig, "../escape", 99, now));
        assert!(!verify_commit_notify_at("wrong-key", &sig, "tenants/acme/main", 99, now));
    }

    #[test]
    fn legacy_sqlite_vfs_urls_normalize_to_matrix_prefix_for_router_vfs() {
        // 0.4.x legacy `sqlite://prod/main?vfs=litebucket` (no `;prefix=`) MUST be promoted
        // so `laravel-rust 0.3` / `rusqlite` never strips `?vfs=litebucket` and falls back to local disk!
        assert_eq!(
            normalize_legacy_sqlite_vfs_url("sqlite://prod/main?vfs=litebucket").unwrap(),
            Some("sqlite://prod/main;prefix=prod/main?mode=rwc&vfs=litebucket".to_string())
        );
        assert_eq!(
            normalize_legacy_sqlite_vfs_url(
                "sqlite://file:prod/main?vfs=litebucket&sync=strict&write_lease=0"
            )
            .unwrap(),
            Some(
                "sqlite://prod/main;prefix=prod/main;sync=strict;write_lease=0?mode=rwc&vfs=litebucket"
                    .to_string()
            )
        );
        // Mixed matrix + query knobs also promote cleanly without losing query params.
        assert_eq!(
            normalize_legacy_sqlite_vfs_url(
                "sqlite://prod/main;prefix=prod/main?mode=rwc&vfs=litebucket&sync=strict"
            )
            .unwrap(),
            Some(
                "sqlite://prod/main;prefix=prod/main;sync=strict?mode=rwc&vfs=litebucket"
                    .to_string()
            )
        );
        // Already canonical URL returns None (no-op).
        assert_eq!(
            normalize_legacy_sqlite_vfs_url(
                "sqlite://prod/main;prefix=prod/main;sync=strict?mode=rwc&vfs=litebucket"
            )
            .unwrap(),
            None
        );
        // Plain local SQLite URL is untouched.
        assert_eq!(
            normalize_legacy_sqlite_vfs_url("sqlite://database/database.sqlite").unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn branch_scope_and_tenant_branch_authorization_enforce_isolation() {
        assert_eq!(current_branch(), "main");
        let (a, b) = tokio::join!(
            with_branch("acme-pr-42", async {
                tokio::task::yield_now().await;
                current_branch()
            }),
            with_branch("globex-exp-1", async {
                tokio::task::yield_now().await;
                current_branch()
            })
        );
        assert_eq!(a, "acme-pr-42");
        assert_eq!(b, "globex-exp-1");
        assert_eq!(current_branch(), "main");

        assert_eq!(authorize_tenant_branch("acme", "main", true).unwrap(), "main");
        assert_eq!(
            authorize_tenant_branch("acme", "acme-agent-1", true).unwrap(),
            "acme-agent-1"
        );
        assert!(authorize_tenant_branch("acme", "globex-agent-1", true).is_err());
        assert!(authorize_tenant_branch("acme", "../escape", false).is_err());
    }
}
