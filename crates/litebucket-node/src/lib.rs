//! Dual-load Node.js N-API addon + SQLite loadable extension for LiteBucket.
//!
//! One single native `.node` binary serves both roles in the same Node.js 24+ process:
//! 1. Loaded by `node:sqlite` via `DatabaseSync#loadExtension(addonPath)` -> calls
//!    `sqlite3_extension_init` / `sqlite3_litebucket_init` to register the `"litebucket"` VFS
//!    permanently inside Node's embedded SQLite.
//! 2. Loaded by Node.js via `createRequire(import.meta.url)(addonPath)` -> exposes N-API
//!    functions sharing the exact same in-process static VFS registry, cache, write-forwarding
//!    state, Prometheus metrics, CoW branching, and Gear 1 WAL replicator pool.

use std::ffi::{CString, c_char, c_int};
use std::path::Path;
use std::sync::Arc;

use litebucket as litebucket_ext;
use napi::Error;
use napi::Result;
use napi_derive::napi;

// Re-export the SQLite loadable extension entrypoints from `litebucket-ext` (`sqlite3_extension_init`
// and `sqlite3_litebucket_init`) and keep them referenced so the linker preserves both dynamic
// symbols in the `.node` shared library.
pub use litebucket_ext::{sqlite3_extension_init, sqlite3_litebucket_init};

/// `litebucket-worker` loads this file and calls it.
#[used]
static _KEEP_WORKER_SYMBOL: unsafe extern "C" fn() -> c_int = litebucket_ext::litebucket_worker_main;

#[used]
static _KEEP_SQLITE_EXT_SYMBOLS: [unsafe extern "C" fn(
    *mut std::ffi::c_void,
    *mut *mut c_char,
    *const std::ffi::c_void,
) -> c_int; 2] = [sqlite3_extension_init, sqlite3_litebucket_init];

fn call_c_string_buf<F>(mut f: F) -> Result<String>
where
    F: FnMut(*mut c_char, usize) -> isize,
{
    let mut cap = 4096usize;
    loop {
        let mut buf = vec![0u8; cap];
        let n = f(buf.as_mut_ptr().cast::<c_char>(), cap);
        if n >= 0 {
            let len = (n as usize).min(cap);
            return String::from_utf8(buf[..len].to_vec())
                .map_err(|e| Error::from_reason(format!("invalid UTF-8 from litebucket: {e}")));
        }
        let needed = (-n) as usize;
        if needed <= cap || needed > 64 * 1024 * 1024 {
            return Err(Error::from_reason("litebucket call failed"));
        }
        cap = needed;
    }
}

/// Run an operation that answers in JSON, exactly once.
///
/// An answer that doesn't fit is dropped, and calling again would run the operation again. So the buffer
/// has room for any answer from the start. Memory that is never touched costs nothing.
fn call_json_op(op: impl FnOnce(*mut c_char, usize) -> isize) -> Result<String> {
    const MAX_ANSWER: usize = 64 * 1024 * 1024;
    let mut buf = vec![0u8; MAX_ANSWER];
    let n = op(buf.as_mut_ptr().cast::<c_char>(), MAX_ANSWER);
    if n < 0 {
        return Err(Error::from_reason(if n.unsigned_abs() > MAX_ANSWER {
            "litebucket operation finished, but its answer is larger than 64 MB"
        } else {
            "litebucket call failed"
        }));
    }
    String::from_utf8(buf[..n as usize].to_vec())
        .map_err(|e| Error::from_reason(format!("invalid UTF-8 from litebucket: {e}")))
}

fn to_cstring(s: &str, label: &str) -> Result<CString> {
    CString::new(s).map_err(|_| Error::from_reason(format!("{label} contains interior NUL byte")))
}

/// Name of the registered SQLite VFS (`"litebucket"`).
#[napi]
pub fn vfs_name() -> String {
    litebucket_vfs::VFS_NAME.to_string()
}

/// Return the current effective TXID of an open LiteBucket database (`0` if not open).
#[napi]
pub fn effective_txid(prefix: Option<String>) -> i64 {
    let p = prefix.as_deref().filter(|s| !s.is_empty());
    litebucket_vfs::effective_txid_for_prefix(p).unwrap_or(0) as i64
}

/// Ensure an open LiteBucket database has caught up to at least `min_txid` (read-your-writes),
/// waiting up to `max_wait_ms` (default `1000`, capped at `2000`).
#[napi]
pub fn catch_up_to_txid(
    prefix: Option<String>,
    min_txid: i64,
    max_wait_ms: Option<i64>,
) -> Result<i64> {
    if min_txid < 0 {
        return Err(Error::from_reason("min_txid must be >= 0"));
    }
    let wait = max_wait_ms.unwrap_or(1000).clamp(0, 2000) as u64;
    let p = prefix.as_deref().filter(|s| !s.is_empty());
    litebucket_vfs::catch_up_to_txid(p, min_txid as u64, wait)
        .map(|txid| txid as i64)
        .map_err(|e| Error::from_reason(e.to_string()))
}

/// Trigger an immediate S3 catch-up on an open LiteBucket database.
/// Returns the highest observed TXID.
#[napi]
pub fn catch_up_prefix(prefix: Option<String>) -> Result<i64> {
    let p = prefix.as_deref().filter(|s| !s.is_empty());
    litebucket_vfs::catch_up_prefix(p)
        .map(|txid| txid as i64)
        .map_err(|e| Error::from_reason(e.to_string()))
}

/// Flush staged batched writes for `prefix` (or all open databases when `prefix` is omitted/null)
/// durably to S3/R2 (`RPO = 0` barrier). Returns the highest committed TXID.
#[napi]
pub fn flush_staged(prefix: Option<String>) -> Result<i64> {
    let p = prefix.as_deref().filter(|s| !s.is_empty());
    litebucket_vfs::flush_staged_prefix_or_all(p)
        .map(|txid| txid as i64)
        .map_err(|e| Error::from_reason(litebucket_vfs::flush_error_message(&e)))
}

/// Fast (~50 ns) in-process lookup of the peer URL holding `write_lock.json` (`null` when local
/// process owns the write lease or no peer is advertised).
#[napi]
pub fn write_owner_addr(prefix: Option<String>) -> Option<String> {
    let p = prefix.as_deref().filter(|s| !s.is_empty());
    litebucket_vfs::current_write_owner_addr(p)
}

/// Like `writeOwnerAddr`, but probes S3 `write_lock.json` on cold start if not yet cached.
#[napi]
pub fn write_owner_addr_or_probe(prefix: String) -> Option<String> {
    if prefix.is_empty() {
        return None;
    }
    litebucket_vfs::current_write_owner_addr_or_probe(&prefix)
}

/// Invalidate the cached write-lease owner peer address (e.g. after a 502/connection error).
#[napi]
pub fn invalidate_cached_owner(prefix: String) {
    if !prefix.is_empty() {
        litebucket_vfs::invalidate_cached_write_owner(&prefix);
    }
}

/// Notify any open standby LiteBucket database matching `prefix` that a remote primary committed
/// at least `min_txid` (Primary->Standby push invalidation hook).
#[napi]
pub fn notify_remote_commit(prefix: String, min_txid: i64) -> Result<bool> {
    if min_txid < 0 {
        return Err(Error::from_reason("min_txid must be >= 0"));
    }
    Ok(litebucket_vfs::notify_remote_commit(
        &prefix,
        min_txid as u64,
    ))
}

/// Check whether `prefix` exists in S3/R2 (and prefetch its manifest/inline chunk into cache).
#[napi]
pub fn prefix_exists(prefix: String) -> Result<bool> {
    let c_prefix = to_cstring(&prefix, "prefix")?;
    let rc = unsafe { litebucket_ext::litebucket_prefix_exists(c_prefix.as_ptr()) };
    if rc < 0 {
        let msg = litebucket_vfs::last_vfs_error().unwrap_or_else(|| "prefix_exists failed".into());
        return Err(Error::from_reason(msg));
    }
    Ok(rc == 1)
}

/// Delete the database at `prefix`, its branches below that name, and with `with_databases_below` every other one below it.
/// Returns JSON, also for an error.
/// Close the database in every process first: an app that still has it open can write all of
/// the old rows into the bucket again, without a message. Old versions that the bucket keeps, and copies, stay.
#[napi]
pub fn shred_prefix(prefix: String, with_databases_below: Option<bool>) -> Result<String> {
    let c_prefix = to_cstring(&prefix, "prefix")?;
    let with_databases_below = c_int::from(with_databases_below.unwrap_or(false));
    call_json_op(|ptr, cap| unsafe { litebucket_ext::litebucket_shred(c_prefix.as_ptr(), with_databases_below, ptr, cap) })
}

/// Create an instant 1-PUT virtual CoW branch (`copy = false`) with optional expiration TTL
/// (`ttl_seconds`) or a materialized server-side `CopyObject` clone (`copy = true`). Returns JSON.
#[napi]
pub fn branch(
    from_prefix: String,
    to_prefix: String,
    copy: Option<bool>,
    force: Option<bool>,
    ttl_seconds: Option<i64>,
) -> Result<String> {
    let c_from = to_cstring(&from_prefix, "from_prefix")?;
    let c_to = to_cstring(&to_prefix, "to_prefix")?;
    let copy_i = c_int::from(copy.unwrap_or(false));
    let force_i = c_int::from(force.unwrap_or(false));
    let ttl_u64 = ttl_seconds.unwrap_or(0).max(0) as u64;
    call_json_op(|ptr, cap| unsafe {
        litebucket_ext::litebucket_branch_with_ttl(
            c_from.as_ptr(),
            c_to.as_ptr(),
            copy_i,
            force_i,
            ttl_u64,
            ptr,
            cap,
        )
    })
}

/// Reap expired ephemeral CoW branches (`branch --ttl`). Pass `null`/`undefined` for `parent_prefix`
/// to scan all prefixes in the bucket. Returns JSON report.
#[napi]
pub fn gc_branches(parent_prefix: Option<String>, dry_run: Option<bool>) -> Result<String> {
    let c_parent = match parent_prefix.as_deref() {
        Some(s) if !s.trim().is_empty() => Some(to_cstring(s, "parent_prefix")?),
        _ => None,
    };
    let dry_i = c_int::from(dry_run.unwrap_or(false));
    call_json_op(|ptr, cap| unsafe {
        litebucket_ext::litebucket_gc_branches(
            c_parent
                .as_ref()
                .map(|c| c.as_ptr())
                .unwrap_or(std::ptr::null()),
            dry_i,
            ptr,
            cap,
        )
    })
}

/// Compare a base prefix and branch prefix directly in S3/R2 (chunk delta + optional table/row diff).
#[napi]
pub fn diff_prefixes(
    base_prefix: String,
    branch_prefix: String,
    include_tables: Option<bool>,
    include_rows: Option<bool>,
    max_rows_per_table: Option<u32>,
) -> Result<String> {
    let c_base = to_cstring(&base_prefix, "base_prefix")?;
    let c_branch = to_cstring(&branch_prefix, "branch_prefix")?;
    let inc_tables = c_int::from(include_tables.unwrap_or(false));
    let inc_rows = c_int::from(include_rows.unwrap_or(false));
    let max_rows = max_rows_per_table.unwrap_or(200) as usize;
    call_json_op(|ptr, cap| unsafe {
        litebucket_ext::litebucket_diff_prefixes_rows(
            c_base.as_ptr(),
            c_branch.as_ptr(),
            inc_tables,
            inc_rows,
            max_rows,
            ptr,
            cap,
        )
    })
}

/// Logical SQL 3-way branch merge (`litebucket merge`): merges a diverged branch back into
/// `target_prefix` using the common ancestor `target@fork_txid` (or explicit `base_txid`).
#[napi]
pub fn merge_branch(
    branch_prefix: String,
    target_prefix: String,
    base_txid: Option<i64>,
    conflict_policy: Option<String>,
    dry_run: Option<bool>,
) -> Result<String> {
    let c_branch = to_cstring(&branch_prefix, "branch_prefix")?;
    let c_target = to_cstring(&target_prefix, "target_prefix")?;
    let base = base_txid.unwrap_or(-1);
    let c_policy = match conflict_policy.as_deref() {
        Some(s) if !s.trim().is_empty() => Some(to_cstring(s, "conflict_policy")?),
        _ => None,
    };
    let dry_i = c_int::from(dry_run.unwrap_or(false));
    call_json_op(|ptr, cap| unsafe {
        litebucket_ext::litebucket_merge_branch(
            c_branch.as_ptr(),
            c_target.as_ptr(),
            base,
            c_policy
                .as_ref()
                .map(|c| c.as_ptr())
                .unwrap_or(std::ptr::null()),
            dry_i,
            ptr,
            cap,
        )
    })
}

/// Atomically CAS-promote a branch prefix onto a target prefix (reusing untouched target chunks).
#[napi]
pub fn promote_branch(
    branch_prefix: String,
    target_prefix: String,
    expect_target_txid: Option<i64>,
    force: Option<bool>,
) -> Result<String> {
    let c_branch = to_cstring(&branch_prefix, "branch_prefix")?;
    let c_target = to_cstring(&target_prefix, "target_prefix")?;
    let exp = expect_target_txid.unwrap_or(-1);
    let force_i = c_int::from(force.unwrap_or(false));
    call_json_op(|ptr, cap| unsafe {
        litebucket_ext::litebucket_promote_branch(
            c_branch.as_ptr(),
            c_target.as_ptr(),
            exp,
            force_i,
            ptr,
            cap,
        )
    })
}

/// Update or clear (`ttl_seconds = null / 0`) the wall-clock TTL on a branch manifest via 1-PUT CAS.
#[napi]
pub fn set_branch_ttl(prefix: String, ttl_seconds: Option<f64>) -> Result<String> {
    let c_prefix = to_cstring(&prefix, "prefix")?;
    let ttl_u64 = ttl_seconds
        .filter(|v| v.is_finite() && *v > 0.0)
        .map(|v| v as u64)
        .unwrap_or(0);
    call_json_op(|ptr, cap| unsafe {
        litebucket_ext::litebucket_set_branch_ttl(c_prefix.as_ptr(), ttl_u64, ptr, cap)
    })
}

/// Render Prometheus metrics (`text/plain; version=0.0.4`) for all open LiteBucket databases.
#[napi]
pub fn prometheus_metrics() -> Result<String> {
    call_c_string_buf(|ptr, cap| unsafe { litebucket_ext::litebucket_prometheus_metrics(ptr, cap) })
}

/// Run live S3/R2 connectivity and CAS diagnostics (`doctor`). Returns JSON.
#[napi]
pub fn doctor() -> Result<String> {
    call_json_op(|ptr, cap| unsafe { litebucket_ext::litebucket_doctor(ptr, cap) })
}

/// Return the last VFS error recorded in this process, if any.
#[napi]
pub fn last_error() -> Option<String> {
    litebucket_vfs::last_vfs_error()
}

/// Start a Gear 1 WAL replicator pool from JSON configuration, in a process of its own.
/// Returns a positive handle ID.
#[napi]
pub fn replicate_start(config_json: String) -> Result<i64> {
    let c_cfg = to_cstring(&config_json, "config_json")?;
    let mut err_buf = vec![0u8; 4096];
    let handle = unsafe {
        litebucket_ext::litebucket_replicate_start(
            c_cfg.as_ptr(),
            err_buf.as_mut_ptr().cast::<c_char>(),
            err_buf.len(),
        )
    };
    if handle <= 0 {
        let nul = err_buf
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(err_buf.len());
        let msg = String::from_utf8_lossy(&err_buf[..nul]).to_string();
        return Err(Error::from_reason(if msg.is_empty() {
            "failed to start LiteBucket WAL replicator".into()
        } else {
            msg
        }));
    }
    Ok(handle)
}

/// Return live JSON status for a running Gear 1 WAL replicator handle, or `null` if unknown.
#[napi]
pub fn replicate_status(handle_id: i64) -> Result<Option<String>> {
    let mut probe = [0u8; 1];
    let rc = unsafe {
        litebucket_ext::litebucket_replicate_status(
            handle_id,
            probe.as_mut_ptr().cast::<c_char>(),
            0,
        )
    };
    if rc == -1 {
        return Ok(None);
    }
    call_c_string_buf(|ptr, cap| unsafe {
        litebucket_ext::litebucket_replicate_status(handle_id, ptr, cap)
    })
    .map(Some)
}

/// Stop a Gear 1 WAL replicator handle, execute a final zero-RPO WAL drain, and return final JSON.
#[napi]
pub fn replicate_stop(handle_id: i64) -> Result<Option<String>> {
    let mut buf = vec![0u8; 4096];
    let n = unsafe {
        litebucket_ext::litebucket_replicate_stop(
            handle_id,
            buf.as_mut_ptr().cast::<c_char>(),
            buf.len(),
        )
    };
    if n == -1 {
        return Ok(None);
    }
    if n >= 0 {
        let len = (n as usize).min(buf.len());
        let s = String::from_utf8(buf[..len].to_vec())
            .map_err(|e| Error::from_reason(format!("invalid UTF-8: {e}")))?;
        return Ok(Some(s));
    }
    let needed = (-n) as usize;
    let mut big = vec![0u8; needed];
    let n2 = unsafe {
        litebucket_ext::litebucket_replicate_stop(
            handle_id,
            big.as_mut_ptr().cast::<c_char>(),
            big.len(),
        )
    };
    if n2 < 0 {
        return Err(Error::from_reason("replicate_stop failed"));
    }
    let len = (n2 as usize).min(big.len());
    let s = String::from_utf8(big[..len].to_vec())
        .map_err(|e| Error::from_reason(format!("invalid UTF-8: {e}")))?;
    Ok(Some(s))
}

/// Pull an S3/R2 LiteBucket database to a local `.sqlite3` file (optionally at `pin_txid`) and,
/// when `seed_wal` is true (default), switch it to WAL mode and seed `<path>-litebucket-pos.json`
/// so subsequent Gear 1 WAL replication ships only deltas. Returns JSON report.
#[napi]
pub fn pull_to_file(
    prefix: String,
    output_path: String,
    pin_txid: Option<i64>,
    seed_wal: Option<bool>,
) -> Result<String> {
    if let Some(tx) = pin_txid
        && tx < 0
    {
        return Err(Error::from_reason("pin_txid must be >= 0"));
    }
    let cfg = litebucket_cas::S3Config::from_env().map_err(|e| Error::from_reason(e.to_string()))?;
    let client =
        litebucket_cas::BlockingS3Client::new(cfg).map_err(|e| Error::from_reason(e.to_string()))?;
    let store: Arc<dyn litebucket_cas::BlockingObjectStore> = Arc::new(client);
    let mut key = litebucket_vfs::EncryptionKey::from_env().map_err(Error::from_reason)?;
    if let Ok(tid) = std::env::var("LITEBUCKET_TENANT_KEY_ID") {
        let tid = tid.trim();
        if !tid.is_empty()
            && let Some(master) = key.take()
        {
            key = Some(master.derive_for_tenant(tid).map_err(Error::from_reason)?);
        }
    }
    let out = Path::new(&output_path);
    let rep = match pin_txid {
        None if seed_wal.unwrap_or(true) => {
            litebucket_vfs::pull_sqlite_file_for_replication(store, &prefix, out, key)
        }
        _ => {
            let txid = pin_txid.map(|t| t as u64);
            litebucket_vfs::pull_sqlite_file_with_store_opts(store, &prefix, out, txid, key)
        }
    }
    .map_err(|e| Error::from_reason(e.to_string()))?;
    serde_json::to_string(&rep).map_err(|e| Error::from_reason(e.to_string()))
}

/// Execute a storage-independent **Native Local SQLite Branching** operation (zero S3 credentials
/// required). Accepts a JSON request `{ op, db_path, ... }` and returns JSON `{ ok, data | error }`.
#[napi]
pub fn local_op(req_json: String) -> Result<String> {
    let c_req = to_cstring(&req_json, "req_json")?;
    call_json_op(|ptr, cap| unsafe {
        litebucket_ext::litebucket_local_op(c_req.as_ptr(), ptr, cap)
    })
}

/// Extended Cloud VFS logical 3-way merge supporting column-level granularity, per-conflict
/// overrides, SQL invariant validators, and expected branch head txid.
#[napi]
pub fn merge_branch_opts(req_json: String) -> Result<String> {
    let c_req = to_cstring(&req_json, "req_json")?;
    call_json_op(|ptr, cap| unsafe {
        litebucket_ext::litebucket_merge_branch_opts(c_req.as_ptr(), ptr, cap)
    })
}
