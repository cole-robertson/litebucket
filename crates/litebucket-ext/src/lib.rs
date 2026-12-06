use std::ffi::{CStr, c_char, c_int, c_void};
use std::sync::atomic::{AtomicBool, Ordering};

const SQLITE_OK_LOAD_PERMANENTLY: c_int = 256;

unsafe extern "C" {
    fn litebucket_c_register_vfs(p_api: *const c_void, vfs_ptr: *mut c_void) -> c_int;
}

static REGISTERED: AtomicBool = AtomicBool::new(false);

/// Official SQLite loadable extension entrypoint for `liblitebucket.so` / `liblitebucket.dylib`.
/// Load from any language (Ruby/Rails via `gem "litebucket"`, Python `sqlite3`, PHP `PDO_SQLite`,
/// Node `better-sqlite3`, or `sqlite3` CLI), then open `file:<prefix>?vfs=litebucket`!
///
/// # Safety
/// Must be called by SQLite's extension loader with a valid `sqlite3_api_routines` pointer in `p_api`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_litebucket_init(
    _db: *mut c_void,
    _pz_err_msg: *mut *mut c_char,
    p_api: *const c_void,
) -> c_int {
    if REGISTERED.swap(true, Ordering::SeqCst) {
        return SQLITE_OK_LOAD_PERMANENTLY;
    }
    let vfs_ptr = litebucket_vfs::alloc_raw_vfs() as *mut c_void;
    let rc = unsafe { litebucket_c_register_vfs(p_api, vfs_ptr) };
    if rc != SQLITE_OK_LOAD_PERMANENTLY {
        REGISTERED.store(false, Ordering::SeqCst);
    }
    rc
}

fn write_c_string_to_buf(s: &str, out_buf: *mut c_char, out_cap: usize) -> isize {
    let bytes = s.as_bytes();
    if out_buf.is_null() || out_cap == 0 {
        return -(bytes.len() as isize + 1);
    }
    if bytes.len() + 1 > out_cap {
        return -(bytes.len() as isize + 1);
    }
    unsafe {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), out_buf as *mut u8, bytes.len());
        *out_buf.add(bytes.len()) = 0;
    }
    bytes.len() as isize
}

/// Fast (~50 ns) C-ABI lookup for in-process write-forwarding middleware in Ruby (`Fiddle`),
/// Python (`ctypes`), PHP (`FFI`), or Node.
///
/// Writes the private LAN URL of the peer replica currently holding `write_lock.json` into
/// `out_buf` (NUL-terminated) and returns its byte length. Returns `0` when this process owns
/// the write lease locally (or no peer is advertised). Returns `-(needed_bytes)` if `out_cap`
/// is too small. Pass `prefix = NULL` to inspect the first open LiteBucket database.
///
/// # Safety
/// If `prefix` is non-null, it must point to a valid NUL-terminated C string. If `out_buf` is
/// non-null, it must point to a writable buffer of at least `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_write_owner_addr(
    prefix: *const c_char,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    let prefix_opt = if prefix.is_null() {
        None
    } else {
        unsafe { CStr::from_ptr(prefix) }.to_str().ok()
    };
    match litebucket_vfs::current_write_owner_addr(prefix_opt) {
        Some(addr) => write_c_string_to_buf(&addr, out_buf, out_cap),
        None => {
            if !out_buf.is_null() && out_cap > 0 {
                unsafe { *out_buf = 0 };
            }
            0
        }
    }
}

/// C-ABI export rendering Prometheus metrics (`text/plain; version=0.0.4`) for all open LiteBucket
/// databases in this process. Caller supplies `out_buf` / `out_cap`; returns byte length written,
/// or `-(needed_bytes)` if `out_cap` is too small.
///
/// # Safety
/// If `out_buf` is non-null, it must point to a writable buffer of at least `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_prometheus_metrics(
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    let text = litebucket_vfs::all_open_dbs_prometheus_metrics();
    write_c_string_to_buf(&text, out_buf, out_cap)
}

/// C-ABI export for graceful process shutdown (`at_exit` / `SIGTERM`): drains all staged
/// buffered writes across every open LiteBucket database AND releases their distributed
/// write leases (`write_lock.json`) immediately so replacement containers take over without
/// waiting for lease TTL. Returns the number of databases flushed.
#[unsafe(no_mangle)]
pub extern "C" fn litebucket_flush_all() -> usize {
    litebucket_vfs::flush_all_open_dbs()
}

/// C-ABI export engaging the process-wide `DRAINING` write barrier (promoting any late in-flight
/// `SyncMode::Batched` commits to synchronous S3/R2 flushes) and draining all open databases +
/// releasing write leases in parallel. Use in `SIGTERM` / worker-shutdown hooks.
#[unsafe(no_mangle)]
pub extern "C" fn litebucket_begin_shutdown_drain() -> usize {
    litebucket_vfs::begin_shutdown_drain()
}

/// C-ABI export returning `1` once `litebucket_begin_shutdown_drain()` has been called for this
/// process, or `0` otherwise. Wire into `/up` / `/ready` readiness probes so load balancers stop
/// routing traffic immediately on `SIGTERM`.
#[unsafe(no_mangle)]
pub extern "C" fn litebucket_is_draining() -> c_int {
    c_int::from(litebucket_vfs::is_draining())
}

/// C-ABI export returning the highest effective `txid` (including staged/in-flight batched
/// commits) for open DB(s) matching `prefix` (or all open DBs when `prefix` is NULL), or `-1`
/// if no matching DB is open.
///
/// # Safety
/// If `prefix` is non-null, it must point to a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_effective_txid(prefix: *const c_char) -> i64 {
    let prefix_opt = if prefix.is_null() {
        None
    } else {
        match unsafe { CStr::from_ptr(prefix) }.to_str() {
            Ok(s) if !s.is_empty() => Some(s),
            Ok(_) => None,
            Err(_) => return -1,
        }
    };
    match litebucket_vfs::effective_txid_for_prefix(prefix_opt) {
        Some(txid) => txid as i64,
        None => -1,
    }
}

/// C-ABI export ensuring open read-replica DB(s) matching `prefix` (or all open DBs when `prefix`
/// is NULL) have caught up to at least `target_txid`, waiting up to `max_wait_ms` (capped at
/// 2000 ms) for Primary's background batched flush to land in S3/R2. Fast-paths in ~50 ns with
/// zero S3 calls when already caught up. Returns the observed `txid` (`>= 0`) or `-1` on error.
///
/// # Safety
/// If `prefix` is non-null, it must point to a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_catch_up_to_txid(
    prefix: *const c_char,
    target_txid: u64,
    max_wait_ms: u64,
) -> i64 {
    let prefix_opt = if prefix.is_null() {
        None
    } else {
        match unsafe { CStr::from_ptr(prefix) }.to_str() {
            Ok(s) if !s.is_empty() => Some(s),
            Ok(_) => None,
            Err(_) => return -1,
        }
    };
    match litebucket_vfs::catch_up_to_txid(prefix_opt, target_txid, max_wait_ms) {
        Ok(txid) => txid as i64,
        Err(_) => -1,
    }
}

/// C-ABI export like `litebucket_write_owner_addr`, but when `prefix` is not yet open locally
/// (cold multi-tenant DB) and `LITEBUCKET_ADVERTISE_ADDR` is configured, performs a cached (3s TTL)
/// `GET {prefix}/write_lock.json` probe to discover an active peer write owner before opening
/// locally. Completely inert (returns `0`) when `LITEBUCKET_ADVERTISE_ADDR` is unset.
///
/// # Safety
/// `prefix` must be a valid NUL-terminated UTF-8 C string; `out_buf` must be writable for `out_cap`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_write_owner_addr_or_probe(
    prefix: *const c_char,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    if prefix.is_null() {
        if !out_buf.is_null() && out_cap > 0 {
            unsafe { *out_buf = 0 };
        }
        return 0;
    }
    let Ok(prefix_str) = unsafe { CStr::from_ptr(prefix) }.to_str() else {
        return 0;
    };
    match litebucket_vfs::current_write_owner_addr_or_probe(prefix_str) {
        Some(addr) => write_c_string_to_buf(&addr, out_buf, out_cap),
        None => {
            if !out_buf.is_null() && out_cap > 0 {
                unsafe { *out_buf = 0 };
            }
            0
        }
    }
}

/// C-ABI export invalidating the 3s cold-tenant write-owner cache entry for `prefix` (called when
/// forwarding to a cached peer fails with a connection error).
///
/// # Safety
/// If `prefix` is non-null, it must point to a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_invalidate_cached_owner(prefix: *const c_char) {
    if prefix.is_null() {
        return;
    }
    if let Ok(prefix_str) = unsafe { CStr::from_ptr(prefix) }.to_str() {
        litebucket_vfs::invalidate_cached_write_owner(prefix_str);
    }
}

/// C-ABI export flushing staged writes for `prefix` (or all open DBs when `prefix` is NULL)
/// **without** releasing distributed write leases. Returns the highest committed `txid` (`>= 0`)
/// or `-1` on error.
///
/// # Safety
/// If `prefix` is non-null, it must point to a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_flush_staged(prefix: *const c_char) -> i64 {
    let prefix_opt = if prefix.is_null() {
        None
    } else {
        match unsafe { CStr::from_ptr(prefix) }.to_str() {
            Ok(s) if !s.is_empty() => Some(s),
            Ok(_) => None,
            Err(_) => return -1,
        }
    };
    match litebucket_vfs::flush_staged_prefix_or_all(prefix_opt) {
        Ok(txid) => txid as i64,
        Err(_) => -1,
    }
}

/// C-ABI export synchronously catching up open read-replica DB(s) matching `prefix` (or all open
/// DBs when `prefix` is NULL) from S3/R2 so immediately-following reads observe freshly committed
/// writes (read-your-writes after horizontal write forwarding). Returns the highest `txid`
/// observed (`>= 0`) or `-1` on error.
///
/// # Safety
/// If `prefix` is non-null, it must point to a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_catch_up_prefix(prefix: *const c_char) -> i64 {
    let prefix_opt = if prefix.is_null() {
        None
    } else {
        match unsafe { CStr::from_ptr(prefix) }.to_str() {
            Ok(s) if !s.is_empty() => Some(s),
            Ok(_) => None,
            Err(_) => return -1,
        }
    };
    match litebucket_vfs::catch_up_prefix(prefix_opt) {
        Ok(txid) => txid as i64,
        Err(_) => -1,
    }
}

/// C-ABI export checking whether a LiteBucket database exists under `prefix` in S3/R2 (reusing
/// the process-wide warm HTTP/TLS pool) and stashing `manifest.json` + `ltx/` listing for a
/// zero-RTT handoff into the immediately-following SQLite open!
///
/// Returns `1` if the prefix exists, `0` if not found, or `-1` on invalid input / S3 error.
///
/// # Safety
/// `prefix` must be a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_prefix_exists(prefix: *const c_char) -> c_int {
    if prefix.is_null() {
        return -1;
    }
    let Ok(prefix_str) = unsafe { CStr::from_ptr(prefix) }.to_str() else {
        return -1;
    };
    let Ok(cfg) = litebucket_cas::S3Config::from_env() else {
        return -1;
    };
    let bucket = cfg.bucket.clone();
    let Ok(client) = litebucket_cas::BlockingS3Client::new(cfg) else {
        return -1;
    };
    match litebucket_vfs::s3_prefix_exists_and_prefetch(&client, &bucket, prefix_str) {
        Ok(true) => 1,
        Ok(false) => 0,
        Err(_) => -1,
    }
}

/// C-ABI export permanently shredding every LTX, snapshot, manifest, and lease object under
/// `prefix` in S3/R2 (GDPR tenant offboarding).
///
/// Returns the number of deleted objects (`>= 0`) when all objects are removed, or `-1` on
/// invalid input / S3 error / incomplete deletion.
///
/// # Safety
/// `prefix` must be a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_shred_prefix(prefix: *const c_char) -> isize {
    if prefix.is_null() {
        return -1;
    }
    let Ok(prefix_str) = unsafe { CStr::from_ptr(prefix) }.to_str() else {
        return -1;
    };
    let Ok(cfg) = litebucket_cas::S3Config::from_env() else {
        return -1;
    };
    let Ok(client) = litebucket_cas::BlockingS3Client::new(cfg) else {
        return -1;
    };
    let store: std::sync::Arc<dyn litebucket_cas::BlockingObjectStore> =
        std::sync::Arc::new(client);
    match litebucket_vfs::shred_prefix_with_store(store, prefix_str) {
        Ok(rep) if rep.remaining_objects == 0 => rep.deleted_objects as isize,
        _ => -1,
    }
}

/// C-ABI export returning the last thread-local VFS error message (e.g. why `sqlite3_open_v2`
/// returned `SQLITE_CANTOPEN`: missing bucket credentials, 403 AccessDenied, or wrong encryption
/// key). Writes NUL-terminated UTF-8 into `out_buf` and returns byte length (`0` when no error
/// is recorded, or `-(needed_bytes)` if `out_cap` is too small).
///
/// # Safety
/// If `out_buf` is non-null, it must point to a writable buffer of at least `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_last_error(out_buf: *mut c_char, out_cap: usize) -> isize {
    match litebucket_vfs::last_vfs_error() {
        Some(msg) => write_c_string_to_buf(&msg, out_buf, out_cap),
        None => {
            if !out_buf.is_null() && out_cap > 0 {
                unsafe { *out_buf = 0 };
            }
            0
        }
    }
}

/// C-ABI export running LiteBucket's live bucket self-test (`ensure_bucket`, `If-None-Match: *`
/// create + 412 fence, `If-Match` CAS + stale 412 rejection, Range 206 read, DELETE, and RTTs)
/// using the environment's S3/R2/Laravel Cloud credentials, writing the JSON `DoctorReport` into
/// `out_buf`. Returns byte length written, or `-(needed_bytes)` if `out_cap` is too small.
///
/// # Safety
/// If `out_buf` is non-null, it must point to a writable buffer of at least `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_doctor(out_buf: *mut c_char, out_cap: usize) -> isize {
    let json = match litebucket_cas::S3Config::from_env()
        .and_then(litebucket_cas::BlockingS3Client::new)
    {
        Ok(client) => {
            let report = client.doctor_check();
            serde_json::to_string(&report).unwrap_or_else(|e| {
                format!(r#"{{"ok":false,"error":"failed to serialize doctor report: {e}"}}"#)
            })
        }
        Err(e) => serde_json::json!({
            "ok": false,
            "error": format!("{e}")
        })
        .to_string(),
    };
    write_c_string_to_buf(&json, out_buf, out_cap)
}
