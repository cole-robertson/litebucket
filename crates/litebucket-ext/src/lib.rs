use std::ffi::{CStr, c_char, c_int, c_void};
use std::sync::Mutex;

const SQLITE_OK_LOAD_PERMANENTLY: c_int = 256;

unsafe extern "C" {
    fn litebucket_c_register_vfs(p_api: *const c_void, vfs_ptr: *mut c_void) -> c_int;
}

static REGISTERED: Mutex<bool> = Mutex::new(false);

fn ffi_catch<T>(default: T, f: impl FnOnce() -> T) -> T {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or(default)
}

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
    if p_api.is_null() {
        return 1; // SQLITE_ERROR
    }
    ffi_catch(1, || {
        let mut reg = REGISTERED.lock().unwrap_or_else(|e| e.into_inner());
        if *reg {
            return SQLITE_OK_LOAD_PERMANENTLY;
        }
        let vfs_ptr = litebucket_vfs::alloc_raw_vfs() as *mut c_void;
        let rc = unsafe { litebucket_c_register_vfs(p_api, vfs_ptr) };
        if rc == SQLITE_OK_LOAD_PERMANENTLY {
            *reg = true;
        }
        rc
    })
}

/// Generic SQLite loadable extension entrypoint alias (`sqlite3_extension_init`) so loading
/// works regardless of filename (e.g. `litebucket.linux-x64-gnu.node` under Node.js `node:sqlite`).
///
/// # Safety
/// Must be called by SQLite's extension loader with a valid `sqlite3_api_routines` pointer in `p_api`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_extension_init(
    db: *mut c_void,
    pz_err_msg: *mut *mut c_char,
    p_api: *const c_void,
) -> c_int {
    unsafe { sqlite3_litebucket_init(db, pz_err_msg, p_api) }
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
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), out_buf.cast::<u8>(), bytes.len());
        *out_buf.add(bytes.len()) = 0;
    }
    bytes.len() as isize
}

/// An answer that didn't fit the caller's buffer, kept until the caller collects it.
struct ParkedAnswer {
    ticket: u64,
    call: Vec<u8>,
    thread: std::thread::ThreadId,
    parked_at: std::time::Instant,
    json: String,
}

/// Oldest first. Process-wide, not thread-local: a language runtime may move its threads between
/// two native calls.
static PARKED_ANSWERS: Mutex<Vec<ParkedAnswer>> = Mutex::new(Vec::new());

/// Limits for answers nobody collects (the caller was killed or gave up). A caller that does want
/// its answer asks for it straight away.
const MAX_PARKED_ANSWERS: usize = 256;
const MAX_PARKED_FOR: std::time::Duration = std::time::Duration::from_secs(600);

fn parked_answers() -> std::sync::MutexGuard<'static, Vec<ParkedAnswer>> {
    PARKED_ANSWERS.lock().unwrap_or_else(|e| e.into_inner())
}

/// One call of an operation that answers in JSON. The operation runs once, however small the
/// caller's buffer is: an answer that doesn't fit is parked.
///
/// Bindings from before `litebucket_take_result` react to a negative length by making the same call
/// again with room for the answer. `answer_to_retry` recognises that call, so that it gets the
/// parked answer and not a second run.
struct JsonCall(Vec<u8>);

impl JsonCall {
    /// # Safety
    /// Every pointer in `strings` must be null or a valid NUL-terminated C string.
    unsafe fn new(name: &str, strings: &[*const c_char], numbers: &[i64]) -> Self {
        let mut call = name.as_bytes().to_vec();
        for &s in strings {
            call.push(0);
            if s.is_null() {
                call.push(0xFF); // never occurs in UTF-8, so null differs from every string
            } else {
                call.extend_from_slice(unsafe { CStr::from_ptr(s) }.to_bytes());
            }
        }
        call.push(0);
        for n in numbers {
            call.extend_from_slice(&n.to_le_bytes());
        }
        Self(call)
    }

    fn answer_to_retry(&self, out_buf: *mut c_char, out_cap: usize) -> Option<isize> {
        if out_buf.is_null() {
            return None;
        }
        let thread = std::thread::current().id();
        let mut parked = parked_answers();
        // Old bindings ask for the size they were told, plus 0 to 16 bytes. A first call passes a
        // smaller buffer than that, or a much larger one.
        let found = parked.iter().rposition(|p| {
            let needed = p.json.len() + 1;
            p.thread == thread && (needed..=needed + 64).contains(&out_cap) && p.call == self.0
        })?;
        let answer = parked.remove(found);
        drop(parked);
        Some(write_c_string_to_buf(&answer.json, out_buf, out_cap))
    }

    fn answer(self, json: String, out_buf: *mut c_char, out_cap: usize) -> isize {
        let written = write_c_string_to_buf(&json, out_buf, out_cap);
        if written >= 0 {
            return written;
        }
        static NEXT_TICKET: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let ticket = NEXT_TICKET.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if write_c_string_to_buf(&ticket.to_string(), out_buf, out_cap) < 0
            && !out_buf.is_null()
            && out_cap > 0
        {
            unsafe { *out_buf = 0 };
        }
        let mut parked = parked_answers();
        parked.retain(|p| p.parked_at.elapsed() < MAX_PARKED_FOR);
        if parked.len() >= MAX_PARKED_ANSWERS {
            parked.remove(0);
        }
        parked.push(ParkedAnswer {
            ticket,
            call: self.0,
            thread: std::thread::current().id(),
            parked_at: std::time::Instant::now(),
            json,
        });
        written
    }
}

/// C-ABI export collecting the answer of an operation that has finished but returned
/// `-(needed_bytes)`, because its answer didn't fit `out_buf`. Such an operation leaves a ticket in
/// `out_buf` (NUL-terminated): pass it here, from any thread, with a buffer of `needed_bytes`.
/// Calling the operation again instead would be asking for a second run.
///
/// Returns the byte length written, `-(needed_bytes)` if `out_cap` is still too small (the answer
/// stays), or `-1` for an unknown ticket: collected before, or dropped because it was left for 10
/// minutes or 256 others came after it.
///
/// # Safety
/// `ticket` must be null or a valid NUL-terminated C string, outside `out_buf`. If `out_buf` is
/// non-null, it must point to a writable buffer of at least `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_take_result(
    ticket: *const c_char,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        if ticket.is_null() {
            return -1;
        }
        let ticket = unsafe { CStr::from_ptr(ticket) }.to_str().ok().and_then(|t| t.parse().ok());
        let mut parked = parked_answers();
        let Some(found) = parked.iter().position(|p| Some(p.ticket) == ticket) else {
            return -1;
        };
        let written = write_c_string_to_buf(&parked[found].json, out_buf, out_cap);
        if written >= 0 {
            parked.remove(found);
        }
        written
    })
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
    ffi_catch(0, || {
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
    })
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
    ffi_catch(-1, || {
        let text = litebucket_vfs::all_open_dbs_prometheus_metrics();
        write_c_string_to_buf(&text, out_buf, out_cap)
    })
}

/// C-ABI export for graceful process shutdown (`at_exit` / `SIGTERM`): drains all staged
/// buffered writes across every open LiteBucket database AND releases their distributed
/// write leases (`write_lock.json`) immediately so replacement containers take over without
/// waiting for lease TTL. Returns the number of databases flushed.
#[unsafe(no_mangle)]
pub extern "C" fn litebucket_flush_all() -> usize {
    ffi_catch(0, litebucket_vfs::flush_all_open_dbs)
}

/// C-ABI export engaging the process-wide `DRAINING` write barrier (promoting any late in-flight
/// `SyncMode::Batched` commits to synchronous S3/R2 flushes) and draining all open databases +
/// releasing write leases in parallel. Use in `SIGTERM` / worker-shutdown hooks.
#[unsafe(no_mangle)]
pub extern "C" fn litebucket_begin_shutdown_drain() -> usize {
    ffi_catch(0, litebucket_vfs::begin_shutdown_drain)
}

/// C-ABI export returning `1` once `litebucket_begin_shutdown_drain()` has been called for this
/// process, or `0` otherwise. Wire into `/up` / `/ready` readiness probes so load balancers stop
/// routing traffic immediately on `SIGTERM`.
#[unsafe(no_mangle)]
pub extern "C" fn litebucket_is_draining() -> c_int {
    ffi_catch(0, || c_int::from(litebucket_vfs::is_draining()))
}

/// C-ABI export returning the highest effective `txid` (including staged/in-flight batched
/// commits) for open DB(s) matching `prefix` (or all open DBs when `prefix` is NULL), or `-1`
/// if no matching DB is open.
///
/// # Safety
/// If `prefix` is non-null, it must point to a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_effective_txid(prefix: *const c_char) -> i64 {
    ffi_catch(-1, || {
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
    })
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
    ffi_catch(-1, || {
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
    })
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
    ffi_catch(0, || {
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
    })
}

/// C-ABI export invalidating the 3s cold-tenant write-owner cache entry for `prefix` (called when
/// forwarding to a cached peer fails with a connection error).
///
/// # Safety
/// If `prefix` is non-null, it must point to a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_invalidate_cached_owner(prefix: *const c_char) {
    ffi_catch((), || {
        if prefix.is_null() {
            return;
        }
        if let Ok(prefix_str) = unsafe { CStr::from_ptr(prefix) }.to_str() {
            litebucket_vfs::invalidate_cached_write_owner(prefix_str);
        }
    });
}

/// C-ABI export flushing staged writes for `prefix` (or all open DBs when `prefix` is NULL)
/// **without** releasing distributed write leases. Returns the highest committed `txid` (`>= 0`)
/// or `-1` on error.
///
/// # Safety
/// If `prefix` is non-null, it must point to a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_flush_staged(prefix: *const c_char) -> i64 {
    ffi_catch(-1, || {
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
    })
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
    ffi_catch(-1, || {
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
    })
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
    ffi_catch(-1, || {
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
    })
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
    ffi_catch(-1, || {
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
    })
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
    ffi_catch(0, || match litebucket_vfs::last_vfs_error() {
        Some(msg) => write_c_string_to_buf(&msg, out_buf, out_cap),
        None => {
            if !out_buf.is_null() && out_cap > 0 {
                unsafe { *out_buf = 0 };
            }
            0
        }
    })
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
    ffi_catch(-1, || {
        let call = unsafe { JsonCall::new("doctor", &[], &[]) };
        if let Some(len) = call.answer_to_retry(out_buf, out_cap) {
            return len;
        }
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
        call.answer(json, out_buf, out_cap)
    })
}

// ---------- Gear 1 (Local WAL -> S3/R2) Non-Blocking Replicator FFI ----------

#[derive(serde::Deserialize)]
struct ReplicateFfiConfig {
    #[serde(default)]
    dbs: Vec<litebucket_vfs::ReplicateDbTarget>,
    #[serde(default)]
    tenants_dir: Option<std::path::PathBuf>,
    #[serde(default = "default_ffi_prefix_root")]
    prefix_root: String,
    #[serde(default)]
    per_tenant_key: bool,
    #[serde(default)]
    lock_file: Option<std::path::PathBuf>,
    #[serde(default = "default_ffi_interval_ms")]
    interval_ms: u64,
    #[serde(default = "default_ffi_auto_restore")]
    auto_restore: bool,
    #[serde(default = "default_ffi_max_workers")]
    max_workers: usize,
    #[serde(default)]
    checkpoint_pages: Option<usize>,
    #[serde(default)]
    compact_every: Option<u64>,
    #[serde(default)]
    retain_txids: Option<u64>,
    #[serde(default)]
    retain_hours: Option<u64>,
    #[serde(default)]
    once: bool,
}

fn default_ffi_prefix_root() -> String {
    "tenants".into()
}

fn default_ffi_interval_ms() -> u64 {
    1000
}

fn default_ffi_auto_restore() -> bool {
    true
}

fn default_ffi_max_workers() -> usize {
    8
}

#[derive(Clone, serde::Serialize)]
struct ReplicateFfiStatus {
    running: bool,
    waiting_for_lock: bool,
    finished: bool,
    active_databases: usize,
    fenced_prefixes: Vec<String>,
    total_syncs: u64,
    total_checkpoints: u64,
    total_compactions: u64,
    total_errors: u64,
    last_error: Option<String>,
}

struct ReplicateHandle {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    status: std::sync::Arc<std::sync::Mutex<ReplicateFfiStatus>>,
    join: Option<std::thread::JoinHandle<()>>,
}

static REPLICATE_HANDLES: std::sync::OnceLock<
    std::sync::Mutex<std::collections::BTreeMap<i64, ReplicateHandle>>,
> = std::sync::OnceLock::new();
static NEXT_REPLICATE_HANDLE: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(1);

fn replicate_handles()
-> &'static std::sync::Mutex<std::collections::BTreeMap<i64, ReplicateHandle>> {
    REPLICATE_HANDLES.get_or_init(|| std::sync::Mutex::new(std::collections::BTreeMap::new()))
}

/// C-ABI export starting a background Gear 1 incremental WAL replicator thread (local SQLite ->
/// S3/R2 LTX) without blocking the host VM (e.g. Ruby GVL / Falcon / Puma signal handling).
///
/// Accepts JSON config (`dbs`, `tenants_dir`, `prefix_root`, `per_tenant_key`, `lock_file`,
/// `interval_ms`, `auto_restore`, `max_workers`, `checkpoint_pages`, `compact_every`,
/// `retain_txids`, `retain_hours`, `once`). Returns a positive handle id (`> 0`) on success, or
/// `-1` on invalid config / missing credentials (writing the error message to `out_err_buf`).
///
/// # Safety
/// `config_json` must be a valid NUL-terminated UTF-8 C string; if `out_err_buf` is non-null, it
/// must point to a writable buffer of at least `out_err_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_replicate_start(
    config_json: *const c_char,
    out_err_buf: *mut c_char,
    out_err_cap: usize,
) -> i64 {
    ffi_catch(-1, || unsafe {
        litebucket_replicate_start_inner(config_json, out_err_buf, out_err_cap)
    })
}

unsafe fn litebucket_replicate_start_inner(
    config_json: *const c_char,
    out_err_buf: *mut c_char,
    out_err_cap: usize,
) -> i64 {
    let write_err = |msg: &str| {
        if !out_err_buf.is_null() && out_err_cap > 0 {
            // Half a message beats none: this call can't be repeated for a bigger buffer.
            let mut end = msg.len().min(out_err_cap - 1);
            while !msg.is_char_boundary(end) {
                end -= 1;
            }
            let _ = write_c_string_to_buf(&msg[..end], out_err_buf, out_err_cap);
        }
    };
    if config_json.is_null() {
        write_err("config_json must not be null");
        return -1;
    }
    let Ok(cfg_str) = unsafe { CStr::from_ptr(config_json) }.to_str() else {
        write_err("config_json is not valid UTF-8");
        return -1;
    };
    let cfg: ReplicateFfiConfig = match serde_json::from_str(cfg_str) {
        Ok(c) => c,
        Err(e) => {
            write_err(&format!("invalid replicate config JSON: {e}"));
            return -1;
        }
    };
    if cfg.dbs.is_empty() && cfg.tenants_dir.is_none() {
        write_err("replicate config requires at least one entry in `dbs` or a `tenants_dir`");
        return -1;
    }

    let s3_cfg = match litebucket_cas::S3Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            write_err(&format!("S3 config error: {e}"));
            return -1;
        }
    };
    let client = match litebucket_cas::BlockingS3Client::new(s3_cfg) {
        Ok(c) => c,
        Err(e) => {
            write_err(&format!("S3 client init error: {e}"));
            return -1;
        }
    };
    let base_key = match litebucket_vfs::EncryptionKey::from_env() {
        Ok(k) => k,
        Err(e) => {
            write_err(&format!("encryption key error: {e}"));
            return -1;
        }
    };

    let mut rep_cfg = litebucket_vfs::WalReplicatorConfig::production();
    if let Some(n) = cfg.checkpoint_pages {
        rep_cfg.checkpoint_threshold_pages = n;
    }
    if let Some(n) = cfg.compact_every {
        rep_cfg.compact_every_txids = n;
    }
    if let Some(n) = cfg.retain_txids {
        rep_cfg.retain_txids = n;
    }
    let retain_hours = cfg.retain_hours.unwrap_or_else(|| {
        std::env::var("LITEBUCKET_RETAIN_HOURS")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(168)
    });
    rep_cfg.retain_duration_secs = retain_hours.saturating_mul(3600);

    let mut seen_prefixes = std::collections::HashSet::new();
    for target in &cfg.dbs {
        let pfx = target.prefix.trim_matches('/').to_string();
        if pfx.is_empty() {
            write_err(&format!(
                "invalid empty prefix for database {}",
                target.path.display()
            ));
            return -1;
        }
        if !seen_prefixes.insert(pfx.clone()) {
            write_err(&format!(
                "duplicate replication prefix {pfx:?} configured for multiple databases"
            ));
            return -1;
        }
    }

    let pool_cfg = litebucket_vfs::ReplicatePoolConfig {
        dbs: cfg.dbs,
        tenants_dir: cfg.tenants_dir,
        prefix_root: cfg.prefix_root,
        per_tenant_key: cfg.per_tenant_key,
        auto_restore: cfg.auto_restore,
        max_workers: cfg.max_workers,
        replicator: rep_cfg,
    };
    let lock_file = cfg.lock_file;
    let interval = std::time::Duration::from_millis(cfg.interval_ms.max(10));
    let once = cfg.once;

    let store: std::sync::Arc<dyn litebucket_cas::BlockingObjectStore> =
        std::sync::Arc::new(client);
    // Validate `WalReplicatorPool` config BEFORE spawning the background thread so invalid
    // prefixes/tenant keys return `-1` immediately with a clear error instead of panicking!
    let mut pool = match litebucket_vfs::WalReplicatorPool::try_new(
        std::sync::Arc::clone(&store),
        base_key.clone(),
        pool_cfg.clone(),
    ) {
        Ok(p) => p,
        Err(e) => {
            write_err(&format!("invalid replicate pool config: {e}"));
            return -1;
        }
    };
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let status = std::sync::Arc::new(std::sync::Mutex::new(ReplicateFfiStatus {
        running: true,
        waiting_for_lock: lock_file.is_some(),
        finished: false,
        active_databases: 0,
        fenced_prefixes: Vec::new(),
        total_syncs: 0,
        total_checkpoints: 0,
        total_compactions: 0,
        total_errors: 0,
        last_error: None,
    }));

    let stop_bg = std::sync::Arc::clone(&stop);
    let status_bg = std::sync::Arc::clone(&status);

    let join = match std::thread::Builder::new()
        .name("litebucket-replicate".into())
        .spawn(move || {
            use std::sync::atomic::Ordering;

            struct FinishGuard(std::sync::Arc<std::sync::Mutex<ReplicateFfiStatus>>);
            impl Drop for FinishGuard {
                fn drop(&mut self) {
                    let mut st = self.0.lock().unwrap_or_else(|e| e.into_inner());
                    st.running = false;
                    st.waiting_for_lock = false;
                    st.finished = true;
                }
            }
            let _finish_guard = FinishGuard(std::sync::Arc::clone(&status_bg));

            let mut _volume_lock: Option<litebucket_vfs::VolumeLock> = None;
            if let Some(ref lock_path) = lock_file {
                loop {
                    if stop_bg.load(Ordering::Acquire) {
                        let mut st = status_bg.lock().unwrap_or_else(|e| e.into_inner());
                        st.running = false;
                        st.waiting_for_lock = false;
                        st.finished = true;
                        return;
                    }
                    match litebucket_vfs::VolumeLock::try_acquire(lock_path) {
                        Ok(Some(lock)) => {
                            _volume_lock = Some(lock);
                            let mut st = status_bg.lock().unwrap_or_else(|e| e.into_inner());
                            st.waiting_for_lock = false;
                            break;
                        }
                        Ok(None) => {
                            if once {
                                let mut st = status_bg.lock().unwrap_or_else(|e| e.into_inner());
                                st.running = false;
                                st.waiting_for_lock = false;
                                st.finished = true;
                                st.total_errors += 1;
                                st.last_error = Some(format!(
                                    "replication volume lock {} is held by another process",
                                    lock_path.display()
                                ));
                                return;
                            }
                            std::thread::sleep(std::time::Duration::from_millis(50));
                        }
                        Err(e) => {
                            let mut st = status_bg.lock().unwrap_or_else(|e| e.into_inner());
                            st.running = false;
                            st.waiting_for_lock = false;
                            st.finished = true;
                            st.total_errors += 1;
                            st.last_error = Some(format!("volume lock error: {e}"));
                            return;
                        }
                    }
                }
            }

            if pool_cfg.auto_restore {
                let mut restored_attempted = std::collections::BTreeSet::new();
                for target in &pool_cfg.dbs {
                    let prefix = target.prefix.trim_matches('/').to_string();
                    if target.path.exists() || !restored_attempted.insert(prefix.clone()) {
                        continue;
                    }
                    let key = match (&base_key, target.tenant_key_id.as_deref()) {
                        (Some(k), Some(tid)) => match k.derive_for_tenant(tid) {
                            Ok(dk) => Some(dk),
                            Err(e) => {
                                let msg = format!(
                                    "auto-restore {prefix}: invalid tenant_key_id {tid:?}: {e}"
                                );
                                eprintln!("[litebucket-replicate] {msg}");
                                drop(_volume_lock);
                                let mut st = status_bg.lock().unwrap_or_else(|e| e.into_inner());
                                st.total_errors += 1;
                                st.last_error = Some(msg);
                                st.running = false;
                                st.waiting_for_lock = false;
                                st.finished = true;
                                return;
                            }
                        },
                        (Some(k), None) => Some(k.clone()),
                        (None, _) => None,
                    };

                    let list_prefix = format!("{prefix}/");
                    match store.list_prefix(&list_prefix) {
                        Ok(objs) if objs.is_empty() => {
                            // Brand-new database not yet backed up in S3; nothing to restore.
                            continue;
                        }
                        Ok(_) => {
                            match litebucket_vfs::pull_sqlite_file_with_store_opts(
                                std::sync::Arc::clone(&store),
                                &prefix,
                                &target.path,
                                None,
                                key,
                            ) {
                                Ok(_) => {}
                                Err(litebucket_vfs::VfsError::S3(
                                    litebucket_cas::S3Error::Status {
                                        status: 404,
                                        ref body,
                                        ..
                                    },
                                )) if body.contains("NoSuchBucket") || body.is_empty() => {
                                    if let Err(be) = store.ensure_bucket() {
                                        let msg = format!(
                                            "auto-restore {prefix} ensure_bucket failed: {be}"
                                        );
                                        eprintln!("[litebucket-replicate] {msg}");
                                        drop(_volume_lock);
                                        let mut st =
                                            status_bg.lock().unwrap_or_else(|e| e.into_inner());
                                        st.total_errors += 1;
                                        st.last_error = Some(msg);
                                        st.running = false;
                                        st.waiting_for_lock = false;
                                        st.finished = true;
                                        return;
                                    }
                                    continue;
                                }
                                Err(e) => {
                                    let msg = format!("auto-restore {prefix} failed: {e}");
                                    eprintln!("[litebucket-replicate] {msg}");
                                    drop(_volume_lock);
                                    let mut st =
                                        status_bg.lock().unwrap_or_else(|e| e.into_inner());
                                    st.total_errors += 1;
                                    st.last_error = Some(msg);
                                    st.running = false;
                                    st.waiting_for_lock = false;
                                    st.finished = true;
                                    return;
                                }
                            }
                        }
                        Err(litebucket_cas::S3Error::Status {
                            status: 404,
                            ref body,
                            ..
                        }) if body.contains("NoSuchBucket") || body.is_empty() => {
                            if let Err(be) = store.ensure_bucket() {
                                let msg =
                                    format!("auto-restore {prefix} ensure_bucket failed: {be}");
                                eprintln!("[litebucket-replicate] {msg}");
                                drop(_volume_lock);
                                let mut st = status_bg.lock().unwrap_or_else(|e| e.into_inner());
                                st.total_errors += 1;
                                st.last_error = Some(msg);
                                st.running = false;
                                st.waiting_for_lock = false;
                                st.finished = true;
                                return;
                            }
                            // Brand-new bucket created via ensure_bucket; nothing to restore yet.
                            continue;
                        }
                        Err(e) => {
                            let msg = format!("auto-restore {prefix} S3 list failed: {e}");
                            eprintln!("[litebucket-replicate] {msg}");
                            drop(_volume_lock);
                            let mut st = status_bg.lock().unwrap_or_else(|e| e.into_inner());
                            st.total_errors += 1;
                            st.last_error = Some(msg);
                            st.running = false;
                            st.waiting_for_lock = false;
                            st.finished = true;
                            return;
                        }
                    }
                }
            }

            let update_status = |pool: &litebucket_vfs::WalReplicatorPool,
                                 outcomes: &[Result<
                litebucket_vfs::WalSyncReport,
                (String, litebucket_vfs::VfsError),
            >]| {
                let snap = pool.snapshot();
                let mut last_err = None;
                for out in outcomes {
                    if let Err((pfx, e)) = out {
                        last_err = Some(format!("{pfx}: {e}"));
                    }
                }
                let mut st = status_bg.lock().unwrap_or_else(|e| e.into_inner());
                st.active_databases = snap.active_databases;
                st.fenced_prefixes = snap.fenced_prefixes;
                st.total_syncs = snap.total_syncs;
                st.total_checkpoints = snap.total_checkpoints;
                st.total_compactions = snap.total_compactions;
                st.total_errors = snap.total_errors;
                if last_err.is_some() {
                    st.last_error = last_err;
                }
            };

            let first = pool.sync_pass();
            update_status(&pool, &first);

            if !once {
                while !stop_bg.load(Ordering::Acquire) {
                    // Sleep in short slices so stop requests trigger final WAL drain promptly.
                    let mut slept = std::time::Duration::ZERO;
                    let step = std::time::Duration::from_millis(25);
                    while slept < interval && !stop_bg.load(Ordering::Acquire) {
                        let rem = interval.saturating_sub(slept);
                        let dt = rem.min(step);
                        std::thread::sleep(dt);
                        slept += dt;
                    }
                    if stop_bg.load(Ordering::Acquire) {
                        break;
                    }
                    let outcomes = pool.sync_pass();
                    update_status(&pool, &outcomes);
                }

                // Guaranteed final WAL drain before releasing `_volume_lock` (RPO = 0)!
                let final_outcomes = pool.sync_pass();
                update_status(&pool, &final_outcomes);
            }

            drop(_volume_lock);
            let mut st = status_bg.lock().unwrap_or_else(|e| e.into_inner());
            st.running = false;
            st.waiting_for_lock = false;
            st.finished = true;
        }) {
        Ok(j) => j,
        Err(e) => {
            write_err(&format!("failed to spawn replicator thread: {e}"));
            return -1;
        }
    };

    let id = NEXT_REPLICATE_HANDLE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut map = replicate_handles()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.insert(
        id,
        ReplicateHandle {
            stop,
            status,
            join: Some(join),
        },
    );
    id
}

/// C-ABI export returning live JSON status for a running Gear 1 replicator handle.
/// Returns byte length written (`>= 0`), `-(needed_bytes)` if `out_cap` is too small, or `-1`
/// if `handle_id` is unknown.
///
/// # Safety
/// If `out_buf` is non-null, it must point to a writable buffer of at least `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_replicate_status(
    handle_id: i64,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let status_arc = {
            let map = replicate_handles()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.get(&handle_id).map(|h| std::sync::Arc::clone(&h.status))
        };
        let Some(status_arc) = status_arc else {
            return -1;
        };
        let snap = status_arc.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let json = serde_json::to_string(&snap).unwrap_or_else(|_| "{}".into());
        write_c_string_to_buf(&json, out_buf, out_cap)
    })
}

/// C-ABI export stopping a Gear 1 replicator handle, running its final WAL drain, releasing any
/// held `lock_file` (`flock`), joining its background thread, and writing final JSON status to
/// `out_buf`. Returns byte length written (`>= 0`), `-(needed_bytes)` if `out_cap` is too small,
/// or `-1` if `handle_id` is unknown.
///
/// # Safety
/// If `out_buf` is non-null, it must point to a writable buffer of at least `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_replicate_stop(
    handle_id: i64,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let mut handle = {
            let mut map = replicate_handles()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.remove(&handle_id)
        };
        let Some(ref mut h) = handle else {
            return -1;
        };
        h.stop.store(true, std::sync::atomic::Ordering::Release);
        if let Some(j) = h.join.take()
            && j.join().is_err()
        {
            let mut st = h.status.lock().unwrap_or_else(|e| e.into_inner());
            st.running = false;
            st.waiting_for_lock = false;
            st.finished = true;
            st.total_errors += 1;
            st.last_error = Some("replicator background thread panicked".into());
        }
        let snap = h.status.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let json = serde_json::to_string(&snap).unwrap_or_else(|_| "{}".into());
        let written = write_c_string_to_buf(&json, out_buf, out_cap);
        if written < 0 {
            // Caller probed needed buffer size (`out_cap == 0` or buffer too small): keep the
            // stopped handle in the map so the follow-up call with a properly sized buffer reads
            // the exact final status JSON instead of returning `-1`!
            if let Some(h_back) = handle {
                let mut map = replicate_handles()
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                map.insert(handle_id, h_back);
            }
        }
        written
    })
}

/// C-ABI export notifying any open standby LiteBucket database matching `prefix` that a remote
/// primary committed at least `min_txid`, resetting adaptive polling backoff and triggering an
/// immediate background catch-up. Returns `1` if a standby was woken, `0` if none matched, or
/// `-1` on invalid input.
///
/// # Safety
/// `prefix` must be a valid NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_notify_remote_commit(
    prefix: *const c_char,
    min_txid: u64,
) -> c_int {
    ffi_catch(-1, || {
        if prefix.is_null() {
            return -1;
        }
        let Ok(prefix_str) = unsafe { CStr::from_ptr(prefix) }.to_str() else {
            return -1;
        };
        c_int::from(litebucket_vfs::notify_remote_commit(prefix_str, min_txid))
    })
}

/// C-ABI export creating an instant 1-PUT virtual Copy-on-Write branch (`copy == 0`) or a
/// materialized server-side `CopyObject` clone (`copy != 0`) from `from_prefix` to `to_prefix`
/// using the environment's S3/R2 credentials and optional encryption key (`LITEBUCKET_ENCRYPTION_KEY`
/// / `LITEBUCKET_TENANT_KEY_ID`). Writes JSON (`{"ok":true,...report}` or `{"ok":false,"error":...}`)
/// into `out_buf`. Returns byte length written, or `-(needed_bytes)` if `out_cap` is too small.
///
/// # Safety
/// `from_prefix` and `to_prefix` must be valid NUL-terminated UTF-8 C strings; `out_buf` must be
/// writable for `out_cap` bytes if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_branch(
    from_prefix: *const c_char,
    to_prefix: *const c_char,
    copy: c_int,
    force: c_int,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    unsafe { litebucket_branch_with_ttl(from_prefix, to_prefix, copy, force, 0, out_buf, out_cap) }
}

/// C-ABI export creating an instant 1-PUT virtual CoW branch (`copy == 0`) with optional wall-clock
/// expiration `ttl_secs` (`0` = no TTL) or a materialized clone (`copy != 0`).
///
/// # Safety
/// `from_prefix` and `to_prefix` must be valid NUL-terminated UTF-8 C strings; `out_buf` must be
/// writable for `out_cap` bytes if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_branch_with_ttl(
    from_prefix: *const c_char,
    to_prefix: *const c_char,
    copy: c_int,
    force: c_int,
    ttl_secs: u64,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let call = unsafe {
            JsonCall::new("branch_with_ttl", &[from_prefix, to_prefix], &[copy.into(), force.into(), ttl_secs as i64])
        };
        if let Some(len) = call.answer_to_retry(out_buf, out_cap) {
            return len;
        }
        if from_prefix.is_null() || to_prefix.is_null() {
            let err = serde_json::json!({ "ok": false, "error": "from_prefix and to_prefix are required" }).to_string();
            return write_c_string_to_buf(&err, out_buf, out_cap);
        }
        let (Ok(from_str), Ok(to_str)) = (
            unsafe { CStr::from_ptr(from_prefix) }.to_str(),
            unsafe { CStr::from_ptr(to_prefix) }.to_str(),
        ) else {
            let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 prefix" }).to_string();
            return write_c_string_to_buf(&err, out_buf, out_cap);
        };
        let res: Result<litebucket_vfs::CloneReport, String> = (|| {
            let cfg = litebucket_cas::S3Config::from_env().map_err(|e| e.to_string())?;
            let client = litebucket_cas::BlockingS3Client::new(cfg).map_err(|e| e.to_string())?;
            let store: std::sync::Arc<dyn litebucket_cas::BlockingObjectStore> =
                std::sync::Arc::new(client);
            let mut key = litebucket_vfs::EncryptionKey::from_env()?;
            if let Ok(tid) = std::env::var("LITEBUCKET_TENANT_KEY_ID") {
                let tid = tid.trim();
                if !tid.is_empty()
                    && let Some(master) = key.take()
                {
                    key = Some(master.derive_for_tenant(tid)?);
                }
            }
            if copy != 0 {
                litebucket_vfs::clone_sqlite_prefix_with_store_keys(
                    store,
                    from_str,
                    to_str,
                    None,
                    None,
                    force != 0,
                    key.clone(),
                    key,
                    true,
                )
                .map_err(|e| e.to_string())
            } else {
                litebucket_vfs::branch_sqlite_prefix_with_store_ttl(
                    store,
                    from_str,
                    to_str,
                    None,
                    force != 0,
                    key.clone(),
                    key,
                    true,
                    (ttl_secs > 0).then_some(ttl_secs),
                )
                .map_err(|e| e.to_string())
            }
        })();
        let json = match res {
            Ok(report) => {
                let mut val = serde_json::to_value(&report).unwrap_or_else(|_| serde_json::json!({}));
                if let Some(obj) = val.as_object_mut() {
                    obj.insert("ok".to_string(), serde_json::Value::Bool(true));
                }
                val.to_string()
            }
            Err(e) => serde_json::json!({ "ok": false, "error": e }).to_string(),
        };
        call.answer(json, out_buf, out_cap)
    })
}

/// C-ABI export reaping expired ephemeral CoW branches (`litebucket branch --ttl`).
/// Pass NULL or empty string for `parent_prefix` to scan all prefixes in the bucket.
///
/// # Safety
/// `parent_prefix`, if non-null, must be a valid NUL-terminated UTF-8 C string; `out_buf` must be
/// writable for `out_cap` bytes if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_gc_branches(
    parent_prefix: *const c_char,
    dry_run: c_int,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let call = unsafe { JsonCall::new("gc_branches", &[parent_prefix], &[dry_run.into()]) };
        if let Some(len) = call.answer_to_retry(out_buf, out_cap) {
            return len;
        }
        let parent_opt = if parent_prefix.is_null() {
            None
        } else {
            match unsafe { CStr::from_ptr(parent_prefix) }.to_str() {
                Ok(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
                Ok(_) => None,
                Err(_) => {
                    let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 parent_prefix" }).to_string();
                    return write_c_string_to_buf(&err, out_buf, out_cap);
                }
            }
        };
        let res: Result<litebucket_vfs::BranchGcReport, String> = (|| {
            let cfg = litebucket_cas::S3Config::from_env().map_err(|e| e.to_string())?;
            let client = litebucket_cas::BlockingS3Client::new(cfg).map_err(|e| e.to_string())?;
            let store: std::sync::Arc<dyn litebucket_cas::BlockingObjectStore> =
                std::sync::Arc::new(client);
            litebucket_vfs::gc_expired_branches_with_store(
                store,
                parent_opt.as_deref(),
                None,
                dry_run != 0,
            )
            .map_err(|e| e.to_string())
        })();
        let json = match res {
            Ok(rep) => {
                let mut v = serde_json::to_value(rep).unwrap_or_else(|_| serde_json::json!({}));
                if let Some(map) = v.as_object_mut() {
                    map.insert("ok".into(), serde_json::Value::Bool(true));
                }
                v.to_string()
            }
            Err(e) => serde_json::json!({ "ok": false, "error": e }).to_string(),
        };
        call.answer(json, out_buf, out_cap)
    })
}

/// C-ABI export comparing a base database prefix and a branch prefix (`litebucket diff`).
///
/// # Safety
/// `base_prefix` and `branch_prefix` must be valid NUL-terminated UTF-8 C strings; `out_buf` must
/// be writable for `out_cap` bytes if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_diff_prefixes(
    base_prefix: *const c_char,
    branch_prefix: *const c_char,
    include_tables: c_int,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let call = unsafe {
            JsonCall::new("diff_prefixes", &[base_prefix, branch_prefix], &[include_tables.into()])
        };
        if let Some(len) = call.answer_to_retry(out_buf, out_cap) {
            return len;
        }
        if base_prefix.is_null() || branch_prefix.is_null() {
            let err = serde_json::json!({ "ok": false, "error": "base_prefix and branch_prefix are required" }).to_string();
            return write_c_string_to_buf(&err, out_buf, out_cap);
        }
        let base_str = match unsafe { CStr::from_ptr(base_prefix) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 base_prefix" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let branch_str = match unsafe { CStr::from_ptr(branch_prefix) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 branch_prefix" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let res: Result<litebucket_vfs::DiffReport, String> = (|| {
            let cfg = litebucket_cas::S3Config::from_env().map_err(|e| e.to_string())?;
            let client = litebucket_cas::BlockingS3Client::new(cfg).map_err(|e| e.to_string())?;
            let store: std::sync::Arc<dyn litebucket_cas::BlockingObjectStore> =
                std::sync::Arc::new(client);
            let key = litebucket_vfs::EncryptionKey::from_env().map_err(|e| e.to_string())?;
            litebucket_vfs::diff_prefixes_with_store(
                store,
                base_str,
                branch_str,
                key.clone(),
                key,
                include_tables != 0,
            )
            .map_err(|e| e.to_string())
        })();
        let json = match res {
            Ok(rep) => {
                let mut v = serde_json::to_value(rep).unwrap_or_else(|_| serde_json::json!({}));
                if let Some(map) = v.as_object_mut() {
                    map.insert("ok".into(), serde_json::Value::Bool(true));
                }
                v.to_string()
            }
            Err(e) => serde_json::json!({ "ok": false, "error": e }).to_string(),
        };
        call.answer(json, out_buf, out_cap)
    })
}

/// C-ABI export for atomic CAS fast-forward branch promotion (`litebucket promote`).
/// Pass `expect_target_txid < 0` to skip optimistic parent-txid pinning.
///
/// # Safety
/// `branch_prefix` and `target_prefix` must be valid NUL-terminated UTF-8 C strings; `out_buf`
/// must be writable for `out_cap` bytes if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_promote_branch(
    branch_prefix: *const c_char,
    target_prefix: *const c_char,
    expect_target_txid: i64,
    force: c_int,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let call = unsafe {
            JsonCall::new(
                "promote_branch",
                &[branch_prefix, target_prefix],
                &[expect_target_txid, force.into()],
            )
        };
        if let Some(len) = call.answer_to_retry(out_buf, out_cap) {
            return len;
        }
        if branch_prefix.is_null() || target_prefix.is_null() {
            let err = serde_json::json!({ "ok": false, "error": "branch_prefix and target_prefix are required" }).to_string();
            return write_c_string_to_buf(&err, out_buf, out_cap);
        }
        let branch_str = match unsafe { CStr::from_ptr(branch_prefix) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 branch_prefix" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let target_str = match unsafe { CStr::from_ptr(target_prefix) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 target_prefix" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let res: Result<litebucket_vfs::PromoteReport, String> = (|| {
            let cfg = litebucket_cas::S3Config::from_env().map_err(|e| e.to_string())?;
            let client = litebucket_cas::BlockingS3Client::new(cfg).map_err(|e| e.to_string())?;
            let store: std::sync::Arc<dyn litebucket_cas::BlockingObjectStore> =
                std::sync::Arc::new(client);
            let key = litebucket_vfs::EncryptionKey::from_env().map_err(|e| e.to_string())?;
            let exp = (expect_target_txid >= 0).then_some(expect_target_txid as u64);
            litebucket_vfs::promote_branch_with_store(
                store,
                branch_str,
                target_str,
                exp,
                force != 0,
                key.clone(),
                key,
            )
            .map_err(|e| e.to_string())
        })();
        let json = match res {
            Ok(rep) => {
                let mut v = serde_json::to_value(rep).unwrap_or_else(|_| serde_json::json!({}));
                if let Some(map) = v.as_object_mut() {
                    map.insert("ok".into(), serde_json::Value::Bool(true));
                }
                v.to_string()
            }
            Err(e) => serde_json::json!({ "ok": false, "error": e }).to_string(),
        };
        call.answer(json, out_buf, out_cap)
    })
}

/// C-ABI export updating or clearing (`ttl_secs == 0`) the wall-clock TTL on a branch manifest
/// (`litebucket ttl`).
///
/// # Safety
/// `prefix` must be a valid NUL-terminated UTF-8 C string; `out_buf` must be writable for
/// `out_cap` bytes if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_set_branch_ttl(
    prefix: *const c_char,
    ttl_secs: u64,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let call = unsafe { JsonCall::new("set_branch_ttl", &[prefix], &[ttl_secs as i64]) };
        if let Some(len) = call.answer_to_retry(out_buf, out_cap) {
            return len;
        }
        if prefix.is_null() {
            let err = serde_json::json!({ "ok": false, "error": "prefix is required" }).to_string();
            return write_c_string_to_buf(&err, out_buf, out_cap);
        }
        let prefix_str = match unsafe { CStr::from_ptr(prefix) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 prefix" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let res: Result<litebucket_vfs::BranchTtlReport, String> = (|| {
            let cfg = litebucket_cas::S3Config::from_env().map_err(|e| e.to_string())?;
            let client = litebucket_cas::BlockingS3Client::new(cfg).map_err(|e| e.to_string())?;
            let store: std::sync::Arc<dyn litebucket_cas::BlockingObjectStore> =
                std::sync::Arc::new(client);
            litebucket_vfs::set_branch_ttl_with_store(
                store,
                prefix_str,
                (ttl_secs > 0).then_some(ttl_secs),
            )
            .map_err(|e| e.to_string())
        })();
        let json = match res {
            Ok(rep) => {
                let mut v = serde_json::to_value(rep).unwrap_or_else(|_| serde_json::json!({}));
                if let Some(map) = v.as_object_mut() {
                    map.insert("ok".into(), serde_json::Value::Bool(true));
                }
                v.to_string()
            }
            Err(e) => serde_json::json!({ "ok": false, "error": e }).to_string(),
        };
        call.answer(json, out_buf, out_cap)
    })
}

/// C-ABI export for extended `litebucket diff` supporting row-level diffs (`include_rows != 0`,
/// capped at `max_rows_per_table` changed rows per table).
///
/// # Safety
/// `base_prefix` and `branch_prefix` must be valid NUL-terminated UTF-8 C strings; `out_buf`
/// must be writable for `out_cap` bytes if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_diff_prefixes_rows(
    base_prefix: *const c_char,
    branch_prefix: *const c_char,
    include_tables: c_int,
    include_rows: c_int,
    max_rows_per_table: usize,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let call = unsafe {
            JsonCall::new(
                "diff_prefixes_rows",
                &[base_prefix, branch_prefix],
                &[include_tables.into(), include_rows.into(), max_rows_per_table as i64],
            )
        };
        if let Some(len) = call.answer_to_retry(out_buf, out_cap) {
            return len;
        }
        if base_prefix.is_null() || branch_prefix.is_null() {
            let err = serde_json::json!({ "ok": false, "error": "base_prefix and branch_prefix are required" }).to_string();
            return write_c_string_to_buf(&err, out_buf, out_cap);
        }
        let base_str = match unsafe { CStr::from_ptr(base_prefix) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 base_prefix" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let branch_str = match unsafe { CStr::from_ptr(branch_prefix) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 branch_prefix" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let res: Result<litebucket_vfs::DiffReport, String> = (|| {
            let cfg = litebucket_cas::S3Config::from_env().map_err(|e| e.to_string())?;
            let client = litebucket_cas::BlockingS3Client::new(cfg).map_err(|e| e.to_string())?;
            let store: std::sync::Arc<dyn litebucket_cas::BlockingObjectStore> =
                std::sync::Arc::new(client);
            let key = litebucket_vfs::EncryptionKey::from_env().map_err(|e| e.to_string())?;
            litebucket_vfs::diff_prefixes_with_store_opts(
                store,
                base_str,
                branch_str,
                key.clone(),
                key,
                include_tables != 0,
                include_rows != 0,
                if max_rows_per_table == 0 { 200 } else { max_rows_per_table },
            )
            .map_err(|e| e.to_string())
        })();
        let json = match res {
            Ok(rep) => {
                let mut v = serde_json::to_value(rep).unwrap_or_else(|_| serde_json::json!({}));
                if let Some(map) = v.as_object_mut() {
                    map.insert("ok".into(), serde_json::Value::Bool(true));
                }
                v.to_string()
            }
            Err(e) => serde_json::json!({ "ok": false, "error": e }).to_string(),
        };
        call.answer(json, out_buf, out_cap)
    })
}

/// C-ABI export for logical SQL 3-way branch merge (`litebucket merge`).
/// Pass `base_txid < 0` to auto-resolve common ancestor from the branch manifest's `fork_txid`.
/// `conflict_policy` may be NULL (`"fail"`), `"fail"`, `"branch-wins"`, or `"target-wins"`.
///
/// # Safety
/// Non-null string pointers must be valid NUL-terminated UTF-8 C strings; `out_buf` must be
/// writable for `out_cap` bytes if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_merge_branch(
    branch_prefix: *const c_char,
    target_prefix: *const c_char,
    base_txid: i64,
    conflict_policy: *const c_char,
    dry_run: c_int,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let call = unsafe {
            JsonCall::new(
                "merge_branch",
                &[branch_prefix, target_prefix, conflict_policy],
                &[base_txid, dry_run.into()],
            )
        };
        if let Some(len) = call.answer_to_retry(out_buf, out_cap) {
            return len;
        }
        if branch_prefix.is_null() || target_prefix.is_null() {
            let err = serde_json::json!({ "ok": false, "error": "branch_prefix and target_prefix are required" }).to_string();
            return write_c_string_to_buf(&err, out_buf, out_cap);
        }
        let branch_str = match unsafe { CStr::from_ptr(branch_prefix) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 branch_prefix" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let target_str = match unsafe { CStr::from_ptr(target_prefix) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 target_prefix" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let policy_str = if conflict_policy.is_null() {
            "fail"
        } else {
            match unsafe { CStr::from_ptr(conflict_policy) }.to_str() {
                Ok(s) if !s.trim().is_empty() => s,
                Ok(_) => "fail",
                Err(_) => {
                    let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 conflict_policy" }).to_string();
                    return write_c_string_to_buf(&err, out_buf, out_cap);
                }
            }
        };
        let res: Result<litebucket_vfs::MergeReport, String> = (|| {
            let policy = litebucket_vfs::MergeConflictPolicy::parse(policy_str)
                .map_err(|e| e.to_string())?;
            let cfg = litebucket_cas::S3Config::from_env().map_err(|e| e.to_string())?;
            let client = litebucket_cas::BlockingS3Client::new(cfg).map_err(|e| e.to_string())?;
            let store: std::sync::Arc<dyn litebucket_cas::BlockingObjectStore> =
                std::sync::Arc::new(client);
            let key = litebucket_vfs::EncryptionKey::from_env().map_err(|e| e.to_string())?;
            let base = (base_txid > 0).then_some(base_txid as u64);
            litebucket_vfs::merge_branch_with_store(
                store,
                branch_str,
                target_str,
                base,
                policy,
                dry_run != 0,
                key.clone(),
                key,
            )
            .map_err(|e| e.to_string())
        })();
        let json = match res {
            Ok(rep) => {
                let mut v = serde_json::to_value(rep).unwrap_or_else(|_| serde_json::json!({}));
                if let Some(map) = v.as_object_mut() {
                    map.insert("ok".into(), serde_json::Value::Bool(true));
                }
                v.to_string()
            }
            Err(e) => serde_json::json!({ "ok": false, "error": e }).to_string(),
        };
        call.answer(json, out_buf, out_cap)
    })
}

fn parse_logical_merge_opts_json(
    v: &serde_json::Value,
) -> Result<litebucket_vfs::LogicalMergeOptions, String> {
    let policy_raw = v
        .get("on_conflict")
        .or_else(|| v.get("onConflict"))
        .and_then(|x| x.as_str())
        .unwrap_or("fail");
    let policy = litebucket_vfs::MergeConflictPolicy::parse(policy_raw).map_err(|e| e.to_string())?;
    let gran_raw = v
        .get("granularity")
        .and_then(|x| x.as_str())
        .unwrap_or("column");
    let granularity =
        litebucket_vfs::MergeGranularity::parse(gran_raw).map_err(|e| e.to_string())?;
    let dry_run = v
        .get("dry_run")
        .or_else(|| v.get("dryRun"))
        .and_then(|x| x.as_bool())
        .unwrap_or(false);
    let mut conflict_overrides = std::collections::BTreeMap::new();
    if let Some(map) = v
        .get("conflict_overrides")
        .or_else(|| v.get("conflictOverrides"))
        .and_then(|x| x.as_object())
    {
        for (k, val) in map {
            let pol_str = val.as_str().ok_or_else(|| {
                format!("conflict_overrides[{k}] must be a string policy")
            })?;
            conflict_overrides.insert(
                k.clone(),
                litebucket_vfs::MergeConflictPolicy::parse(pol_str).map_err(|e| e.to_string())?,
            );
        }
    }
    let mut validate_sql = Vec::new();
    if let Some(arr) = v
        .get("validate_sql")
        .or_else(|| v.get("validateSql"))
        .and_then(|x| x.as_array())
    {
        for item in arr {
            if let Some(s) = item.as_str() {
                validate_sql.push(s.to_string());
            }
        }
    }
    Ok(litebucket_vfs::LogicalMergeOptions {
        policy,
        granularity,
        dry_run,
        conflict_overrides,
        validate_sql,
        dirty_tables_hint: None,
        dirty_row_scopes_hint: None,
    })
}

// Keep mutating replies tiny: with a library from before `litebucket_take_result`, an adapter
// repeats a call whose reply didn't fit. So URL and diff lookups are separate, read-only ops.
fn overlay_op(
    op: &str,
    path: &std::path::Path,
    req: &serde_json::Value,
) -> Result<serde_json::Value, String> {
    use litebucket_vfs::{OverlayOptions, OverlaySession, diff_overlay};
    let required = |field: &str| {
        req[field]
            .as_str()
            .ok_or_else(|| format!("expected string field {field}"))
    };
    match op {
        "overlay_create" => {
            let options = OverlayOptions {
                source: required("source")?.to_owned(),
                at: serde_json::from_value(req["at"].clone()).map_err(|e| e.to_string())?,
                txid: serde_json::from_value(req["txid"].clone()).map_err(|e| e.to_string())?,
                ..Default::default()
            };
            OverlaySession::create(path, options).map_err(|e| e.to_string())?;
        }
        "overlay_diff" => {
            let session = OverlaySession::open(path).map_err(|e| e.to_string())?;
            let diff = diff_overlay(&session).map_err(|e| e.to_string())?;
            return serde_json::to_value(diff).map_err(|e| e.to_string());
        }
        _ => {
            let mut store = OverlaySession::store(path).map_err(|e| e.to_string())?;
            match op {
                "overlay_url" => {
                    let url =
                        OverlaySession::url_for(path, store.header()).map_err(|e| e.to_string())?;
                    return Ok(serde_json::Value::String(url));
                }
                "overlay_checkpoint" => store.checkpoint(required("name")?),
                "overlay_rewind" => store.rewind(required("name")?),
                "overlay_reset" => store.reset(),
                "overlay_fork" => {
                    let checkpoint = if req["checkpoint"].is_null() {
                        None
                    } else {
                        Some(required("checkpoint")?)
                    };
                    let to = std::path::Path::new(required("to")?);
                    OverlaySession::url_for(to, store.header()).map_err(|e| e.to_string())?;
                    store.fork(to, checkpoint).map(drop)
                }
                _ => return Err(format!("unknown overlay operation {op}")),
            }
            .map_err(|e| e.to_string())?;
        }
    }
    Ok(serde_json::Value::Null)
}

/// C-ABI JSON entrypoint for local SQLite branching and overlay session operations.
///
/// Accepts a JSON object `{ "op": "...", "db_path": "/path/to/app.sqlite3", ... }` supporting:
/// `init`, `checkpoint`, `branch`, `branches`, `branch_path`, `log`, `diff`, `merge`,
/// `ttl`, `shred`, `gc_branches`, `pr_create`, `pr_list`, `pr_merge`. For `overlay_*` operations,
/// `db_path` is the overlay file. Remote bases require read-only bucket credentials.
///
/// # Safety
/// `req_json` must be a valid NUL-terminated UTF-8 C string; `out_buf` must be writable for
/// `out_cap` bytes if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_local_op(
    req_json: *const c_char,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let call = unsafe { JsonCall::new("local_op", &[req_json], &[]) };
        if let Some(len) = call.answer_to_retry(out_buf, out_cap) {
            return len;
        }
        if req_json.is_null() {
            let err = serde_json::json!({ "ok": false, "error": "req_json is required" }).to_string();
            return write_c_string_to_buf(&err, out_buf, out_cap);
        }
        let raw = match unsafe { CStr::from_ptr(req_json) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 req_json" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let res: Result<serde_json::Value, String> = (|| {
            let req: serde_json::Value =
                serde_json::from_str(raw).map_err(|e| format!("invalid JSON: {e}"))?;
            let op = req
                .get("op")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "missing 'op' field".to_string())?;
            let db_path = req
                .get("db_path")
                .or_else(|| req.get("dbPath"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| "missing 'db_path' field".to_string())?;
            let path = std::path::Path::new(db_path);
            if op.starts_with("overlay_") {
                return overlay_op(op, path, &req);
            }
            let open_or_init = || -> Result<litebucket_vfs::LocalBranchRepo, String> {
                match litebucket_vfs::LocalBranchRepo::open(path) {
                    Ok(r) => Ok(r),
                    Err(litebucket_vfs::VfsError::S3(litebucket_cas::S3Error::NotFound(_))) => {
                        litebucket_vfs::LocalBranchRepo::init(path)
                            .map(|(r, _)| r)
                            .map_err(|e| e.to_string())
                    }
                    Err(e) => Err(e.to_string()),
                }
            };
            match op {
                "init" => {
                    let (repo, rev) = litebucket_vfs::LocalBranchRepo::init(path)
                        .map_err(|e| e.to_string())?;
                    Ok(serde_json::json!({
                        "db_path": repo.main_path().display().to_string(),
                        "catalog_dir": repo.catalog_dir().display().to_string(),
                        "initial_revision": rev,
                    }))
                }
                "checkpoint" => {
                    let repo = open_or_init()?;
                    let branch = req.get("branch").and_then(|v| v.as_str()).unwrap_or("main");
                    let label = req.get("label").or_else(|| req.get("name")).and_then(|v| v.as_str());
                    let rev = repo.checkpoint(branch, label).map_err(|e| e.to_string())?;
                    serde_json::to_value(rev).map_err(|e| e.to_string())
                }
                "branch" => {
                    let repo = open_or_init()?;
                    let from = req.get("from").and_then(|v| v.as_str()).unwrap_or("main");
                    let to = req
                        .get("to")
                        .or_else(|| req.get("name"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'to' branch name".to_string())?;
                    let from_rev = req
                        .get("from_rev_id")
                        .or_else(|| req.get("fromRevId"))
                        .and_then(|v| v.as_str());
                    let ttl_secs = req
                        .get("ttl_secs")
                        .or_else(|| req.get("ttlSeconds"))
                        .and_then(|v| v.as_u64())
                        .filter(|&n| n > 0);
                    let force = req.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
                    let info = repo
                        .branch(from, to, from_rev, ttl_secs, force)
                        .map_err(|e| e.to_string())?;
                    serde_json::to_value(info).map_err(|e| e.to_string())
                }
                "branches" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let list = repo.list_branches().map_err(|e| e.to_string())?;
                    serde_json::to_value(list).map_err(|e| e.to_string())
                }
                "branch_path" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let branch = req.get("branch").and_then(|v| v.as_str()).unwrap_or("main");
                    let p = repo.branch_path(branch).map_err(|e| e.to_string())?;
                    Ok(serde_json::json!({ "branch": branch, "path": p.display().to_string() }))
                }
                "log" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let branch = req.get("branch").and_then(|v| v.as_str());
                    let limit = req.get("limit").and_then(|v| v.as_u64()).unwrap_or(50) as usize;
                    let revs = repo.log(branch, limit).map_err(|e| e.to_string())?;
                    serde_json::to_value(revs).map_err(|e| e.to_string())
                }
                "diff" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let from = req.get("from").and_then(|v| v.as_str()).unwrap_or("main");
                    let to = req
                        .get("to")
                        .or_else(|| req.get("branch"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'to' branch name".to_string())?;
                    let include_tables = req
                        .get("include_tables")
                        .or_else(|| req.get("includeTables"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(true);
                    let include_rows = req
                        .get("include_rows")
                        .or_else(|| req.get("includeRows"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let limit = req
                        .get("max_rows_per_table")
                        .or_else(|| req.get("maxRowsPerTable"))
                        .and_then(|v| v.as_u64())
                        .unwrap_or(200) as usize;
                    let rep = repo
                        .diff(from, to, include_tables, include_rows, limit)
                        .map_err(|e| e.to_string())?;
                    serde_json::to_value(rep).map_err(|e| e.to_string())
                }
                "merge" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let from = req
                        .get("from")
                        .or_else(|| req.get("branch"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'from' branch name".to_string())?;
                    let to = req.get("to").or_else(|| req.get("target")).and_then(|v| v.as_str()).unwrap_or("main");
                    let base_rev = req
                        .get("base_rev_id")
                        .or_else(|| req.get("baseRevId"))
                        .and_then(|v| v.as_str());
                    let opts = parse_logical_merge_opts_json(&req)?;
                    let rep = repo.merge(from, to, base_rev, &opts).map_err(|e| e.to_string())?;
                    serde_json::to_value(rep).map_err(|e| e.to_string())
                }
                "ttl" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let branch = req
                        .get("branch")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'branch' field".to_string())?;
                    let ttl_secs = req
                        .get("ttl_secs")
                        .or_else(|| req.get("ttlSeconds"))
                        .and_then(|v| v.as_u64())
                        .filter(|&n| n > 0);
                    let info = repo.set_branch_ttl(branch, ttl_secs).map_err(|e| e.to_string())?;
                    serde_json::to_value(info).map_err(|e| e.to_string())
                }
                "shred" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let branch = req
                        .get("branch")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'branch' field".to_string())?;
                    repo.shred_branch(branch).map_err(|e| e.to_string())?;
                    Ok(serde_json::json!({ "shredded_branch": branch }))
                }
                "gc_branches" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let now_ms = req.get("now_ms").or_else(|| req.get("nowMs")).and_then(|v| v.as_i64());
                    let dry_run = req
                        .get("dry_run")
                        .or_else(|| req.get("dryRun"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let rep = repo.gc_branches(now_ms, dry_run).map_err(|e| e.to_string())?;
                    serde_json::to_value(rep).map_err(|e| e.to_string())
                }
                "pr_create" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let from = req
                        .get("from")
                        .or_else(|| req.get("branch"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'from' branch name".to_string())?;
                    let to = req.get("to").or_else(|| req.get("target")).and_then(|v| v.as_str()).unwrap_or("main");
                    let title = req
                        .get("title")
                        .and_then(|v| v.as_str())
                        .unwrap_or("Data Pull Request");
                    let author = req.get("author").and_then(|v| v.as_str()).unwrap_or("sdk");
                    let pr = repo.create_pr(from, to, title, author).map_err(|e| e.to_string())?;
                    serde_json::to_value(pr).map_err(|e| e.to_string())
                }
                "pr_list" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let status = req.get("status").and_then(|v| v.as_str());
                    let prs = repo.list_prs(status).map_err(|e| e.to_string())?;
                    serde_json::to_value(prs).map_err(|e| e.to_string())
                }
                "pr_merge" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let pr_id = req
                        .get("id")
                        .or_else(|| req.get("pr_id"))
                        .or_else(|| req.get("prId"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'id' (Data PR id)".to_string())?;
                    let shred_after = req
                        .get("shred_after")
                        .or_else(|| req.get("shredAfter"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let opts = parse_logical_merge_opts_json(&req)?;
                    let rep = repo
                        .merge_pr(pr_id, &opts, shred_after)
                        .map_err(|e| e.to_string())?;
                    serde_json::to_value(rep).map_err(|e| e.to_string())
                }
                "changeset_create" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let branch = req
                        .get("branch")
                        .or_else(|| req.get("from"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'branch'".to_string())?;
                    let target = req
                        .get("target")
                        .or_else(|| req.get("to"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("main");
                    let base_rev = req
                        .get("base_rev_id")
                        .or_else(|| req.get("baseRevId"))
                        .and_then(|v| v.as_str());
                    let cs = repo
                        .create_changeset(branch, target, base_rev)
                        .map_err(|e| e.to_string())?;
                    serde_json::to_value(cs).map_err(|e| e.to_string())
                }
                "changeset_list" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let status = req.get("status").and_then(|v| v.as_str());
                    let list = repo.list_changesets(status).map_err(|e| e.to_string())?;
                    serde_json::to_value(list).map_err(|e| e.to_string())
                }
                "changeset_get" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let id = req
                        .get("id")
                        .or_else(|| req.get("changeset_id"))
                        .or_else(|| req.get("changesetId"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'id'".to_string())?;
                    let cs = repo.get_changeset(id).map_err(|e| e.to_string())?;
                    serde_json::to_value(cs).map_err(|e| e.to_string())
                }
                "changeset_validate" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let id = req
                        .get("id")
                        .or_else(|| req.get("changeset_id"))
                        .or_else(|| req.get("changesetId"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'id'".to_string())?;
                    let opts = parse_logical_merge_opts_json(&req)?;
                    let rep = repo
                        .validate_changeset(id, &opts)
                        .map_err(|e| e.to_string())?;
                    serde_json::to_value(rep).map_err(|e| e.to_string())
                }
                "changeset_invert" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let id = req
                        .get("id")
                        .or_else(|| req.get("changeset_id"))
                        .or_else(|| req.get("changesetId"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'id'".to_string())?;
                    let inv = repo.invert_changeset(id).map_err(|e| e.to_string())?;
                    serde_json::to_value(inv).map_err(|e| e.to_string())
                }
                "changeset_apply" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let id = req
                        .get("id")
                        .or_else(|| req.get("changeset_id"))
                        .or_else(|| req.get("changesetId"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'id'".to_string())?;
                    let opts = parse_logical_merge_opts_json(&req)?;
                    let rep = repo
                        .apply_changeset(id, &opts)
                        .map_err(|e| e.to_string())?;
                    serde_json::to_value(rep).map_err(|e| e.to_string())
                }
                "verify" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let target = req.get("target").and_then(|v| v.as_str()).unwrap_or("main");
                    let rep = repo.verify(target).map_err(|e| e.to_string())?;
                    serde_json::to_value(rep).map_err(|e| e.to_string())
                }
                "query_readonly" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let target = req.get("target").and_then(|v| v.as_str()).unwrap_or("main");
                    let sql = req
                        .get("sql")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'sql'".to_string())?;
                    let max_rows = req
                        .get("max_rows")
                        .or_else(|| req.get("maxRows"))
                        .and_then(|v| v.as_u64())
                        .map(|n| n as usize)
                        .unwrap_or(200);
                    let timeout_ms = req
                        .get("timeout_ms")
                        .or_else(|| req.get("timeoutMs"))
                        .and_then(|v| v.as_u64())
                        .unwrap_or(2_000);
                    let rep = repo
                        .query_readonly(target, sql, max_rows, timeout_ms)
                        .map_err(|e| e.to_string())?;
                    serde_json::to_value(rep).map_err(|e| e.to_string())
                }
                "recover_selective" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let from_rev_id = req
                        .get("from_rev_id")
                        .or_else(|| req.get("fromRevId"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'from_rev_id'".to_string())?
                        .to_string();
                    let target_branch = req
                        .get("target_branch")
                        .or_else(|| req.get("target"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("main")
                        .to_string();
                    let tables: Vec<String> = req
                        .get("tables")
                        .and_then(|v| v.as_array())
                        .map(|arr| arr.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
                        .unwrap_or_default();
                    let include_modified = req
                        .get("include_modified")
                        .or_else(|| req.get("includeModified"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let include_fk_dependencies = req
                        .get("include_fk_dependencies")
                        .or_else(|| req.get("includeFkDependencies"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(true);
                    let validate_sql: Vec<String> = req
                        .get("validate_sql")
                        .or_else(|| req.get("validateSql"))
                        .and_then(|v| v.as_array())
                        .map(|arr| arr.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
                        .unwrap_or_default();
                    let rep = repo
                        .recover_selective(&litebucket_vfs::RecoverSelectiveRequest {
                            from_rev_id,
                            target_branch,
                            repair_branch_name: req
                                .get("repair_branch_name")
                                .or_else(|| req.get("repairBranchName"))
                                .and_then(|v| v.as_str())
                                .map(str::to_string),
                            tables,
                            row_pks: std::collections::BTreeMap::new(),
                            include_modified,
                            include_fk_dependencies,
                            validate_sql,
                            ttl_secs: req
                                .get("ttl_secs")
                                .or_else(|| req.get("ttlSecs"))
                                .and_then(|v| v.as_u64()),
                            actor: req
                                .get("actor")
                                .and_then(|v| v.as_str())
                                .map(str::to_string),
                        })
                        .map_err(|e| e.to_string())?;
                    serde_json::to_value(rep).map_err(|e| e.to_string())
                }
                "revert_revisions" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let from_rev = req
                        .get("from_rev_id")
                        .or_else(|| req.get("fromRevId"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'from_rev_id'".to_string())?;
                    let to_rev = req
                        .get("to_rev_id")
                        .or_else(|| req.get("toRevId"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'to_rev_id'".to_string())?;
                    let target = req.get("target").and_then(|v| v.as_str()).unwrap_or("main");
                    let opts = parse_logical_merge_opts_json(&req)?;
                    let rep = repo
                        .revert_revisions(from_rev, to_rev, target, &opts)
                        .map_err(|e| e.to_string())?;
                    serde_json::to_value(rep).map_err(|e| e.to_string())
                }
                "restore_revision" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let rev_id = req
                        .get("rev_id")
                        .or_else(|| req.get("revId"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| "missing 'rev_id'".to_string())?;
                    let target = req.get("target").and_then(|v| v.as_str()).unwrap_or("main");
                    let rev = repo
                        .restore_revision(rev_id, target)
                        .map_err(|e| e.to_string())?;
                    serde_json::to_value(rev).map_err(|e| e.to_string())
                }
                "audit_log" => {
                    let repo = litebucket_vfs::LocalBranchRepo::open(path).map_err(|e| e.to_string())?;
                    let limit = req
                        .get("limit")
                        .and_then(|v| v.as_u64())
                        .map(|n| n as usize)
                        .unwrap_or(50);
                    let entries = repo.list_audit_log(limit).map_err(|e| e.to_string())?;
                    serde_json::to_value(entries).map_err(|e| e.to_string())
                }
                other => Err(format!("unknown local op '{other}'")),
            }
        })();
        let json = match res {
            Ok(data) => serde_json::json!({ "ok": true, "data": data }).to_string(),
            Err(e) => serde_json::json!({ "ok": false, "error": e }).to_string(),
        };
        call.answer(json, out_buf, out_cap)
    })
}

/// Extended C-ABI export for Cloud VFS logical 3-way merge supporting column-level granularity,
/// per-conflict resolution overrides, post-merge SQL invariant validators, and expected branch head.
///
/// # Safety
/// `req_json` must be a valid NUL-terminated UTF-8 C string; `out_buf` must be writable for
/// `out_cap` bytes if non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_merge_branch_opts(
    req_json: *const c_char,
    out_buf: *mut c_char,
    out_cap: usize,
) -> isize {
    ffi_catch(-1, || {
        let call = unsafe { JsonCall::new("merge_branch_opts", &[req_json], &[]) };
        if let Some(len) = call.answer_to_retry(out_buf, out_cap) {
            return len;
        }
        if req_json.is_null() {
            let err = serde_json::json!({ "ok": false, "error": "req_json is required" }).to_string();
            return write_c_string_to_buf(&err, out_buf, out_cap);
        }
        let raw = match unsafe { CStr::from_ptr(req_json) }.to_str() {
            Ok(s) => s,
            Err(_) => {
                let err = serde_json::json!({ "ok": false, "error": "invalid UTF-8 req_json" }).to_string();
                return write_c_string_to_buf(&err, out_buf, out_cap);
            }
        };
        let res: Result<litebucket_vfs::MergeReport, String> = (|| {
            let req: serde_json::Value =
                serde_json::from_str(raw).map_err(|e| format!("invalid JSON: {e}"))?;
            let branch_str = req
                .get("branch_prefix")
                .or_else(|| req.get("branchPrefix"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| "missing branch_prefix".to_string())?;
            let target_str = req
                .get("target_prefix")
                .or_else(|| req.get("targetPrefix"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| "missing target_prefix".to_string())?;
            let base = req
                .get("base_txid")
                .or_else(|| req.get("baseTxid"))
                .and_then(|v| v.as_u64())
                .filter(|&n| n > 0);
            let expect_branch = req
                .get("expect_branch_txid")
                .or_else(|| req.get("expectBranchTxid"))
                .and_then(|v| v.as_u64())
                .filter(|&n| n > 0);
            let opts = parse_logical_merge_opts_json(&req)?;
            let cfg = litebucket_cas::S3Config::from_env().map_err(|e| e.to_string())?;
            let client = litebucket_cas::BlockingS3Client::new(cfg).map_err(|e| e.to_string())?;
            let store: std::sync::Arc<dyn litebucket_cas::BlockingObjectStore> =
                std::sync::Arc::new(client);
            let key = litebucket_vfs::EncryptionKey::from_env().map_err(|e| e.to_string())?;
            litebucket_vfs::merge_branch_with_store_opts(
                store,
                branch_str,
                target_str,
                base,
                expect_branch,
                &opts,
                key.clone(),
                key,
            )
            .map_err(|e| e.to_string())
        })();
        let json = match res {
            Ok(rep) => {
                let mut v = serde_json::to_value(rep).unwrap_or_else(|_| serde_json::json!({}));
                if let Some(map) = v.as_object_mut() {
                    map.insert("ok".into(), serde_json::Value::Bool(true));
                }
                v.to_string()
            }
            Err(e) => serde_json::json!({ "ok": false, "error": e }).to_string(),
        };
        call.answer(json, out_buf, out_cap)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;

    /// An operation with a side effect: every run appends to `runs` and answers with the run's number.
    fn op(name: &str, runs: &Mutex<u32>, out: &mut [u8]) -> isize {
        let name = CString::new(name).unwrap();
        let (buf, cap) = (out.as_mut_ptr().cast::<c_char>(), out.len());
        let call = unsafe { JsonCall::new("op", &[name.as_ptr(), std::ptr::null()], &[7]) };
        if let Some(len) = call.answer_to_retry(buf, cap) {
            return len;
        }
        let mut runs = runs.lock().unwrap();
        *runs += 1;
        call.answer(format!("run {} {}", *runs, "é".repeat(100)), buf, cap)
    }

    fn take(ticket: &[u8], cap: usize) -> Result<String, isize> {
        let mut out = vec![0u8; cap];
        let len = unsafe {
            litebucket_take_result(ticket.as_ptr().cast(), out.as_mut_ptr().cast(), out.len())
        };
        if len < 0 {
            return Err(len);
        }
        out.truncate(len as usize);
        Ok(String::from_utf8(out).unwrap())
    }

    #[test]
    fn a_ticket_collects_the_answer_once_from_any_thread() {
        let runs = Mutex::new(0);
        let mut small = [1u8; 64];
        let needed = -op("ticket", &runs, &mut small);
        assert!(needed > 64);

        assert_eq!(take(&small, 64), Err(-needed), "too small again: the answer stays");
        let answer = std::thread::spawn(move || take(&small, needed as usize)).join().unwrap();
        assert!(answer.unwrap().starts_with("run 1 "));
        assert_eq!(take(&small, needed as usize), Err(-1));
        assert_eq!(*runs.lock().unwrap(), 1);
    }

    #[test]
    fn answers_in_flight_dont_mix() {
        let runs = Mutex::new(0);
        let (mut a, mut b) = ([0u8; 64], [0u8; 64]);
        let needed = -op("same call", &runs, &mut a) as usize;
        op("same call", &runs, &mut b); // before the first answer was collected
        assert!(take(&b, needed).unwrap().starts_with("run 2 "));
        assert!(take(&a, needed).unwrap().starts_with("run 1 "));
    }

    #[test]
    fn an_old_bindings_retry_gets_the_answer_and_a_new_call_runs() {
        let runs = Mutex::new(0);
        let mut small = [0u8; 64];
        let needed = -op("retry", &runs, &mut small) as usize;
        for (other, cap) in [("another call", needed), ("retry", needed + 4096)] {
            let before = *runs.lock().unwrap();
            assert!(op(other, &runs, &mut vec![0u8; cap]) > 0);
            assert_eq!(*runs.lock().unwrap(), before + 1, "{other} with {cap} bytes is no retry");
        }
        let elsewhere = std::thread::scope(|s| {
            s.spawn(|| op("retry", &runs, &mut vec![0u8; needed])).join().unwrap()
        });
        assert!(elsewhere > 0);
        assert_eq!(*runs.lock().unwrap(), 4, "another thread's call is no retry");

        // The Ruby gem asks for one byte more than it needs.
        let mut out = vec![0u8; needed + 1];
        let len = op("retry", &runs, &mut out) as usize;
        assert!(std::str::from_utf8(&out[..len]).unwrap().starts_with("run 1 "));
        assert_eq!(*runs.lock().unwrap(), 4);
        op("retry", &runs, &mut out);
        assert_eq!(*runs.lock().unwrap(), 5, "the answer was handed out already");
    }

    #[test]
    fn a_buffer_without_room_for_a_ticket_is_left_empty() {
        let runs = Mutex::new(0);
        let mut one = [1u8; 1];
        let needed = -op("one byte", &runs, &mut one) as usize;
        assert_eq!(one, [0]);
        assert_eq!(take(&one, needed), Err(-1));
        assert_eq!(unsafe { litebucket_take_result(std::ptr::null(), std::ptr::null_mut(), 0) }, -1);
        let retry = CString::new("one byte").unwrap();
        let call = unsafe { JsonCall::new("op", &[retry.as_ptr(), std::ptr::null()], &[7]) };
        assert_eq!(call.answer_to_retry(std::ptr::null_mut(), needed), None, "nowhere to put it");
        // Nothing but a real retry can get at it.
        assert!(op("one byte", &runs, &mut vec![0u8; needed]) > 0);
        assert_eq!(*runs.lock().unwrap(), 1);
    }

    #[test]
    fn a_failed_start_says_why_in_whatever_room_there_is() {
        let config = CString::new(format!(r#"{{"dbs": "{}"}}"#, "é".repeat(200))).unwrap();
        for cap in [1usize, 40, 41, 42, 4096] {
            let mut out = vec![1u8; cap];
            let id = unsafe {
                litebucket_replicate_start(config.as_ptr(), out.as_mut_ptr().cast(), out.len())
            };
            assert_eq!(id, -1);
            let msg = CStr::from_bytes_until_nul(&out).unwrap().to_str().unwrap();
            assert!("invalid replicate config JSON".starts_with(&msg[..msg.len().min(29)]), "{msg}");
            assert!(msg.len() + 3 > cap.min(60), "{msg}");
        }
    }
}
