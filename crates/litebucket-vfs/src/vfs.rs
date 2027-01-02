use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ffi::{CStr, c_char, c_int};
use std::hash::{Hash, Hasher};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Once, OnceLock, Weak};
use std::time::{Duration, Instant};

use chrono::Utc;
use rusqlite::ffi;
use rusqlite::{Connection, OpenFlags};
use litebucket_cas::fork::{MadeIn, PerProcess, call_once};
use litebucket_cas::settings::{env_bool, env_flag, env_is_empty, env_non_empty, env_parse};
use litebucket_cas::threads::beside;
use litebucket_cas::{BlockingObjectStore, BlockingS3Client, S3Config, S3Error, S3MetricsSnapshot, StillOnTheWay};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{debug, info, warn};

use crate::cache::{DbPageCache, SharedRamCache};
use crate::crypto::{AES_GCM_OVERHEAD, EncryptionKey, WrappedDek};
use crate::dirty_buf::{DEFAULT_DIRTY_SPILL_PAGES, DirtyPageBuffer};
use crate::disk_cache::DiskPageCache;
use crate::files::{ETag, FileId, Listed, Listing, manifest_if_newer, read_file};
use crate::ltx::{
    BOOT_PACK_MAX_PAGES, LTX_FLAG_INCREMENTAL, LTX_FLAG_SNAPSHOT, LTX_HEADER_SIZE,
    LtxError, LtxHeader, decode_boot_pack, decode_chunk_commit_payload, decode_index,
    decode_ltx_pages_with_key, encode_boot_pack, encode_chunk_commit_ltx,
    encode_ltx_entries_with_key, encode_ltx_with_key, page_checksum, verify_full_ltx,
};
use crate::local_snapshot::main_file;
use crate::ops::{list_own_files, list_own_files_after, name_in_bucket, own_files_and_others};
use crate::restore_base::{self, Runs};
use crate::side_files::{SideFiles, exchanged_line, has_another_shm};
use crate::page_index::{DEFAULT_SNAPSHOT_CHUNK_PAGES, PageIndex, PageLocation, SnapshotChunk};
use crate::sync::{Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard};

#[path = "the_end.rs"]
mod the_end;
#[path = "waits.rs"]
mod waits;
use the_end::SaysWhatWaits;

#[path = "overlay.rs"]
pub mod overlay;
#[cfg(test)]
#[path = "own_upload_tests.rs"]
mod own_upload_tests;
#[cfg(test)]
#[path = "lease_tests.rs"]
mod lease_tests;
#[cfg(test)]
#[path = "push_tests.rs"]
mod push_tests;
#[cfg(test)]
#[path = "random_history_tests.rs"]
mod random_history_tests;
#[cfg(test)]
#[path = "waiting_commit_tests.rs"]
mod waiting_commit_tests;

mod manifest;
mod peer;
mod sqlite_ffi;
mod transfer;

pub use self::manifest::{
    DEFAULT_HOTLIST_MAX_PAGES, MAX_HOT_PAGE_RANGES, MAX_HOT_PAGES_TOTAL, SnapshotManifest,
};
pub(crate) use self::manifest::{
    BranchPinRecord, MAX_VIRTUAL_BRANCH_ANCESTORS, branch_pin_object_key, encode_hot_page_ranges,
    expand_hot_page_ranges, is_sqlite_btree_structural_page, new_life,
    release_retired_branch_pins, validate_snapshot_manifest,
};
use self::manifest::*;

pub use self::peer::{
    resolve_and_validate_peer_url, validate_http_origin_no_ssrf, validate_peer_url,
};
use self::peer::*;

pub use self::transfer::{
    DeepVerifyReport, PullReport, PushIntegrityCheck, PushOptions, PushReport, pull_sqlite_file,
    pull_sqlite_file_for_replication, pull_sqlite_file_with_store,
    pull_sqlite_file_with_store_opts, push_sqlite_file, push_sqlite_file_with_options,
    push_sqlite_file_with_store, push_sqlite_file_with_store_opts, restore_sqlite_file,
    verify_prefix_streaming_with_store,
};
pub(crate) use self::transfer::{
    FirstCommit, build_and_upload_boot_pack, collect_schema_root_pages, first_commit_counts,
    hotlist_enabled_from_env, nothing_there, open_existing_local_sqlite, open_local_sqlite_ro,
    open_own_sqlite, push_first_backup, push_sqlite_file_with_fork, put_empty_manifest,
};
#[cfg(test)]
pub(crate) use self::transfer::{DURING_THE_CHECK, WHILE_SAYING, open_local_sqlite};
use self::transfer::*;

pub use self::sqlite_ffi::{
    DefaultVfsDefaults, WarmupMode, alloc_raw_vfs, default_vfs_defaults, register_default_vfs,
    register_default_vfs_with_defaults, register_router_default_vfs,
    register_router_default_vfs_with_defaults, register_uri_vfs, register_uri_vfs_with_defaults,
};
pub(crate) use self::sqlite_ffi::is_truthy_flag;
use self::sqlite_ffi::*;

#[cfg(test)]
#[path = "vfs/unit_tests.rs"]
mod tests;

thread_local! {
    static LAST_VFS_ERROR: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// A thread can end with a connection that is still open. SQLite then calls us when this is gone already, and `with` would panic.
/// What [`last_vfs_error`] says from now on in this thread.
pub fn set_last_vfs_error(msg: impl Into<String>) {
    let _ = LAST_VFS_ERROR.try_with(|slot| slot.replace(Some(msg.into())));
}

fn clear_last_vfs_error() {
    let _ = LAST_VFS_ERROR.try_with(|slot| slot.take());
}

/// Return the last thread-local LiteBucket VFS error message (if any), e.g. why `vfs_open`
/// returned `SQLITE_CANTOPEN` (missing S3 credentials, 403 AccessDenied, wrong encryption key).
pub fn last_vfs_error() -> Option<String> {
    LAST_VFS_ERROR.try_with(|slot| slot.borrow().clone()).ok().flatten()
}

pub const VFS_NAME: &str = "litebucket";
pub const DEFAULT_PAGE_SIZE: usize = 4096;

/// Process-wide graceful shutdown barrier. Once set by [`begin_shutdown_drain`], every
/// subsequent `SyncMode::Batched` commit promotes immediately to a synchronous S3/R2 flush
/// instead of staging into RAM, and readiness endpoints can report unhealthy (`503`) via
/// [`is_draining`] so load balancers stop routing traffic before the container exits.
static DRAINING: AtomicBool = AtomicBool::new(false);

/// Returns `true` once [`begin_shutdown_drain`] (or [`set_draining`]) has been triggered
/// for this process. Wire into `/up` or `/ready` health checks for zero-downtime rolling deploys.
pub fn is_draining() -> bool {
    DRAINING.load(Ordering::Acquire)
}

/// Set or clear the process-wide draining state (primarily for tests or custom shutdown hooks).
pub fn set_draining(draining: bool) {
    DRAINING.store(draining, Ordering::Release);
}

/// The process ends: the C runtime has called us.
static ENDS: AtomicBool = AtomicBool::new(false);

/// For each thread that uploads. At the end of the process it logs nothing: the app's logger may need a lock that the
/// ending thread holds, for example on stdout, and that one waits for us.
fn quietly_at_the_end(upload: impl FnOnce()) {
    let _quiet = ENDS.load(Ordering::Acquire).then(|| tracing::dispatcher::set_default(&tracing::Dispatch::none()));
    upload();
}

/// Durability / commit mode for the `s3ltx` VFS:
/// - `Strict`: every SQLite `COMMIT` (`xSync`) synchronously uploads an LTX frame to S3 with
///   `If-None-Match: *` (RPO = 0 even on `SIGKILL`, multi-writer safe).
/// - `Batched`: SQLite `COMMIT` writes instantaneously (~50–200 µs) into an in-memory staged
///   write-back buffer (zero S3 blocking per insert!). A background flusher — plus `flush_max_pages`,
///   `PRAGMA litebucket_flush`, connection close, and `SIGTERM` (`flush_all_open_dbs`) — ships all
///   accumulated dirty pages as a single combined LTX1 frame via `PUT If-None-Match: *`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    Strict,
    Batched,
}

impl SyncMode {
    pub fn parse(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "batched" | "async" | "writeback" | "write_back" => SyncMode::Batched,
            _ => SyncMode::Strict,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactGcReport {
    pub manifest: SnapshotManifest,
    pub deleted_ltx_files: u64,
    pub deleted_snapshot_files: u64,
    #[serde(default)]
    pub rolled_up_ltx_files: u64,
    /// The first old file that could not be deleted, and why. If it is a commit, cleanup keeps every piece that it may need
    /// as well.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cannot_delete: Option<String>,
}

/// Whether the bucket grows because compactions fail, or because something can't be deleted. An app doesn't see our log.
#[derive(Debug, Default)]
pub(crate) struct GrowingBucket {
    in_a_row: u32,
    since: Option<Instant>,
    told: bool,
    /// After a compaction that has failed, the next one waits. It uploads everything again under new names. What the failed one has uploaded
    /// can stay for as long as restore points do, see [`Unpublished`].
    pause: Duration,
    pub(crate) not_before: Option<Instant>,
}

impl GrowingBucket {
    /// After each automatic compaction. One that fails is nothing special. Three in a row, and for five seconds, are: then
    /// it says so, once until one has worked again.
    pub(crate) fn after(&mut self, db: &str, compaction: &Result<CompactGcReport, VfsError>) {
        let why = match compaction {
            Ok(CompactGcReport { cannot_delete: None, .. }) => {
                *self = Self::default();
                return;
            }
            Ok(CompactGcReport { cannot_delete: Some(why), .. }) => why.clone(),
            // Others were faster. Then theirs did the work.
            Err(VfsError::Fenced | VfsError::S3(S3Error::PreconditionFailed(_))) => return,
            Err(e) => format!("the last compactions failed ({e})"),
        };
        self.in_a_row += 1;
        let since = *self.since.get_or_insert_with(Instant::now);
        let grows = self.in_a_row >= 3 && since.elapsed() >= Duration::from_secs(5);
        if grows && compaction.is_err() {
            self.pause = (2 * self.pause).clamp(Duration::from_secs(30), Duration::from_secs(3600));
            self.not_before = Some(Instant::now() + self.pause);
        }
        if grows && !self.told {
            // Each commit asks [`Self::may_try`], so nobody may wait here. If this is left out, the next compaction tries again.
            self.told = say_soon(&format!("{}: the bucket grows, because {}", db.trim_matches('/'), in_short(&why)));
        }
    }

    /// Whether the next automatic compaction may begin.
    pub(crate) fn may_try(&self) -> bool {
        self.not_before.is_none_or(|until| Instant::now() >= until)
    }
}

#[derive(Debug, Error)]
pub enum VfsError {
    #[error("{}", in_words(.0))]
    S3(#[from] S3Error),
    #[error("ltx error: {0}")]
    Ltx(#[from] LtxError),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("writer fenced by concurrent commit (412 Precondition Failed)")]
    Fenced,
    #[error("batched write backpressure: unflushed staged pages exceeded max_unflushed_pages during S3 lag")]
    Backpressure,
    /// `shred` has deleted nothing. Whoever asked adds how to say in their language that these go as well.
    #[error(
        "nothing was deleted. Below '{prefix}' there are databases that aren't its branches ({}): {}",
        .others.len(),
        crate::ops::first_names(.others)
    )]
    DatabasesBelow { prefix: String, others: Vec<String> },
}

/// Many errors that have nothing to do with a bucket have the kinds of an [`S3Error`]: what's wrong with a local database, a branch or an option. They are whole
/// sentences, and "s3 error: precondition failed (412) on key changeset 'cs-1' is already applied" only leads people astray. What the bucket says names an object.
fn in_words(e: &S3Error) -> String {
    let is_a_sentence = |s: &str| s.contains(' ') && ![".json", ".ltx", ".lbp", ".lbi", ".lock", ".probe"].iter().any(|end| s.ends_with(end));
    match e {
        S3Error::Config(why) => why.clone(),
        S3Error::PreconditionFailed(why) if is_a_sentence(why) => why.clone(),
        // Some say only what is missing: "commits after txid 5".
        S3Error::NotFound(why) if is_a_sentence(why) && why.contains('\'') => why.clone(),
        e => format!("s3 error: {e}"),
    }
}

/// Somebody else has changed something in the bucket meanwhile. `with_retry` in our packages for Ruby and Laravel repeats what says "412".
pub(crate) fn overtaken_in_the_bucket(why: String) -> VfsError {
    VfsError::S3(S3Error::PreconditionFailed(format!("{why} (412)")))
}

fn busy(why: &str) -> VfsError {
    VfsError::Sqlite(rusqlite::Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_BUSY), Some(why.into())))
}

/// Maximum encoded byte size for embedding a single-chunk compacted snapshot directly inside
/// `manifest.json` (`inline_chunk_b64`) for true 1-RTT cold boots (~70-80 ms WAN).
const INLINE_MANIFEST_CHUNK_MAX_BYTES: usize = 64 * 1024;
/// Maximum uncompressed logical LTX size considered for LZ4-compressed `b"LBZ4"` inline
/// manifest embedding (up to 256 KiB logical compresses to `<= 64 KiB`, giving 4× larger
/// multi-tenant/small DBs true 1-RTT cold boots for both plaintext and encrypted buckets!).
const INLINE_MANIFEST_LZ4_MAX_RAW_BYTES: usize = 256 * 1024;
/// Strict upper bound on decompressed `b"LBZ4"` payload size (zip-bomb defense).
const INLINE_MANIFEST_LZ4_MAX_DECOMPRESSED: usize = 512 * 1024;
const INLINE_LZ4_MAGIC: &[u8; 4] = b"LBZ4";

/// Build AAD binding an encrypted `b"LBZ4"` inline manifest chunk to its exact snapshot identity.
fn build_inline_lz4_aad(txid: u64, page_size: u32, commit_pages: u32) -> [u8; 20] {
    let mut aad = [0u8; 20];
    aad[0..4].copy_from_slice(INLINE_LZ4_MAGIC);
    aad[4..12].copy_from_slice(&txid.to_be_bytes());
    aad[12..16].copy_from_slice(&page_size.to_be_bytes());
    aad[16..20].copy_from_slice(&commit_pages.to_be_bytes());
    aad
}

/// Encode a single-chunk snapshot for 1-RTT inline embedding in `manifest.json`:
/// - Uses LZ4 (`b"LBZ4"`) over the plaintext LTX (compressed *before* AES-256-GCM encryption
///   when an encryption key is configured) whenever `plain_ltx.len() <= 256 KiB` and the
///   resulting envelope is `<= 64 KiB` (4× larger 1-RTT cold-boot coverage!).
/// - Falls back to raw `LTX1` if `snap_bytes` itself is `<= 64 KiB` and incompressible.
fn encode_inline_manifest_chunk(
    encoded_entries: &[(u32, Vec<u8>)],
    page_size: u32,
    commit_pages: u32,
    txid: u64,
    timestamp_ms: i64,
    encryption_key: Option<&EncryptionKey>,
    snap_bytes: &[u8],
) -> Option<String> {
    use base64::Engine as _;
    let est_plain = 64usize
        .saturating_add(encoded_entries.len().saturating_mul(4 + page_size as usize));
    if est_plain <= INLINE_MANIFEST_LZ4_MAX_RAW_BYTES {
        let plain_ltx_owned: Option<Vec<u8>> = if encryption_key.is_some() {
            encode_ltx_entries_with_key(
                LTX_FLAG_SNAPSHOT,
                page_size,
                commit_pages,
                txid,
                txid,
                timestamp_ms,
                encoded_entries,
                None,
            )
            .ok()
        } else {
            None
        };
        let plain_ltx: &[u8] = plain_ltx_owned.as_deref().unwrap_or(snap_bytes);
        let compressed = lz4_flex::compress_prepend_size(plain_ltx);
        let payload_res = if let Some(key) = encryption_key {
            let aad = build_inline_lz4_aad(txid, page_size, commit_pages);
            key.encrypt_aead(&aad, &compressed).ok().map(|ct| (1u8, ct))
        } else {
            Some((0u8, compressed))
        };
        if let Some((flag, body)) = payload_res
            && 5usize.saturating_add(body.len()) <= INLINE_MANIFEST_CHUNK_MAX_BYTES
        {
            let mut env = Vec::with_capacity(5 + body.len());
            env.extend_from_slice(INLINE_LZ4_MAGIC);
            env.push(flag);
            env.extend_from_slice(&body);
            return Some(base64::engine::general_purpose::STANDARD.encode(&env));
        }
    }
    if snap_bytes.len() <= INLINE_MANIFEST_CHUNK_MAX_BYTES {
        return Some(base64::engine::general_purpose::STANDARD.encode(snap_bytes));
    }
    None
}

type DecodedPageList = Vec<(u32, Vec<u8>)>;

/// Decode and authenticate an inline snapshot chunk (`b"LBZ4"` compressed or legacy `b"LTX1"` raw)
/// from `manifest.inline_chunk_b64`, returning `(object_tag, decoded_plaintext_pages)`.
fn decode_inline_manifest_chunk(
    b64: &str,
    m: &SnapshotManifest,
    encryption_key: Option<&EncryptionKey>,
    require_encrypted: bool,
) -> Option<(u64, DecodedPageList)> {
    use base64::Engine as _;
    if m.chunks.len() != 1 {
        return None;
    }
    let decoded = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
    if decoded.len() >= 9 && &decoded[0..4] == INLINE_LZ4_MAGIC {
        let flag = decoded[4];
        if flag > 1 {
            return None;
        }
        let is_enc = flag == 1;
        if is_enc != m.chunks[0].encrypted || (require_encrypted && !is_enc) {
            return None;
        }
        let compressed: Vec<u8> = if is_enc {
            let key = encryption_key?;
            let aad = build_inline_lz4_aad(m.chunks[0].txid, m.page_size, m.commit_pages);
            key.decrypt_aead(&aad, &decoded[5..]).ok()?
        } else {
            decoded[5..].to_vec()
        };
        if compressed.len() < 4 {
            return None;
        }
        let uncomp_len = u32::from_le_bytes(compressed[0..4].try_into().ok()?) as usize;
        if uncomp_len == 0 || uncomp_len > INLINE_MANIFEST_LZ4_MAX_DECOMPRESSED {
            return None;
        }
        let plain_ltx = lz4_flex::decompress(&compressed[4..], uncomp_len).ok()?;
        let (hdr, _) = verify_full_ltx(&plain_ltx).ok()?;
        if hdr.max_txid != m.chunks[0].txid
            || hdr.page_size != m.page_size
            || hdr.is_encrypted()
        {
            return None;
        }
        let (_, pages) = decode_ltx_pages_with_key(&plain_ltx, None).ok()?;
        let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
        return Some((tag, pages));
    }

    // Legacy raw `LTX1` inline chunk path (100% backwards-compatible).
    let (hdr, _) = verify_full_ltx(&decoded).ok()?;
    if hdr.max_txid != m.chunks[0].txid
        || hdr.page_size != m.page_size
        || hdr.is_encrypted() != m.chunks[0].encrypted
        || (require_encrypted && !hdr.is_encrypted())
    {
        return None;
    }
    let (_, pages) = decode_ltx_pages_with_key(&decoded, encryption_key).ok()?;
    let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
    Some((tag, pages))
}

/// Cumulative S3/R2 Range GET latency histogram buckets in milliseconds:
/// `<=10, <=25, <=50, <=100, <=250, <=1000, +Inf`.
pub const RANGE_LATENCY_BUCKET_BOUNDS_MS: [u64; 6] = [10, 25, 50, 100, 250, 1000];

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct RangeLatencyStats {
    pub count: u64,
    pub sum_ms: u64,
    /// Non-cumulative per-bucket counts for `[<=10, <=25, <=50, <=100, <=250, <=1000, >1000]` ms.
    pub buckets: [u64; 7],
}

impl RangeLatencyStats {
    pub(crate) fn record(&mut self, elapsed: Duration) {
        let ms = elapsed.as_millis().min(u64::MAX as u128) as u64;
        self.count = self.count.saturating_add(1);
        self.sum_ms = self.sum_ms.saturating_add(ms);
        let idx = RANGE_LATENCY_BUCKET_BOUNDS_MS
            .iter()
            .position(|&bound| ms <= bound)
            .unwrap_or(6);
        self.buckets[idx] = self.buckets[idx].saturating_add(1);
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct VfsStats {
    pub prefix: String,
    pub sync_mode: SyncMode,
    pub current_txid: u64,
    pub commit_pages: u32,
    pub db_logical_bytes: u64,
    pub cached_pages: usize,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_evictions: u64,
    pub hotlist_pages_warmed: u64,
    pub warmup_in_progress: bool,
    pub singleflight_coalesced: u64,
    pub cold_scatter_warnings: u64,
    pub range_latency: RangeLatencyStats,
    pub disk_cache_pages: usize,
    pub disk_cache_hits: u64,
    pub disk_cache_misses: u64,
    pub snapshot_chunks: usize,
    pub overlay_pages: usize,
    pub page_index_bytes: usize,
    pub dirty_spill_events: u64,
    pub commits: u64,
    pub flushes: u64,
    pub staged_pages: usize,
    pub staged_commits: u64,
    /// Since when the oldest commit waits that said OK and isn't in the bucket yet. 0: none does.
    pub unflushed_age_ms: u64,
    /// How many of them wait.
    pub unsaved_commits: u64,
    pub compactions: u64,
    pub gc_deleted_files: u64,
    pub fenced_events: u64,
    pub stale_pcache_blocks: u64,
    pub lease_handoffs: u64,
    /// For how long writes here have been waiting for the write lease of another process. 0: they aren't.
    pub lease_wait_ms: u64,
    /// For how long another process has been waiting for the write lease that we have. 0: nobody is.
    pub lease_wanted_ms: u64,
    /// How often batched commits that had said OK were lost to another writer. [`number_of_lost_commits`] says how many.
    pub batched_fences: u64,
    pub s3: S3MetricsSnapshot,
}

/// Optional mutation-testing hooks (always all-false in production).
/// Used by `ephemeral-sim mutate` to prove invariants catch real VFS bugs.
#[derive(Debug, Clone, Copy, Default)]
pub struct VfsMutantHooks {
    pub skip_cache_invalidation: bool,
    pub skip_dirty_clear_on_fence: bool,
    pub corrupt_uploaded_ltx_bit: bool,
    pub disable_manifest_cas: bool,
    pub disable_rollback_sync_suppression: bool,
    pub skip_staged_clear_on_batched_fence: bool,
    pub gc_deletes_uncompacted_ltx: bool,
    pub gc_deletes_live_unchanged_chunk: bool,
    pub corrupt_chunk_commit_manifest_crc: bool,
    pub skip_spill_overwrite_update: bool,
    pub skip_cache_update_when_staged: bool,
    pub skip_batched_should_flush_rollback_suppression: bool,
    pub forget_lost_commits: bool,
    pub later_commit_hides_lost_one: bool,
    pub catch_up_under_staged: bool,
    pub forget_ambiguous_flush: bool,
    pub acknowledge_over_failed_commit: bool,
    /// Say OK to a COMMIT that is run again after it failed.
    pub accept_repeated_commit: bool,
    pub skip_rekey_hotlist_clamp: bool,
    pub disable_branch_pin_protection: bool,
    /// Take the `xSync` at the end of a rollback for a commit.
    pub take_rollback_for_commit: bool,
    /// No mutant: the simulator has one thread, so a load or an upload in the background takes its turn, and no clock says when. Otherwise the same seed gives another run each time.
    pub loads_in_turn: bool,
}

#[derive(Debug, Clone)]
pub struct S3VfsOptions {
    pub prefix: String,
    pub cache_pages: usize,
    /// If `Some(txid)`, opens a read-only point-in-time (PITR) snapshot pinned at `txid`.
    pub pin_txid: Option<u64>,
    /// Optional historical base `SnapshotManifest` override (e.g. a branch pin's `fork_manifest`)
    /// used when opening a PITR `pin_txid` older than the live `{prefix}/manifest.json`.
    pub base_manifest_override: Option<SnapshotManifest>,
    /// Takes a commit that holds every page, although commits before it are missing. For `pull` of a certain commit.
    #[doc(hidden)]
    pub behind_a_gap: bool,
    /// Whether a bucket that isn't there is created, for an app that starts for the first time. Whoever only wants what is there already gets an
    /// error: a new bucket would hide that its name is wrong.
    pub create_bucket: bool,
    /// If `true`, refreshes LTX metadata from S3 automatically whenever SQLite takes a SHARED lock.
    pub auto_refresh_on_lock: bool,
    /// Minimum milliseconds between automatic `xLock(SHARED)` refreshes (0 = every lock).
    pub refresh_interval_ms: u64,
    /// `Strict` (synchronous S3 PUT per COMMIT) vs `Batched` (sub-ms local commits flushed asynchronously).
    pub sync_mode: SyncMode,
    /// Background flush interval in milliseconds when `sync_mode == SyncMode::Batched`.
    /// Set to `0` to disable background thread (manual `flush()` / `PRAGMA litebucket_flush` / `xClose` only, ideal for DST).
    pub flush_interval_ms: u64,
    /// Immediate flush threshold in dirty staged pages for `SyncMode::Batched` (default 64 = 256 KB).
    pub flush_max_pages: usize,
    /// Automatically compact + GC every N S3 txids (0 = manual compaction only).
    pub compact_every_txids: u64,
    /// Number of historical LTX frames to keep before the compacted snapshot for PITR (default 32).
    pub retain_txids: u64,
    /// Minimum age in seconds before an old LTX frame may be garbage-collected (0 = txid-count only).
    /// Set e.g. `retain_duration_secs = 7 * 86_400` (or `retain_hours=168`) for 7-day Litestream-style PITR!
    pub retain_duration_secs: u64,
    /// Optional client-side AES-256-GCM encryption key (encrypts every 4 KB page slot individually
    /// before upload so S3/R2 never sees plaintext while preserving random-access HTTP Range GETs).
    pub encryption_key: Option<EncryptionKey>,
    /// Explicitly allow reading unencrypted LTX/snapshot pages when `encryption_key` is set.
    /// Defaults to `false` (fail-closed against S3 encryption-downgrade / plaintext injection
    /// attacks); enabled only during one-time plaintext -> encrypted `rekey` migration.
    pub allow_plaintext_read: bool,
    /// Optional tenant identifier for RFC 5869 HKDF-SHA256 per-tenant key derivation:
    /// when set alongside `encryption_key`, derives a cryptographically isolated 256-bit key
    /// unique to this tenant (`EncryptionKey::derive_for_tenant`).
    pub tenant_key_id: Option<String>,
    /// Optional private LAN HTTP URL of this replica (e.g. `http://10.0.1.42:8080`), published in
    /// `{prefix}/write_lock.json` so non-owner replicas can forward write requests directly to the
    /// active lease holder with zero S3 handoff ping-pong!
    pub advertise_addr: Option<String>,
    /// Optional L2 SSD cache directory (e.g. `/tmp/litebucket-cache` or `/storage/litebucket-cache`).
    pub disk_cache_dir: Option<PathBuf>,
    /// Maximum L2 SSD cache size in bytes (0 = disabled).
    pub disk_cache_bytes: usize,
    /// When `true`, L2 cache survives restarts on persistent volumes (Kamal / VPS) so cold boots
    /// start 100% warm with zero cold S3 Range GETs.
    pub disk_cache_persistent: bool,
    /// S3-outage backpressure cap for `SyncMode::Batched`: maximum total unflushed pages buffered
    /// in RAM before new writes return `SQLITE_BUSY` cleanly to prevent OOM (default 16,384 = 64 MB;
    /// set 0 to disable).
    pub max_unflushed_pages: usize,
    /// Run automatic compaction & LTX GC asynchronously on a background thread so commits
    /// never block on large snapshot uploads (default `false` in `S3VfsOptions::new` for DST,
    /// `true` in production dynamic URI opens!).
    pub async_compact: bool,
    /// Maximum number of contiguous pages (in the same S3/R2 LTX object) to coalesce into a
    /// single HTTP Range GET on a cold page miss (default 32 = 128 KB; set to 1 to disable).
    pub readahead_pages: usize,
    /// Background startup warmup policy (`WarmupMode::Off` in `S3VfsOptions::new` for deterministic
    /// low-level tests; `WarmupMode::Auto` in dynamic URI / `laravel-litebucket` production opens).
    pub warmup_mode: WarmupMode,
    /// Persist SQLite B-tree interior + live hot working-set `hot_page_ranges` in `manifest.json`
    /// during compaction and graceful shutdown (default `true`).
    pub hotlist: bool,
    /// Enable cross-container distributed `xLock(RESERVED)` write-lease coordination
    /// (`{prefix}/write_lock.json`) with cooperative instant handoff so overlapping containers
    /// during rolling deploys serialize writes transparently via SQLite's native `busy_timeout`
    /// with ZERO app-level retry wrappers.
    pub write_lease: bool,
    /// TTL in milliseconds for the distributed write lease (default 4000 ms; renewed off-thread).
    pub write_lease_ttl_ms: i64,
    /// Number of pages per immutable snapshot chunk (default `4096` = 16 MB for 4 KB pages).
    /// Enables O(1)-RAM page tables and O(dirty-chunks) incremental compaction up to 100 GB+.
    pub snapshot_chunk_pages: u32,
    /// Uncommitted transaction dirty-page threshold before spilling transparently to `/tmp`
    /// (default `8192` = 32 MB).
    pub dirty_spill_pages: usize,
    /// Optional shared L1 RAM cache pool (when `Some`, overrides per-DB `cache_pages` so multiple
    /// databases share one bounded RAM ceiling).
    pub shared_ram_cache: Option<crate::cache::SharedRamCache>,
    /// Enable AES-256-GCM envelope encryption (random per-DB DEK wrapped by `encryption_key` KEK
    /// in `manifest.json`) for brand-new databases so future KEK rotations take 1 S3 PUT.
    /// Existing envelope-encrypted databases are always detected & unwrapped automatically.
    pub envelope_encryption: bool,
    pub mutant_hooks: VfsMutantHooks,
}

impl S3VfsOptions {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
            cache_pages: DEFAULT_CACHE_PAGES,
            pin_txid: None,
            base_manifest_override: None,
            behind_a_gap: false,
            create_bucket: true,
            auto_refresh_on_lock: false,
            refresh_interval_ms: 0,
            sync_mode: SyncMode::Strict,
            flush_interval_ms: 100,
            flush_max_pages: 64,
            compact_every_txids: 0,
            retain_txids: 32,
            retain_duration_secs: 0,
            encryption_key: None,
            allow_plaintext_read: false,
            tenant_key_id: None,
            advertise_addr: None,
            disk_cache_dir: None,
            disk_cache_bytes: 0,
            disk_cache_persistent: false,
            max_unflushed_pages: 16_384,
            async_compact: false,
            readahead_pages: 256,
            warmup_mode: WarmupMode::Off,
            hotlist: true,
            write_lease: false,
            write_lease_ttl_ms: 4_000,
            snapshot_chunk_pages: DEFAULT_SNAPSHOT_CHUNK_PAGES,
            dirty_spill_pages: DEFAULT_DIRTY_SPILL_PAGES,
            shared_ram_cache: None,
            envelope_encryption: false,
            mutant_hooks: VfsMutantHooks::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WriteLockRecord {
    owner: String,
    epoch: u64,
    expires_at_ms: i64,
    #[serde(default)]
    yield_to: Option<String>,
    #[serde(default)]
    owner_addr: Option<String>,
    /// How many commits said OK at the owner and aren't uploaded yet, while others wait for the lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unsaved: Option<u64>,
    /// `owner` was given the lease and hasn't claimed it yet, so nobody has written anything with it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    given: bool,
    /// Whoever is in `yield_to`, or was given the lease, takes it even if somebody wants it back already. Up to v0.8.1,
    /// nobody does.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    takes_turn: bool,
}

/// Somebody waits for the write lease: we do, or others wait for ours.
#[derive(Clone, Copy)]
struct Wait {
    since: Instant,
    last: Instant,
    told: bool,
    insisted: Instant,
}

impl Wait {
    /// It goes on. `true` once: it has become so long that people should know. Until then, it's an ordinary deploy.
    fn goes_on(wait: &mut Option<Wait>, ttl_ms: i64, now: Instant) -> bool {
        let wait = match wait {
            Some(wait) if !wait.is_over(now) => wait,
            _ => wait.insert(Wait { since: now, last: now, told: false, insisted: now }),
        };
        wait.last = now;
        let long = now - wait.since >= Duration::from_millis(ttl_ms.max(0) as u64);
        long && !std::mem::replace(&mut wait.told, true)
    }

    /// Whether to write our wish over somebody else's: not at first, and then once per quarter of the lease's time.
    fn insists(wait: &mut Option<Wait>, ttl_ms: i64, now: Instant) -> bool {
        let pause = Duration::from_millis(ttl_ms.max(0) as u64 / 4);
        let wait = wait.as_mut().filter(|wait| !wait.is_over(now) && now - wait.insisted >= pause);
        wait.map(|wait| wait.insisted = now).is_some()
    }

    /// Nobody has tried for a while.
    fn is_over(&self, now: Instant) -> bool {
        now - self.last > Duration::from_secs(5)
    }

    fn ms(wait: &Option<Wait>, now: Instant) -> u64 {
        wait.filter(|wait| !wait.is_over(now)).map_or(0, |wait| (now - wait.since).as_millis() as u64)
    }
}

/// With the write lease: how long commits may wait without a single upload getting through until each COMMIT uploads itself, so
/// that the app hears it. And until somebody else who has asked for the lease gets it. If the process dies during a fault of the
/// bucket, this much is lost. The docs say so, too.
const OK_WITHOUT_UPLOADS: Duration = Duration::from_secs(10);
/// As long as another process shares the write lease, each COMMIT uploads itself, so OK means that it is in the bucket. This long
/// after the last sign of one: it waited for the lease, or has had it.
const SHARED_FOR: Duration = Duration::from_secs(10);

/// In `Batched` mode, we keep the lease this long from the claim if others wait for it, as long as we go on writing. A handover takes three
/// times as long as a commit, and there was one after each commit if two processes wrote all the time. In `Strict` mode, each connection asks
/// for the lease by itself, so many wait for it, and one that seldom writes would wait too long.
const TURN: Duration = Duration::from_millis(250);
/// We don't go on writing if nobody here has written for this long. The next look at the lease asks again, so a short pause doesn't end a turn.
const TURN_IDLE: Duration = Duration::from_millis(20);

/// Commits began to wait, and since then none of our uploads has got through. It goes on if those commits are lost: the app must
/// not hear OK for another ten seconds then.
struct NoUpload {
    since: Instant,
    /// The last one that has failed, and why. So they don't only wait for the app.
    failed: Option<String>,
}

impl NoUpload {
    fn from(now: Instant) -> Self {
        NoUpload { since: now, failed: None }
    }
}

struct PrefetchedPrefixList {
    fetched_at: Instant,
    manifest_obj: Option<litebucket_cas::ObjectData>,
    ltx_objects: Vec<litebucket_cas::ListedObject>,
}

fn prefetched_lists() -> &'static Mutex<HashMap<(String, String), PrefetchedPrefixList>> {
    static CACHE: PerProcess<Mutex<HashMap<(String, String), PrefetchedPrefixList>>> =
        PerProcess::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

const PREFETCH_LIST_TTL: Duration = Duration::from_secs(3);

/// Check whether a LiteBucket database exists under `prefix` in S3/R2 by fetching
/// `{prefix}/manifest.json` and listing `{prefix}/ltx/` in parallel (1 RTT total, skipping
/// `snapshots/` and `write_lock.json`), and stash both results for a single-use 3-second handoff
/// into the immediately-following `load_initial_index()` call (eliminating ALL Wave 1 RTTs for
/// both uncompacted and compacted databases!).
pub fn s3_prefix_exists_and_prefetch(
    store: &dyn BlockingObjectStore,
    bucket: &str,
    prefix: &str,
) -> Result<bool, VfsError> {
    let trimmed = name_in_bucket(prefix);
    let trimmed = trimmed.trim_matches('/');
    if trimmed.is_empty() {
        return Ok(false);
    }
    let prefix_slash = format!("{trimmed}/");
    let manifest_key = format!("{prefix_slash}manifest.json");
    let ltx_prefix = format!("{prefix_slash}ltx/");

    let (manifest_res, list_res) = if store.supports_parallel_io() {
        std::thread::scope(|s| {
            let h_manifest = beside(s, || store.get_object(&manifest_key));
            let h_list = beside(s, || store.list_prefix(&ltx_prefix));
            (
                h_manifest.join().expect("prefetch manifest thread panicked"),
                h_list.join().expect("prefetch list thread panicked"),
            )
        })
    } else {
        let m = store.get_object(&manifest_key);
        let l = match &m {
            Ok(_) | Err(S3Error::NotFound(_)) => store.list_prefix(&ltx_prefix),
            Err(_) => Ok(Vec::new()),
        };
        (m, l)
    };

    let manifest_obj = match manifest_res {
        Ok(obj) => Some(obj),
        Err(S3Error::NotFound(_)) => None,
        Err(e) => return Err(VfsError::S3(e)),
    };
    let ltx_objects = list_res?;
    if manifest_obj.is_none() && own_files_and_others(&ltx_prefix, ltx_objects.clone())?.0.is_empty() {
        return Ok(false);
    }

    if !bucket.is_empty() {
        let now = Instant::now();
        let mut map = prefetched_lists().lock();
        if map.len() >= 128 {
            map.retain(|_, v| now.saturating_duration_since(v.fetched_at) < PREFETCH_LIST_TTL);
            if map.len() >= 128 {
                map.clear();
            }
        }
        map.insert(
            (bucket.to_string(), prefix_slash),
            PrefetchedPrefixList {
                fetched_at: now,
                manifest_obj,
                ltx_objects,
            },
        );
    }
    Ok(true)
}

/// Remove any stashed existence/list prefetch entries for `prefix` (called on tenant shred/delete).
pub fn invalidate_prefetched_prefix(prefix: &str) {
    let trimmed = name_in_bucket(prefix);
    let trimmed = trimmed.trim_matches('/');
    if trimmed.is_empty() {
        return;
    }
    let prefix_slash = format!("{trimmed}/");
    let mut map = prefetched_lists().lock();
    map.retain(|(_, p), _| p != &prefix_slash);
}

type PrefetchedWave1 = (
    Option<litebucket_cas::ObjectData>,
    Vec<litebucket_cas::ListedObject>,
);

fn take_prefetched_list(bucket: &str, prefix_slash: &str) -> Option<PrefetchedWave1> {
    if bucket.is_empty() {
        return None;
    }
    let entry = prefetched_lists()
        .lock()
        .remove(&(bucket.to_string(), prefix_slash.to_string()))?;
    if entry.fetched_at.elapsed() < PREFETCH_LIST_TTL {
        Some((entry.manifest_obj, entry.ltx_objects))
    } else {
        None
    }
}

const INLINE_LTX_MAX_BYTES: u64 = 128 * 1024;
const INLINE_LTX_TOTAL_BUDGET: u64 = 1024 * 1024;

/// What an open needs first.
struct Wave1 {
    manifest: Result<litebucket_cas::ObjectData, S3Error>,
    listing: Vec<litebucket_cas::ListedObject>,
}

impl Wave1 {
    /// With the manifest from after the listing. `None` if the database was deleted or replaced: start over.
    fn after(
        used: Option<&litebucket_cas::ObjectData>,
        manifest: Result<litebucket_cas::ObjectData, S3Error>,
        listing: Vec<litebucket_cas::ListedObject>,
    ) -> Option<Self> {
        let life = |obj: &litebucket_cas::ObjectData| serde_json::from_slice::<SnapshotManifest>(&obj.body).ok().map(|m| m.life);
        let same = match (used, &manifest) {
            (Some(used), Ok(now)) => life(used) == life(now),
            // The first compaction of a small database.
            (None, Ok(now)) => life(now) == Some(None),
            (_, Err(_)) => false,
        };
        same.then_some(Wave1 { manifest, listing })
    }
}

enum FetchedRemoteFrame {
    Standard {
        key: String,
        hdr: LtxHeader,
        pgnos: Vec<u32>,
        etag: ETag,
        /// All of it, if it is small: see [`INLINE_LTX_TOTAL_BUDGET`].
        body: Option<bytes::Bytes>,
    },
    ChunkCommit {
        max_txid: u64,
        manifest: Box<SnapshotManifest>,
    },
}

struct PreloadedRemoteSnapshot {
    page_size: usize,
    commit_pages: u32,
    current_txid: u64,
    last_compacted_txid: u64,
    page_index: PageIndex,
    object_tags: HashMap<Arc<str>, u64>,
    warm_pages: Vec<(u32, Vec<u8>)>,
    /// The database's own key, if it has one.
    wrapped_dek: Option<WrappedDek>,
    has_manifest: bool,
    /// It counts whatever its number is, see [`DbInner::starts_over`].
    starts_over: bool,
}

enum PendingRemoteRefresh {
    Frames(Vec<FetchedRemoteFrame>),
    Snapshot(Box<PreloadedRemoteSnapshot>),
    NeedsReload,
}

impl PendingRemoteRefresh {
    fn max_txid(&self) -> u64 {
        match self {
            Self::Frames(frames) => frames
                .iter()
                .map(|f| match f {
                    FetchedRemoteFrame::Standard { hdr, .. } => hdr.max_txid,
                    FetchedRemoteFrame::ChunkCommit { max_txid, .. } => *max_txid,
                })
                .max()
                .unwrap_or(0),
            Self::Snapshot(snap) => snap.current_txid,
            Self::NeedsReload => u64::MAX,
        }
    }

    /// Whether all pages that are new are here, so that it can be read without the bucket as well as the version before it.
    fn brings_all_pages(&self) -> bool {
        match self {
            // Of a page that several of them have, the last one counts.
            Self::Frames(frames) => {
                let mut here = HashSet::new();
                frames.iter().rev().all(|frame| match frame {
                    FetchedRemoteFrame::Standard { pgnos, body: Some(_), .. } => {
                        here.extend(pgnos.iter().copied());
                        true
                    }
                    FetchedRemoteFrame::Standard { pgnos, .. } => pgnos.iter().all(|pgno| here.contains(pgno)),
                    FetchedRemoteFrame::ChunkCommit { .. } => false,
                })
            }
            // All pages in memory go with it.
            Self::Snapshot(snap) => snap.warm_pages.len() >= snap.commit_pages as usize,
            Self::NeedsReload => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RaDir {
    Forward,
    Backward,
}

#[derive(Debug, Clone, Default)]
struct RaStream {
    last_start_pgno: u32,
    last_end_pgno: u32,
    last_key: Option<Arc<str>>,
    dir: Option<RaDir>,
    window: usize,
    last_lookahead_start: u32,
    last_lookahead_end: u32,
    last_used_seq: u64,
}

#[derive(Debug)]
struct PageFlight {
    done: Mutex<bool>,
    cvar: Condvar,
}

impl PageFlight {
    fn new() -> Self {
        Self {
            done: Mutex::new(false),
            cvar: Condvar::new(),
        }
    }

    fn wait(&self) {
        let mut done = self.done.lock();
        while !*done {
            done = self.cvar.wait(done);
        }
    }

    fn finish(&self) {
        let mut done = self.done.lock();
        *done = true;
        self.cvar.notify_all();
    }
}

/// Panic-safe RAII guard removing singleflight page entries and waking coalesced readers.
struct PageFlightGuard {
    inner: Arc<Mutex<DbInner>>,
    pgnos: Vec<u32>,
    flight: Arc<PageFlight>,
    cleaned: bool,
}

impl PageFlightGuard {
    fn finish_with_guard(mut self, g: &mut DbInner) {
        for pg in &self.pgnos {
            if g.in_flight_pages
                .get(pg)
                .is_some_and(|cur| Arc::ptr_eq(cur, &self.flight))
            {
                g.in_flight_pages.remove(pg);
            }
        }
        self.flight.finish();
        self.cleaned = true;
    }
}

impl Drop for PageFlightGuard {
    fn drop(&mut self) {
        if !self.cleaned {
            let mut g = self.inner.lock();
            for pg in &self.pgnos {
                if g.in_flight_pages
                    .get(pg)
                    .is_some_and(|cur| Arc::ptr_eq(cur, &self.flight))
                {
                    g.in_flight_pages.remove(pg);
                }
            }
            self.flight.finish();
            self.cleaned = true;
        }
    }
}

enum CopyPageResult {
    Copied,
    Wait(Arc<PageFlight>),
    Fetch(Box<ColdPageFetchPlan>),
    Err(VfsError),
}

/// Lock-free / `RwLock::read` snapshot for concurrent warm L1 reads (`main_read` & `main_file_size`)
/// bypassing exclusive `Mutex<DbInner>` serialization across multi-core pooled readers.
#[derive(Default)]
struct FastReadState {
    enabled: bool,
    page_size: usize,
    commit_pages: u32,
    pager_reset_gen: u64,
    shared_cache: Option<(u64, SharedRamCache)>,
}

/// A connection reads the list of tables again only if the version of the schema, in page 1, is another one
/// than before. But a database that replaces another one can have the same version, and its tables in other
/// places. So SQLite sees the version plus this, once more after each replacement and each reload. The bucket
/// always has the real one.
///
/// It is odd, so no shift comes back before there were 2^32 of them: a connection can wait in the pool for as
/// long as it likes. And it is 2^32 divided by the golden ratio: none of the first million shifts is closer than
/// 1637 to where they started.
const SCHEMA_SHIFT: u32 = 0x9E37_79B1;

/// More changes to the tables than a connection makes before it reads page 1 again.
const SCHEMA_CHANGES: u32 = 1 << 20;

/// Whether SQLite can have that version if it was given this one: it counts on with each change to the tables.
fn counted_on(given: u32, version: u32) -> bool {
    version.wrapping_sub(given) < SCHEMA_CHANGES
}

/// `start` is what SQLite reads or writes at the start of the file.
fn schema_version_of(start: &[u8]) -> Option<u32> {
    start.get(40..)?.first_chunk().map(|version| u32::from_be_bytes(*version))
}

fn shift_schema_version(start: &mut [u8], shift: u32) {
    if let Some(version) = schema_version_of(start) {
        start[40..44].copy_from_slice(&version.wrapping_add(shift).to_be_bytes());
    }
}

/// A fingerprint of page 1, if the whole list of tables is there. With the same one, no table has moved, and
/// nothing else has changed that SQLite keeps with the list. Only what every commit changes is left out: the
/// counters and the number of pages and free pages (24 to 39), and which commit and SQLite it was (92 to 99).
fn tables_on_page_1(page: &[u8]) -> Option<u64> {
    let number = |at: usize| Some(usize::from(u16::from_be_bytes([*page.get(at)?, *page.get(at + 1)?])));
    if *page.get(100)? != 13 {
        return None; // not a leaf: the list goes on in other pages
    }
    let fits = page.len().checked_sub(usize::from(page[20]) + 35)?;
    for entry in 0..number(103)? {
        let mut size = 0; // a varint
        for byte in page.get(number(108 + 2 * entry)?..)?.iter().take(9) {
            size = size << 7 | usize::from(byte & 127);
            if byte & 128 == 0 {
                break;
            }
        }
        if size > fits {
            return None; // its end is in another page
        }
    }
    let mut hasher = std::hash::DefaultHasher::new();
    page[..24].hash(&mut hasher);
    page[40..92].hash(&mut hasher);
    page[100..].hash(&mut hasher);
    Some(hasher.finish())
}

/// What a reload replaces, to put back when it fails.
struct LoadedIndex {
    page_index: PageIndex,
    page_size: usize,
    commit_pages: u32,
    current_txid: u64,
    last_compacted_txid: u64,
    last_committed_change_counter: Option<u32>,
    pager_reset_gen: u64,
    encryption_key: Option<EncryptionKey>,
    manifest_wrapped_dek: Option<WrappedDek>,
    manifest_dek_persisted: bool,
    last_manifest_etag: Option<(String, u64)>,
    life: Option<u64>,
    last_manifest_db_checksum: Option<(u64, u64)>,
    base_manifest_override: Option<SnapshotManifest>,
}

impl LoadedIndex {
    fn take(db: &mut DbInner) -> Self {
        Self {
            page_index: std::mem::replace(&mut db.page_index, PageIndex::new(db.page_size)),
            page_size: db.page_size,
            commit_pages: db.commit_pages,
            current_txid: db.current_txid,
            last_compacted_txid: db.last_compacted_txid,
            last_committed_change_counter: db.last_committed_change_counter,
            pager_reset_gen: db.pager_reset_gen,
            encryption_key: db.encryption_key.clone(),
            manifest_wrapped_dek: db.manifest_wrapped_dek.clone(),
            manifest_dek_persisted: db.manifest_dek_persisted,
            last_manifest_etag: db.last_manifest_etag.clone(),
            life: db.life,
            last_manifest_db_checksum: db.last_manifest_db_checksum,
            base_manifest_override: db.base_manifest_override.clone(),
        }
    }

    fn put_back(self, db: &mut DbInner) {
        db.page_index = self.page_index;
        db.page_size = self.page_size;
        db.dirty_pages.set_page_size(self.page_size);
        db.commit_pages = self.commit_pages;
        db.current_txid = self.current_txid;
        db.last_compacted_txid = self.last_compacted_txid;
        db.last_committed_change_counter = self.last_committed_change_counter;
        db.pager_reset_gen = self.pager_reset_gen;
        db.dirty_pages.set_encryption_key(self.encryption_key.clone());
        db.encryption_key = self.encryption_key;
        db.manifest_wrapped_dek = self.manifest_wrapped_dek;
        db.manifest_dek_persisted = self.manifest_dek_persisted;
        db.last_manifest_etag = self.last_manifest_etag;
        db.life = self.life;
        db.last_manifest_db_checksum = self.last_manifest_db_checksum;
        db.base_manifest_override = self.base_manifest_override;
        db.sync_fast_read();
    }
}

struct DbInner {
    local: Option<overlay::LocalLayer>,
    s3: Arc<dyn BlockingObjectStore>,
    s3_bucket: String,
    prefix: String,
    page_size: usize,
    pin_txid: Option<u64>,
    base_manifest_override: Option<SnapshotManifest>,
    behind_a_gap: bool,
    auto_refresh_on_lock: bool,
    refresh_interval_ms: u64,
    last_refresh: Option<Instant>,
    /// When the bucket has answered a look last. `last_refresh` also counts those without an answer.
    looked_at: Option<Instant>,
    /// The last look had no answer, or it took too long.
    look_failed: bool,
    /// When the look in the background began. `None`: it waits in the queue.
    look_began: Option<Instant>,
    standby_unchanged_polls: u32,
    sync_mode: SyncMode,
    flush_interval_ms: u64,
    flush_max_pages: usize,
    compact_every_txids: u64,
    retain_txids: u64,
    retain_duration_secs: u64,
    snapshot_chunk_pages: u32,
    encryption_key: Option<EncryptionKey>,
    kek_encryption_key: Option<EncryptionKey>,
    /// Whose key it is, if each customer has one. Also set if there is no main key to make it from.
    tenant_key_id: Option<String>,
    /// [`OwnKey::id`] of the connections that share this database.
    known_keys: Vec<u64>,
    /// Each connection has one more of these. Without any, only work in the background still holds the database.
    connections: Arc<()>,
    /// Then somebody else has opened it, with another key. A compaction that is under way doesn't publish any more.
    given_up: Arc<AtomicBool>,
    envelope_encryption: bool,
    manifest_wrapped_dek: Option<WrappedDek>,
    manifest_dek_persisted: bool,
    allow_plaintext_read: bool,
    advertise_addr: Option<String>,
    known_owner_id: Option<String>,
    known_owner_addr: Option<String>,
    last_compacted_txid: u64,
    async_compact: bool,
    readahead_pages: usize,
    ra_streams: [RaStream; 4],
    ra_seq: u64,
    compacting_in_flight: Arc<AtomicBool>,
    /// Held during an upload. Whoever waits for it gets its turn, also while new commits keep the background busy.
    flush_gate: Arc<Mutex<()>>,
    to_disk: Arc<Mutex<ToDisk>>,
    bg_flush_queued: Arc<AtomicBool>,
    lease_poll_in_flight: Arc<AtomicBool>,
    refresh_in_flight: Arc<AtomicBool>,
    self_weak: Weak<Mutex<DbInner>>,
    mutant_hooks: VfsMutantHooks,
    current_txid: u64,
    commit_pages: u32,
    page_index: PageIndex,
    object_tags: HashMap<Arc<str>, u64>,
    cache: DbPageCache,
    disk_cache: Option<Arc<DiskPageCache>>,
    warmup_mode: WarmupMode,
    hotlist_enabled: bool,
    manifest_hot_ranges: Vec<[u32; 2]>,
    structural_pages: BTreeSet<u32>,
    hotlist_pages_warmed: u64,
    bg_warmup_inflight: Arc<AtomicUsize>,
    in_flight_pages: HashMap<u32, Arc<PageFlight>>,
    singleflight_coalesced: u64,
    scatter_window_start: Option<Instant>,
    scatter_single_misses: u32,
    last_scatter_warn: Option<Instant>,
    cold_scatter_warnings: u64,
    range_latency: RangeLatencyStats,
    last_manifest_etag: Option<(String, u64)>,
    /// Which life of the database we have loaded, see [`SnapshotManifest::life`].
    life: Option<u64>,
    /// See [`SCHEMA_SHIFT`].
    schema_shift: u32,
    /// `(snapshot_txid, db_checksum)` recorded from the latest loaded `SnapshotManifest` for
    /// end-to-end whole-database verification during `pull` / `verify`.
    last_manifest_db_checksum: Option<(u64, u64)>,
    /// Pages modified inside the CURRENT uncommitted SQLite transaction (visible ONLY to `writer_owner`;
    /// automatically spills to `/tmp` when exceeding `dirty_spill_pages`).
    dirty_pages: DirtyPageBuffer,
    pending_truncate_pages: Option<u32>,
    /// Pages from locally COMMITTED transactions in `SyncMode::Batched` awaiting flush to S3.
    staged_pages: BTreeMap<u32, Vec<u8>>,
    staged_commit_pages: Option<u32>,
    staged_commits: u64,
    staged_since: Option<Instant>,
    /// Fates of the commits in `staged_pages` and `flushing_pages`, oldest first, each with the
    /// `commits` count of its newest commit, how many share it, and since when the first waits. Empty exactly when both buffers are.
    unsettled_commits: Vec<(u64, u64, CommitFate, Instant)>,
    /// Stderr has said that so many wait. Whoever reads it has to hear what becomes of them.
    said_that_wait: u64,
    no_upload: Option<NoUpload>,
    /// The batched commits that each open connection answers for, by `S3MainFile` address.
    connection_commits: HashMap<usize, OwnCommits>,
    /// Commits were lost, and no flush has said so yet.
    loss_unreported: bool,
    max_unflushed_pages: usize,
    /// Pages currently being uploaded to S3 in a non-blocking `flush_staged_unlocked` call.
    flushing_pages: BTreeMap<u32, Vec<u8>>,
    flushing_commit_pages: Option<u32>,
    commits: u64,
    flushes: u64,
    compactions: u64,
    gc_deleted_files: u64,
    fenced: bool,
    /// The last look at the bucket failed, and that has been logged.
    may_be_behind: bool,
    /// From the last look of a load, a refresh or an upload.
    seen_snapshot: Option<SeenSnapshot>,
    fenced_events: u64,
    /// After so many of them, we have said last that the database was deleted.
    said_deleted: u64,
    /// The database has had a `manifest.json`. A healthy one never loses it.
    had_manifest: bool,
    /// When the next look may begin that starts over, and how many in a row have brought nothing.
    next_start: Instant,
    empty_starts: u32,
    /// With the write lease: a `COMMIT` was refused because the bucket gave no clear answer. Until the next claim of the lease.
    no_answer: bool,
    stale_pcache_blocks: u64,
    lease_handoffs: u64,
    batched_fences: u64,
    /// Set when `xSync` fails inside a transaction (412 fence or S3 503) so that SQLite's
    /// subsequent ROLLBACK writes/syncs stay strictly local and never upload a rollback LTX to S3.
    failed_sync_in_txn: bool,
    /// Pages of that transaction that `ROLLBACK TO` has not put back, as offsets: see [`DirtyPageBuffer::written`]. None left:
    /// nothing is lost.
    lost_pages: BTreeSet<u64>,
    /// Pointer identity of the `S3MainFile` currently holding `>= SQLITE_LOCK_RESERVED`
    /// (serializes concurrent connections in an in-process pool like `sqlx` sharing state).
    writer_owner: Option<usize>,
    /// Current SQLite lock level held by `writer_owner` (`NONE`, `RESERVED`, `PENDING`, `EXCLUSIVE`).
    writer_lock_level: c_int,
    /// Exact `(commits, pager_reset_gen)` validated when `writer_owner` acquired `RESERVED`.
    /// `sync_commit_unlocked` asserts these still match before encoding or uploading any LTX frame
    /// (immune to false positives when our own Batched background flusher persists already-staged
    /// pages, while catching 100% of remote updates, fences, and concurrent local commits).
    writer_base_commits: Option<u64>,
    writer_base_reset_gen: Option<u64>,
    /// SQLite Page 1 File Change Counter (bytes `24..28`, big-endian `u32`) of the current
    /// committed DB head. Used as a defense-in-depth commit barrier so a stale SQLite `PCache`
    /// can NEVER overwrite a newer remote commit even if every lock check were bypassed.
    last_committed_change_counter: Option<u32>,
    /// Pointer identities of all `S3MainFile` connections currently holding `>= SQLITE_LOCK_SHARED`.
    /// Remote refreshes NEVER swap `page_index`/`cache` while `shared_readers` is non-empty,
    /// preventing mid-scan torn B-tree reads (`SQLITE_CORRUPT`)!
    shared_readers: HashSet<usize>,
    /// Subset of `shared_readers` that have already read at least one data page (beyond SQLite's
    /// initial 16-byte `dbFileVers` header probe at offset 24) in their active `SHARED` transaction.
    readers_with_data_reads: HashSet<usize>,
    growing: Arc<Mutex<GrowingBucket>>,
    /// Subset of `shared_readers` that had their lock when a newer version was loaded. What SQLite has in its own cache is
    /// still the old one, so they must not read any more from here. While there are any, nobody reads without our lock.
    left_behind: HashSet<usize>,
    /// For whoever had a write transaction open when commits were lost: the pages of those. There, it would read the version before.
    gone_pages: HashMap<usize, HashSet<u32>>,
    /// The writer's commit is in the version that we have loaded meanwhile, and others may have written on top of it. After
    /// a commit that makes the database smaller, SQLite also cuts the file. It must not cut off theirs.
    own_commit_loaded: bool,
    /// Pre-fetched remote refresh deferred because `shared_readers` was non-empty when the
    /// background refresh finished; applied in ~1 µs as soon as `shared_readers` becomes empty.
    pending_refresh: Option<PendingRemoteRefresh>,
    /// New readers wait for a moment, so that `pending_refresh` gets its turn.
    making_way: MakingWay,
    /// How many of our own commits have failed.
    failed_commits: u64,
    /// True during the brief in-memory commit-publish window so new `SHARED` readers wait for the
    /// publish while any reader that entered during a slow S3 `PUT` finishes cleanly first.
    publishing_commit: bool,
    readers_drained: Arc<Condvar>,
    /// Distributed cross-container write lease (`{prefix}/write_lock.json`).
    write_lease_enabled: bool,
    /// Opened without the lease by a URI, or although the variable asks for it, and nothing written yet: see
    /// [`warn_if_others_use_the_lease`].
    look_for_lease: bool,
    from_env: FromEnv,
    write_lease_ttl_ms: i64,
    node_id: String,
    lease_held_until: Option<Instant>,
    lease_etag: Option<String>,
    lease_epoch: u64,
    /// We have claimed the lease, and nobody has begun to write with it since.
    lease_unused_since: Option<Instant>,
    lease_claimed_at: Option<Instant>,
    /// Somebody waits for the end of our [`TURN`].
    turn_is_awaited: bool,
    /// A handover has uploaded everything, and is about to write the lease's file. A process that ends waits for that.
    handing_over: bool,
    /// So many threads are giving the lease back right now. It isn't ours any more, but its file doesn't say so yet.
    giving_back: u32,
    /// We hold the write lease, but others may have written after our state. The next write looks before it goes on.
    look_again: bool,
    /// True while `poll_write_lease_unlocked` is actively draining & handing off `write_lock.json`
    /// to another peer. Local writers immediately return `SQLITE_BUSY` so they cannot re-claim
    /// the lease or commit new `staged_pages` mid-handoff.
    yielding: bool,
    /// Our writes wait for the lease of others.
    lease_wait: Option<Wait>,
    /// Others wait for our lease.
    lease_wanted: Option<Wait>,
    /// The last sign of another process that writes: see [`SHARED_FOR`].
    lease_shared_at: Option<Instant>,
    /// The last claim or renewal was so slow that the next one can come too late. Until one is fast again, `Batched` commits are uploaded
    /// before they are acknowledged: otherwise whoever gets the lease then would throw them out.
    slow_lease: bool,
    last_write_at: Option<Instant>,
    last_activity_at: Instant,
    last_lease_poll: Option<Instant>,
    /// Simulation/test hook: pauses background threads (`s3ltx-flusher`, `s3ltx-lease`) to
    /// model an OS `SIGSTOP` freeze cleanly inside multi-node in-process tests.
    paused_bg: Arc<AtomicBool>,
    /// Monotonically incremented on every remote LTX apply or 412 fence so every open SQLite
    /// connection purges its internal `PCache` even if Page 1's 4-byte File Change Counter collided.
    pager_reset_gen: u64,
    /// Tracks an in-doubt `Batched` flush that hit a transient 503/network error after `PUT`, so
    /// retry distinguishes OUR OWN committed PUT from a competing writer's `412` fence and never
    /// drops newer `staged_pages`!
    pending_ambiguous_flush: Option<AmbiguousFlush>,
    /// A commit at this txid was reported as failed, but its PUT can still land. Whatever is built on
    /// the txid before would be lost then, so while it is the next txid, `Batched` commits are
    /// uploaded before they are acknowledged. The first upload that succeeds settles it.
    failed_commit_in_doubt: Option<u64>,
    /// The process that had the write lease before us did not say that all its uploads were settled.
    /// The last one can still land, take the next txid, and cost us what we built on the txid before.
    /// So `Batched` commits are uploaded before they are acknowledged, until one of ours has the txid.
    unclean_takeover: bool,
    /// Shared `RwLock` fast-read state updated via `sync_fast_read()` whenever commit/staged/reset
    /// metadata changes so concurrent pooled readers hit `SharedRamCache` with zero mutex contention.
    fast_read: Arc<RwLock<FastReadState>>,
    fast_read_hits: Arc<AtomicU64>,
}

/// A `Batched` flush that ended without a clear answer. It can still land, even after a look at the
/// key found nothing, so nothing but the same bytes may go to its txid until something is there.
#[derive(Clone)]
struct AmbiguousFlush {
    txid: u64,
    /// The pages alone don't prove that a file is this one: another process can have made the same change.
    hdr: LtxHeader,
    ltx: Arc<Vec<u8>>,
    on_the_way: Arc<Mutex<StillOnTheWay>>,
}

impl AmbiguousFlush {
    /// Whether it is part of the history, after others may have written on top of it. `key` is its own.
    /// No if nobody can tell any more: once a snapshot has passed its txid, a file there proves nothing.
    fn landed(&self, s3: &dyn BlockingObjectStore, manifest_key: &str, key: &str) -> bool {
        // The file first: it only counts with a manifest from after that.
        let file = fetch_ltx_header_and_index_store(s3, key).is_ok_and(|(hdr, _)| hdr == self.hdr);
        let mut seen = None;
        if SeenSnapshot::look(&mut seen, s3, manifest_key).is_err() {
            return false;
        }
        file && seen.is_none_or(|snapshot| snapshot.txid < self.txid || snapshot.ends_with(self.txid, self.hdr.tag()))
    }
}

/// How long a `COMMIT` looks for its upload that got no answer.
const LOOK_FOR_OWN_UPLOAD: Duration = Duration::from_secs(2);

/// An upload without an answer can be there all the same. If `COMMIT` said that it has failed, the app would write its rows again. So
/// look at the file there: its header says whether it is ours. `None`: nobody can tell, or it can still land.
///
/// It is sent no further than until the last look. Otherwise it could get through after that.
fn find_own_upload(
    s3: &dyn BlockingObjectStore,
    manifest_key: &str,
    key: &str,
    ltx: &[u8],
    seen: &mut Option<SeenSnapshot>,
    on_the_way: &mut StillOnTheWay,
) -> Option<ETag> {
    let until = Instant::now() + LOOK_FOR_OWN_UPLOAD;
    // Nothing arrives in a simulated bucket while its only thread waits.
    let mut waits_ms = [50, 150, 300].into_iter().filter(|_| s3.supports_parallel_io()).peekable();
    let (header, etag) = loop {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return None;
        }
        if let Ok(found) = s3.get_range_once(key, 0, LTX_HEADER_SIZE as u64 - 1, left) {
            break found;
        }
        let wait = Duration::from_millis(waits_ms.next()?);
        if waits_ms.peek().is_none() {
            on_the_way.end();
        }
        std::thread::sleep(wait.min(until.saturating_duration_since(Instant::now())));
    };
    if header != ltx[..LTX_HEADER_SIZE] {
        return None;
    }
    let hdr = LtxHeader::decode(&header).ok()?;
    SeenSnapshot::look(seen, s3, manifest_key).ok()?;
    let counts = seen.as_ref().is_none_or(|snapshot| snapshot.txid < hdr.max_txid || snapshot.ends_with(hdr.max_txid, hdr.tag()));
    counts.then(|| ETag::new(&etag.unwrap_or_default()))
}

impl DbInner {
    /// `restore` and `rekey` have checked the whole database, and that is what the large cache was for. Building the new chunks needs
    /// memory itself, so with the cache beside it, both would need twice as much.
    fn end_whole_check(&mut self) {
        self.cache = DbPageCache::local(DEFAULT_CACHE_PAGES);
        // glibc keeps thousands of freed pages for the next small ones. The chunks are large, so they would come on top.
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        unsafe {
            libc::malloc_trim(0);
        }
    }

    fn sync_fast_read(&self) {
        let mut fr = self.fast_read.write();
        if fr.shared_cache.is_none() {
            fr.shared_cache = self.cache.shared_fast_handle();
        }
        fr.enabled = self.page_size > 0
            && !self.has_staged()
            && self.flushing_pages.is_empty()
            && self.flushing_commit_pages.is_none()
            && !self.publishing_commit
            && self.left_behind.is_empty()
            && self.gone_pages.is_empty()
            && self.last_committed_change_counter.is_some();
        fr.page_size = self.page_size;
        fr.commit_pages = self.commit_pages;
        fr.pager_reset_gen = self.pager_reset_gen;
    }
    fn namespace(&self) -> crate::namespace::DbNamespace {
        crate::namespace::DbNamespace::from_raw_prefix(&self.prefix)
    }

    fn ltx_prefix(&self) -> String {
        self.namespace().ltx_prefix()
    }

    fn ltx_key(&self, txid: u64) -> String {
        self.namespace().ltx_key(txid)
    }

    fn snapshots_prefix(&self) -> String {
        self.namespace().snapshots_prefix()
    }

    fn manifest_key(&self) -> String {
        self.namespace().manifest_key()
    }

    fn write_lock_key(&self) -> String {
        self.namespace().write_lock_key()
    }

    fn prefix_slash(&self) -> String {
        self.namespace().prefix_slash().to_string()
    }

    fn require_encrypted(&self) -> bool {
        self.encryption_key.is_some() && !self.allow_plaintext_read
    }

    /// Fetch ONLY the 64-byte header + compact 4-byte-per-page index via Range GETs
    /// (never downloading the 4 KB page payloads!).
    fn fetch_ltx_header_and_index(&self, key: &str) -> Result<(LtxHeader, Vec<u32>), VfsError> {
        fetch_ltx_header_and_index_store(self.s3.as_ref(), key)
    }

    fn apply_index_to_map(&mut self, key: &str, hdr: &LtxHeader, pgnos: &[u32], etag: ETag) {
        self.page_size = hdr.page_size as usize;
        self.page_index.set_page_size(self.page_size);
        self.dirty_pages.set_page_size(self.page_size);
        self.commit_pages = hdr.commit_pages;
        self.current_txid = hdr.max_txid;
        // Mix payload CRC64 + timestamp into the per-object L2 cache tag so shredding & recreating
        // a tenant (or `push --force`) at the same `ltx/0000000000000001.ltx` key can NEVER
        // resurrect stale pages from a persistent L2 disk cache!
        let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
        self.object_tags.insert(Arc::from(key), tag);
        if self.object_tags.len() > 4096 {
            self.object_tags.clear();
            self.object_tags.insert(Arc::from(key), tag);
        }
        for (slot, &pgno) in pgnos.iter().enumerate() {
            let (start, _end) = hdr.page_byte_range(slot);
            self.page_index.insert_overlay(
                pgno,
                key,
                start,
                hdr.min_txid,
                hdr.max_txid,
                hdr.is_encrypted(),
                hdr.is_snapshot(),
            );
            // Invalidate any stale cached copy of this page!
            if !self.mutant_hooks.skip_cache_invalidation {
                self.cache.invalidate(pgno);
            }
            if pgno == 1 {
                self.last_committed_change_counter = None;
            }
        }
        self.page_index.set_file(key, FileId::new(hdr, etag));
        self.page_index.retain_up_to(self.commit_pages);
        if !self.mutant_hooks.skip_cache_invalidation {
            self.cache.invalidate_above(self.commit_pages);
        }
        self.pager_reset_gen = self.pager_reset_gen.wrapping_add(1);
        self.sync_fast_read();
    }

    /// The pages that come next don't follow from the ones before, commit by commit. See [`SCHEMA_SHIFT`].
    fn shift_schema(&mut self) {
        self.schema_shift = self.schema_shift.wrapping_add(SCHEMA_SHIFT);
    }

    /// Up to 16 MB, `restore` and the replicator replace everything with an ordinary commit of all pages.
    fn shift_schema_if_whole(&mut self, hdr: &LtxHeader, pgnos: &[u32]) {
        if pgnos.len() >= hdr.commit_pages as usize {
            self.shift_schema();
        }
    }

    /// `rekey --envelope` publishes a database's first wrapped key in the commit it encrypts. Until
    /// `manifest.json` has it as well, this is the only place to find it.
    fn adopt_wrapped_dek(&mut self, wrapped_dek: Option<&WrappedDek>) -> Result<(), VfsError> {
        let (None, Some(wd)) = (&self.manifest_wrapped_dek, wrapped_dek) else {
            return Ok(());
        };
        let Some(kek) = self.kek_encryption_key.as_ref().or(self.encryption_key.as_ref()) else {
            return Err(VfsError::Ltx(LtxError::Crypto("encryption key required to unwrap manifest DEK".into())));
        };
        let mut dek =
            kek.unwrap_dek(wd, &self.prefix).map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
        if let Some(old) = self.encryption_key.take() {
            dek = dek.with_previous(old); // for the commits before this one
        }
        self.dirty_pages.set_encryption_key(Some(dek.clone()));
        self.encryption_key = Some(dek);
        self.manifest_wrapped_dek = Some(wd.clone());
        Ok(())
    }

    /// For a process that was running when the database got its new key. Without it, its next read of a page
    /// fails to decrypt, which is what should happen until it is restarted with the new key.
    fn adopt_wrapped_dek_or_warn(&mut self, wrapped_dek: Option<&WrappedDek>) {
        if let Err(e) = self.adopt_wrapped_dek(wrapped_dek) {
            warn!(prefix = %self.prefix, error = %e, "this database has a new encryption key; restart with it");
        }
    }

    fn apply_chunk_manifest(&mut self, manifest: &SnapshotManifest, is_initial: bool) {
        if self.pin_txid.is_some() {
            self.base_manifest_override = Some(manifest.clone());
        }
        self.page_size = manifest.page_size as usize;
        self.page_index.set_page_size(self.page_size);
        self.dirty_pages.set_page_size(self.page_size);
        self.commit_pages = manifest.commit_pages;
        self.current_txid = manifest.snapshot_txid;
        let cp = if manifest.chunk_pages > 0 {
            manifest.chunk_pages
        } else {
            self.snapshot_chunk_pages
        };
        self.page_index
            .set_base_chunks_at(cp, manifest.chunks.clone(), manifest.snapshot_txid);
        self.page_index.prune_overlay_up_to_txid(manifest.snapshot_txid);
        self.page_index.retain_up_to(self.commit_pages);
        if !is_initial && !self.mutant_hooks.skip_cache_invalidation {
            // Chunk commit replaced one or more 16 MB chunks: clear L1 so no stale page survives.
            self.cache.clear();
            self.last_committed_change_counter = None;
        }
        if !is_initial {
            self.shift_schema();
        }
        self.last_compacted_txid = self.last_compacted_txid.max(manifest.snapshot_txid);
        self.pager_reset_gen = self.pager_reset_gen.wrapping_add(1);
        self.sync_fast_read();
    }

    /// What a refresh has fetched along with the list of new pages, for memory and disk. This can run on a thread that renews leases, so nobody waits for the disk here.
    fn keep_pages_of(&mut self, touched_pages: BTreeSet<u32>, inline_bodies: &HashMap<String, bytes::Bytes>) {
        if inline_bodies.is_empty() || self.mutant_hooks.skip_cache_invalidation {
            return;
        }
        let mut for_disk: HashMap<Arc<str>, ForDiskCache> = HashMap::new();
        for pgno in touched_pages {
            let Some(loc) = self.page_index.get(pgno) else {
                continue;
            };
            let Some(raw) = inline_bodies.get(loc.key.as_ref()) else {
                continue;
            };
            let start = loc.start as usize;
            let end = loc.end as usize;
            if end < raw.len()
                && start <= end
                && let Ok(plain) = decode_stored_page(
                    &raw[start..=end],
                    self.page_size,
                    &loc,
                    pgno,
                    self.encryption_key.as_ref(),
                    self.allow_plaintext_read,
                )
            {
                if pgno == 1 {
                    self.last_committed_change_counter = page1_change_counter(&plain);
                }
                if self.disk_cache.is_some() && !for_disk.contains_key(&loc.key) {
                    let file = self.for_disk_cache(l2_scoped_key(&self.s3_bucket, &loc.key, loc.file, &self.object_tags));
                    for_disk.extend(file.map(|file| (Arc::clone(&loc.key), file)));
                }
                if let Some(file) = for_disk.get_mut(&loc.key) {
                    file.pages.push((loc.start, plain.clone()));
                }
                self.cache.insert_main(pgno, plain);
            }
        }
        let _ = ForDiskCache::hand_over(for_disk.into_values().collect());
        self.sync_fast_read();
    }

    fn apply_fetched_frames(&mut self, frames: Vec<FetchedRemoteFrame>) -> u64 {
        let mut applied = 0u64;
        let mut inline_bodies: HashMap<String, bytes::Bytes> = HashMap::new();
        let mut touched_pages: BTreeSet<u32> = BTreeSet::new();
        for frame in frames {
            match frame {
                FetchedRemoteFrame::Standard { key, hdr, pgnos, etag, body } => {
                    if hdr.max_txid > self.current_txid {
                        self.apply_index_to_map(&key, &hdr, &pgnos, etag);
                        self.shift_schema_if_whole(&hdr, &pgnos);
                        if let Some(body) = body {
                            touched_pages.extend(pgnos);
                            inline_bodies.insert(key, body);
                        }
                        applied += 1;
                    }
                }
                FetchedRemoteFrame::ChunkCommit { max_txid, manifest } => {
                    let ps = self.prefix_slash();
                    if max_txid > self.current_txid
                        && validate_snapshot_manifest(&manifest, &ps, self.require_encrypted())
                            .is_ok()
                    {
                        self.adopt_wrapped_dek_or_warn(manifest.wrapped_dek.as_ref());
                        self.apply_chunk_manifest(&manifest, false);
                        applied += 1;
                    }
                }
            }
        }
        self.keep_pages_of(touched_pages, &inline_bodies);
        if applied > 0 {
            self.refreshed();
        }
        self.last_refresh = Some(Instant::now());
        applied
    }

    fn looked(&mut self, began: Instant, answered: bool) {
        // A look that takes so long would hold up the next query again. So it counts like one without an answer.
        self.look_failed = !answered || began.elapsed() >= WAITS_FOR_A_LOOK;
        if !answered {
            self.making_way.failed = Some(Instant::now());
        }
        if answered {
            self.looked_at = Some(Instant::now());
        }
        if self.refresh_interval_ms > 0 {
            let bucket = self.s3.bucket_scope();
            if self.look_failed { _ = looks_fail().lock().insert(bucket, Instant::now()) } else { _ = looks_fail().lock().remove(&bucket) }
        }
    }

    /// Nobody has looked for ten times `refresh_ms`, or for a second if that's longer. While an app is in use, the background looks more
    /// often than that: with the lease, at least every eight times, until it was quiet for 30 seconds. In an outage, nobody waits.
    ///
    /// Or a `COMMIT` was refused without an answer, and nobody has looked since. Until then, whoever has begun to read can't write.
    fn look_is_overdue(&self) -> bool {
        let pause = Duration::from_millis(self.refresh_interval_ms).saturating_mul(10).max(Duration::from_secs(1));
        let after_a_pause = self.auto_refresh_on_lock
            && self.refresh_interval_ms > 0
            && self.looked_at.is_some_and(|t| t.elapsed() >= pause)
            && !self.has_the_lease(); // then nobody else has written
        (after_a_pause || self.no_answer && self.fenced && self.looked_at.is_none())
            && self.pin_txid.is_none()
            && !self.look_failed
            && self.idle_for_swap()
            && !looks_fail().lock().get(&self.s3.bucket_scope()).is_some_and(|t| t.elapsed() < NOBODY_WAITS_AFTER_A_FAILURE)
    }

    /// Nobody reads or writes, and nothing waits for its upload: another version can take the place of this one.
    fn idle_for_swap(&self) -> bool {
        self.shared_readers.is_empty() && self.writer_owner.is_none() && !self.has_staged() && self.flushing_pages.is_empty()
    }

    /// Whether the caller may look now: there is one look at a time.
    fn begins_a_look(&mut self) -> bool {
        let begins = self.refresh_in_flight.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_ok();
        if begins {
            self.look_began = None;
        }
        begins
    }

    /// A background refresh brought newer commits. That lifts the fence, unless we hold the write lease:
    /// the refresh may have listed the bucket before the last holder's final upload, and we would write
    /// on an old state. The next query that starts while no other is running lists it again (`main_lock`).
    /// Without the lease nothing is written before a claim, which lists it too.
    fn refreshed(&mut self) {
        if self.lease_held_until.is_none() {
            self.fenced = false;
        }
    }

    /// After a refused commit, such an app starts over: it loads everything again in the background, and goes on from there. What it
    /// has proves nothing any more: others may have written, or even deleted or replaced the database. In strict mode, or with the
    /// lease, the next transaction looks itself: the bucket has just answered. If it hasn't, all reads would wait for that look.
    /// (With the lease, nothing is written before a claim, and that looks again. While we are fenced, nobody claims it.)
    fn starts_over(&self) -> bool {
        self.fenced && self.sync_mode == SyncMode::Batched && (!self.write_lease_enabled || self.no_answer)
    }

    /// Every 100 ms at first, and once a second in a long outage: a process can have hundreds of databases.
    fn may_start_over_now(&mut self) -> bool {
        let now = Instant::now();
        let may = self.starts_over() && (now >= self.next_start || self.mutant_hooks.loads_in_turn);
        if may {
            self.next_start = now + Duration::from_millis((100 << self.empty_starts.min(4)).min(1_000));
            self.empty_starts += 1;
        }
        may
    }

    /// Whether the database is still there. If it's empty, or its manifest is gone, it was deleted, or somebody is deleting it right
    /// now. Going on would write the old rows back, or create a new one under its name.
    fn was_deleted(&self, now: &PreloadedRemoteSnapshot) -> bool {
        self.current_txid > 0 && (now.current_txid == 0 || self.had_manifest && !now.has_manifest)
    }

    fn apply_preloaded_snapshot(&mut self, snap: PreloadedRemoteSnapshot) -> bool {
        if snap.starts_over {
            self.empty_starts = 0;
            // It can be another database, so nothing that we know about the old one counts.
            (self.last_compacted_txid, self.seen_snapshot, self.last_manifest_etag) = (0, None, None);
        } else if snap.current_txid <= self.current_txid && self.current_txid > 0 {
            self.last_refresh = Some(Instant::now());
            return false;
        }
        self.adopt_wrapped_dek_or_warn(snap.wrapped_dek.as_ref());
        self.page_size = snap.page_size;
        self.page_index = snap.page_index;
        self.dirty_pages.set_page_size(self.page_size);
        self.commit_pages = snap.commit_pages;
        self.current_txid = snap.current_txid;
        self.last_compacted_txid = self.last_compacted_txid.max(snap.last_compacted_txid);
        self.object_tags = snap.object_tags;
        self.had_manifest = snap.has_manifest;
        self.shift_schema();
        if !self.mutant_hooks.skip_cache_invalidation {
            self.cache.clear();
            self.last_committed_change_counter = None;
            for (pgno, plain) in snap.warm_pages {
                if pgno == 1 {
                    self.last_committed_change_counter = page1_change_counter(&plain);
                }
                self.cache.insert_main(pgno, plain);
            }
        }
        self.refreshed();
        self.last_refresh = Some(Instant::now());
        self.pager_reset_gen = self.pager_reset_gen.wrapping_add(1);
        self.sync_fast_read();
        true
    }

    /// An upload of ours is in the bucket. A claim of the write lease may have seen it and set the fence, but it can't
    /// tell ours from others'. So the next write looks again, for what came after ours. We keep the lease meanwhile:
    /// commits that wait need its protection, and who asks for it gets it at once.
    fn own_upload_landed(&mut self) {
        self.look_again |= std::mem::take(&mut self.fenced);
    }

    /// For a commit that has waited without the lock: others may have been first, and an upload that found out has
    /// dropped what the commit was made on.
    fn refuse_if_overtaken(&mut self, made_on: u64) -> Result<(), VfsError> {
        if !self.fenced && self.pager_reset_gen == made_on {
            return Ok(());
        }
        self.dirty_pages.clear();
        self.pending_truncate_pages = None;
        self.failed_sync_in_txn = true;
        self.sync_fast_read();
        Err(VfsError::Fenced)
    }

    /// The commits that wait for their upload are about to be dropped. A write transaction that is still open has begun with them, so it
    /// would get a mix of its version and the one before. (Read transactions are waited for.) If only its own commit is refused, the
    /// version that it has read is still there.
    fn forget_the_version_of_an_open_writer(&mut self) {
        // Commits of one upload share their fate, also with one that uploads itself.
        let others = |(_, commits, fate, _): &(u64, u64, CommitFate, Instant)| *commits > 1 || fate.load(Ordering::Acquire) != COMMIT_UPLOADS_ITSELF;
        if self.unsettled_commits.iter().any(others) {
            for &reader in &self.shared_readers {
                self.gone_pages.entry(reader).or_default().extend(self.staged_pages.keys().chain(self.flushing_pages.keys()));
            }
        }
    }

    /// It ends its transaction, or begins with the version that there is now.
    fn no_longer_left_behind(&mut self, file_id: usize) {
        let gone = self.gone_pages.remove(&file_id).is_some();
        if self.left_behind.remove(&file_id) || gone {
            self.sync_fast_read();
        }
    }

    /// While the answer to its upload was on its way, we have loaded a version that has the commit in it.
    fn own_commit_is_loaded(&mut self) {
        self.pending_truncate_pages = None;
        self.commits += 1;
        self.writer_base_commits = Some(self.commits);
        self.flushes += 1;
        self.last_write_at = Some(self.s3.now());
        self.own_commit_loaded = true;
    }

    /// Its upload may still be in the bucket, at the next number. What a refresh has fetched before that can hold
    /// the same number from when it was another process's commit, freed by a cleanup since. We would read our
    /// refused commit as theirs. So load it all again.
    fn own_commit_failed(&mut self) {
        self.failed_commits += 1;
        if self.pending_refresh.is_some() {
            self.pending_refresh = Some(PendingRemoteRefresh::NeedsReload);
        }
    }

    fn stash_pending_refresh(&mut self, incoming: PendingRemoteRefresh) {
        let incoming_max = incoming.max_txid();
        match (&self.pending_refresh, &incoming) {
            (None, _) => {
                self.pending_refresh = Some(incoming);
            }
            (_, PendingRemoteRefresh::Snapshot(new)) if new.starts_over => self.pending_refresh = Some(incoming),
            (_, PendingRemoteRefresh::NeedsReload) => {
                self.pending_refresh = Some(PendingRemoteRefresh::NeedsReload);
            }
            (Some(PendingRemoteRefresh::NeedsReload), PendingRemoteRefresh::Snapshot(_)) => {
                self.pending_refresh = Some(incoming);
            }
            (Some(PendingRemoteRefresh::NeedsReload), PendingRemoteRefresh::Frames(_)) => {
                // Keep NeedsReload so we reload full compacted state when idle.
            }
            (Some(PendingRemoteRefresh::Snapshot(old)), PendingRemoteRefresh::Snapshot(new)) => {
                if new.current_txid >= old.current_txid {
                    self.pending_refresh = Some(incoming);
                }
            }
            (Some(PendingRemoteRefresh::Snapshot(old)), PendingRemoteRefresh::Frames(_)) => {
                if incoming_max > old.current_txid {
                    self.pending_refresh = Some(PendingRemoteRefresh::NeedsReload);
                }
            }
            (Some(PendingRemoteRefresh::Frames(old)), PendingRemoteRefresh::Snapshot(new)) => {
                let old_max = PendingRemoteRefresh::Frames(Vec::new())
                    .max_txid()
                    .max(
                        old.iter()
                            .map(|f| match f {
                                FetchedRemoteFrame::Standard { hdr, .. } => hdr.max_txid,
                                FetchedRemoteFrame::ChunkCommit { max_txid, .. } => *max_txid,
                            })
                            .max()
                            .unwrap_or(0),
                    );
                if new.current_txid >= old_max {
                    self.pending_refresh = Some(incoming);
                } else {
                    self.pending_refresh = Some(PendingRemoteRefresh::NeedsReload);
                }
            }
            (Some(PendingRemoteRefresh::Frames(_)), PendingRemoteRefresh::Frames(_)) => {
                if incoming_max >= self.pending_refresh.as_ref().map(|p| p.max_txid()).unwrap_or(0)
                {
                    self.pending_refresh = Some(incoming);
                }
            }
        }
    }

    /// What a look has fetched, by name, and waits until nobody reads. Without those that replace whole pieces of the database.
    fn waiting_commits(&self) -> HashMap<String, FetchedLtxEntry> {
        let Some(PendingRemoteRefresh::Frames(frames)) = &self.pending_refresh else { return HashMap::new() };
        let of = |frame: &FetchedRemoteFrame| match frame {
            FetchedRemoteFrame::Standard { key, hdr, pgnos, etag, body } => Some((key.clone(), (*hdr, pgnos.clone(), body.clone(), Some(*etag)))),
            FetchedRemoteFrame::ChunkCommit { .. } => None,
        };
        frames.iter().filter_map(of).collect()
    }

    /// Whether a new reader has to wait for a moment. A refresh needs one in which nobody reads, and if enough
    /// connections read without a pause, there is none: they would see what others write only much later, or never.
    fn makes_way_for_refresh(&mut self) -> bool {
        if self.pending_refresh.is_none() {
            self.making_way = MakingWay { failed: self.making_way.failed, ..MakingWay::default() };
            return false;
        }
        // Somebody needed a page that others have cleaned up. Without the refresh, hardly anybody gets any further.
        let pages_are_gone = self.making_way.pages_are_gone && matches!(self.pending_refresh, Some(PendingRemoteRefresh::NeedsReload));
        let only_readers_in_the_way = !self.shared_readers.is_empty()
            && self.writer_owner.is_none()
            && !self.has_staged()
            && self.flushing_pages.is_empty();
        let brings_all_pages = || self.pending_refresh.as_ref().is_some_and(PendingRemoteRefresh::brings_all_pages);
        only_readers_in_the_way && self.making_way.waits(Instant::now(), self.shared_readers.len(), pages_are_gone, brings_all_pages)
    }

    /// Apply any deferred remote refresh in-memory (~1 µs, zero S3 I/O) once no readers or writers
    /// are active. Returns `true` if a `NeedsReload` requires spawning a background reload.
    fn apply_pending_refresh_if_idle(&mut self) -> bool {
        if !self.shared_readers.is_empty()
            || self.writer_owner.is_some()
            || self.has_staged()
            || !self.flushing_pages.is_empty()
        {
            return false;
        }
        match self.pending_refresh.take() {
            None => false,
            Some(PendingRemoteRefresh::Frames(frames)) => {
                let _ = self.apply_fetched_frames(frames);
                false
            }
            Some(PendingRemoteRefresh::Snapshot(snap)) => {
                let _ = self.apply_preloaded_snapshot(*snap);
                false
            }
            Some(PendingRemoteRefresh::NeedsReload) => {
                self.pending_refresh = Some(PendingRemoteRefresh::NeedsReload);
                true
            }
        }
    }

    /// Cold-boot index load: reads manifest (if present and compatible with pin_txid) + any newer LTX headers.
    /// For chunked snapshots (`manifest.chunks` non-empty), ZERO snapshot chunk headers need to be
    /// fetched on cold boot — O(1) RAM page table & 2 WAN RTTs even on a 9 GB–100 GB database!
    ///
    /// All or nothing: when a reload fails, an open handle still has the version it had before.
    fn load_initial_index(&mut self) -> Result<(), VfsError> {
        let before = LoadedIndex::take(self);
        let had_prior_state = before.current_txid > 0 || before.commit_pages > 0;
        let began = Instant::now();
        let mut res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if self.load_index_retrying(had_prior_state)? {
                self.stop_if_mixed()?;
            }
            Ok(())
        }));
        self.looked(began, matches!(res, Ok(Ok(()))));
        if let Ok(Err(VfsError::Ltx(LtxError::Crypto(e)))) = &mut res {
            let why = match &self.encryption_key {
                None => KeyTrouble::NoKey,
                Some(_) if e.contains("unencrypted") => KeyTrouble::NotEncrypted("a part of it"),
                Some(_) => KeyTrouble::OwnKey,
            };
            say_that_it_is_the_key(self.s3.as_ref(), &self.prefix, why, e);
        }
        if matches!(res, Ok(Ok(()))) {
            // Anything fetched before this reload is older than it.
            self.pending_refresh = None;
            if had_prior_state {
                self.shift_schema();
            }
        } else {
            before.put_back(self);
        }
        res.unwrap_or_else(|panic| {
            self.cache.clear(); // it may hold pages of both versions
            std::panic::resume_unwind(panic)
        })
    }

    /// Starts over when a cleanup deleted commits it was about to read. A compaction publishes its
    /// manifest before it deletes anything, so if that is still the same one, they are really gone.
    fn load_index_retrying(&mut self, had_prior_state: bool) -> Result<bool, VfsError> {
        let mut tried = None;
        let mut newer = None;
        for _ in 0..8 {
            match self.load_index(had_prior_state, &mut newer) {
                Err(_) if newer.is_some() => debug!(prefix = %self.prefix, "a cleanup came in between; the same listing, with the newer manifest"),
                Err(VfsError::S3(S3Error::NotFound(gone)))
                    if tried.as_ref() != Some(&self.last_manifest_etag) =>
                {
                    warn!(prefix = %self.prefix, %gone, "history moved while loading; starting over");
                    tried = Some(self.last_manifest_etag.clone());
                }
                res => return res.map_err(|e| with_the_one_below(&self.s3, &self.ltx_prefix(), self.no_such_point(e))),
            }
        }
        self.load_index(had_prior_state, &mut newer).map_err(|e| self.no_such_point(e))
    }

    /// What a point in time builds on is gone. That happens to every point before the retention window.
    fn no_such_point(&self, e: VfsError) -> VfsError {
        match (self.pin_txid, e, &self.last_manifest_etag) {
            (Some(pin), VfsError::S3(S3Error::NotFound(why)), Some((_, live))) if pin < *live => {
                let history = crate::ops::list_ltx_history_with_store(Arc::clone(&self.s3), &self.prefix);
                let points = match history.ok().and_then(|h| h.first().map(|f| f.txid)) {
                    Some(oldest) if oldest > pin => {
                        format!("The oldest point that can be restored is txid {oldest}")
                    }
                    _ => "`litebucket history` lists the points that can be restored".into(),
                };
                VfsError::S3(S3Error::Config(format!(
                    "txid {pin} can't be restored: the snapshot it builds on is gone ({why}). {points}"
                )))
            }
            (_, e, _) => e,
        }
    }

    /// Pages in L1 belong to the version before until the new index is complete.
    ///
    /// The manifest and the listing are fetched at the same time, so the manifest can be the older one. Then a cleanup may
    /// have freed numbers in between, and the listing has a rejected upload under one of them. A cleanup publishes a manifest
    /// with the commits before it deletes them: so one from after the listing tells which of the listed ones still count.
    /// If there is a newer one, this fails and leaves it in `newer`, with the listing. That is all the next try needs.
    ///
    /// `true`: this is the first load, v0.8.1 or older has written the newest commit, and others lie below. See [`Self::stop_if_mixed`].
    fn load_index(&mut self, had_prior_state: bool, newer: &mut Option<Wave1>) -> Result<bool, VfsError> {
        self.life = None;
        let unsaved_key = self.has_open_key() && self.manifest_wrapped_dek.is_some();
        self.page_index = PageIndex::new(self.page_size);
        self.last_committed_change_counter = None;
        self.current_txid = 0;
        self.commit_pages = 0;
        if had_prior_state {
            self.pager_reset_gen = self.pager_reset_gen.wrapping_add(1);
        }
        // Immediately disable fast_read so a transient error mid-reload can NEVER expose stale
        // `commit_pages` or `shared_cache` entries to concurrent pooled readers.
        self.sync_fast_read();

        let manifest_key = self.manifest_key();
        let ltx_prefix = self.ltx_prefix();
        let prefix_slash = self.prefix_slash();

        // Wave 1: reuse fresh `s3_prefix_exists_and_prefetch` manifest + ltx listing when
        // available (0 RTTs for BOTH uncompacted and compacted databases!), otherwise fetch
        // manifest.json, list ltx/, and (when write-forwarding is enabled) write_lock.json in
        // parallel over the shared HTTP/2 connection.
        let want_write_lock = self.advertise_addr.is_some() && self.write_lease_enabled;
        let lock_key = self.write_lock_key();
        let mut lock_obj_opt: Option<litebucket_cas::ObjectData> = None;
        let mut fetched_write_lock = false;
        let given = newer.take();
        let manifest_is_newer = given.is_some();
        let (manifest_res, list_res) =
            if let Some(given) = given {
                (given.manifest, Ok(given.listing))
            } else if let Some((manifest_obj, prefetched_ltx)) =
                take_prefetched_list(&self.s3_bucket, &prefix_slash)
            {
                let m = match manifest_obj {
                    Some(obj) => Ok(obj),
                    None => Err(S3Error::NotFound(manifest_key.clone())),
                };
                (m, Ok(prefetched_ltx))
            } else if self.s3.supports_parallel_io() {
                let s3_a = Arc::clone(&self.s3);
                let s3_b = Arc::clone(&self.s3);
                let mk = manifest_key.clone();
                let lp = ltx_prefix.clone();
                if want_write_lock {
                    let s3_c = Arc::clone(&self.s3);
                    let lk = lock_key.clone();
                    let (m, l, w) = std::thread::scope(|s| {
                        let h_manifest = beside(s, move || s3_a.get_object(&mk));
                        let h_list = beside(s, move || s3_b.list_prefix(&lp));
                        let h_lock = beside(s, move || s3_c.get_object(&lk));
                        (
                            h_manifest.join().expect("manifest thread panicked"),
                            h_list.join().expect("list thread panicked"),
                            h_lock.join().expect("write lock thread panicked"),
                        )
                    });
                    fetched_write_lock = true;
                    if let Ok(obj) = w {
                        lock_obj_opt = Some(obj);
                    }
                    (m, l)
                } else {
                    std::thread::scope(|s| {
                        let h_manifest = beside(s, move || s3_a.get_object(&mk));
                        let h_list = beside(s, move || s3_b.list_prefix(&lp));
                        (
                            h_manifest.join().expect("manifest thread panicked"),
                            h_list.join().expect("list thread panicked"),
                        )
                    })
                }
            } else {
                let m = self.s3.get_object(&manifest_key);
                let l = match &m {
                    Err(S3Error::NotFound(_)) | Ok(_) => self.s3.list_prefix(&ltx_prefix),
                    Err(_) => Ok(Vec::new()),
                };
                (m, l)
            };

        let used_manifest = manifest_res.as_ref().ok().cloned();
        let require_encrypted = self.require_encrypted();
        let (mut live_txid, mut next_snapshot) = (0, None);
        let mut usable_manifest: Option<SnapshotManifest> = match manifest_res {
            Ok(obj) => {
                let parsed: SnapshotManifest = serde_json::from_slice(&obj.body).map_err(|e| {
                    VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
                })?;
                validate_snapshot_manifest(&parsed, &prefix_slash, require_encrypted)?;
                if let Some(ref wd) = parsed.wrapped_dek {
                    let kek = self
                        .kek_encryption_key
                        .as_ref()
                        .or(self.encryption_key.as_ref())
                        .ok_or_else(|| {
                            VfsError::Ltx(LtxError::Crypto(
                                "encryption key required to unwrap manifest DEK".into(),
                            ))
                        })?;
                    let mut dek = kek
                        .unwrap_dek(wd, &self.prefix)
                        .map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
                    if self.pin_txid.is_some() {
                        // Commits from before `rekey --envelope` are under the key itself.
                        dek = dek.with_previous(kek.clone());
                    }
                    self.encryption_key = Some(dek.clone());
                    self.dirty_pages.set_encryption_key(Some(dek));
                    self.manifest_wrapped_dek = Some(wd.clone());
                    self.manifest_dek_persisted = true;
                }
                if !obj.etag.is_empty() {
                    self.last_manifest_etag = Some((obj.etag.clone(), parsed.snapshot_txid));
                }
                live_txid = parsed.snapshot_txid;
                self.had_manifest = true;
                self.seen_snapshot = Some(SeenSnapshot { etag: obj.etag.clone(), txid: parsed.snapshot_txid, last_ltx: parsed.last_ltx });
                self.life = parsed.life;
                if let Some(tag) = parsed.last_ltx {
                    let last = self.ltx_key(parsed.snapshot_txid);
                    self.object_tags.insert(Arc::from(last.as_str()), tag);
                }
                Some(parsed)
                    .filter(|m| self.pin_txid.map(|pin| m.snapshot_txid <= pin).unwrap_or(true))
            }
            Err(S3Error::NotFound(_)) => None,
            Err(e) => return Err(VfsError::S3(e)),
        };
        if let Some(pin) = self.pin_txid.filter(|pin| *pin < live_txid) {
            let after;
            (usable_manifest, after) = restore_base::find(self.s3.as_ref(), &prefix_slash, pin, require_encrypted)?;
            next_snapshot = Some(after.unwrap_or(live_txid));
        }
        if usable_manifest.is_none()
            && let Some(ref ov) = self.base_manifest_override
            && self.pin_txid.map(|pin| ov.snapshot_txid <= pin).unwrap_or(true)
        {
            validate_snapshot_manifest(ov, &prefix_slash, require_encrypted)?;
            if self.manifest_wrapped_dek.is_none()
                && let Some(ref wd) = ov.wrapped_dek
            {
                let kek = self
                    .kek_encryption_key
                    .as_ref()
                    .or(self.encryption_key.as_ref())
                    .ok_or_else(|| {
                        VfsError::Ltx(LtxError::Crypto(
                            "encryption key required to unwrap override manifest DEK".into(),
                        ))
                    })?;
                let dek = kek
                    .unwrap_dek(wd, &self.prefix)
                    .map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
                self.encryption_key = Some(dek.clone());
                self.dirty_pages.set_encryption_key(Some(dek));
                self.manifest_wrapped_dek = Some(wd.clone());
            }
            usable_manifest = Some(ov.clone());
        }

        let (mut objects, others) = own_files_and_others(&ltx_prefix, list_res?)?;
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        let newest_txid = objects.last().and_then(|o| parse_txid_from_key(&o.key)).unwrap_or(0).max(live_txid);

        // Somebody else has created the database, and without a key of its own: it uses the main one. Nothing was ever
        // encrypted with ours.
        if unsaved_key && !self.manifest_dek_persisted && (usable_manifest.is_some() || !objects.is_empty()) {
            self.encryption_key = self.kek_encryption_key.clone();
            self.manifest_wrapped_dek = None;
        }
        // It says so also by not having one: then the database uses the main key.
        self.manifest_dek_persisted |= usable_manifest.is_some();

        // Brand-new envelope-encrypted DB (no manifest.json and no LTX frames yet):
        // generate a random 256-bit DEK wrapped by the user's KEK so all future KEK rotations take 1 PUT!
        if usable_manifest.is_none()
            && objects.is_empty()
            && self.envelope_encryption
            && self.manifest_wrapped_dek.is_none()
            && let Some(ref kek) = self.kek_encryption_key
        {
            let dek = EncryptionKey::generate_random();
            let wd = kek
                .wrap_dek(&dek, &self.prefix, None)
                .map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
            self.encryption_key = Some(dek.clone());
            self.dirty_pages.set_encryption_key(Some(dek));
            self.manifest_wrapped_dek = Some(wd);
            self.manifest_dek_persisted = false;
        }

        let base_txid = usable_manifest.as_ref().map(|m| m.snapshot_txid).unwrap_or(0);
        let mut items_to_fetch: Vec<(String, Option<u64>)> = Vec::new();
        let mut has_legacy_snapshot = false;
        let mut has_inline_chunk = false;
        let mut inline_budget_used: u64 = 0;
        let mut inline_bodies: HashMap<String, bytes::Bytes> = HashMap::new();
        let mut inline_candidate_pgnos: Vec<u32> = Vec::new();
        let mut inline_manifest_pages: Option<(String, DecodedPageList)> = None;
        let mut boot_pack_to_fetch: Option<(String, u32, u64)> = None;
        if let Some(ref m) = usable_manifest {
            self.last_manifest_db_checksum = m.db_checksum.map(|cs| (m.snapshot_txid, cs));
            if !m.hot_page_ranges.is_empty() {
                self.manifest_hot_ranges = m.hot_page_ranges.clone();
            }
            if !m.chunks.is_empty() {
                // Chunked O(1) manifest: zero extra S3 GETs to index millions of pages!
                self.apply_chunk_manifest(m, true);
                // Fast path (1-RTT cold boot!): if `manifest.json` carries a verified
                // `inline_chunk_b64` (LZ4-compressed up to 256 KiB logical or legacy raw <= 64 KiB),
                // decode it right out of Wave 1 with ZERO Wave 2 Range GETs!
                let mut warmed_from_manifest = false;
                if m.chunks.len() == 1
                    && let Some(ref b64) = m.inline_chunk_b64
                    && let Some((tag, decoded_pages)) = decode_inline_manifest_chunk(
                        b64,
                        m,
                        self.encryption_key.as_ref(),
                        require_encrypted,
                    )
                {
                    let key = &m.chunks[0].key;
                    self.object_tags.insert(Arc::from(key.as_str()), tag);
                    inline_manifest_pages = Some((key.clone(), decoded_pages));
                    warmed_from_manifest = true;
                }
                // 1-RTT B-Tree Spine & Hot-Set `boot_pack` fast path for multi-chunk DBs (10 MB – 10 GB+):
                // fetch Page 1 + all B-tree interior + hot pages in ONE single Wave 2 GET!
                // Under `WarmupMode::Auto`, respect shared L1 headroom so a cold tenant never
                // thrashes live tenants on a saturated multi-tenant RAM pool.
                let boot_pack_has_headroom = self.warmup_mode != WarmupMode::Auto
                    || had_prior_state // a reload: our own pages are about to make room
                    || self.cache.available_bytes(m.page_size as usize) >= (m.page_size as usize);
                if !warmed_from_manifest
                    && self.warmup_mode != WarmupMode::Off
                    && self.cache.capacity() > 0
                    && boot_pack_has_headroom
                    && let Some(ref bp_key) = m.boot_pack_key
                {
                    boot_pack_to_fetch = Some((bp_key.clone(), m.page_size, m.snapshot_txid));
                }
                // Fallback (2-RTT): for older manifests or chunks 64..=128 KB, fetch the single
                // chunk inline in Wave 2 in parallel with any tail LTX frames so cold boot still
                // warms L1 with 0 cold page-fault RTTs.
                if !warmed_from_manifest && m.chunks.len() == 1 {
                    let c = &m.chunks[0];
                    let slot_bytes = (m.page_size as u64)
                        + if c.encrypted {
                            AES_GCM_OVERHEAD as u64
                        } else {
                            0
                        };
                    let chunk_bytes = c
                        .data_offset
                        .saturating_add((c.page_count as u64).saturating_mul(slot_bytes));
                    if chunk_bytes > 0 && chunk_bytes <= INLINE_LTX_MAX_BYTES {
                        inline_budget_used = inline_budget_used.saturating_add(chunk_bytes);
                        items_to_fetch.push((c.key.clone(), Some(chunk_bytes)));
                        has_inline_chunk = true;
                    }
                }
                debug!(
                    prefix = %self.prefix,
                    snapshot_txid = m.snapshot_txid,
                    chunks = m.chunks.len(),
                    pages = m.commit_pages,
                    index_bytes = self.page_index.estimated_ram_bytes(),
                    inline_chunk = has_inline_chunk || warmed_from_manifest,
                    warmed_from_manifest,
                    "loaded chunked snapshot manifest in O(1) RAM"
                );
            } else if !m.snapshot_key.is_empty() {
                items_to_fetch.push((m.snapshot_key.clone(), None));
                has_legacy_snapshot = true;
            }
        }
        // The commits after the snapshot, as they were listed. A newer manifest needs no others.
        let not_commits = items_to_fetch.len();
        let mut listed = Vec::new();
        let commits = objects.iter().filter(|obj| parse_txid_from_key(&obj.key) > Some(base_txid));
        let listing: Vec<_> = commits.chain(others.first()).cloned().collect();
        let mut merged_later: Vec<String> = Vec::new();
        let mut spans: Vec<(u64, u64)> = Vec::new();
        for obj in objects {
            let Some(txid) = parse_txid_from_key(&obj.key) else {
                continue;
            };
            if txid <= base_txid {
                continue;
            }
            if let Some(pin) = self.pin_txid
                && txid > pin {
                    // Only to see whether they cover something that comes before.
                    if ltx_level_from_key(&obj.key) != LtxLevel::L0 {
                        merged_later.push(obj.key);
                    } else {
                        spans.push((txid, txid));
                    }
                    continue;
                }
            let inline_sz = if obj.size > 0
                && obj.size <= INLINE_LTX_MAX_BYTES
                && inline_budget_used.saturating_add(obj.size) <= INLINE_LTX_TOTAL_BUDGET
            {
                inline_budget_used = inline_budget_used.saturating_add(obj.size);
                Some(obj.size)
            } else {
                None
            };
            listed.push(ETag::new(&obj.etag));
            items_to_fetch.push((obj.key, inline_sz));
        }
        let looks = !listed.is_empty() && !manifest_is_newer;
        let look = |s3: &dyn BlockingObjectStore| manifest_if_newer(s3, &manifest_key, used_manifest.as_ref());
        let mut newer_manifest = None;

        // Wave 2: fetch legacy snapshot header (if any) + uncompacted LTX entries + optional
        // 1-RTT `boot_pack` concurrently (plus `write_lock.json` if Wave 1 came from prefetch and
        // write-forwarding is active).
        let mut boot_pack_raw: Option<(bytes::Bytes, u32, u64)> = None;
        let mut newest: Option<LtxHeader> = None;
        if !items_to_fetch.is_empty() || boot_pack_to_fetch.is_some() {
            let need_lock_w2 = want_write_lock && !fetched_write_lock;
            let fetched = if self.s3.supports_parallel_io()
                && (!items_to_fetch.is_empty() as usize
                    + boot_pack_to_fetch.is_some() as usize
                    + need_lock_w2 as usize
                    + looks as usize)
                    > 1
            {
                let s3_a = Arc::clone(&self.s3);
                let s3_b = Arc::clone(&self.s3);
                let s3_c = Arc::clone(&self.s3);
                let items_ref = &items_to_fetch;
                let lk = lock_key.clone();
                let bp_key_opt = boot_pack_to_fetch.as_ref().map(|(k, _, _)| k.clone());
                let (s3_d, look) = (Arc::clone(&self.s3), &look);
                let (f_res, bp_res, w_res, m_res) = std::thread::scope(|s| {
                    let h_items = (!items_ref.is_empty())
                        .then(|| beside(s, move || fetch_ltx_entries_batch(&s3_a, items_ref)));
                    let h_bp = bp_key_opt.map(|bk| beside(s, move || s3_c.get_object(&bk)));
                    let h_lock = need_lock_w2.then(|| beside(s, move || s3_b.get_object(&lk)));
                    let h_look = looks.then(|| beside(s, move || look(s3_d.as_ref())));
                    (
                        h_items.map(|h| h.join().expect("wave2 items thread panicked")),
                        h_bp.map(|h| h.join().expect("wave2 boot_pack thread panicked")),
                        h_lock.map(|h| h.join().expect("wave2 write lock thread panicked")),
                        h_look.map(|h| h.join().expect("wave2 manifest thread panicked")),
                    )
                });
                if let Some(w) = w_res {
                    fetched_write_lock = true;
                    if let Ok(obj) = w {
                        lock_obj_opt = Some(obj);
                    }
                }
                if let (Some(Ok(bp_obj)), Some((_, bp_ps, bp_txid))) = (bp_res, boot_pack_to_fetch.as_ref()) {
                    boot_pack_raw = Some((bp_obj.body, *bp_ps, *bp_txid));
                }
                // Both can fail for the same reason, and the newer manifest helps.
                newer_manifest = m_res.transpose()?.flatten();
                match f_res {
                    Some(_) if newer_manifest.is_some() => Vec::new(),
                    Some(res) => res?,
                    None => Vec::new(),
                }
            } else {
                if let Some((ref bp_key, bp_ps, bp_txid)) = boot_pack_to_fetch
                    && let Ok(bp_obj) = self.s3.get_object(bp_key)
                {
                    boot_pack_raw = Some((bp_obj.body, bp_ps, bp_txid));
                }
                let fetched = if !items_to_fetch.is_empty() {
                    fetch_ltx_entries_batch(&self.s3, &items_to_fetch)?
                } else {
                    Vec::new()
                };
                if looks {
                    newer_manifest = look(self.s3.as_ref())?;
                }
                fetched
            };
            // One of them was read after its number had been freed, perhaps. Not if the manifest is still the same now.
            if newer_manifest.is_none() && !as_listed(&listed, &fetched[not_commits..]) {
                newer_manifest = look(self.s3.as_ref())?;
            }
            if let Some(manifest) = newer_manifest {
                *newer = Wave1::after(used_manifest.as_ref(), manifest, listing);
                return Err(S3Error::NotFound("commits that a cleanup has deleted".into()).into());
            }
            newest = fetched.iter().map(|f| f.0).max_by_key(|hdr| hdr.max_txid);
            let keys = items_to_fetch.iter().map(|(key, _)| key.as_str());
            let later = fetch_ltx_headers_batch(&self.s3, &merged_later)?;
            if let (Some(pin), Some(next), true) = (self.pin_txid, next_snapshot, usable_manifest.is_none()) {
                let frames = fetched.iter().map(|f| &f.0).chain(later.iter().map(|f| &f.0));
                spans.extend(frames.map(|hdr| (hdr.min_txid, hdr.max_txid)));
                if !Runs::new(spans).joins(pin, next) {
                    let gap = format!("commits between txid {pin} and the snapshot at txid {next}");
                    return Err(S3Error::NotFound(gap).into());
                }
            }
            let later = merged_later.iter().map(String::as_str).zip(later.iter().map(|f| f.0));
            let states = frame_states(&keys.zip(fetched.iter().map(|f| f.0)).chain(later).collect::<Vec<_>>());
            let mut damaged = None;
            for (idx, (hdr, pgnos, inline_body, etag)) in fetched.into_iter().enumerate() {
                let etag = etag.unwrap_or_default();
                let key = &items_to_fetch[idx].0;
                if has_inline_chunk && idx == 0 {
                    // Chunk is already indexed in O(1) RAM via `apply_chunk_manifest`; only stash
                    // its fetched bytes for inline L1/L2 page warming below.
                    let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
                    self.object_tags.insert(Arc::from(key.as_str()), tag);
                    if let Some(body) = inline_body {
                        inline_candidate_pgnos.extend(pgnos.iter().copied());
                        inline_bodies.insert(key.clone(), body);
                    }
                    continue;
                }
                if states[idx] == FrameState::Covered {
                    continue;
                }
                if states[idx] == FrameState::Damaged {
                    damaged = Some((hdr.min_txid, hdr.max_txid));
                }
                if let Err(gap) = check_follows(key, &hdr, self.current_txid) {
                    // Only `pull` of a certain commit gets it. An app stops, see `with_the_one_below`. So do `diff`, `merge` and
                    // overlays: they name the newest commit without being asked for one.
                    if !self.behind_a_gap || !hdr.holds_every_page() {
                        return Err(gap);
                    }
                    say_that_some_are_missing(&self.prefix, self.current_txid + 1, hdr.min_txid);
                }
                if hdr.is_chunk_commit() {
                    let body = match inline_body {
                        Some(b) => b,
                        None => read_file(self.s3.as_ref(), key, 0, hdr.chunk_commit_len() - 1, Some(FileId::new(&hdr, etag)))?,
                    };
                    let (_, json_bytes) = decode_chunk_commit_payload(&body)?;
                    let m: SnapshotManifest = serde_json::from_slice(json_bytes).map_err(|e| {
                        VfsError::S3(S3Error::Config(format!("invalid chunk commit manifest: {e}")))
                    })?;
                    validate_snapshot_manifest(&m, &prefix_slash, require_encrypted)?;
                    self.adopt_wrapped_dek(m.wrapped_dek.as_ref())?;
                    self.apply_chunk_manifest(&m, false);
                    damaged = None; // a whole version: nothing before it matters
                } else {
                    self.apply_index_to_map(key, &hdr, &pgnos, etag);
                    if let Some(body) = inline_body {
                        inline_candidate_pgnos.extend(pgnos.iter().copied());
                        inline_bodies.insert(key.clone(), body);
                    }
                }
                if has_legacy_snapshot && idx == 0 {
                    self.last_compacted_txid = hdr.max_txid;
                    debug!(
                        prefix = %self.prefix,
                        snapshot_txid = hdr.max_txid,
                        pages = pgnos.len(),
                        "loaded legacy snapshot index lazily"
                    );
                }
            }
            if let Some((from, to)) = damaged {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "this point in time can't be restored: the history of txid {from}..={to} contains an upload \
                     of a commit that failed, or it is healthy and two cleanups ran at the same time. Nothing tells \
                     the two apart. Points before txid {from} and the current version are not affected"
                ))));
            }
        }

        // The new index is complete: L1 can let go of the version before.
        self.cache.clear();

        // Hydrate L1 (and L2) directly from the 1-RTT B-tree spine `boot_pack` (if fetched in Wave 2)
        // for any page whose current `page_index` entry still belongs to `txid <= bp_txid`!
        if let Some((raw_bp, bp_ps, bp_txid)) = boot_pack_raw
            && let Ok(bp_pages) = decode_boot_pack(
                &raw_bp,
                bp_ps,
                bp_txid,
                self.encryption_key.as_ref(),
                require_encrypted,
            )
        {
            let no_evict = self.warmup_mode == WarmupMode::Auto;
            for (pgno, plain) in bp_pages {
                if no_evict && self.cache.available_bytes(self.page_size) < self.page_size {
                    break;
                }
                if pgno >= 1
                    && pgno <= self.commit_pages
                    && self
                        .page_index
                        .get(pgno)
                        .is_some_and(|loc| loc.txid <= bp_txid)
                {
                    if pgno == 1 {
                        self.last_committed_change_counter = page1_change_counter(&plain);
                    }
                    self.cache.insert_main(pgno, plain);
                    self.hotlist_pages_warmed = self.hotlist_pages_warmed.saturating_add(1);
                }
            }
        }
        // Pre-populate L1 cache from inline-fetched small LTX payloads (and 1-RTT LZ4/raw inline
        // manifest chunks) so the first queries hit RAM directly with zero cold page-fault RTTs.
        if let Some((chunk_key, pages_map)) = inline_manifest_pages {
            for (pgno, plain) in pages_map {
                if pgno <= self.commit_pages
                    && self
                        .page_index
                        .get(pgno)
                        .is_some_and(|loc| loc.key.as_ref() == chunk_key.as_str())
                {
                    if pgno == 1 {
                        self.last_committed_change_counter = page1_change_counter(&plain);
                    }
                    self.cache.insert_main(pgno, plain);
                }
            }
        }
        if !inline_bodies.is_empty() && !inline_candidate_pgnos.is_empty() && self.commit_pages > 0 {
            inline_candidate_pgnos.sort_unstable();
            inline_candidate_pgnos.dedup();
            for pgno in inline_candidate_pgnos {
                if pgno == 0 || pgno > self.commit_pages {
                    continue;
                }
                let Some(loc) = self.page_index.get(pgno) else {
                    continue;
                };
                let Some(raw) = inline_bodies.get(loc.key.as_ref()) else {
                    continue;
                };
                let start = loc.start as usize;
                let end = loc.end as usize;
                if end < raw.len() && start <= end
                    && let Ok(plain) = decode_stored_page(
                        &raw[start..=end],
                        self.page_size,
                        &loc,
                        pgno,
                        self.encryption_key.as_ref(),
                        self.allow_plaintext_read,
                    ) {
                        if pgno == 1 {
                            self.last_committed_change_counter = page1_change_counter(&plain);
                        }
                        self.cache.insert_main(pgno, plain);
                    }
            }
        }
        if let Some(pin) = self.pin_txid
            && pin > 0 && self.current_txid == 0 {
                let gone = S3Error::NotFound(format!("no commit up to txid {pin}"));
                return Err(self.no_such_point(gone.into()));
            }
        // Never an older version without a word. Merging takes points away, also while we are loading.
        // `u64::MAX` asks for the newest one.
        if let Some(pin) = self.pin_txid.filter(|pin| self.current_txid < *pin && *pin != u64::MAX) {
            let reached = self.current_txid;
            // A compaction since then may have deleted commits, and has kept the snapshot to use instead.
            if let Some((etag, _)) = &self.last_manifest_etag
                && self.s3.get_object(&manifest_key)?.etag != *etag
            {
                return Err(S3Error::NotFound(format!("commits after txid {reached}")).into());
            }
            return Err(VfsError::S3(S3Error::Config(if pin > newest_txid {
                format!("txid {pin} doesn't exist yet, the newest one is txid {reached}")
            } else {
                format!(
                    "txid {pin} can't be restored: it is no restore point, or was merged with its neighbours. The \
                     last one before it is txid {reached}. For others, see `litebucket history`"
                )
            })));
        }
        if want_write_lock
            && !fetched_write_lock
            && let Ok(obj) = self.s3.get_object(&lock_key)
        {
            lock_obj_opt = Some(obj);
        }
        if let Some(obj) = lock_obj_opt
            && let Ok(rec) = serde_json::from_slice::<WriteLockRecord>(&obj.body)
        {
            let now = self.s3.unix_ms();
            if !rec.owner.is_empty() && rec.owner != self.node_id && rec.expires_at_ms > now {
                self.known_owner_id = Some(rec.owner);
                self.known_owner_addr = sanitize_owner_addr(rec.owner_addr);
            }
        }
        self.fenced = false;
        self.last_refresh = Some(Instant::now());
        self.sync_fast_read();
        if others.is_empty() || had_prior_state || self.pin_txid.is_some() {
            return Ok(false);
        }
        let pieces = usable_manifest.iter().flat_map(|m| &m.chunks);
        if let (None, Some(piece)) = (&newest, pieces.max_by_key(|piece| txid_in_name(&piece.key))) {
            newest = Some(fetch_ltx_header_only_store(self.s3.as_ref(), &piece.key)?);
        }
        Ok(newest.is_some_and(|newest| newest.can_be_mixed()))
    }

    /// Up to v0.8.1, somebody who wrote to this database also had the pages of one below its `ltx/`, see [`Mix`]. No number tells, but
    /// most of the time SQLite finds pages that don't fit. That means reading all of them, so nobody waits for it for long, and once
    /// this version has written a commit, nobody asks again.
    fn stop_if_mixed(&self) -> Result<(), VfsError> {
        static SOUND: PerProcess<Mutex<HashMap<(String, String), u64>>> = PerProcess::new();
        let name = (self.s3_bucket.clone(), self.prefix.clone());
        let sound = SOUND.get_or_init(Default::default);
        if sound.lock().get(&name) == Some(&self.current_txid) {
            return Ok(());
        }
        let Some(mix) = Mix::up_to(&self.s3, &self.ltx_prefix(), self.current_txid, self.current_txid)? else { return Ok(()) };
        let mut opts = S3VfsOptions::new(self.prefix.as_str());
        opts.pin_txid = Some(self.current_txid);
        opts.encryption_key = self.kek_encryption_key.clone();
        opts.allow_plaintext_read = self.allow_plaintext_read;
        opts.shared_ram_cache = Some(crate::cache::SharedRamCache::global().clone());
        let mut db = S3SqliteDb::open_with_store(Arc::clone(&self.s3), opts)?;
        let what = match is_sound(&mut db.conn, LOOK_FOR_A_MIX) {
            Ok(None) => format!("SQLite finds nothing wrong in {}, but look at its rows", mix.name()),
            Ok(Some(why)) => format!("{0} can be damaged, and this check of it stopped ({why}). `litebucket verify --prefix {0}` checks all of it", mix.name()),
            Err(found) => {
                let why = with_the_way_back(&self.s3, &self.prefix, self.current_txid, found);
                say_once_per_process(&why);
                return Err(VfsError::S3(S3Error::Config(why)));
            }
        };
        if !self.s3_bucket.is_empty() {
            sound.lock().insert(name, self.current_txid);
        }
        say_soon(&mix.way_back(&what));
        Ok(())
    }

    /// The database is new and encrypted, and `manifest.json` doesn't say yet which key it has. If the bucket has the database
    /// after all, somebody else has created it, and maybe with another key.
    fn has_open_key(&self) -> bool {
        self.current_txid == 0 && self.encryption_key.is_some() && !self.manifest_dek_persisted
    }

    /// Incrementally discover and index all LTX files with `txid > current_txid` (up to `pin_txid`).
    /// Uses server-side `start-after` on S3/R2 so retained PITR history is never re-listed.
    /// If another container compacted & GC'd intermediate LTX files since our last sync (creating a
    /// txid gap), transparently reloads the latest compacted snapshot via `load_initial_index()`.
    ///
    /// Refuses while batched commits wait for their upload. They were built on the state that this
    /// replaces: moved onto another writer's commit, their upload would take the txid after it without a
    /// 412, and leave trees made of two histories.
    fn catch_up_inner(&mut self) -> Result<u64, VfsError> {
        if self.has_unflushed() {
            return Err(busy("cannot catch up while commits wait for their upload: flush them first"));
        }
        // After a refused commit we can be at the newest version already. Without that look, nobody could write any more.
        self.catch_up_inner_opts(self.fenced)
    }

    /// When this fails, the handle still has its last good version.
    fn catch_up_inner_opts(&mut self, check_manifest: bool) -> Result<u64, VfsError> {
        let began = Instant::now();
        let res = self.catch_up_frames(check_manifest);
        self.looked(began, res.is_ok());
        if let Err(ref e) = res
            && !self.may_be_behind
        {
            warn!(prefix = %self.prefix, txid = self.current_txid, error = %e, "can't catch up; staying at the last good version");
        }
        self.may_be_behind = res.is_err();
        res
    }

    fn catch_up_frames(&mut self, check_manifest: bool) -> Result<u64, VfsError> {
        let old_txid = self.current_txid;
        let ltx_prefix = self.ltx_prefix();
        let start_after = self.current_txid.checked_sub(1).map(|before| self.ltx_key(before));
        let objects = list_own_files_after(self.s3.as_ref(), &ltx_prefix, start_after.as_deref())?;

        let mut items: Vec<(String, Option<u64>)> = Vec::new();
        let mut listed = Vec::new();
        let newer = frames_after(objects, self.current_txid, self.pin_txid);
        // Frames under another key don't fit onto ours either: a reload loads both.
        let mut has_gap = newer.as_ref().is_none_or(|n| !n.is_empty() && self.has_open_key());
        let mut inline_budget_used: u64 = 0;
        for obj in newer.unwrap_or_default() {
            let inline_sz = if obj.size > 0
                && obj.size <= INLINE_LTX_MAX_BYTES
                && inline_budget_used.saturating_add(obj.size) <= INLINE_LTX_TOTAL_BUDGET
            {
                inline_budget_used = inline_budget_used.saturating_add(obj.size);
                Some(obj.size)
            } else {
                None
            };
            listed.push(ETag::new(&obj.etag));
            items.push((obj.key, inline_sz));
        }

        // If `ltx/` returned 0 newer frames during a lease claim, also verify `manifest.json`
        // via 0-byte `If-None-Match` (`304 Not Modified`) so a compaction/GC/restore that removed
        // all `ltx/` files <= `snapshot_txid` is NEVER missed!
        if !has_gap && items.is_empty() && check_manifest && self.pin_txid.is_none() {
            // An ETag from ahead of this index is a version whose reload failed: a `304` would hide it.
            let manifest_obj = if let Some((ref etag, snapshot_txid)) = self.last_manifest_etag
                && snapshot_txid <= self.current_txid
            {
                match self.s3.get_object_if_none_match(&self.manifest_key(), etag) {
                    Ok(opt) => opt,
                    Err(S3Error::NotFound(_)) => None,
                    Err(e) => return Err(VfsError::S3(e)),
                }
            } else {
                match self.s3.get_object(&self.manifest_key()) {
                    Ok(o) => Some(o),
                    Err(S3Error::NotFound(_)) => None,
                    Err(e) => return Err(VfsError::S3(e)),
                }
            };
            if let Some(obj) = manifest_obj
                && let Ok(m) = serde_json::from_slice::<SnapshotManifest>(&obj.body)
            {
                if !obj.etag.is_empty() {
                    self.last_manifest_etag = Some((obj.etag.clone(), m.snapshot_txid));
                }
                if m.snapshot_txid > self.current_txid || self.has_open_key() {
                    has_gap = true;
                }
            }
        }

        let mut fetched = Vec::new();
        if !has_gap && !items.is_empty() {
            let (s3, manifest_key) = (Arc::clone(&self.s3), self.manifest_key());
            match fetch_the_real_ones(&s3, &manifest_key, &items, &listed, &mut self.seen_snapshot)? {
                Some(real) => fetched = real,
                None => has_gap = true,
            }
        }

        if has_gap {
            // Intermediate LTX files were compacted & GC'd by another container: reload from the
            // latest snapshot manifest + tail LTX frames so zero history is ever skipped!
            if let Err(e) = self.load_initial_index() {
                if self.auto_refresh_on_lock && self.refresh_interval_ms == 0 {
                    // Every read has to be fresh: none until a reload succeeds.
                    self.pending_refresh = Some(PendingRemoteRefresh::NeedsReload);
                }
                return Err(e);
            }
            return Ok(self.current_txid.saturating_sub(old_txid).max(1));
        }

        let applied = items.len() as u64;
        if !items.is_empty() {
            let mut inline_bodies: HashMap<String, bytes::Bytes> = HashMap::new();
            let mut touched_pages: BTreeSet<u32> = BTreeSet::new();
            for ((key, _), (hdr, pgnos, inline_body, etag)) in items.iter().zip(fetched) {
                let etag = etag.unwrap_or_default();
                if hdr.is_chunk_commit() {
                    let body = match inline_body {
                        Some(b) => b,
                        None => read_file(self.s3.as_ref(), key, 0, hdr.chunk_commit_len() - 1, Some(FileId::new(&hdr, etag)))?,
                    };
                    let (_, json_bytes) = decode_chunk_commit_payload(&body)?;
                    let m: SnapshotManifest = serde_json::from_slice(json_bytes).map_err(|e| {
                        VfsError::S3(S3Error::Config(format!("invalid chunk commit manifest: {e}")))
                    })?;
                    let ps = self.prefix_slash();
                    validate_snapshot_manifest(&m, &ps, self.require_encrypted())?;
                    self.adopt_wrapped_dek_or_warn(m.wrapped_dek.as_ref());
                    self.apply_chunk_manifest(&m, false);
                } else {
                    if inline_body.is_some() {
                        touched_pages.extend(pgnos.iter().copied());
                    }
                    self.apply_index_to_map(key, &hdr, &pgnos, etag);
                    self.shift_schema_if_whole(&hdr, &pgnos);
                    if let Some(body) = inline_body {
                        inline_bodies.insert(key.clone(), body);
                    }
                }
            }
            self.keep_pages_of(touched_pages, &inline_bodies);
            self.fenced = false;
        } else if check_manifest {
            // Verified against both `ltx/` and `manifest.json` that we are at S3 head.
            self.fenced = false;
        }
        self.last_refresh = Some(Instant::now());
        Ok(applied)
    }

    /// What to add to the checksum of the database's own pages to get the one in its manifest, if a
    /// version up to v0.8.0 compacted it: that one still covers the pages that were cut off the last
    /// chunk. They are still stored, so damage to any page still shows. 0 if nothing was cut off.
    /// (A manifest with too few pages looks the same, but SQLite does not even open that.)
    fn cut_off_checksum(&self) -> Result<u64, VfsError> {
        let Some((whole, end)) = self.page_index.uncut() else {
            return Ok(0);
        };
        let mut sum = 0;
        for span in plan_parallel_pull_spans(&whole, self.commit_pages + 1..=end).0 {
            let raw = span.fetch(self.s3.as_ref())?;
            for (pgno, loc) in &span.pages {
                let at = (loc.start - span.fetch_start) as usize;
                let slot = raw.get(at..at + (loc.end - loc.start + 1) as usize).unwrap_or(&[]);
                let key = self.encryption_key.as_ref();
                let page = decode_stored_page(slot, self.page_size, loc, *pgno, key, self.allow_plaintext_read)?;
                sum ^= page_checksum(*pgno, &page);
            }
        }
        Ok(sum)
    }

    /// Re-point any `page_index` entries whose old LTX file was GC'd by another container to the
    /// live compacted snapshot in `manifest.json` (MVCC-safe).
    /// Always fetches `manifest.json` unconditionally (never short-circuiting on `last_manifest_etag`
    /// `304 Not Modified`, because `catch_up_inner_opts` may have already cached the new ETag when
    /// `manifest.snapshot_txid == self.current_txid` without yet pruning `page_index`!).
    fn reindex_from_manifest_on_gc_404(&mut self) -> Result<bool, VfsError> {
        let Some((manifest, etag)) = self.live_manifest()? else {
            return Ok(false);
        };
        if !etag.is_empty() {
            self.last_manifest_etag = Some((etag, manifest.snapshot_txid));
        }
        if manifest.snapshot_txid > self.current_txid {
            if self.dirty_pages.is_empty()
                && !self.has_staged()
                && self.flushing_pages.is_empty()
                && self.readers_with_data_reads.is_empty()
            {
                let before = std::mem::replace(&mut self.left_behind, self.shared_readers.clone());
                if let Err(e) = self.load_initial_index() {
                    self.left_behind = before; // it still has the old version
                    self.sync_fast_read();
                    return Err(e);
                }
                return Ok(true);
            }
            // Active reader that already read B-tree pages (or uncommitted/staged writer) hit a
            // GC'd LTX behind a newer compacted snapshot: NEVER mix newer snapshot pages into an
            // older transaction's view (that causes SQLITE_CORRUPT!). Schedule a reload once idle.
            if self.dirty_pages.is_empty()
                && !self.has_staged()
                && self.flushing_pages.is_empty()
            {
                self.stash_pending_refresh(PendingRemoteRefresh::NeedsReload);
                self.making_way.pages_are_gone = true;
            }
            self.fenced = true;
            self.fenced_events += 1;
            self.pager_reset_gen = self.pager_reset_gen.wrapping_add(1);
            self.sync_fast_read();
            return Err(VfsError::Fenced);
        }
        self.reindex_same_version(&manifest)
    }

    fn live_manifest(&self) -> Result<Option<(SnapshotManifest, String)>, VfsError> {
        if self.pin_txid.is_some() || self.local.is_some() {
            return Ok(None);
        }
        let obj = match self.s3.get_object(&self.manifest_key()) {
            Ok(o) => o,
            Err(S3Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(VfsError::S3(e)),
        };
        let Ok(manifest) = serde_json::from_slice::<SnapshotManifest>(&obj.body) else {
            return Ok(None);
        };
        validate_snapshot_manifest(&manifest, &self.prefix_slash(), self.require_encrypted())?;
        Ok(Some((manifest, obj.etag)))
    }

    /// For our own compaction of `txid`. If others have committed since, it fails, and the next one tries again. It
    /// must not load their version: somebody can be in the middle of a transaction, or of a commit.
    fn reindex_for_compaction(&mut self, txid: u64) -> Result<bool, VfsError> {
        match self.live_manifest()? {
            Some((manifest, _)) if self.current_txid == txid && manifest.snapshot_txid <= txid => {
                self.reindex_same_version(&manifest)
            }
            _ => Ok(false),
        }
    }

    /// `manifest` is not newer than we are. Every page stays the same, only the place that it is read from changes, so
    /// open queries can go on.
    fn reindex_same_version(&mut self, manifest: &SnapshotManifest) -> Result<bool, VfsError> {
        self.page_index.is_unproven();
        if !manifest.chunks.is_empty() {
            let cp = if manifest.chunk_pages > 0 {
                manifest.chunk_pages
            } else {
                self.snapshot_chunk_pages
            };
            if manifest.snapshot_txid > self.page_index.base_snapshot_txid() {
                self.page_index.set_base_chunks_at(
                    cp,
                    manifest.chunks.clone(),
                    manifest.snapshot_txid,
                );
                self.page_index.prune_overlay_up_to_txid(manifest.snapshot_txid);
                self.page_index.retain_up_to(self.commit_pages);
            }
            if manifest.snapshot_txid > self.last_compacted_txid {
                self.last_compacted_txid = manifest.snapshot_txid;
            }
            return Ok(true);
        }
        let (hdr, pgnos) = self.fetch_ltx_header_and_index(&manifest.snapshot_key)?;
        let mut updated = false;
        for (slot, &pgno) in pgnos.iter().enumerate() {
            if let Some(loc) = self.page_index.get(pgno)
                && loc.txid <= manifest.snapshot_txid {
                    let (start, _end) = hdr.page_byte_range(slot);
                    self.page_index.insert_overlay(
                        pgno,
                        &manifest.snapshot_key,
                        start,
                        hdr.min_txid,
                        hdr.max_txid,
                        hdr.is_encrypted(),
                        hdr.is_snapshot(),
                    );
                    updated = true;
                }
        }
        if manifest.snapshot_txid > self.last_compacted_txid {
            self.last_compacted_txid = manifest.snapshot_txid;
        }
        Ok(updated)
    }

    /// Read a single 4 KB page (dirty txn -> batched staged -> L1 RAM LRU -> L2 ephemeral SSD -> L3 S3 Range GET).
    /// On L3 miss, coalesces up to `readahead_pages` contiguous pages stored in the same LTX object
    /// into ONE single HTTP Range GET (25x-40x faster cold scans over WAN!).
    /// Zero-allocation fast path for `main_read`: copies the requested slice directly from
    /// dirty/staged/flushing/L1 RAM or L2 SSD into `dst` without allocating a 4 KB `Vec<u8>`.
    /// Returns `None` on hit, or `Some(Box<ColdPageFetchPlan>)` when an off-lock S3 Range GET
    /// is needed.
    fn try_copy_page_cached(
        &mut self,
        pgno: u32,
        is_writer: bool,
        in_page: usize,
        dst: &mut [u8],
    ) -> CopyPageResult {
        let end = in_page + dst.len();
        if is_writer {
            match self.dirty_pages.copy_slice_into(pgno, in_page, dst) {
                Ok(true) => return CopyPageResult::Copied,
                Ok(false) => {}
                Err(e) => {
                    return CopyPageResult::Err(VfsError::S3(S3Error::Config(format!(
                        "dirty spill read error for pgno {pgno}: {e}"
                    ))));
                }
            }
        }
        if let Some(layer) = &mut self.local {
            return match layer.read(pgno) {
                Ok(page) => {
                    dst.copy_from_slice(&page[in_page..end]);
                    CopyPageResult::Copied
                }
                Err(e) => CopyPageResult::Err(e),
            };
        }
        if let Some(staged) = self.staged_pages.get(&pgno) {
            dst.copy_from_slice(&staged[in_page..end]);
            return CopyPageResult::Copied;
        }
        if let Some(flushing) = self.flushing_pages.get(&pgno) {
            dst.copy_from_slice(&flushing[in_page..end]);
            return CopyPageResult::Copied;
        }
        if self.cache.get_into(pgno, in_page, end, dst) {
            return CopyPageResult::Copied;
        }
        if self.page_index.get(pgno).is_none() {
            dst.fill(0);
            return CopyPageResult::Copied;
        }
        // Singleflight deduplication: if another thread is already fetching this cold page (or a
        // coalesced batch containing it), wait for that fetch instead of firing a duplicate S3 GET!
        if let Some(flight) = self.in_flight_pages.get(&pgno).cloned() {
            self.singleflight_coalesced = self.singleflight_coalesced.saturating_add(1);
            return CopyPageResult::Wait(flight);
        }
        match self.try_read_page_cached_or_plan(pgno, is_writer) {
            PageLookup::Hit(page) => {
                dst.copy_from_slice(&page[in_page..end]);
                CopyPageResult::Copied
            }
            PageLookup::Fetch(plan) => CopyPageResult::Fetch(plan),
            PageLookup::Err(e) => CopyPageResult::Err(e),
        }
    }

    fn read_page(&mut self, pgno: u32) -> Result<Vec<u8>, VfsError> {
        self.read_page_for(pgno, true)
    }

    /// Fast-path page lookup under `DbInner` lock. Returns `Hit` when the page is already in
    /// dirty/staged/flushing/L1/L2 RAM/SSD (or past EOF), or returns a self-contained
    /// `ColdPageFetchPlan` so the caller can drop `DbInner`'s mutex across the S3 HTTP Range GET
    /// and AES-GCM decryption (preventing cold page faults from stalling warm readers/writers).
    fn try_read_page_cached_or_plan(
        &mut self,
        pgno: u32,
        is_writer: bool,
    ) -> PageLookup {
        if is_writer {
            match self.dirty_pages.get(pgno) {
                Ok(Some(dirty)) => return PageLookup::Hit(dirty),
                Ok(None) => {}
                Err(e) => {
                    return PageLookup::Err(VfsError::S3(S3Error::Config(format!(
                        "dirty spill read error for pgno {pgno}: {e}"
                    ))));
                }
            }
        }
        if let Some(layer) = &mut self.local {
            return match layer.read(pgno) {
                Ok(page) => PageLookup::Hit(page),
                Err(e) => PageLookup::Err(e),
            };
        }
        if let Some(staged) = self.staged_pages.get(&pgno) {
            return PageLookup::Hit(staged.clone());
        }
        if let Some(flushing) = self.flushing_pages.get(&pgno) {
            return PageLookup::Hit(flushing.clone());
        }
        if let Some(cached) = self.cache.get_vec(pgno) {
            return PageLookup::Hit(cached);
        }
        let Some(loc) = self.page_index.get(pgno) else {
            return PageLookup::Hit(vec![0u8; self.page_size]);
        };
        let loc_l2_key = l2_scoped_key(&self.s3_bucket, &loc.key, loc.file, &self.object_tags);
        if let Some(ref l2) = self.disk_cache {
            if l2.is_direct() {
                // Only a local branch has such a cache, and that has no lease to lose.
                if let Some(page) = l2.get_with_key(&loc_l2_key, loc.start, self.encryption_key.as_ref()) {
                    self.cache.insert(pgno, page.clone());
                    return PageLookup::Hit(page);
                }
            } else if l2.knows(&loc_l2_key, loc.start) {
                return PageLookup::Fetch(Box::new(ColdPageFetchPlan {
                    s3: Arc::clone(&self.s3),
                    batch: vec![(pgno, loc.start)],
                    batch_start: loc.start,
                    batch_end: loc.end,
                    slot_len: (loc.end - loc.start + 1) as usize,
                    page_size: self.page_size,
                    encryption_key: self.encryption_key.clone(),
                    allow_plaintext_read: self.allow_plaintext_read,
                    disk_cache: self.disk_cache.clone(),
                    is_on_disk: true,
                    loc_l2_key,
                    loc,
                }));
            }
        }

        // Adaptive bidirectional multi-stream read-ahead (4 independent cursor streams):
        // - Random point lookups fetch just 1 page (4 KB, zero bandwidth waste!).
        // - Forward AND backward (`ORDER BY ... DESC`) scans, multi-cursor `JOIN`s, secondary
        //   index -> table lookups, and concurrent queries each maintain their own stream slot so
        //   alternating cursors never reset each other's window: 1 -> 8 -> 32 -> 128 -> max_ra.
        // - Once confirmed (`target_ra >= 64`), pipelines an asynchronous HTTP/2 lookahead batch
        //   for the next scan window (including across 16 MB chunk boundaries) while SQLite
        //   processes the current batch!
        let max_ra = if self.disk_cache.is_some() {
            self.readahead_pages.max(1)
        } else {
            self.readahead_pages
                .max(1)
                .min((self.cache.capacity() / 2).max(1))
        };

        let mut matched: Option<(usize, RaDir)> = None;
        let mut best_seq: u64 = 0;
        for (idx, s) in self.ra_streams.iter().enumerate() {
            if s.last_end_pgno == 0 {
                continue;
            }
            let same_obj = s
                .last_key
                .as_ref()
                .is_some_and(|k| k.as_ref() == loc.key.as_ref());
            // Require tight locality (`<= 48` pages) before promoting an unconfirmed `window <= 1`
            // cursor into sequential read-ahead so B-tree root-to-leaf point lookups on 90 MB–10 GB
            // DBs never falsely ramp to 256-page scans, while interleaved table scans promote to
            // full 256-page coalesced throughput immediately; once confirmed (`window >= 8`), allow
            // wider gaps (`512`/`128`) so interleaved index/table scans stay coalesced at full speed.
            let max_jump = if s.window <= 1 {
                16
            } else if same_obj {
                1024
            } else {
                256
            };
            let dir_opt = if pgno > s.last_end_pgno
                && pgno <= s.last_end_pgno.saturating_add(max_jump)
            {
                Some(RaDir::Forward)
            } else if pgno < s.last_start_pgno
                && s.last_start_pgno.saturating_sub(pgno) <= max_jump
            {
                Some(RaDir::Backward)
            } else if same_obj && pgno >= s.last_start_pgno && pgno <= s.last_end_pgno {
                Some(s.dir.unwrap_or(RaDir::Forward))
            } else {
                None
            };
            if let Some(dir) = dir_opt
                && (matched.is_none() || s.last_used_seq >= best_seq)
            {
                matched = Some((idx, dir));
                best_seq = s.last_used_seq;
            }
        }

        let (slot_idx, scan_dir, target_ra) = if let Some((idx, dir)) = matched {
            let next_win = if max_ra <= 1 {
                1
            } else {
                match self.ra_streams[idx].window {
                    0 | 1 => 8,
                    w => w.saturating_mul(4),
                }
                .min(max_ra)
            };
            (idx, dir, next_win)
        } else {
            // Pick first empty slot, or evict least-recently-used stream slot.
            let idx = self
                .ra_streams
                .iter()
                .enumerate()
                .min_by_key(|(_, s)| if s.last_end_pgno == 0 { 0 } else { s.last_used_seq.max(1) })
                .map(|(i, _)| i)
                .unwrap_or(0);
            self.ra_streams[idx] = RaStream::default();
            (idx, RaDir::Forward, 1)
        };

        let mut batch: Vec<(u32, u64)> = Vec::with_capacity(target_ra.min(512));
        batch.push((pgno, loc.start));
        let mut batch_start = loc.start;
        let mut batch_end = loc.end;
        let slot_len = if loc.encrypted {
            self.page_size + AES_GCM_OVERHEAD
        } else {
            self.page_size
        };
        let slot_u64 = slot_len as u64;

        if target_ra > 1 {
            // Coalesce contiguous AND gapped/interleaved pages within the same S3 object (forward
            // OR backward!) up to `max_span_bytes = target_ra * slot_len`, skipping already-cached
            // pages or small gaps (up to 64 slots = 256 KB) from interleaved secondary indexes /
            // delta LTXs so cold B-tree scans issue a few large Range GETs instead of hundreds of
            // 4 KB serial GETs!
            let max_span_bytes = (target_ra as u64).saturating_mul(slot_u64);
            let max_gap_bytes = 64u64.saturating_mul(slot_u64);
            let max_scan_steps = target_ra.saturating_mul(2).min(2048);
            for step in 1..=max_scan_steps {
                if batch.len() >= target_ra {
                    break;
                }
                let next_pg = match scan_dir {
                    RaDir::Forward => match pgno.checked_add(step as u32) {
                        Some(p) if p <= self.commit_pages => p,
                        _ => break,
                    },
                    RaDir::Backward => match pgno.checked_sub(step as u32) {
                        Some(p) if p >= 1 => p,
                        _ => break,
                    },
                };
                if (is_writer && self.dirty_pages.contains_key(next_pg))
                    || self.staged_pages.contains_key(&next_pg)
                    || self.flushing_pages.contains_key(&next_pg)
                    || self.cache.contains(next_pg)
                {
                    continue;
                }
                let Some(next_loc) = self.page_index.get(next_pg) else {
                    continue;
                };
                if next_loc.key != loc.key
                    || next_loc.encrypted != loc.encrypted
                    || next_loc.min_txid != loc.min_txid
                    || next_loc.txid != loc.txid
                    || next_loc.is_snapshot != loc.is_snapshot
                {
                    continue;
                }
                if next_loc.end.saturating_sub(next_loc.start) + 1 != slot_u64 {
                    continue;
                }
                match scan_dir {
                    RaDir::Forward => {
                        if next_loc.start <= batch_end {
                            continue;
                        }
                        let gap_bytes = next_loc.start.saturating_sub(batch_end + 1);
                        let new_span = next_loc.end.saturating_sub(batch_start).saturating_add(1);
                        if gap_bytes > max_gap_bytes || new_span > max_span_bytes {
                            break;
                        }
                    }
                    RaDir::Backward => {
                        if next_loc.end >= batch_start {
                            continue;
                        }
                        let gap_bytes = batch_start.saturating_sub(next_loc.end + 1);
                        let new_span = batch_end.saturating_sub(next_loc.start).saturating_add(1);
                        if gap_bytes > max_gap_bytes || new_span > max_span_bytes {
                            break;
                        }
                    }
                }
                if let Some(ref l2) = self.disk_cache
                    && l2.contains(&loc_l2_key, next_loc.start)
                {
                    continue;
                }
                batch.push((next_pg, next_loc.start));
                match scan_dir {
                    RaDir::Forward => batch_end = next_loc.end,
                    RaDir::Backward => batch_start = next_loc.start,
                }
            }
        }
        let min_pg = batch.iter().map(|&(p, _)| p).min().unwrap_or(pgno);
        let max_pg = batch.iter().map(|&(p, _)| p).max().unwrap_or(pgno);
        // Cold random-scatter storm guardrail: if a workload emits >= 50 uncoalesced 1-page cold
        // misses in 1 second, log a rate-limited warning (once per 60 s per DB) so missing
        // covering indexes or undersized L1 RAM are immediately visible in production logs.
        if target_ra == 1 && batch.len() == 1 {
            let now = Instant::now();
            match self.scatter_window_start {
                Some(win) if now.saturating_duration_since(win) < Duration::from_secs(1) => {
                    self.scatter_single_misses = self.scatter_single_misses.saturating_add(1);
                }
                _ => {
                    self.scatter_window_start = Some(now);
                    self.scatter_single_misses = 1;
                }
            }
            if self.scatter_single_misses >= 50
                && self
                    .last_scatter_warn
                    .is_none_or(|prev| now.saturating_duration_since(prev) >= Duration::from_secs(60))
            {
                self.last_scatter_warn = Some(now);
                self.cold_scatter_warnings = self.cold_scatter_warnings.saturating_add(1);
                warn!(
                    prefix = %self.prefix,
                    single_page_misses_1s = self.scatter_single_misses,
                    l1_cached_pages = self.cache.len(),
                    "high rate of uncoalesced random cold page misses; consider adding a covering index, raising LITEBUCKET_RAM_CACHE_MB, or using local NVMe"
                );
            }
        }
        self.ra_seq = self.ra_seq.saturating_add(1);
        let seq = self.ra_seq;
        {
            let stream = &mut self.ra_streams[slot_idx];
            stream.last_start_pgno = min_pg;
            stream.last_end_pgno = max_pg;
            stream.last_key = Some(Arc::clone(&loc.key));
            stream.dir = Some(scan_dir);
            stream.window = target_ra;
            stream.last_used_seq = seq;
        }

        // Pipelined async HTTP/2 lookahead for confirmed active scans (`target_ra >= 64`):
        // Prefetches the next contiguous window (including across 16 MB chunk boundaries) into L1
        // while SQLite processes the current batch, capped at <= 25% of L1 and <= 2 in-flight jobs
        // per DB so large cold scans saturate R2 bandwidth instead of stalling on serial WAN RTTs.
        if target_ra >= 64
            && self.s3.supports_parallel_io()
            && self.commit_pages > 0
            && self.bg_warmup_inflight.load(Ordering::Acquire) < 2
            && self.self_weak.upgrade().is_some()
        {
            let la_pages = target_ra.min((self.cache.capacity() / 4).max(1));
            if la_pages >= 32 {
                let la_range = match scan_dir {
                    RaDir::Forward => {
                        let s = max_pg.saturating_add(1);
                        if s <= self.commit_pages {
                            let e = s.saturating_add(la_pages as u32 - 1).min(self.commit_pages);
                            Some((s, e))
                        } else {
                            None
                        }
                    }
                    RaDir::Backward => {
                        if min_pg > 1 {
                            let e = min_pg.saturating_sub(1);
                            let s = e.saturating_sub(la_pages as u32 - 1).max(1);
                            Some((s, e))
                        } else {
                            None
                        }
                    }
                };
                if let Some((la_start, la_end)) = la_range {
                    let stream = &mut self.ra_streams[slot_idx];
                    let already_queued = stream.last_lookahead_end > 0
                        && la_start >= stream.last_lookahead_start
                        && la_end <= stream.last_lookahead_end;
                    if !already_queued {
                        stream.last_lookahead_start = la_start;
                        stream.last_lookahead_end = la_end;
                        let inflight = Arc::clone(&self.bg_warmup_inflight);
                        inflight.fetch_add(1, Ordering::AcqRel);
                        enqueue_bg_warmup(BgWarmupJob {
                            inner_weak: self.self_weak.clone(),
                            s3: Arc::clone(&self.s3),
                            s3_bucket: self.s3_bucket.clone(),
                            disk_cache: self.disk_cache.clone(),
                            index: self.page_index.clone(),
                            object_tags: self.object_tags.clone(),
                            commit_pages: self.commit_pages,
                            page_size: self.page_size,
                            expected_txid: self.current_txid,
                            expected_load: self.pager_reset_gen,
                            warm_l1: true,
                            warm_l2: self.disk_cache.is_some(),
                            selected_pages: Some((la_start..=la_end).collect()),
                            priority_pages: None,
                            is_hotlist: false,
                            no_evict: false,
                            encryption_key: self.encryption_key.clone(),
                            skip_pages: HashSet::new(),
                            _inflight_guard: BgWarmupDoneGuard(inflight),
                        });
                    }
                }
            }
        }

        PageLookup::Fetch(Box::new(ColdPageFetchPlan {
            s3: Arc::clone(&self.s3),
            loc,
            loc_l2_key,
            batch,
            batch_start,
            batch_end,
            slot_len,
            page_size: self.page_size,
            encryption_key: self.encryption_key.clone(),
            allow_plaintext_read: self.allow_plaintext_read,
            disk_cache: self.disk_cache.clone(),
            is_on_disk: false,
        }))
    }

    /// For the pages of the file with this name.
    fn for_disk_cache(&self, name: String) -> Option<ForDiskCache> {
        let (l2, queue) = (Arc::clone(self.disk_cache.as_ref()?), Arc::clone(&self.to_disk));
        Some(ForDiskCache { l2, queue, name, key: self.encryption_key.clone(), pages: Vec::new() })
    }

    fn read_page_for(&mut self, pgno: u32, is_writer: bool) -> Result<Vec<u8>, VfsError> {
        let plan = match self.try_read_page_cached_or_plan(pgno, is_writer) {
            PageLookup::Hit(page) => return Ok(page),
            PageLookup::Fetch(plan) => plan,
            PageLookup::Err(e) => return Err(e),
        };
        let started = Instant::now();
        let fetched = match plan.fetch() {
            Ok(fetched) => {
                if matches!(fetched, Fetched::FromBucket(_)) {
                    self.range_latency.record(started.elapsed());
                }
                fetched
            }
            Err(S3Error::NotFound(_)) => {
                // Peer container compacted & GC'd this LTX file while we held an older pointer!
                // Re-point GC'd entries to the live snapshot and retry once cleanly.
                if self.reindex_from_manifest_on_gc_404()?
                    && let Some(new_loc) = self.page_index.get(pgno)
                {
                    let page_bytes =
                        read_file(self.s3.as_ref(), &new_loc.key, new_loc.start, new_loc.end, new_loc.file)?;
                    let page = decode_stored_page(
                        &page_bytes,
                        self.page_size,
                        &new_loc,
                        pgno,
                        self.encryption_key.as_ref(),
                        self.allow_plaintext_read,
                    )?;
                    if let Some(ref l2) = self.disk_cache {
                        let new_l2_key = l2_scoped_key(&self.s3_bucket, &new_loc.key, new_loc.file, &self.object_tags);
                        l2.insert_with_key(
                            &new_l2_key,
                            new_loc.start,
                            &page,
                            self.encryption_key.as_ref(),
                        );
                    }
                    self.cache.insert(pgno, page.clone());
                    return Ok(page);
                }
                return Err(VfsError::S3(S3Error::NotFound(plan.loc.key.to_string())));
            }
            Err(e) => return Err(VfsError::S3(e)),
        };
        let decoded = decode_cold_page_batch(&plan, fetched)?;
        let mut target_page = vec![0u8; plan.page_size];
        for (idx, (b_pgno, _b_start, page)) in decoded.into_iter().enumerate() {
            if idx == 0 {
                target_page = page;
            } else {
                self.cache.insert(b_pgno, page);
            }
        }
        // Insert the requested page LAST so it is never evicted from a tiny L1 cache by read-ahead!
        self.cache.insert(pgno, target_page.clone());
        Ok(target_page)
    }

    /// Seed L2 disk cache (if enabled) from pages already warmed into L1 during cold open, and
    /// return the set of already-cached page numbers in O(cached_pages) instead of O(commit_pages).
    ///
    /// Page by page, and each as a copy: all databases share the memory cache, and nobody could upload while a slow disk kept its lock.
    fn seed_l2_and_collect_skip_pages(&self) -> HashSet<u32> {
        let mut skip_pages = HashSet::new();
        if self.commit_pages == 0 || self.cache.is_empty() {
            return skip_pages;
        }
        let cached = self.cache.cached_pgnos();
        for pgno in cached {
            if pgno == 0 || pgno > self.commit_pages {
                continue;
            }
            if let Some(loc) = self.page_index.get(pgno) {
                if let Some(ref l2) = self.disk_cache
                    && let Some(plain) = self.cache.peek_with(pgno, <[u8]>::to_vec)
                {
                    let l2_k = l2_scoped_key(&self.s3_bucket, &loc.key, loc.file, &self.object_tags);
                    l2.insert_with_key(&l2_k, loc.start, &plain, self.encryption_key.as_ref());
                }
                skip_pages.insert(pgno);
            }
        }
        skip_pages
    }

    /// Whether the database has exactly this at `at` in our page `pgno`, apart from the header fields that every commit
    /// changes. SQLite's page can be smaller or larger than ours. `false` when that would take a download.
    fn has_piece(&self, pgno: u32, at: usize, piece: &[u8]) -> bool {
        let same = |old: &[u8]| old.get(at..at + piece.len()).is_some_and(|old| same_piece(pgno == 1 && at == 0, old, piece));
        self.peek(pgno, same).unwrap_or(false)
    }

    /// Our page without a download, as it is after the last commit.
    fn peek<R>(&self, pgno: u32, look: impl FnOnce(&[u8]) -> R) -> Option<R> {
        match self.staged_pages.get(&pgno).or_else(|| self.flushing_pages.get(&pgno)) {
            Some(page) => Some(look(page)),
            None => self.cache.peek_with(pgno, look),
        }
    }

    /// Where the database ends. For SQLite, that can be in the middle of our last page. Page 1 says it, but the number only counts if
    /// the one at 92 says that it's from the last commit.
    fn end(&self) -> u64 {
        let ours = u64::from(self.effective_pages_for(false)) * self.page_size as u64;
        let sqlites = self.peek(1, |page| {
            let number = |at: usize| Some(u32::from_be_bytes(page.get(at..at + 4)?.try_into().ok()?));
            let size = number(16)? >> 16;
            let size = if size == 1 { 65_536 } else { size };
            (number(24)? == number(92)? && number(28)? > 0).then_some(u64::from(number(28)?) * u64::from(size))
        });
        sqlites.flatten().map_or(ours, |end| end.min(ours))
    }

    /// The same for SQLite's page 1, which can be smaller or larger than ours. The start is enough: whoever changes the schema
    /// changes its version there. Downloads it if it has to.
    fn has_sqlite_page_1(&mut self, page: &[u8]) -> bool {
        let start = page.len().min(self.page_size);
        self.read_page_for(1, false).is_ok_and(|old| same_piece(true, &old[..start], &page[..start]))
    }

    fn effective_pages_for(&self, is_writer: bool) -> u32 {
        let base = if is_writer
            && let Some(trunc) = self.pending_truncate_pages
        {
            trunc
        } else if let Some(s) = self.staged_commit_pages {
            s
        } else if let Some(fl) = self.flushing_commit_pages {
            fl
        } else {
            self.commit_pages
        };
        let max_staged = if is_writer && self.pending_truncate_pages.is_some() {
            0
        } else if self.staged_commit_pages.is_some() {
            // A staged truncation supersedes any larger page numbers still in `flushing_pages`.
            self.staged_pages.keys().next_back().copied().unwrap_or(0)
        } else {
            self.staged_pages
                .keys()
                .next_back()
                .copied()
                .unwrap_or(0)
                .max(self.flushing_pages.keys().next_back().copied().unwrap_or(0))
        };
        let max_dirty = if is_writer {
            self.dirty_pages.max_pgno().unwrap_or(0)
        } else {
            0
        };
        base.max(max_staged).max(max_dirty)
    }

    /// Record the batched commit just counted in `commits` and `staged_commits`.
    fn track_staged_commit(&mut self) -> CommitFate {
        // `staged_commits` restarts at every upload, so 1 means this commit opens a new batch.
        if self.staged_commits > 1
            && let Some((last, commits, fate, _)) = self.unsettled_commits.last_mut()
        {
            *last = self.commits;
            *commits += 1;
            return Arc::clone(fate);
        }
        let fate = Arc::new(AtomicU8::new(COMMIT_PENDING));
        self.unsettled_commits.push((self.commits, 1, Arc::clone(&fate), Instant::now()));
        self.no_upload.get_or_insert_with(|| NoUpload::from(self.s3.now()));
        fate
    }

    /// For how long none of our uploads has got through since commits began to wait. Without a background uploader, it is up to
    /// the app when they are uploaded, unless one has failed.
    fn time_without_uploads(&self) -> Duration {
        let counts = |none: &&NoUpload| self.write_lease_enabled && (none.failed.is_some() || self.flush_interval_ms > 0);
        self.no_upload.as_ref().filter(counts).map_or(Duration::ZERO, |none| self.s3.now() - none.since)
    }

    /// None of our uploads gets through any more.
    fn is_stuck(&self) -> bool {
        self.time_without_uploads() >= OK_WITHOUT_UPLOADS
    }

    /// Our time isn't over yet, so nobody else can have written.
    fn has_the_lease(&self) -> bool {
        self.lease_held_until.is_some_and(|until| until > self.s3.now())
    }

    /// See [`TURN`].
    fn is_our_turn(&self) -> bool {
        let within = |at: Option<Instant>, limit| at.is_some_and(|at| self.s3.now() - at < limit);
        self.sync_mode == SyncMode::Batched
            && within(self.lease_claimed_at, TURN)
            && (self.writer_owner.is_some() || within(self.last_write_at, TURN_IDLE))
    }

    /// Whether to look after the lease again: regularly, and once as soon as our turn is over if somebody waits for that.
    fn lease_poll_is_due(&mut self, interval: Duration) -> bool {
        let turn_is_over = self.turn_is_awaited && !self.is_our_turn();
        self.turn_is_awaited &= !turn_is_over;
        turn_is_over || self.last_lease_poll.is_none_or(|at| self.s3.now() - at >= interval)
    }

    fn lease_is_shared(&self) -> bool {
        self.lease_shared_at.is_some_and(|at| self.s3.now() - at < SHARED_FOR)
    }

    /// An upload succeeded: every commit is in the bucket except those staged since it started.
    fn settle_uploaded_commits(&mut self) {
        let uploaded = self.commits.saturating_sub(self.staged_commits);
        self.unsettled_commits.retain(|(last, _, fate, _)| {
            let waiting = *last > uploaded;
            if !waiting {
                fate.store(COMMIT_DURABLE, Ordering::Release);
            }
            waiting
        });
        if self.said_that_wait > 0 && self.commits_that_wait() == 0 {
            self.said_that_wait = 0;
            say_soon(&format!("{}: its commits are saved now", self.prefix.trim_matches('/')));
        }
        // One got through. If others wait, their time begins now.
        self.no_upload = (!self.unsettled_commits.is_empty()).then(|| NoUpload::from(self.s3.now()));
    }

    /// Another writer took over, and every staged commit counted after `kept` was dropped from RAM.
    fn settle_lost_commits(&mut self, kept: u64) {
        let forget = self.mutant_hooks.forget_lost_commits;
        let before = self.unsettled_commits.len();
        // Those that said OK. One that uploads itself tells the app.
        let (mut lost, mut since) = (0, None);
        self.unsettled_commits.retain(|(last, commits, fate, waits_since)| {
            let keep = *last <= kept;
            if !keep {
                let was = fate.swap(if forget { COMMIT_DURABLE } else { COMMIT_LOST }, Ordering::AcqRel);
                if was != COMMIT_UPLOADS_ITSELF {
                    lost += *commits;
                    since = since.or(Some(*waits_since)); // the oldest comes first
                }
            }
            keep
        });
        if lost > 0 {
            self.said_that_wait = 0;
            self.batched_fences += 1;
            // An app that never flushes learns it from nobody else.
            let db = self.prefix.trim_matches('/');
            // At most: one whose answer got lost can be in the bucket.
            let line = format!(
                "{db}: commits that had not reached the bucket yet are lost: up to {lost}, from the last {} s. Look for their rows before \
                 you write them again.",
                since.map_or(0, |since| since.elapsed().as_secs()) + 1
            );
            say_soon(&line);
        }
        if self.unsettled_commits.len() < before {
            // Tables that they made or moved: others can have the same schema version for something else.
            self.shift_schema();
            self.own_commit_failed();
        }
        if self.unsettled_commits.len() < before && !forget {
            self.loss_unreported = true;
            let mut losses = losses_by_prefix().lock();
            let (times, commits) = losses.entry(self.prefix.trim_matches('/').to_string()).or_default();
            *times += 1;
            *commits += lost;
        }
    }

    /// While we asked the bucket about this upload, its `COMMIT` has given up, and its pages are gone. Now it is like a
    /// commit of somebody else: open queries mustn't see it, we may have loaded newer ones, and new commits can wait here
    /// that have nothing to do with it. So whatever the answer was, begin again.
    fn has_given_up(&self, flush: &AmbiguousFlush) -> bool {
        self.pending_ambiguous_flush.as_ref().is_none_or(|pending| pending.hdr != flush.hdr)
    }

    /// Drop the pages of an in-doubt flush for good. It can still land, but is no longer ours to adopt.
    fn disown_ambiguous_flush(&mut self) {
        if let Some(flush) = self.pending_ambiguous_flush.take() {
            self.failed_commit_in_doubt = Some(flush.txid);
        }
    }

    /// What waits here belongs to a `COMMIT` that uploads itself and hasn't said anything yet. Before it, everything else has been uploaded. Nobody
    /// but itself may send it: after a failed upload, it says no, but first it waits until nobody reads any more. If somebody else got it through
    /// meanwhile, it would say no to something that is saved.
    fn waits_for_an_open_commit(&self) -> bool {
        self.unsettled_commits.last().is_some_and(|(_, commits, fate, _)| *commits == 1 && fate.load(Ordering::Acquire) == COMMIT_UPLOADS_ITSELF)
    }

    /// The commits that said OK and aren't known to be in the bucket, oldest first: how many were uploaded together, and since when the first waits.
    fn said_ok_and_wait(&self) -> impl Iterator<Item = (u64, Instant)> {
        let said_ok = |fate: &CommitFate| fate.load(Ordering::Acquire) != COMMIT_UPLOADS_ITSELF;
        self.unsettled_commits.iter().filter(move |(_, _, fate, _)| said_ok(fate)).map(|(_, commits, _, since)| (*commits, *since))
    }

    fn commits_that_wait(&self) -> u64 {
        self.said_ok_and_wait().map(|(commits, _)| commits).sum()
    }

    fn waits_since(&self) -> Option<Instant> {
        self.said_ok_and_wait().next().map(|(_, since)| since)
    }

    /// Whether an upload of this process, or of the one before it, can still land.
    fn upload_in_doubt(&self) -> bool {
        self.unclean_takeover
            || self.has_staged()
            || !self.flushing_pages.is_empty()
            || self.pending_ambiguous_flush.is_some()
            || self.failed_commit_in_doubt.is_some_and(|txid| txid > self.current_txid)
    }

    fn has_staged(&self) -> bool {
        !self.staged_pages.is_empty() || self.staged_commit_pages.is_some()
    }

    /// Another process would take the place of these commits, or of the open transaction. A batched `COMMIT` says OK
    /// without a look at the lease.
    fn needs_write_lease(&self) -> bool {
        self.writer_owner.is_some() || self.has_staged() || !self.flushing_pages.is_empty()
    }

    /// Some commit is acknowledged and not in the bucket yet.
    fn has_unflushed(&self) -> bool {
        (self.has_staged() || !self.flushing_pages.is_empty()) && !self.mutant_hooks.catch_up_under_staged
    }

    /// Whether this is still the database with our last commit: `last` is its key, and `tag` tells it from any other file. One that
    /// was made by a push, a clone or a branch has a number for its life. In any other, that commit has to be there, in the
    /// snapshot or as its file. `false`, too, if we don't know its tag.
    fn is_the_same_database(
        s3: &dyn BlockingObjectStore,
        manifest: Option<&SnapshotManifest>,
        life: Option<u64>,
        last: &str,
        tag: Option<u64>,
    ) -> Result<bool, VfsError> {
        let life_now = manifest.and_then(|m| m.life);
        if life.is_some() || life_now.is_some() {
            return Ok(life == life_now);
        }
        let Some(tag) = tag else { return Ok(false) };
        if manifest.is_some_and(|m| Some(m.snapshot_txid) == parse_txid_from_key(last) && m.last_ltx == Some(tag)) {
            return Ok(true);
        }
        match fetch_ltx_header_and_index_store(s3, last) {
            Ok((hdr, _)) => Ok(hdr.tag() == tag),
            Err(VfsError::S3(S3Error::NotFound(_))) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Nobody has it open, and no commit that said OK still waits for its upload. Only work in the background holds it: a look at
    /// the lease, a refresh, a page that is being loaded, a compaction. None of it needs the lease. A handover that is about to write
    /// the lease's file gives it back itself.
    fn is_left_behind(&self) -> bool {
        Arc::strong_count(&self.connections) == 1 && self.unsettled_commits.is_empty() && !self.has_unflushed() && !self.handing_over
    }

    /// Whether the compacted snapshot already contains `txid`. Once its LTX is cleaned up, the key is free
    /// again: S3 would take another upload there, and nobody would ever read it.
    fn snapshot_contains(s3: &dyn BlockingObjectStore, manifest_key: &str, txid: u64) -> Result<bool, VfsError> {
        match s3.get_object(manifest_key) {
            Ok(obj) => Ok(serde_json::from_slice::<SnapshotManifest>(&obj.body)
                .is_ok_and(|m| m.snapshot_txid >= txid)),
            Err(S3Error::NotFound(_)) => Ok(false),
            Err(e) => Err(VfsError::S3(e)),
        }
    }

    /// After an upload to `key`: is it part of the history? Others may have used that txid,
    /// compacted and cleaned up without us, even while we hold the write lease. Then S3 took our upload
    /// under a txid that is in the past, and nobody would ever read it: remove it and fence.
    ///
    /// `pieces`: for a commit in pieces, its own manifest, and the chunks that were uploaded for it.
    ///
    /// `seen`: the manifest of the last look, so that an unchanged one costs no download. `None` with `pieces`.
    fn check_not_behind_compacted_snapshot(
        s3: &dyn BlockingObjectStore,
        manifest_key: &str,
        key: &str,
        tag: u64,
        pieces: Option<(&SnapshotManifest, &[String])>,
        seen: &mut Option<SeenSnapshot>,
    ) -> Result<(), VfsError> {
        let next_txid = parse_txid_from_key(key).unwrap_or(0);
        let whole = match SeenSnapshot::look(seen, s3, manifest_key) {
            Err(VfsError::S3(S3Error::Json(_))) => return Ok(()),
            whole => whole?,
        };
        let Some(snapshot) = seen.as_ref().filter(|snapshot| snapshot.txid >= next_txid) else {
            return Ok(());
        };
        // Somebody compacted right after our upload, and it is in there.
        if snapshot.ends_with(next_txid, tag) || pieces.zip(whole.as_ref()).is_some_and(|((commit, new), m)| m.has_pieces_of(commit, new)) {
            return Ok(());
        }
        // Without proof it has to go, also at the snapshot's own txid, where no cleanup ever frees the key: v0.8.0 takes
        // its own commit for a stray one if somebody compacts right after it, and deletes the file. Ours fits in there.
        // Left there, whoever is at the version before takes it for the real one, and mixes both.
        let _ = s3.delete_object(key);
        Err(VfsError::Fenced)
    }

    fn maybe_auto_compact(&mut self) {
        if self.compact_every_txids == 0 || self.commit_pages == 0 {
            return;
        }
        if self.current_txid.saturating_sub(self.last_compacted_txid) < self.compact_every_txids || !self.growing.lock().may_try() {
            return;
        }
        if self.async_compact {
            // Non-blocking background compaction: snapshot immutable page locations (zero Mutex
            // contention while reading/uploading pages!), then run monotonic CAS + LTX GC off-thread!
            if self
                .compacting_in_flight
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                return;
            }
            let s3 = Arc::clone(&self.s3);
            let s3_bucket = self.s3_bucket.clone();
            let prefix_slash = self.prefix_slash();
            let prefix = self.prefix.clone();
            let page_size = self.page_size;
            let commit_pages = self.commit_pages;
            let txid = self.current_txid;
            let retain_txids = self.retain_txids;
            let retain_duration_secs = self.retain_duration_secs;
            let chunk_pages = self.snapshot_chunk_pages;
            let encryption_key = self.encryption_key.clone();
            let index_snap = self.page_index.clone();
            let object_tags_snap = self.object_tags.clone();
            let disk_cache = self.disk_cache.clone();
            let db_weak = self.self_weak.clone();
            let flag = Arc::clone(&self.compacting_in_flight);
            self.last_compacted_txid = txid;

            enqueue_global_compaction(CompactionJob {
                s3,
                rollup: self.from_env.rollup,
                s3_bucket,
                prefix_slash,
                prefix,
                page_size,
                commit_pages,
                txid,
                retain_txids,
                retain_duration_secs,
                chunk_pages,
                encryption_key,
                index_snap,
                object_tags_snap,
                disk_cache,
                db_weak,
                given_up: Arc::clone(&self.given_up),
                flag,
                hotlist_enabled: self.hotlist_enabled,
                prev_hot_ranges: self.manifest_hot_ranges.clone(),
                prev_structural_pages: self.structural_pages.clone(),
                live_hot_pages: if self.hotlist_enabled {
                    self.cache.hottest_pages(DEFAULT_HOTLIST_MAX_PAGES)
                } else {
                    Vec::new()
                },
            });
            return;
        }

        let compaction = self.compact_and_gc();
        self.growing.lock().after(&self.prefix, &compaction);
        match compaction {
            Ok(rep) => {
                debug!(
                    prefix = %self.prefix,
                    txid = rep.manifest.snapshot_txid,
                    chunks = rep.manifest.chunks.len(),
                    deleted_ltx = rep.deleted_ltx_files,
                    "auto-compaction & LTX GC succeeded"
                );
            }
            Err(e) => {
                warn!(prefix = %self.prefix, error = %e, "auto-compaction warning (non-fatal)");
            }
        }
    }

    /// Incrementally compact ONLY modified 16 MB chunks into immutable snapshot chunk objects
    /// and update `manifest.json` using monotonic fenced CAS (`If-None-Match: *` / `If-Match`).
    /// Peak RAM is bounded to a single 16 MB chunk even for a 9 GB–100 GB database!
    /// Commits that still wait for their upload are not in it.
    /// `replaced` gets the chunks of the manifest that this one has replaced, if it has replaced one.
    fn compact(&mut self, replaced: &mut Option<Vec<SnapshotChunk>>) -> Result<SnapshotManifest, VfsError> {
        let txid = self.current_txid;
        let prefix_slash = self.prefix_slash();
        let live_hot = if self.hotlist_enabled {
            self.cache.hottest_pages(DEFAULT_HOTLIST_MAX_PAGES)
        } else {
            Vec::new()
        };
        let build = |db: &Self| {
            build_chunked_manifest_and_upload(
                db.s3.as_ref(),
                &db.s3_bucket,
                &prefix_slash,
                db.page_size,
                db.commit_pages,
                txid,
                db.snapshot_chunk_pages,
                db.encryption_key.as_ref(),
                &db.page_index,
                &db.object_tags,
                db.disk_cache.as_ref(),
                None,
                db.hotlist_enabled,
                &db.manifest_hot_ranges,
                &db.structural_pages,
                &live_hot,
                CHUNKS_AT_ONCE,
                &Mutex::default(),
                &|| Ok(()),
            )
        };
        let mut built = build(self);
        if matches!(built, Err(VfsError::S3(S3Error::NotFound(_)))) && self.reindex_for_compaction(txid)? {
            built = build(self);
        }
        let (mut manifest, discovered_structural) = built?;
        manifest.wrapped_dek = self.manifest_wrapped_dek.clone();
        if self.hotlist_enabled {
            self.structural_pages = discovered_structural;
            self.manifest_hot_ranges = manifest.hot_page_ranges.clone();
        } else {
            self.manifest_hot_ranges.clear();
        }
        let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
        let mkey = self.manifest_key();

        if self.mutant_hooks.disable_manifest_cas {
            let _ = self.s3.put_object(&mkey, manifest_bytes)?;
            self.last_compacted_txid = self.last_compacted_txid.max(txid);
            self.compactions += 1;
            *replaced = Some(Vec::new());
            if !manifest.chunks.is_empty() && txid > self.page_index.base_snapshot_txid() {
                self.page_index
                    .set_base_chunks_at(manifest.chunk_pages, manifest.chunks.clone(), txid);
                self.page_index.prune_overlay_up_to_txid(txid);
                self.page_index.retain_up_to(self.commit_pages);
            }
            return Ok(manifest);
        }

        // Atomic monotonic CAS update on manifest.json
        for _ in 0..4 {
            match self.s3.get_object(&mkey) {
                Err(S3Error::NotFound(_)) => match self.s3.put_if_none_match(&mkey, manifest_bytes.clone()) {
                    Ok(_) => {
                        self.last_compacted_txid = self.last_compacted_txid.max(txid);
                        self.compactions += 1;
                        *replaced = Some(Vec::new());
                        if !manifest.chunks.is_empty() && txid > self.page_index.base_snapshot_txid()
                        {
                            self.page_index.set_base_chunks_at(
                                manifest.chunk_pages,
                                manifest.chunks.clone(),
                                txid,
                            );
                            self.page_index.prune_overlay_up_to_txid(txid);
                            self.page_index.retain_up_to(self.commit_pages);
                        }
                        info!(
                            prefix = %self.prefix,
                            snapshot_txid = txid,
                            chunks = manifest.chunks.len(),
                            pages = self.commit_pages,
                            "compacted LTX history into chunked snapshot (initial)"
                        );
                        return Ok(manifest);
                    }
                    Err(e) if e.is_refused_for_now() => continue,
                    Err(e) => return Err(VfsError::S3(e)),
                },
                Ok(existing) => {
                    if let Ok(mut cur) = serde_json::from_slice::<SnapshotManifest>(&existing.body)
                        && cur.snapshot_txid >= txid
                    {
                        // A newer or equal snapshot already exists; refuse to regress snapshot_txid.
                        // If it is the exact same txid and our hotlist changed, persist the updated
                        // hot_page_ranges via CAS without rewriting chunks.
                        if cur.snapshot_txid == txid
                            && self.hotlist_enabled
                            && cur.hot_page_ranges != manifest.hot_page_ranges
                        {
                            cur.hot_page_ranges = manifest.hot_page_ranges.clone();
                            let updated_bytes = serde_json::to_vec(&cur).unwrap();
                            match self.s3.put_if_match(&mkey, updated_bytes, &existing.etag) {
                                Ok(_) => {
                                    self.last_compacted_txid =
                                        self.last_compacted_txid.max(cur.snapshot_txid);
                                    return Ok(cur);
                                }
                                Err(e) if e.is_refused_for_now() => continue,
                                Err(e) => return Err(VfsError::S3(e)),
                            }
                        }
                        self.last_compacted_txid = self.last_compacted_txid.max(cur.snapshot_txid);
                        return Ok(cur);
                    }
                    // Preserve live manifest envelope DEK, branch TTL & fork lineage across CAS updates!
                    // Whoever can't read them must not write a manifest without them.
                    let mut cas_manifest = manifest.clone();
                    let prev: SnapshotManifest = serde_json::from_slice(&existing.body)
                        .map_err(|e| VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}"))))?;
                    if manifest.chunks.iter().any(|c| prev.has_replaced(c)) {
                        return Ok(prev); // others have just compacted, and the next one starts from there
                    }
                    if prev.wrapped_dek.is_some() {
                        cas_manifest.wrapped_dek = prev.wrapped_dek.clone();
                    }
                    cas_manifest.keep_from(&prev);
                    let cas_bytes = serde_json::to_vec(&cas_manifest).unwrap();
                    restore_base::keep(self.s3.as_ref(), &mkey, &existing)?;
                    match self.s3.put_if_match(&mkey, cas_bytes, &existing.etag) {
                        Ok(_) => {
                            release_retired_branch_pins(
                                self.s3.as_ref(),
                                &prefix_slash,
                                &prev.parent_prefixes,
                                &cas_manifest.parent_prefixes,
                            );
                            self.manifest_wrapped_dek = cas_manifest.wrapped_dek.clone();
                            self.manifest_dek_persisted = cas_manifest.wrapped_dek.is_some();
                            self.last_compacted_txid = self.last_compacted_txid.max(txid);
                            self.compactions += 1;
                            *replaced = Some(prev.chunks);
                            if !cas_manifest.chunks.is_empty()
                                && txid > self.page_index.base_snapshot_txid()
                            {
                                self.page_index.set_base_chunks_at(
                                    cas_manifest.chunk_pages,
                                    cas_manifest.chunks.clone(),
                                    txid,
                                );
                                self.page_index.prune_overlay_up_to_txid(txid);
                                self.page_index.retain_up_to(self.commit_pages);
                            }
                            info!(
                                prefix = %self.prefix,
                                snapshot_txid = txid,
                                chunks = cas_manifest.chunks.len(),
                                pages = self.commit_pages,
                                "compacted LTX history into chunked snapshot (CAS)"
                            );
                            return Ok(cas_manifest);
                        }
                        Err(e) if e.is_refused_for_now() => continue,
                        Err(e) => {
                            // Ambiguous 503 recovery: if our CAS PUT actually landed in S3 before
                            // the 503 response, release any newly retired parent branch pins!
                            if let Ok(prev) = serde_json::from_slice::<SnapshotManifest>(&existing.body)
                                && !prev.parent_prefixes.is_empty()
                            {
                                for _ in 0..4 {
                                    if let Ok(live) = self.s3.get_object(&mkey) {
                                        if let Ok(cur) =
                                            serde_json::from_slice::<SnapshotManifest>(&live.body)
                                        {
                                            release_retired_branch_pins(
                                                self.s3.as_ref(),
                                                &prefix_slash,
                                                &prev.parent_prefixes,
                                                &cur.parent_prefixes,
                                            );
                                        }
                                        break;
                                    }
                                }
                            }
                            return Err(VfsError::S3(e));
                        }
                    }
                }
                Err(e) => return Err(VfsError::S3(e)),
            }
        }
        Err(VfsError::Fenced)
    }

    /// Compact dirty chunks AND garbage-collect superseded LTX & unreferenced old snapshot
    /// chunk files outside the `retain_txids` / `retain_duration_secs` PITR retention window,
    /// while rolling up older retained LTX history into immutable L1/L2 frames.
    fn compact_and_gc(&mut self) -> Result<CompactGcReport, VfsError> {
        let mut replaced = None;
        let manifest = self.compact(&mut replaced)?;
        let snap_txid = manifest.snapshot_txid;
        let cutoff = if self.mutant_hooks.gc_deletes_uncompacted_ltx {
            snap_txid.saturating_add(10)
        } else {
            // Always retain at least the snapshot's own txid watermark in `ltx/` so remote
            // `ListObjectsV2(start_after)` catch-up calls can never see an empty tail after GC.
            snap_txid.saturating_sub(self.retain_txids.max(1))
        };

        let mut rollup_cfg = self.from_env.rollup;
        rollup_cfg.skip_branch_pin_protection = self.mutant_hooks.disable_branch_pin_protection;
        let gc = gc_and_rollup_ltx_history_with_config(
            &self.s3,
            &self.ltx_prefix(),
            &self.snapshots_prefix(),
            &manifest,
            replaced.as_deref(),
            cutoff,
            self.retain_duration_secs,
            self.encryption_key.as_ref(),
            true,
            self.mutant_hooks.gc_deletes_live_unchanged_chunk,
            rollup_cfg,
        )?;

        // Not if others were faster and it is a newer version: the pages in our memory are still of ours. If a page is gone, we
        // load the newer one.
        if (gc.deleted_ltx_files > 0 || gc.rolled_up_ltx_files > 0)
            && !manifest.chunks.is_empty()
            && snap_txid == self.current_txid
            && snap_txid > self.page_index.base_snapshot_txid()
        {
            let cp = if manifest.chunk_pages > 0 {
                manifest.chunk_pages
            } else {
                self.snapshot_chunk_pages
            };
            if replaced.is_none() {
                self.page_index.is_unproven(); // somebody else's snapshot
            }
            self.page_index
                .set_base_chunks_at(cp, manifest.chunks.clone(), snap_txid);
            self.page_index.prune_overlay_up_to_txid(snap_txid);
            self.page_index.retain_up_to(self.commit_pages);
        }

        self.gc_deleted_files +=
            gc.deleted_ltx_files + gc.deleted_snapshot_files + gc.rolled_up_ltx_files;
        Ok(CompactGcReport {
            manifest,
            deleted_ltx_files: gc.deleted_ltx_files,
            deleted_snapshot_files: gc.deleted_snapshot_files,
            rolled_up_ltx_files: gc.rolled_up_ltx_files,
            cannot_delete: gc.cannot_delete,
        })
    }
}

fn l2_scoped_key(bucket: &str, key: &str, file: Option<FileId>, tags: &HashMap<Arc<str>, u64>) -> String {
    // A commit's file. Not with `#`: up to v0.8.1, a page of another file under the same name could get in there, and a
    // persistent cache survives an update. Chunks are not affected, so theirs stay valid.
    if let Some(file) = file {
        return format!("{bucket}:{key}@{:016x}", file.tag());
    }
    match (bucket.is_empty(), tags.get(key)) {
        (true, Some(&tag)) => format!("{key}#{tag:016x}"),
        (true, None) => key.to_string(),
        (false, Some(&tag)) => format!("{bucket}:{key}#{tag:016x}"),
        (false, None) => format!("{bucket}:{key}"),
    }
}

/// The pages of a database that are on their way into the disk cache. One thread at a time writes them, and ends when there are no more.
#[derive(Default)]
struct ToDisk {
    files: VecDeque<(Vec<ForDiskCache>, crate::disk_cache::Room, std::sync::mpsc::Sender<()>)>,
    has_a_thread: bool,
}

/// Pages of a commit that is saved. They are copies, for a write without the database in hand: on a slow disk, that can take seconds, and the write lease couldn't be renewed
/// meanwhile.
struct ForDiskCache {
    l2: Arc<DiskPageCache>,
    queue: Arc<Mutex<ToDisk>>,
    name: String,
    key: Option<EncryptionKey>,
    pages: Vec<(u64, Vec<u8>)>,
}

impl ForDiskCache {
    /// Waits until it's done, unless the disk hangs. Commits that have said OK would wait for their upload then, only in memory, and all of them would be lost if the
    /// server is killed.
    fn write(self) {
        let (l2, began, mut files) = (Arc::clone(&self.l2), Instant::now(), vec![self]);
        let left = || crate::disk_cache::HANGS.saturating_sub(began.elapsed());
        let is_done = loop {
            files = match Self::hand_over(files) {
                Ok(is_done) => break is_done,
                Err(files) if !left().is_zero() && !l2.hangs() => files,
                Err(_) => return,
            };
            std::thread::sleep(Duration::from_millis(5));
        };
        if let Some(is_done) = is_done {
            let _ = is_done.recv_timeout(left());
        }
    }

    /// If others are before them, there is nothing to wait for. An open read can need each of these pages, once its file is gone from the bucket. So they only come back
    /// if the disk is so far behind that they would fill the memory.
    fn hand_over(files: Vec<Self>) -> Result<Option<std::sync::mpsc::Receiver<()>>, Vec<Self>> {
        let Some((l2, queue)) = files.first().map(|file| (Arc::clone(&file.l2), Arc::clone(&file.queue))) else { return Ok(None) };
        let bytes = files.iter().flat_map(|file| &file.pages).map(|(_, page)| page.len()).sum();
        let mut waiting = queue.lock();
        let Some(room) = l2.makes_room(bytes, waiting.has_a_thread) else { return Err(files) };
        let (tells, is_done) = std::sync::mpsc::channel();
        if waiting.has_a_thread {
            waiting.files.push_back((files, room, tells));
            return Ok(None);
        }
        let its_queue = Arc::clone(&queue);
        let writes = move || {
            let mut next = Some((files, room, tells));
            while let Some((files, room, _tells)) = next {
                // Whatever happens, the thread goes on with those who wait behind them.
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    for file in &files {
                        file.l2.insert_batch_with_key(&file.name, file.key.as_ref(), file.pages.iter().map(|(start, page)| (*start, page.as_slice())));
                    }
                }));
                drop((files, room)); // before `_tells`, so whoever has waited doesn't meet the cache in here any more
                let mut waiting = its_queue.lock();
                next = waiting.files.pop_front();
                waiting.has_a_thread = next.is_some();
            }
        };
        waiting.has_a_thread = std::thread::Builder::new().spawn(writes).is_ok();
        Ok(waiting.has_a_thread.then_some(is_done))
    }
}

struct ColdPageFetchPlan {
    s3: Arc<dyn BlockingObjectStore>,
    loc: PageLocation,
    loc_l2_key: String,
    batch: Vec<(u32, u64)>,
    batch_start: u64,
    batch_end: u64,
    slot_len: usize,
    page_size: usize,
    encryption_key: Option<EncryptionKey>,
    allow_plaintext_read: bool,
    disk_cache: Option<Arc<DiskPageCache>>,
    /// The disk cache has it. If it's gone meanwhile, it comes from the bucket.
    is_on_disk: bool,
}

enum Fetched {
    FromBucket(bytes::Bytes),
    /// The one page, as SQLite wants it.
    FromDisk(Vec<u8>),
}

impl ColdPageFetchPlan {
    fn fetch(&self) -> Result<Fetched, S3Error> {
        if self.is_on_disk
            && let Some(ref l2) = self.disk_cache
            && let Some(page) = l2.get_with_key(&self.loc_l2_key, self.loc.start, self.encryption_key.as_ref())
        {
            return Ok(Fetched::FromDisk(page));
        }
        read_file(self.s3.as_ref(), &self.loc.key, self.batch_start, self.batch_end, self.loc.file).map(Fetched::FromBucket)
    }
}

enum PageLookup {
    Hit(Vec<u8>),
    Fetch(Box<ColdPageFetchPlan>),
    Err(VfsError),
}

enum KeyTrouble<'a> {
    NoKey,
    /// A key is set, and this file isn't encrypted.
    NotEncrypted(&'a str),
    /// A page of this file can't be decrypted.
    Page(&'a str),
    /// The database's own key in `manifest.json` can't.
    OwnKey,
}

/// SQLite only says `disk I/O error` then, and people look for a broken disk. So stderr says once per database and process that it's the
/// key, and `last_vfs_error` every time. Only if that is certain: the checksum of a file covers the encrypted bytes. If that is wrong, the
/// file is damaged, and it may be the right key. The own key in `manifest.json` has no checksum, so there the line leaves it open.
#[cold]
fn say_that_it_is_the_key(s3: &dyn BlockingObjectStore, db: &str, why: KeyTrouble<'_>, error: &mut String) {
    /// For each database: the last trouble with the line about it, and the files that were checked and are damaged.
    type Said = HashMap<String, (Option<(&'static str, String)>, Vec<String>)>;
    static SAID: PerProcess<Mutex<Said>> = PerProcess::new();
    /// The check reads a whole file, and an app asks again and again.
    const CHECKS: usize = 4;
    const RIGHT_KEY: &str = "Set LITEBUCKET_ENCRYPTION_KEY to the key that it was made with, and tenant_key_id, if each customer has a key";
    let db = db.trim_matches('/');
    let what = match why {
        KeyTrouble::NoKey => "no key",
        KeyTrouble::NotEncrypted(_) => "not encrypted",
        KeyTrouble::Page(_) => "another key",
        KeyTrouble::OwnKey => "own key",
    };
    let mut said = SAID.get_or_init(Mutex::default).lock();
    let (before, damaged) = said.entry(db.to_string()).or_default();
    // One file that is whole and has another key is enough for all others.
    if let KeyTrouble::Page(file) = why
        && before.as_ref().is_none_or(|(then, _)| *then != what)
    {
        if damaged.len() >= CHECKS || damaged.iter().any(|name| name == file) {
            return;
        }
        damaged.push(file.to_string());
        drop(said);
        if !s3.get_object(file).is_ok_and(|file| verify_full_ltx(&file.body).is_ok()) {
            return;
        }
        said = SAID.get_or_init(Mutex::default).lock();
        said.entry(db.to_string()).or_default().1.retain(|name| name != file);
    }
    let before = &mut said.entry(db.to_string()).or_default().0;
    let first = before.is_none();
    let line = match before {
        Some((then, line)) if *then == what => line.clone(),
        _ => {
            let why = match why {
                KeyTrouble::NoKey => format!("it is encrypted, and no key is set here. {RIGHT_KEY}"),
                KeyTrouble::NotEncrypted(file) => format!(
                    "a key is set here, and {file} isn't encrypted. Either this database was made without LITEBUCKET_ENCRYPTION_KEY, or \
                     somebody has written to it without that"
                ),
                KeyTrouble::Page(file) => format!(
                    "{file} is encrypted with another key than the one that is set here, and it isn't damaged. {RIGHT_KEY}. While the key \
                     is being changed, every process needs both, the second one as LITEBUCKET_PREVIOUS_ENCRYPTION_KEY"
                ),
                KeyTrouble::OwnKey => {
                    format!("the key that is set here doesn't open this database's own key, or its manifest.json is damaged. {RIGHT_KEY}")
                }
            };
            let line = format!("'{db}' can't be read: {why}.");
            *before = Some((what, line.clone()));
            line
        }
    };
    drop(said);
    if first {
        say_soon(&format!("{line} SQLite only says \"disk I/O error\", \"interrupted\" or \"unable to open database file\" about this."));
    }
    *error = format!("{line} ({error})");
}

/// Somebody writes without a key. If encryption was asked for, that isn't what they want, and nothing else says so. It goes on all the
/// same: what starts today has to go on starting. An app can encrypt what is there, and a replicator needs a new name for that. `empty`: see
/// [`key_is_empty`].
pub(crate) fn say_that_it_is_in_clear_text(bucket: &str, db: &str, tenant: Option<&str>, envelope: bool, empty: bool, app: bool) {
    let asked = match (tenant, envelope) {
        (Some(_), _) => "tenant_key_id is set, but LITEBUCKET_ENCRYPTION_KEY ",
        (None, true) => "LITEBUCKET_ENCRYPTION_ENVELOPE is set, but LITEBUCKET_ENCRYPTION_KEY ",
        (None, false) if empty => "LITEBUCKET_ENCRYPTION_KEY ",
        (None, false) => return,
    };
    let (db, is) = (db.trim_matches('/'), if empty { "is empty" } else { "isn't" });
    let way_out = if app {
        let id = tenant.map(|id| format!(" --tenant-key-id {}", crate::ops::in_quotes(id))).unwrap_or_default();
        format!(
            "stop the app, set LITEBUCKET_ENCRYPTION_KEY, run `litebucket rekey --prefix {}{id}`, and start the app again. With the key \
             alone, it can't read what is there already. Older states stay in clear text until they are cleaned up",
            crate::ops::in_quotes(db)
        )
    } else {
        "set LITEBUCKET_ENCRYPTION_KEY, and start the replicator under a new name. This backup stays in clear text until you delete it".into()
    };
    say_line_once(bucket, &format!("'{db}' is written to the bucket in clear text: {asked}{is}. To encrypt it, {way_out}."));
}

fn decode_cold_page_batch(
    plan: &ColdPageFetchPlan,
    fetched: Fetched,
) -> Result<Vec<(u32, u64, Vec<u8>)>, VfsError> {
    let bytes = match fetched {
        Fetched::FromBucket(bytes) => bytes,
        Fetched::FromDisk(page) => return Ok(vec![(plan.batch[0].0, plan.loc.start, page)]),
    };
    let mut out = Vec::with_capacity(plan.batch.len());
    for &(b_pgno, b_start) in &plan.batch {
        let off = b_start.saturating_sub(plan.batch_start) as usize;
        let end_off = (off + plan.slot_len).min(bytes.len());
        let raw_slice = if off < bytes.len() {
            &bytes[off..end_off]
        } else {
            &[]
        };
        let mut page = decode_stored_page(
            raw_slice,
            plan.page_size,
            &plan.loc,
            b_pgno,
            plan.encryption_key.as_ref(),
            plan.allow_plaintext_read,
        );
        if let Err(VfsError::Ltx(LtxError::Crypto(e))) = &mut page {
            let file: &str = &plan.loc.key;
            let why = match &plan.encryption_key {
                _ if !plan.loc.encrypted => KeyTrouble::NotEncrypted(file),
                None => KeyTrouble::NoKey,
                Some(_) => KeyTrouble::Page(file),
            };
            say_that_it_is_the_key(plan.s3.as_ref(), crate::ops::database_of(file).unwrap_or(file), why, e);
        }
        out.push((b_pgno, b_start, page?));
    }
    if let Some(ref l2) = plan.disk_cache {
        l2.insert_batch_with_key(
            &plan.loc_l2_key,
            plan.encryption_key.as_ref(),
            out.iter().map(|(_, start, page)| (*start, page.as_slice())),
        );
    }
    Ok(out)
}

fn decode_stored_page(
    raw: &[u8],
    page_size: usize,
    loc: &PageLocation,
    pgno: u32,
    encryption_key: Option<&EncryptionKey>,
    allow_plaintext_read: bool,
) -> Result<Vec<u8>, VfsError> {
    if loc.encrypted {
        let key = encryption_key.ok_or_else(|| {
            VfsError::Ltx(LtxError::Crypto(
                "encrypted LTX database requires LITEBUCKET_ENCRYPTION_KEY".into(),
            ))
        })?;
        let plain = key
            .decrypt_page(
                loc.min_txid,
                loc.txid,
                pgno,
                page_size as u32,
                loc.is_snapshot,
                raw,
            )
            .map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
        Ok(plain)
    } else if encryption_key.is_some() && !allow_plaintext_read {
        Err(VfsError::Ltx(LtxError::Crypto(format!(
            "refusing to read unencrypted page (txid={}, pgno={pgno}) while LITEBUCKET_ENCRYPTION_KEY is configured — possible encryption downgrade",
            loc.txid
        ))))
    } else {
        if raw.len() != page_size {
            return Err(VfsError::Ltx(LtxError::BadPageSize {
                pgno,
                len: raw.len(),
                page_size: page_size as u32,
            }));
        }
        Ok(raw.to_vec())
    }
}

pub(crate) fn parse_txid_from_key_pub(key: &str) -> Option<u64> {
    parse_txid_from_key(key)
}

fn parse_txid_from_key(key: &str) -> Option<u64> {
    let fname = key.rsplit('/').next()?;
    let stem = fname
        .strip_suffix(".ltx")
        .or_else(|| fname.strip_suffix(".lbp"))?;
    // Supports:
    // - `000000000000002a.ltx`
    // - `c00000000-000000000000002a.ltx`
    // - `c00000000-000000000000002a-<uniq12>.ltx`
    // - `c00000000-r4096-000000000000002a-<uniq12>.ltx`
    // Not the names that `promote` gives, see `txid_in_name`. It takes their random part for a txid, so a compaction
    // never deletes such a chunk. That has to stay as long as v0.8.0 may be running next to us: it doesn't notice that
    // others have replaced the chunk, and would publish it again.
    if !stem.contains('-') {
        return u64::from_str_radix(stem, 16).ok();
    }
    let parts: Vec<&str> = stem.split('-').collect();
    // Match the 16-hex-char txid token (distinct from chunk index `c...`, rechunk tag `r...`,
    // rollup tags `l1`/`l2`, and 12-hex-char random uniqueness suffixes).
    for &part in &parts {
        if part.len() == 16 && part.bytes().all(|b| b.is_ascii_hexdigit())
            && let Ok(tx) = u64::from_str_radix(part, 16) {
                return Some(tx);
            }
    }
    // Fallback for any legacy shorter hex txid without suffix
    let hex_part = parts.last()?;
    u64::from_str_radix(hex_part, 16).ok()
}

/// The txid in the name of a snapshot chunk, also in `chunk-000000-tx000000000000002a-<uniq8>.ltx` from `promote`.
pub(crate) fn txid_in_name(key: &str) -> Option<u64> {
    let parts = key.rsplit('/').next()?.split(['-', '.']);
    let mut digits = parts.map(|part| part.strip_prefix("tx").unwrap_or(part));
    let txid = digits.find(|part| part.len() == 16 && part.bytes().all(|b| b.is_ascii_hexdigit()))?;
    u64::from_str_radix(txid, 16).ok()
}

const DEFAULT_L1_ROLLUP_WINDOW: usize = 64;
const DEFAULT_L1_BUCKET_SECS: i64 = 300;
const DEFAULT_L1_MIN_AGE_SECS: i64 = 300;
const DEFAULT_L2_ROLLUP_WINDOW: usize = 16;
const DEFAULT_L2_BUCKET_SECS: i64 = 3_600;
const DEFAULT_L2_MIN_AGE_SECS: i64 = 3_600;
const MAX_ROLLUP_MERGED_BYTES: usize = 16 * 1024 * 1024;
/// Maximum combined raw S3 object bytes held in memory at once while fetching rollup inputs.
/// Limits rollup memory by byte size instead of frame count so 64 large incremental uploads
/// cannot spike process RSS. (If a single valid incremental frame exceeds this cap, it is loaded
/// alone as a 1-frame batch rather than skipped.)
const MAX_ROLLUP_FETCH_BATCH_BYTES: usize = 16 * 1024 * 1024;
/// Cap on combined bytes of tiny (`<= INLINE_LTX_MAX_BYTES`, 128 KiB) LTX objects fetched inline
/// during header inspection so normal small L0 rollups cost 1 S3 GET per file (0 extra Range GETs)
/// while total prefetched memory stays strictly bounded (`<= 4 MiB`). Any object larger than
/// `INLINE_LTX_MAX_BYTES`, of unknown size `0`, or beyond this cap is inspected strictly via
/// 64-byte Range GET.
const MAX_ROLLUP_INLINE_PREFETCH_BYTES: u64 = 4 * 1024 * 1024;
const MAX_ROLLUP_WINDOWS_PER_PASS: usize = 4;
const MAX_ROLLUP_WINDOWS_PER_PASS_BUCKETED: usize = 32;
const MAX_ROLLUP_PASS_BUDGET_SECS: u64 = 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LtxLevel {
    L0,
    L1,
    L2,
}

fn ltx_level_from_key(key: &str) -> LtxLevel {
    let fname = key.rsplit('/').next().unwrap_or(key);
    if fname.contains("-l2-") {
        LtxLevel::L2
    } else if fname.contains("-l1-") {
        LtxLevel::L1
    } else {
        LtxLevel::L0
    }
}

fn ltx_rollup_key(ltx_prefix: &str, level: LtxLevel, max_txid: u64) -> String {
    match level {
        LtxLevel::L1 => format!("{ltx_prefix}{max_txid:016x}-l1-{max_txid:016x}.ltx"),
        LtxLevel::L2 => format!("{ltx_prefix}{max_txid:016x}-l2-{max_txid:016x}.ltx"),
        LtxLevel::L0 => format!("{ltx_prefix}{max_txid:016x}.ltx"),
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum FrameState {
    Real,
    /// Inside a merged frame, so no point in time of its own any more. Merging deletes such uploads. One that
    /// is still there is a commit that a cleanup has not deleted, or the upload of a commit that failed.
    /// Nothing tells those apart for sure, so neither is ever used.
    Covered,
    /// A merged frame that an older release has merged the upload of a failed commit into.
    Damaged,
}

/// Tells what doesn't belong in a history. `frames`: keys and headers.
///
/// Merged frames of two cleanups can overlap, and that does no harm. Only the hourly merge ever took the
/// upload of a failed commit, as its last one, so it ends where the frame that has the real one begins.
pub(crate) fn frame_states(frames: &[(&str, LtxHeader)]) -> Vec<FrameState> {
    let mut order: Vec<usize> = (0..frames.len()).filter(|&i| !frames[i].1.is_snapshot()).collect();
    order.sort_by_key(|&i| (frames[i].1.max_txid, std::cmp::Reverse(frames[i].1.min_txid)));
    let mut states = vec![FrameState::Real; frames.len()];
    let mut merged_from = u64::MAX;
    for i in order.into_iter().rev() {
        let (key, hdr) = frames[i];
        if hdr.min_txid >= merged_from {
            states[i] = FrameState::Covered;
        } else if hdr.min_txid < hdr.max_txid {
            if hdr.max_txid == merged_from && ltx_level_from_key(key) == LtxLevel::L2 {
                states[i] = FrameState::Damaged;
            }
            merged_from = hdr.min_txid;
        }
    }
    states
}

#[derive(Debug, Clone, Copy)]
struct RollupConfig {
    l1_window: usize,
    l1_bucket_secs: i64,
    l1_min_age_secs: i64,
    l2_window: usize,
    l2_bucket_secs: i64,
    l2_min_age_secs: i64,
    skip_branch_pin_protection: bool,
    /// The new snapshot is another database. Nothing from before it may stay.
    another_database: bool,
}

/// What uploads and cleanups need of the environment. They run in threads of ours, so it's read when the app opens the database: if the app
/// changes its environment while another thread reads it, `getenv` reads memory that is gone, and the process crashes.
#[derive(Debug, Clone, Copy)]
struct FromEnv {
    rollup: RollupConfig,
    key_is_empty: bool,
}

impl FromEnv {
    fn read() -> Self {
        commit_put_timeout(0); // this one is kept for the whole process
        Self { rollup: rollup_settings(), key_is_empty: key_is_empty() }
    }
}

/// Encryption was asked for, but the variable has no key in it.
pub(crate) fn key_is_empty() -> bool {
    env_is_empty("LITEBUCKET_ENCRYPTION_KEY")
}

fn rollup_settings() -> RollupConfig {
    let parse_window = |name, default| {
        env_parse::<usize>(name)
            .map(|v| if v == 0 { 0 } else { v.max(2) })
            .unwrap_or(default)
    };
    let parse_non_neg = |name, default| env_parse::<i64>(name).map(|v| v.max(0)).unwrap_or(default);
    RollupConfig {
        l1_window: parse_window("LITEBUCKET_L1_ROLLUP_WINDOW", DEFAULT_L1_ROLLUP_WINDOW),
        l1_bucket_secs: parse_non_neg("LITEBUCKET_L1_BUCKET_SECS", DEFAULT_L1_BUCKET_SECS),
        l1_min_age_secs: parse_non_neg("LITEBUCKET_L1_MIN_AGE_SECS", DEFAULT_L1_MIN_AGE_SECS),
        l2_window: parse_window("LITEBUCKET_L2_ROLLUP_WINDOW", DEFAULT_L2_ROLLUP_WINDOW),
        l2_bucket_secs: parse_non_neg("LITEBUCKET_L2_BUCKET_SECS", DEFAULT_L2_BUCKET_SECS),
        l2_min_age_secs: parse_non_neg("LITEBUCKET_L2_MIN_AGE_SECS", DEFAULT_L2_MIN_AGE_SECS),
        skip_branch_pin_protection: false,
        another_database: false,
    }
}

#[derive(Debug, Clone, Default)]
struct GcRollupStats {
    deleted_ltx_files: u64,
    deleted_snapshot_files: u64,
    rolled_up_ltx_files: u64,
    cannot_delete: Option<String>,
}

fn fetch_full_objects_batch(
    s3: &Arc<dyn BlockingObjectStore>,
    keys: &[String],
) -> Result<Vec<litebucket_cas::ObjectData>, VfsError> {
    if keys.len() <= 1 || !s3.supports_parallel_io() {
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            out.push(s3.get_object(k)?);
        }
        return Ok(out);
    }
    let workers = keys.len().min(8);
    let next_idx = AtomicUsize::new(0);
    let slots: Vec<Mutex<Option<Result<litebucket_cas::ObjectData, VfsError>>>> =
        (0..keys.len()).map(|_| Mutex::new(None)).collect();
    std::thread::scope(|scope| {
        for _ in 0..workers {
            let s3 = Arc::clone(s3);
            let next_idx = &next_idx;
            let slots = &slots;
            beside(scope, move || loop {
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= keys.len() {
                    break;
                }
                let res = s3.get_object(&keys[i]).map_err(VfsError::S3);
                *slots[i].lock() = Some(res);
            });
        }
    });
    let mut out = Vec::with_capacity(keys.len());
    for slot in slots {
        out.push(slot.into_inner().expect("batch get result")?);
    }
    Ok(out)
}

enum RollupStepResult {
    Merged {
        consumed: usize,
        rollup_entry: (u64, LtxLevel, String),
    },
    SkipPast(usize),
}

fn fetch_ltx_header_only_store(
    s3: &dyn BlockingObjectStore,
    key: &str,
) -> Result<LtxHeader, VfsError> {
    let bytes = s3.get_range(key, 0, (LTX_HEADER_SIZE - 1) as u64)?;
    Ok(LtxHeader::decode(&bytes)?)
}

/// Populate `header_cache` for every missing key in `keys`, returning any tiny inline bodies
/// (`0 < size <= INLINE_LTX_MAX_BYTES`, total `<= MAX_ROLLUP_INLINE_PREFETCH_BYTES`) already
/// fetched in 1 GET so normal small L0 rollups never pay a second S3 GET or extra Range GETs.
///
/// Any object `> INLINE_LTX_MAX_BYTES` (128 KiB), of unknown size (`0`), or beyond the inline
/// prefetch budget is read via a 64-byte Range GET ONLY — never downloading full snapshot or
/// large-frame bodies up front.
///
/// Transient S3 read errors return `Err` so callers preserve the whole batch untouched (never
/// treating a transient 503 as a group boundary that prematurely closes an open bucket). Corrupt
/// header bytes after a successful S3 read are omitted from `header_cache` so callers skip only
/// that frame, matching baseline behavior.
fn prefetch_rollup_headers(
    s3: &Arc<dyn BlockingObjectStore>,
    keys: &[String],
    header_cache: &mut HashMap<String, LtxHeader>,
    listing: &Listing,
) -> Result<HashMap<String, litebucket_cas::ObjectData>, VfsError> {
    let mut plan: Vec<(&str, bool)> = Vec::new();
    let mut inline_budget: u64 = 0;
    for k in keys {
        if header_cache.contains_key(k.as_str()) {
            continue;
        }
        let sz = listing.size(k).unwrap_or(0);
        let use_inline = sz > 0
            && sz <= INLINE_LTX_MAX_BYTES
            && inline_budget.saturating_add(sz) <= MAX_ROLLUP_INLINE_PREFETCH_BYTES;
        if use_inline {
            inline_budget = inline_budget.saturating_add(sz);
        }
        plan.push((k.as_str(), use_inline));
    }
    if plan.is_empty() {
        return Ok(HashMap::new());
    }

    let fetch_one = |store: &dyn BlockingObjectStore,
                     key: &str,
                     use_inline: bool|
     -> Result<Option<(LtxHeader, Option<litebucket_cas::ObjectData>)>, VfsError> {
        if use_inline {
            let obj = store.get_object(key)?;
            let Ok(hdr) = LtxHeader::decode(&obj.body) else {
                return Ok(None);
            };
            let keep_body = (!hdr.is_snapshot() && !hdr.is_chunk_commit()).then_some(obj);
            Ok(Some((hdr, keep_body)))
        } else {
            let bytes = store.get_range(key, 0, (LTX_HEADER_SIZE - 1) as u64)?;
            let Ok(hdr) = LtxHeader::decode(&bytes) else {
                return Ok(None);
            };
            Ok(Some((hdr, None)))
        }
    };

    let mut inline_bodies: HashMap<String, litebucket_cas::ObjectData> = HashMap::new();
    if plan.len() == 1 || !s3.supports_parallel_io() {
        for (k, use_inline) in plan {
            if let Some((hdr, body)) = fetch_one(s3.as_ref(), k, use_inline)? {
                header_cache.insert(k.to_string(), hdr);
                if let Some(b) = body {
                    inline_bodies.insert(k.to_string(), b);
                }
            }
        }
        return Ok(inline_bodies);
    }

    type PrefetchRes = Result<Option<(LtxHeader, Option<litebucket_cas::ObjectData>)>, VfsError>;
    let workers = plan.len().min(8);
    let next_idx = AtomicUsize::new(0);
    let slots: Vec<Mutex<Option<PrefetchRes>>> =
        (0..plan.len()).map(|_| Mutex::new(None)).collect();
    std::thread::scope(|scope| {
        for _ in 0..workers {
            let s3 = Arc::clone(s3);
            let next_idx = &next_idx;
            let slots = &slots;
            let plan = &plan;
            beside(scope, move || loop {
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= plan.len() {
                    break;
                }
                let (k, use_inline) = plan[i];
                let res = fetch_one(s3.as_ref(), k, use_inline);
                *slots[i].lock() = Some(res);
            });
        }
    });
    for ((k, _), slot) in plan.into_iter().zip(slots) {
        if let Some((hdr, body)) = slot.into_inner().expect("prefetch header result")? {
            header_cache.insert(k.to_string(), hdr);
            if let Some(b) = body {
                inline_bodies.insert(k.to_string(), b);
            }
        }
    }
    Ok(inline_bodies)
}

/// Load a micro-batch of full LTX object bodies, reusing any tiny bodies already prefetched in
/// `inline_bodies` and downloading only missing keys via `fetch_full_objects_batch`.
fn fetch_rollup_micro_batch(
    s3: &Arc<dyn BlockingObjectStore>,
    ltx_prefix: &str,
    batch_keys: &[String],
    inline_bodies: &mut HashMap<String, litebucket_cas::ObjectData>,
    listing: &Listing,
) -> Result<Vec<bytes::Bytes>, VfsError> {
    let mut out: Vec<Option<litebucket_cas::ObjectData>> = Vec::with_capacity(batch_keys.len());
    let mut missing_positions: Vec<usize> = Vec::new();
    let mut missing_keys: Vec<String> = Vec::new();
    for (idx, k) in batch_keys.iter().enumerate() {
        if let Some(body) = inline_bodies.remove(k.as_str()) {
            out.push(Some(body));
        } else {
            out.push(None);
            missing_positions.push(idx);
            missing_keys.push(k.clone());
        }
    }
    if !missing_keys.is_empty() {
        let fetched = fetch_full_objects_batch(s3, &missing_keys)?;
        for (pos, obj) in missing_positions.into_iter().zip(fetched) {
            out[pos] = Some(obj);
        }
    }
    let out: Vec<_> = out.into_iter().map(|obj| obj.expect("micro-batch body populated")).collect();
    let read: Vec<_> = batch_keys.iter().zip(&out).map(|(key, obj)| (key.as_str(), obj.etag.as_str())).collect();
    listing.check(s3.as_ref(), ltx_prefix, &read)?;
    Ok(out.into_iter().map(|obj| obj.body).collect())
}

fn estimated_ltx_object_bytes(
    key: &str,
    hdr: &LtxHeader,
    listing: &Listing,
) -> usize {
    let stored_slot = (hdr.page_size as usize)
        .saturating_add(if hdr.is_encrypted() { AES_GCM_OVERHEAD } else { 0 })
        .saturating_add(4);
    let from_hdr = LTX_HEADER_SIZE
        .saturating_add((hdr.page_count as usize).saturating_mul(stored_slot));
    let from_list = listing
        .size(key)
        .and_then(|s| usize::try_from(s).ok())
        .unwrap_or(0);
    from_list.max(from_hdr)
}

#[allow(clippy::too_many_arguments)]
fn merge_and_write_rollup_window(
    s3: &Arc<dyn BlockingObjectStore>,
    ltx_prefix: &str,
    target_level: LtxLevel,
    entries: &[(u64, LtxLevel, String)],
    encryption_key: Option<&EncryptionKey>,
    header_cache: &mut HashMap<String, LtxHeader>,
    listing: &mut Listing,
    fail_on_delete_err: bool,
    max_bucket_ms: i64,
) -> Result<RollupStepResult, VfsError> {
    if entries.len() < 2 {
        return Ok(RollupStepResult::SkipPast(entries.len()));
    }
    let keys: Vec<String> = entries.iter().map(|(_, _, k)| k.clone()).collect();
    let mut inline_bodies = match prefetch_rollup_headers(s3, &keys, header_cache, listing) {
        Ok(b) => b,
        Err(_) => return Ok(RollupStepResult::SkipPast(entries.len())),
    };

    // Decide strictly from 64-byte headers which prefix is eligible to merge BEFORE downloading
    // any full object body (so snapshots, chunk-commits, or mismatched frames never get fetched).
    let mut header_ok: Vec<LtxHeader> = Vec::with_capacity(entries.len());
    let mut expected_page_size: Option<u32> = None;
    let mut expected_encrypted: Option<bool> = None;
    for (idx, &(entry_txid, _, ref key)) in entries.iter().enumerate() {
        let Some(&hdr) = header_cache.get(key.as_str()) else {
            return Ok(RollupStepResult::SkipPast(idx + 1));
        };
        if hdr.is_chunk_commit() || hdr.is_snapshot() {
            return Ok(RollupStepResult::SkipPast(idx + 1));
        }
        if hdr.max_txid != entry_txid || hdr.min_txid > hdr.max_txid {
            return Ok(RollupStepResult::SkipPast(idx + 1));
        }
        if target_level == LtxLevel::L1 && hdr.min_txid != hdr.max_txid {
            return Ok(RollupStepResult::SkipPast(idx + 1));
        }
        if hdr.is_encrypted() && encryption_key.is_none() {
            return Ok(RollupStepResult::SkipPast(idx + 1));
        }
        if !hdr.is_encrypted() && encryption_key.is_some() {
            // Fail closed: never roll up plaintext frames into an encrypted database!
            return Ok(RollupStepResult::SkipPast(idx + 1));
        }
        if let Some(ps) = expected_page_size {
            if hdr.page_size != ps || Some(hdr.is_encrypted()) != expected_encrypted {
                if idx >= 2 {
                    break;
                }
                return Ok(RollupStepResult::SkipPast(idx));
            }
        } else {
            expected_page_size = Some(hdr.page_size);
            expected_encrypted = Some(hdr.is_encrypted());
        }
        header_ok.push(hdr);
    }

    if header_ok.len() < 2 {
        return Ok(RollupStepResult::SkipPast(1));
    }

    let first_bucket = if max_bucket_ms > 0 {
        Some(header_ok[0].timestamp_ms.div_euclid(max_bucket_ms))
    } else {
        None
    };
    let mut mergeable_len = 1usize;
    let mut prev_max_txid = header_ok[0].max_txid;
    while mergeable_len < header_ok.len() {
        let h = &header_ok[mergeable_len];
        // Strictly enforce txid contiguity across both L1 and L2 rollups so a gap can never
        // be silently bridged by a merged frame claiming `first_min_txid..=final_max_txid`.
        if h.min_txid != prev_max_txid.saturating_add(1) {
            break;
        }
        if let Some(b0) = first_bucket
            && h.timestamp_ms.div_euclid(max_bucket_ms) != b0
        {
            break;
        }
        prev_max_txid = h.max_txid;
        mergeable_len += 1;
    }
    if mergeable_len < 2 {
        return Ok(RollupStepResult::SkipPast(1));
    }

    let page_size = expected_page_size.unwrap();
    let encrypted = expected_encrypted.unwrap_or(false);
    let stored_slot = (page_size as usize) + if encrypted { AES_GCM_OVERHEAD } else { 0 } + 4;
    let max_pages_cap = (MAX_ROLLUP_MERGED_BYTES / stored_slot.max(1)).max(1);

    let mut merged_pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let mut consumed = 0usize;
    let mut final_commit_pages = 0u32;
    let mut final_max_txid = 0u64;
    let mut final_timestamp_ms = 0i64;
    let first_min_txid = header_ok[0].min_txid;

    let mut cur = 0usize;
    while cur < mergeable_len {
        if consumed >= 2
            && merged_pages
                .len()
                .saturating_add(header_ok[cur].page_count as usize)
                > max_pages_cap
        {
            break;
        }
        let mut batch_end = cur;
        let mut batch_bytes: usize = inline_bodies.values().map(|obj| obj.body.len()).sum();
        let mut worst_pages = merged_pages.len();
        while batch_end < mergeable_len {
            let h = &header_ok[batch_end];
            let frame_pages = h.page_count as usize;
            if batch_end > cur
                && consumed + (batch_end - cur) >= 2
                && worst_pages.saturating_add(frame_pages) > max_pages_cap
            {
                break;
            }
            let est = if inline_bodies.contains_key(entries[batch_end].2.as_str()) {
                0
            } else {
                estimated_ltx_object_bytes(&entries[batch_end].2, h, listing)
            };
            if batch_end > cur && batch_bytes.saturating_add(est) > MAX_ROLLUP_FETCH_BATCH_BYTES {
                break;
            }
            batch_bytes = batch_bytes.saturating_add(est);
            worst_pages = worst_pages.saturating_add(frame_pages);
            batch_end += 1;
        }

        let batch_keys: Vec<String> = entries[cur..batch_end]
            .iter()
            .map(|(_, _, k)| k.clone())
            .collect();
        let fetched = match fetch_rollup_micro_batch(s3, ltx_prefix, &batch_keys, &mut inline_bodies, listing) {
            Ok(v) => v,
            Err(_) => return Ok(RollupStepResult::SkipPast(entries.len())),
        };

        let mut hit_cap = false;
        for (offset, body) in fetched.into_iter().enumerate() {
            let idx = cur + offset;
            let Ok((hdr, pages)) = decode_ltx_pages_with_key(&body, encryption_key) else {
                return Ok(RollupStepResult::SkipPast(idx + 1));
            };
            if hdr != header_ok[idx] {
                return Ok(RollupStepResult::SkipPast(idx + 1));
            }
            if consumed >= 2 && merged_pages.len().saturating_add(pages.len()) > max_pages_cap {
                hit_cap = true;
                break;
            }
            for (pgno, page_bytes) in pages {
                merged_pages.insert(pgno, page_bytes);
            }
            merged_pages.retain(|&pgno, _| pgno <= hdr.commit_pages);
            final_commit_pages = hdr.commit_pages;
            final_max_txid = hdr.max_txid;
            final_timestamp_ms = hdr.timestamp_ms;
            consumed += 1;
        }
        if hit_cap {
            break;
        }
        cur = batch_end;
    }

    if consumed < 2 {
        return Ok(RollupStepResult::SkipPast(1));
    }

    let enc_key = if encrypted { encryption_key } else { None };
    let merged_bytes = encode_ltx_with_key(
        LTX_FLAG_INCREMENTAL,
        page_size,
        final_commit_pages,
        first_min_txid,
        final_max_txid,
        final_timestamp_ms,
        &merged_pages,
        enc_key,
    )?;
    let merged_len = merged_bytes.len();
    let merged_hdr = LtxHeader::decode(&merged_bytes)?;
    let rollup_key = ltx_rollup_key(ltx_prefix, target_level, final_max_txid);

    // Immutable CAS write (`If-None-Match: *`): stale readers still pointing at old L0 keys get a
    // clean 404 after deletion (triggering `reindex_from_manifest_on_gc_404`), never mismatched
    // offsets, and two concurrent compactors can never corrupt each other!
    match s3.put_if_none_match(&rollup_key, merged_bytes) {
        Ok(_) => {}
        Err(S3Error::PreconditionFailed(_)) => {
            // Already written by a concurrent compactor (or prior interrupted pass); skip safely.
            return Ok(RollupStepResult::SkipPast(consumed));
        }
        Err(e) => return Err(VfsError::S3(e)),
    }

    header_cache.insert(rollup_key.clone(), merged_hdr);
    listing.add(rollup_key.clone(), merged_len as u64);

    // Delete all `consumed` superseded source frames ONLY AFTER the immutable rollup frame is durable.
    // Newest first: whatever stays if we are interrupted still follows on from the commits before it.
    let consumed_keys: Vec<String> = entries[..consumed]
        .iter()
        .rev()
        .map(|(_, _, k)| k.clone())
        .collect();
    delete_keys_batch(s3.as_ref(), &consumed_keys, fail_on_delete_err)?;

    Ok(RollupStepResult::Merged {
        consumed,
        rollup_entry: (final_max_txid, target_level, rollup_key),
    })
}

fn delete_keys_batch(
    s3: &dyn BlockingObjectStore,
    keys: &[String],
    fail_on_delete_err: bool,
) -> Result<u64, VfsError> {
    if keys.is_empty() {
        return Ok(0);
    }
    if fail_on_delete_err {
        s3.delete_objects(keys)?;
    } else {
        let _ = s3.delete_objects(keys);
    }
    Ok(keys.len() as u64)
}

/// `false`: some of them stay. The first such file goes into `note`, with the reason.
fn delete_or_note(
    s3: &dyn BlockingObjectStore,
    folder: &str,
    keys: &[String],
    fail_on_delete_err: bool,
    note: &mut Option<String>,
) -> Result<bool, VfsError> {
    let Err(e) = s3.delete_objects(keys) else { return Ok(true) };
    if fail_on_delete_err {
        return Err(e.into());
    }
    if note.is_none() {
        // The error need not say which one.
        let there = s3.list_prefix(folder).unwrap_or_default();
        let first = there.iter().map(|o| &o.key).find(|key| keys.contains(key));
        *note = Some(format!("{} can't be deleted ({e})", first.map_or(folder, |key| key.as_str())));
    }
    Ok(false)
}

struct L0BatchRollupResult {
    consumed_batch: usize,
    produced: Vec<(u64, LtxLevel, String)>,
    reduced_files: u64,
    windows_used: usize,
    reached_open_bucket: bool,
}

/// Inspect one batch of contiguous L0 frames from their 64-byte headers first, then stream-load
/// ONLY mergeable closed-bucket frames in byte-bounded micro-batches (`<= MAX_ROLLUP_FETCH_BATCH_BYTES`)
/// into immutable L1 frames — never downloading full snapshots, chunk-commits, single-frame
/// buckets, or open trailing buckets, and never holding 64 large uploads in memory at once.
#[allow(clippy::too_many_arguments)]
fn rollup_l0_batch_into_l1(
    s3: &Arc<dyn BlockingObjectStore>,
    ltx_prefix: &str,
    entries: &[(u64, LtxLevel, String)],
    is_end_of_run: bool,
    encryption_key: Option<&EncryptionKey>,
    header_cache: &mut HashMap<String, LtxHeader>,
    listing: &mut Listing,
    fail_on_delete_err: bool,
    bucket_ms: i64,
    age_cutoff_ms: i64,
    max_windows: usize,
) -> Result<L0BatchRollupResult, VfsError> {
    if entries.len() < 2 || max_windows == 0 {
        return Ok(L0BatchRollupResult {
            consumed_batch: 0,
            produced: Vec::new(),
            reduced_files: 0,
            windows_used: 0,
            reached_open_bucket: false,
        });
    }
    let keys: Vec<String> = entries.iter().map(|(_, _, k)| k.clone()).collect();
    let mut inline_bodies = match prefetch_rollup_headers(s3, &keys, header_cache, listing) {
        Ok(b) => b,
        Err(_) => {
            return Ok(L0BatchRollupResult {
                consumed_batch: entries.len(),
                produced: entries.to_vec(),
                reduced_files: 0,
                windows_used: 0,
                reached_open_bucket: false,
            });
        }
    };

    let mut valid_hdrs: Vec<Option<LtxHeader>> = Vec::with_capacity(entries.len());
    for &(entry_txid, _, ref key) in entries {
        let Some(&hdr) = header_cache.get(key.as_str()) else {
            valid_hdrs.push(None);
            continue;
        };
        let valid_meta = !hdr.is_chunk_commit()
            && !hdr.is_snapshot()
            && hdr.max_txid == entry_txid
            && hdr.min_txid == hdr.max_txid
            && (hdr.is_encrypted() == encryption_key.is_some());
        if !valid_meta {
            valid_hdrs.push(None);
            continue;
        }
        valid_hdrs.push(Some(hdr));
    }

    let mut out_entries: Vec<(u64, LtxLevel, String)> = Vec::new();
    let mut reduced_files: u64 = 0;
    let mut windows_used: usize = 0;
    let mut reached_open_bucket = false;
    let mut pos = 0usize;

    while pos < entries.len() && windows_used < max_windows {
        let Some(first_hdr) = valid_hdrs[pos] else {
            out_entries.push(entries[pos].clone());
            pos += 1;
            continue;
        };
        let page_size = first_hdr.page_size;
        let encrypted = first_hdr.is_encrypted();
        let first_bucket = first_hdr.timestamp_ms.div_euclid(bucket_ms);
        let stored_slot = (page_size as usize) + if encrypted { AES_GCM_OVERHEAD } else { 0 } + 4;
        let max_pages_cap = (MAX_ROLLUP_MERGED_BYTES / stored_slot.max(1)).max(1);

        // Find maximal contiguous group sharing (bucket, page_size, encrypted) starting at `pos`.
        let mut group_end = pos + 1;
        let mut prev_txid = first_hdr.max_txid;
        while group_end < entries.len() {
            let Some(h) = valid_hdrs[group_end] else {
                break;
            };
            if h.min_txid != prev_txid.saturating_add(1)
                || h.page_size != page_size
                || h.is_encrypted() != encrypted
                || h.timestamp_ms.div_euclid(bucket_ms) != first_bucket
            {
                break;
            }
            prev_txid = h.max_txid;
            group_end += 1;
        }

        let hits_batch_end = group_end == entries.len();
        let bucket_end_ms = (first_bucket + 1).saturating_mul(bucket_ms);
        let bucket_is_old = bucket_end_ms <= age_cutoff_ms;
        let is_full_window = pos == 0 && hits_batch_end && entries.len() >= 2;
        let is_closed = !hits_batch_end || (is_end_of_run && bucket_is_old) || is_full_window;

        if !is_closed {
            // Trailing partial or still-open bucket: stop here so the next batch (or future pass)
            // merges the complete bucket cleanly without splitting it!
            if is_end_of_run && !bucket_is_old {
                reached_open_bucket = true;
            }
            break;
        }

        let group_len = group_end - pos;
        if group_len < 2 {
            // Closed single-frame bucket: keep as-is and move on with zero full-object downloads!
            out_entries.push(entries[pos].clone());
            pos = group_end;
            continue;
        }

        // Stream-load and merge up to `max_pages_cap` frames in strictly byte-bounded micro-batches.
        let mut merged_pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut consumed = 0usize;
        let mut final_commit_pages = 0u32;
        let mut final_max_txid = 0u64;
        let mut final_timestamp_ms = 0i64;
        let first_min_txid = first_hdr.min_txid;

        let mut cur = pos;
        let mut fetch_err = false;
        while cur < group_end {
            let Some(cur_hdr) = valid_hdrs[cur] else {
                break;
            };
            if consumed >= 2
                && merged_pages
                    .len()
                    .saturating_add(cur_hdr.page_count as usize)
                    > max_pages_cap
            {
                break;
            }
            let mut batch_end = cur;
            let mut batch_bytes: usize = inline_bodies.values().map(|obj| obj.body.len()).sum();
            let mut worst_pages = merged_pages.len();
            while batch_end < group_end {
                let Some(h) = valid_hdrs[batch_end] else {
                    break;
                };
                let frame_pages = h.page_count as usize;
                if batch_end > cur
                    && consumed + (batch_end - cur) >= 2
                    && worst_pages.saturating_add(frame_pages) > max_pages_cap
                {
                    break;
                }
                let est = if inline_bodies.contains_key(entries[batch_end].2.as_str()) {
                    0
                } else {
                    estimated_ltx_object_bytes(&entries[batch_end].2, &h, listing)
                };
                if batch_end > cur
                    && batch_bytes.saturating_add(est) > MAX_ROLLUP_FETCH_BATCH_BYTES
                {
                    break;
                }
                batch_bytes = batch_bytes.saturating_add(est);
                worst_pages = worst_pages.saturating_add(frame_pages);
                batch_end += 1;
            }

            let batch_keys: Vec<String> = entries[cur..batch_end]
                .iter()
                .map(|(_, _, k)| k.clone())
                .collect();
            let fetched = match fetch_rollup_micro_batch(s3, ltx_prefix, &batch_keys, &mut inline_bodies, listing) {
                Ok(v) => v,
                Err(_) => {
                    fetch_err = true;
                    break;
                }
            };

            let mut stop_group = false;
            for (offset, body) in fetched.into_iter().enumerate() {
                let idx = cur + offset;
                let expected_hdr = valid_hdrs[idx].expect("validated group header");
                let Ok((hdr, pages)) = decode_ltx_pages_with_key(&body, encryption_key) else {
                    valid_hdrs[idx] = None;
                    stop_group = true;
                    break;
                };
                if hdr != expected_hdr {
                    valid_hdrs[idx] = None;
                    stop_group = true;
                    break;
                }
                if consumed >= 2 && merged_pages.len().saturating_add(pages.len()) > max_pages_cap {
                    stop_group = true;
                    break;
                }
                for (pgno, page_bytes) in pages {
                    merged_pages.insert(pgno, page_bytes);
                }
                merged_pages.retain(|&pgno, _| pgno <= hdr.commit_pages);
                final_commit_pages = hdr.commit_pages;
                final_max_txid = hdr.max_txid;
                final_timestamp_ms = hdr.timestamp_ms;
                consumed += 1;
            }
            if stop_group {
                break;
            }
            cur = batch_end;
        }

        if fetch_err {
            out_entries.extend_from_slice(&entries[pos..]);
            return Ok(L0BatchRollupResult {
                consumed_batch: entries.len(),
                produced: out_entries,
                reduced_files,
                windows_used,
                reached_open_bucket: false,
            });
        }

        if consumed < 2 {
            out_entries.push(entries[pos].clone());
            pos += 1;
            continue;
        }

        let enc_key = if encrypted { encryption_key } else { None };
        let merged_bytes = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            page_size,
            final_commit_pages,
            first_min_txid,
            final_max_txid,
            final_timestamp_ms,
            &merged_pages,
            enc_key,
        )?;
        let merged_len = merged_bytes.len();
        let merged_hdr = LtxHeader::decode(&merged_bytes)?;
        let rollup_key = ltx_rollup_key(ltx_prefix, LtxLevel::L1, final_max_txid);

        match s3.put_if_none_match(&rollup_key, merged_bytes) {
            Ok(_) => {
                header_cache.insert(rollup_key.clone(), merged_hdr);
                listing.add(rollup_key.clone(), merged_len as u64);
                let src_keys: Vec<String> = entries[pos..pos + consumed]
                    .iter()
                    .rev()
                    .map(|(_, _, k)| k.clone())
                    .collect();
                delete_keys_batch(s3.as_ref(), &src_keys, fail_on_delete_err)?;
                out_entries.push((final_max_txid, LtxLevel::L1, rollup_key));
                reduced_files += consumed.saturating_sub(1) as u64;
                windows_used += 1;
                pos += consumed;
            }
            Err(S3Error::PreconditionFailed(_)) => {
                out_entries.extend_from_slice(&entries[pos..pos + consumed]);
                pos += consumed;
            }
            Err(e) => return Err(VfsError::S3(e)),
        }
    }

    Ok(L0BatchRollupResult {
        consumed_batch: pos,
        produced: out_entries,
        reduced_files,
        windows_used,
        reached_open_bucket,
    })
}

fn fetch_headers_for_keys(
    s3: &Arc<dyn BlockingObjectStore>,
    keys: &[String],
    header_cache: &mut HashMap<String, LtxHeader>,
) -> Result<(), VfsError> {
    let missing: Vec<String> = keys
        .iter()
        .filter(|k| !header_cache.contains_key(k.as_str()))
        .cloned()
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    if missing.len() == 1 || !s3.supports_parallel_io() {
        for k in &missing {
            let hdr = fetch_ltx_header_only_store(s3.as_ref(), k)?;
            header_cache.insert(k.clone(), hdr);
        }
        return Ok(());
    }
    let workers = missing.len().min(8);
    let next_idx = AtomicUsize::new(0);
    let slots: Vec<Mutex<Option<Result<LtxHeader, VfsError>>>> =
        (0..missing.len()).map(|_| Mutex::new(None)).collect();
    std::thread::scope(|scope| {
        for _ in 0..workers {
            let s3 = Arc::clone(s3);
            let next_idx = &next_idx;
            let slots = &slots;
            let missing = &missing;
            beside(scope, move || loop {
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= missing.len() {
                    break;
                }
                let res = fetch_ltx_header_only_store(s3.as_ref(), &missing[i]);
                *slots[i].lock() = Some(res);
            });
        }
    });
    for (k, slot) in missing.into_iter().zip(slots) {
        let hdr = slot.into_inner().expect("batch header result")?;
        header_cache.insert(k, hdr);
    }
    Ok(())
}

/// Inspect candidate retained LTX keys and add any snapshot chunk keys referenced by
/// `LTX_FLAG_CHUNK_COMMIT` frames into `out_keys`. Fails CLOSED (returns `Err`) on any transient
/// S3 read error so GC never deletes a snapshot chunk whose references could not be verified.
fn collect_chunk_commit_keys_for_subset(
    s3: &Arc<dyn BlockingObjectStore>,
    candidate_keys: &[String],
    header_cache: &mut HashMap<String, LtxHeader>,
    listing: &Listing,
    out_keys: &mut HashSet<String>,
) -> Result<(), VfsError> {
    if candidate_keys.is_empty() {
        return Ok(());
    }
    fetch_headers_for_keys(s3, candidate_keys, header_cache)?;
    let chunk_commit_keys: Vec<String> = candidate_keys
        .iter()
        .filter(|k| {
            header_cache
                .get(k.as_str())
                .map(|h| h.is_chunk_commit())
                .unwrap_or(false)
        })
        .cloned()
        .collect();
    if chunk_commit_keys.is_empty() {
        return Ok(());
    }
    // Fetch retained chunk-commit manifests in strictly byte-bounded micro-batches too.
    let mut cur = 0usize;
    while cur < chunk_commit_keys.len() {
        let mut batch_end = cur;
        let mut batch_bytes = 0usize;
        while batch_end < chunk_commit_keys.len() {
            let k = &chunk_commit_keys[batch_end];
            let from_list = listing
                .size(k.as_str())
                .and_then(|s| usize::try_from(s).ok())
                .unwrap_or(0);
            let from_hdr = header_cache
                .get(k.as_str())
                .map(|h| LTX_HEADER_SIZE.saturating_add(h.page_count as usize))
                .unwrap_or(0);
            let est = from_list.max(from_hdr);
            if batch_end > cur && batch_bytes.saturating_add(est) > MAX_ROLLUP_FETCH_BATCH_BYTES {
                break;
            }
            batch_bytes = batch_bytes.saturating_add(est);
            batch_end += 1;
        }
        let objs = fetch_full_objects_batch(s3, &chunk_commit_keys[cur..batch_end])?;
        for obj in objs {
            let (_, json_bytes) = decode_chunk_commit_payload(&obj.body)?;
            let m: SnapshotManifest = serde_json::from_slice(json_bytes).map_err(|e| {
                VfsError::S3(S3Error::Config(format!(
                    "invalid retained chunk commit manifest: {e}"
                )))
            })?;
            if !m.snapshot_key.is_empty() {
                out_keys.insert(m.snapshot_key);
            }
            for c in m.chunks {
                out_keys.insert(c.key);
            }
        }
        cur = batch_end;
    }
    Ok(())
}

/// Unified, O(log N) expiration GC + multi-level L1/L2 LTX rollup + O(1) orphan snapshot chunk GC.
///
/// `replaced`: the chunks of the manifest that the caller has just replaced with `manifest`, or `None` if it has
/// not replaced one.
#[allow(clippy::too_many_arguments)]
fn gc_and_rollup_ltx_history_with_config(
    s3: &Arc<dyn BlockingObjectStore>,
    ltx_prefix: &str,
    snapshots_prefix: &str,
    manifest: &SnapshotManifest,
    replaced: Option<&[SnapshotChunk]>,
    cutoff: u64,
    retain_duration_secs: u64,
    encryption_key: Option<&EncryptionKey>,
    fail_on_delete_err: bool,
    skip_live_snap_protection: bool,
    rollup: RollupConfig,
) -> Result<GcRollupStats, VfsError> {
    let snap_txid = manifest.snapshot_txid;
    let mut stats = GcRollupStats::default();
    let mut header_cache: HashMap<String, LtxHeader> = HashMap::new();

    // -------------------------------------------------------------------------
    // Phase 0: Scan live virtual CoW branch pins ONCE (fail-closed!)
    //   1. Protects shared snapshot chunks in Phase 3 (`pinned_branch_snap_keys`).
    //   2. Clamps LTX GC `effective_cutoff` below every live child branch's `fork_txid` /
    //      `manifest_txid` so common ancestors (`parent@fork_txid`) remain 100% reconstructible
    //      for 3-way SQL `merge` even under aggressive parent compaction!
    // -------------------------------------------------------------------------
    let mut pinned_branch_snap_keys: HashSet<String> = HashSet::new();
    let mut effective_cutoff = cutoff;
    let mut safe_to_delete_orphans = true;
    if !skip_live_snap_protection
        && !rollup.skip_branch_pin_protection
        && let Some(prefix_root) = snapshots_prefix.strip_suffix("snapshots/")
    {
        match overlay::publish::pins(s3.as_ref(), prefix_root) {
            Ok(pin_objs) => {
                let owner_clean = prefix_root.trim_end_matches('/');
                let mut min_pinned_txid: Option<u64> = None;
                for pin_obj in pin_objs {
                    if !pin_obj.key.ends_with(".json") {
                        continue;
                    }
                    match s3
                        .get_object(&pin_obj.key)
                        .ok()
                        .and_then(|o| serde_json::from_slice::<BranchPinRecord>(&o.body).ok())
                    {
                        Some(rec) => {
                            // Self-heal retired pins whose child branch manifest still exists
                            // cleanly and no longer references this owner's snapshots or prefix.
                            let branch_manifest_key = format!(
                                "{}/manifest.json",
                                rec.branch_prefix.trim_matches('/')
                            );
                            let retired = !rec.branch_prefix.trim_matches('/').is_empty()
                                && s3
                                    .get_object(&branch_manifest_key)
                                    .ok()
                                    .and_then(|m| {
                                        serde_json::from_slice::<SnapshotManifest>(&m.body).ok()
                                    })
                                    .is_some_and(|bm| {
                                        let keeps_fork_ancestor = rec.fork_manifest.is_some()
                                            && bm
                                                .fork_parent_prefix
                                                .as_deref()
                                                .map(|p| p.trim_matches('/'))
                                                == Some(owner_clean);
                                        !keeps_fork_ancestor
                                            && !bm.parent_prefixes.iter().any(|p| p == owner_clean)
                                            && !bm.chunks.iter().any(|c| {
                                                c.key.starts_with(snapshots_prefix)
                                            })
                                            && !bm
                                                .boot_pack_key
                                                .as_deref()
                                                .is_some_and(|k| k.starts_with(snapshots_prefix))
                                    });
                            if retired {
                                let _ = s3.delete_object(&pin_obj.key);
                                continue;
                            }
                            if let Some(ref fm) = rec.fork_manifest {
                                // Self-contained historical snapshot at `fm.snapshot_txid` is pinned:
                                // preserve every chunk it references AND every LTX frame > `fm.snapshot_txid`!
                                for c in &fm.chunks {
                                    pinned_branch_snap_keys.insert(c.key.clone());
                                }
                                if let Some(ref bp) = fm.boot_pack_key {
                                    pinned_branch_snap_keys.insert(bp.clone());
                                }
                                let pin_floor = fm.snapshot_txid;
                                min_pinned_txid = Some(match min_pinned_txid {
                                    Some(cur) => cur.min(pin_floor),
                                    None => pin_floor,
                                });
                            } else if rec.fork_txid.is_some() {
                                // Legacy pin without embedded fork_manifest: fail closed and keep all LTX frames.
                                effective_cutoff = 0;
                            }
                            for k in rec.pinned_keys {
                                pinned_branch_snap_keys.insert(k);
                            }
                        }
                        None => {
                            // Fail closed: unreadable pin -> skip LTX/chunk deletion this pass.
                            safe_to_delete_orphans = false;
                            effective_cutoff = 0;
                            break;
                        }
                    }
                }
                if let Some(floor) = min_pinned_txid {
                    effective_cutoff = effective_cutoff.min(floor);
                }
            }
            Err(_) => {
                safe_to_delete_orphans = false;
                effective_cutoff = 0;
            }
        }
        match crate::ops::held_from_elsewhere(s3, prefix_root) {
            // Whoever replaces the whole database doesn't wait for a branch that is just being made of the old one.
            Ok(held) => {
                let held = held.into_iter().filter(|(branch, _)| !branch.is_empty() || !rollup.another_database);
                pinned_branch_snap_keys.extend(held.flat_map(|(_, keys)| keys));
            }
            Err(_) => {
                safe_to_delete_orphans = false;
                effective_cutoff = 0;
            }
        }
    }

    // -------------------------------------------------------------------------
    // Phase 1: O(log N) Time-Based PITR Expiration GC
    // -------------------------------------------------------------------------
    let mut ltx_objs = list_own_files(s3.as_ref(), ltx_prefix)?;
    ltx_objs.sort_by(|a, b| a.key.cmp(&b.key));

    let mut eligible: Vec<(u64, LtxLevel, String)> = Vec::new();
    let mut protected: Vec<(u64, LtxLevel, String)> = Vec::new();
    let mut listing = Listing { files: HashMap::with_capacity(ltx_objs.len()), snapshot_txid: manifest.snapshot_txid };
    // Branches hold commits back below. What a restore needs follows from the window alone, or a branch
    // that lives for long would keep every old snapshot.
    let window_cutoff = if safe_to_delete_orphans { cutoff } else { 0 };
    for obj in ltx_objs {
        let Some(t) = parse_txid_from_key(&obj.key) else {
            continue;
        };
        listing.files.insert(obj.key.clone(), Listed { size: obj.size, etag: Some(obj.etag) });
        let level = ltx_level_from_key(&obj.key);
        if window_cutoff > 0 && t <= window_cutoff {
            eligible.push((t, level, obj.key));
        } else {
            protected.push((t, level, obj.key));
        }
    }

    let keep_from = if eligible.is_empty() {
        0
    } else if retain_duration_secs == 0 {
        eligible.len()
    } else {
        let retain_ms = i64::try_from(retain_duration_secs)
            .ok()
            .and_then(|s| s.checked_mul(1_000))
            .unwrap_or(i64::MAX);
        let min_ts = Utc::now().timestamp_millis().saturating_sub(retain_ms);
        let mut fetch_ts = |idx: usize| -> Option<i64> {
            let key = &eligible[idx].2;
            if let Some(hdr) = header_cache.get(key.as_str()) {
                return Some(hdr.timestamp_ms);
            }
            // Fail CLOSED on transient header read error so we never delete an LTX frame whose
            // PITR timestamp could not be verified!
            match fetch_ltx_header_only_store(s3.as_ref(), key) {
                Ok(hdr) => {
                    let ts = hdr.timestamp_ms;
                    header_cache.insert(key.clone(), hdr);
                    Some(ts)
                }
                Err(_) => None,
            }
        };
        let is_expired_ts = |ts_opt: Option<i64>| ts_opt.map(|ts| ts < min_ts).unwrap_or(false);
        // Fast path: 1 GET when oldest frame is still inside the retention window!
        let ts0 = fetch_ts(0);
        if !is_expired_ts(ts0) {
            0
        } else if eligible.len() == 1 {
            1
        } else {
            let last_idx = eligible.len() - 1;
            let ts_last = fetch_ts(last_idx);
            let mut lo = 1usize;
            let mut hi = if is_expired_ts(ts_last) {
                // Guard against clock skew on the newest frame: probe midpoint before assuming
                // the entire eligible slice is expired!
                let mid = eligible.len() / 2;
                let ts_mid = fetch_ts(mid);
                let monotonic = match (ts0, ts_mid, ts_last) {
                    (Some(a), Some(b), Some(c)) => a <= b && b <= c,
                    _ => false,
                };
                if is_expired_ts(ts_mid) && monotonic {
                    lo = eligible.len();
                    eligible.len()
                } else {
                    // Non-monotonic/skewed timestamps detected: search safely before midpoint
                    // so non-expired earlier frames are never wiped.
                    if is_expired_ts(ts_mid) { last_idx } else { mid }
                }
            } else {
                last_idx
            };
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let ts_mid = fetch_ts(mid);
                let non_decreasing = match (ts0, ts_mid) {
                    (Some(a), Some(b)) => b >= a,
                    _ => false,
                };
                if is_expired_ts(ts_mid) && non_decreasing {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            lo
        }
    };

    let snap_objs = list_own_files(s3.as_ref(), snapshots_prefix)?;
    let prefix_slash = snapshots_prefix.strip_suffix("snapshots/").unwrap_or_default();
    let whole = || match eligible.first().or(protected.first()) {
        Some((_, _, key)) => Ok(fetch_ltx_header_only_store(s3.as_ref(), key)?.min_txid <= 1),
        None => Ok(false),
    };
    let floor = if rollup.another_database {
        restore_base::Floor::all_before(prefix_slash, &snap_objs, snap_txid)
    } else {
        restore_base::Floor::new(
            s3.as_ref(),
            prefix_slash,
            &snap_objs,
            manifest,
            keep_from.checked_sub(1).map(|i| eligible[i].0),
            whole,
        )?
    };
    // Before the commits, so that no base is left without the commits after it.
    delete_or_note(s3.as_ref(), snapshots_prefix, &floor.stale, fail_on_delete_err, &mut stats.cannot_delete)?;
    let (expired, kept): (Vec<_>, Vec<_>) =
        eligible.into_iter().partition(|f| f.0 <= floor.txid && f.0 <= effective_cutoff);
    let expired_keys: Vec<String> = expired.into_iter().map(|(_, _, k)| k).collect();
    let (mut eligible, held): (Vec<_>, Vec<_>) = kept.into_iter().partition(|f| f.0 <= effective_cutoff);
    protected.extend(held);
    let some_stay = !delete_or_note(s3.as_ref(), ltx_prefix, &expired_keys, fail_on_delete_err, &mut stats.cannot_delete)?;
    stats.deleted_ltx_files += expired_keys.len() as u64;

    // -------------------------------------------------------------------------
    // Phase 1.5: Crash-Recovery Cleanup of Any Orphaned Pre-Rollup Source Keys
    // -------------------------------------------------------------------------
    // If a previous process crashed after writing an immutable L1/L2 rollup key and before
    // deleting its superseded source keys, clean them up cleanly now.
    let mut l1_txids: HashSet<u64> = HashSet::new();
    let mut l2_txids: HashSet<u64> = HashSet::new();
    for &(t, lvl, _) in &eligible {
        match lvl {
            LtxLevel::L1 => {
                l1_txids.insert(t);
            }
            LtxLevel::L2 => {
                l2_txids.insert(t);
            }
            LtxLevel::L0 => {}
        }
    }
    let has_dup_l0 = eligible
        .iter()
        .any(|(t, lvl, _)| *lvl == LtxLevel::L0 && (l1_txids.contains(t) || l2_txids.contains(t)))
        // A stray upload: the merged frame after it covers its txid.
        || eligible.windows(2).any(|w| {
            w[0].1 == LtxLevel::L0
                && w[1].1 != LtxLevel::L0
                && fetch_ltx_header_only_store(s3.as_ref(), &w[1].2).is_ok_and(|hdr| hdr.min_txid <= w[0].0)
        });
    let has_dup_l1 = eligible
        .iter()
        .any(|(t, lvl, _)| *lvl == LtxLevel::L1 && l2_txids.contains(t));
    if has_dup_l0 || has_dup_l1 {
        let mut covered_l0_ranges: Vec<(u64, u64)> = Vec::new();
        let mut covered_l1_ranges: Vec<(u64, u64)> = Vec::new();
        for &(t, lvl, ref key) in &eligible {
            if (lvl == LtxLevel::L1 && has_dup_l0) || lvl == LtxLevel::L2 {
                // Fail CLOSED: verify the full L1/L2 object's CRC64, key-vs-header txid match,
                // range sanity, and AES-GCM decryption (when encryption is active) before using
                // it to delete superseded L0/L1 frames!
                let Ok(obj) = s3.get_object(key) else {
                    return Ok(stats); // merge nothing before leftovers and strays are told apart
                };
                let verified_hdr = if encryption_key.is_some() {
                    decode_ltx_pages_with_key(&obj.body, encryption_key)
                        .ok()
                        .map(|(h, _)| h)
                } else {
                    verify_full_ltx(&obj.body).ok().map(|(h, _)| h)
                };
                let Some(h) = verified_hdr else {
                    continue;
                };
                if h.is_chunk_commit()
                    || h.is_snapshot()
                    || h.max_txid != t
                    || h.min_txid >= h.max_txid
                    || h.max_txid > cutoff
                {
                    continue;
                }
                header_cache.insert(key.clone(), h);
                if lvl == LtxLevel::L1 {
                    covered_l0_ranges.push((h.min_txid, h.max_txid));
                } else if lvl == LtxLevel::L2 {
                    covered_l0_ranges.push((h.min_txid, h.max_txid));
                    covered_l1_ranges.push((h.min_txid, h.max_txid));
                }
            }
        }
        let mut cleaned = Vec::with_capacity(eligible.len());
        let mut superseded_keys: Vec<String> = Vec::new();
        for entry in eligible {
            let (t, lvl, ref key) = entry;
            let superseded = match lvl {
                LtxLevel::L0 => covered_l0_ranges.iter().any(|&(lo, hi)| t >= lo && t <= hi),
                // Its last commit alone doesn't count: two cleanups at once can leave merged frames that overlap.
                LtxLevel::L1 => covered_l1_ranges.iter().any(|&(lo, hi)| {
                    let begins = || fetch_ltx_header_only_store(s3.as_ref(), key).map(|hdr| hdr.min_txid);
                    t >= lo && t <= hi && begins().is_ok_and(|first| first >= lo)
                }),
                LtxLevel::L2 => false,
            };
            if superseded {
                superseded_keys.push(key.clone());
            } else {
                cleaned.push(entry);
            }
        }
        superseded_keys.reverse();
        stats.deleted_ltx_files +=
            delete_keys_batch(s3.as_ref(), &superseded_keys, fail_on_delete_err)?;
        eligible = cleaned;
    }

    // -------------------------------------------------------------------------
    // Phase 2: Wall-Clock Bucketed Immutable L1 (<= 5m / 64x) & L2 (<= 1h / 16x) Rollup
    // -------------------------------------------------------------------------
    let RollupConfig {
        l1_window,
        l1_bucket_secs,
        l1_min_age_secs,
        l2_window,
        l2_bucket_secs,
        l2_min_age_secs,
        skip_branch_pin_protection,
        ..
    } = rollup;
    let l1_bucket_ms = l1_bucket_secs.saturating_mul(1_000);
    let l1_min_age_ms = l1_min_age_secs.saturating_mul(1_000);
    let l2_bucket_ms = l2_bucket_secs.saturating_mul(1_000);
    let l2_min_age_ms = l2_min_age_secs.saturating_mul(1_000);
    let now_ms = Utc::now().timestamp_millis();
    let max_rollup_windows = if l1_bucket_ms > 0 || l2_bucket_ms > 0 {
        MAX_ROLLUP_WINDOWS_PER_PASS_BUCKETED
    } else {
        MAX_ROLLUP_WINDOWS_PER_PASS
    };
    let rollup_deadline = s3
        .supports_parallel_io()
        .then(|| Instant::now() + Duration::from_secs(MAX_ROLLUP_PASS_BUDGET_SECS));
    let mut windows_done = 0usize;

    let cached_ts = |key: &str, cache: &mut HashMap<String, LtxHeader>| -> Option<i64> {
        if let Some(h) = cache.get(key) {
            return Some(h.timestamp_ms);
        }
        let h = fetch_ltx_header_only_store(s3.as_ref(), key).ok()?;
        let ts = h.timestamp_ms;
        cache.insert(key.to_string(), h);
        Some(ts)
    };

    // Pass 2A: L0 -> L1 rollup.
    // - Busy DBs (>= l1_window consecutive L0s): fetch each batch once and roll up every closed
    //   5-min bucket inside the batch with zero wasted GETs!
    // - Moderate/quiet DBs (< l1_window L0s): once a 5-min wall-clock bucket is closed and >= 5m old,
    //   collapse all L0s in that bucket (>= 2 frames) into 1 immutable L1 frame.
    if l1_window >= 2 && eligible.len() >= 2 {
        let l1_age_cutoff_ms = now_ms - l1_min_age_ms;
        let mut next_eligible = Vec::with_capacity(eligible.len());
        let mut i = 0usize;
        let mut l1_age_reached = false;
        while i < eligible.len() {
            let budget_exhausted = rollup_deadline.is_some_and(|d| Instant::now() >= d);
            if windows_done >= max_rollup_windows
                || budget_exhausted
                || eligible[i].0 <= 1
                || eligible[i].1 != LtxLevel::L0
            {
                next_eligible.push(eligible[i].clone());
                i += 1;
                continue;
            }
            // Measure maximal contiguous +1 L0 run starting at `i` (0 S3 GETs!).
            let mut end = i + 1;
            while end < eligible.len()
                && eligible[end].1 == LtxLevel::L0
                && eligible[end].0 == eligible[end - 1].0 + 1
            {
                end += 1;
            }
            let run_len = end - i;
            if run_len < 2 {
                next_eligible.extend_from_slice(&eligible[i..end]);
                i = end;
                continue;
            }

            if l1_bucket_ms > 0 && run_len >= l1_window {
                let batch_end = (i + l1_window).min(end);
                let batch_res = rollup_l0_batch_into_l1(
                    s3,
                    ltx_prefix,
                    &eligible[i..batch_end],
                    batch_end == end,
                    encryption_key,
                    &mut header_cache,
                    &mut listing,
                    fail_on_delete_err,
                    l1_bucket_ms,
                    l1_age_cutoff_ms,
                    max_rollup_windows.saturating_sub(windows_done),
                )?;
                if batch_res.consumed_batch > 0 {
                    next_eligible.extend(batch_res.produced);
                    stats.rolled_up_ltx_files += batch_res.reduced_files;
                    windows_done += batch_res.windows_used;
                    i += batch_res.consumed_batch;
                    if batch_res.reached_open_bucket {
                        l1_age_reached = true;
                        next_eligible.extend_from_slice(&eligible[i..end]);
                        i = end;
                    }
                    continue;
                }
                // Nothing consumable in this batch (e.g., all remaining frames are in an open
                // recent bucket): preserve the rest of this run cleanly without spinning.
                next_eligible.extend_from_slice(&eligible[i..end]);
                i = end;
                if batch_res.reached_open_bucket {
                    l1_age_reached = true;
                }
                continue;
            }

            let slice_end = if run_len >= l1_window {
                (i + l1_window).min(end)
            } else if l1_bucket_ms > 0 && !l1_age_reached {
                // Wall-clock 5-min bucket check: 1 Range GET on oldest L0; stop immediately if recent!
                let Some(first_ts) = cached_ts(&eligible[i].2, &mut header_cache) else {
                    next_eligible.extend_from_slice(&eligible[i..end]);
                    i = end;
                    continue;
                };
                let first_bucket = first_ts.div_euclid(l1_bucket_ms);
                let bucket_end_ms = (first_bucket + 1).saturating_mul(l1_bucket_ms);
                if bucket_end_ms > l1_age_cutoff_ms {
                    l1_age_reached = true;
                    next_eligible.extend_from_slice(&eligible[i..end]);
                    i = end;
                    continue;
                }
                // Gather consecutive L0 frames belonging to `first_bucket` (up to `l1_window`).
                let limit = (i + l1_window).min(end);
                let mut k = i + 1;
                while k < limit {
                    let Some(ts) = cached_ts(&eligible[k].2, &mut header_cache) else {
                        break;
                    };
                    if ts.div_euclid(l1_bucket_ms) != first_bucket {
                        break;
                    }
                    k += 1;
                }
                if k - i < 2 {
                    next_eligible.push(eligible[i].clone());
                    i += 1;
                    continue;
                }
                k
            } else {
                next_eligible.extend_from_slice(&eligible[i..end]);
                i = end;
                continue;
            };

            match merge_and_write_rollup_window(
                s3,
                ltx_prefix,
                LtxLevel::L1,
                &eligible[i..slice_end],
                encryption_key,
                &mut header_cache,
                &mut listing,
                fail_on_delete_err,
                l1_bucket_ms,
            )? {
                RollupStepResult::Merged {
                    consumed,
                    rollup_entry,
                } => {
                    next_eligible.push(rollup_entry);
                    stats.rolled_up_ltx_files += consumed.saturating_sub(1) as u64;
                    windows_done += 1;
                    i += consumed;
                }
                RollupStepResult::SkipPast(skip) => {
                    let step = skip.max(1).min(slice_end - i);
                    next_eligible.extend_from_slice(&eligible[i..i + step]);
                    i += step;
                }
            }
        }
        eligible = next_eligible;
    }

    // Pass 2B: L0/L1 -> L2 rollup (<= 1-hour wall-clock buckets older than `l2_min_age_secs`,
    // capped at `l2_window` frames per L2 so busy hours stay tight and quiet/moderate hours are
    // guaranteed <= 1-hour PITR granularity!).
    if l1_window >= 2
        && l2_window >= 2
        && windows_done < max_rollup_windows
        && !rollup_deadline.is_some_and(|d| Instant::now() >= d)
        && eligible.len() >= 2
    {
        let l2_cutoff_ms = now_ms - l2_min_age_ms;
        let mut next_eligible = Vec::with_capacity(eligible.len());
        let mut i = 0usize;
        while i < eligible.len() {
            let budget_exhausted = rollup_deadline.is_some_and(|d| Instant::now() >= d);
            if windows_done >= max_rollup_windows
                || budget_exhausted
                || eligible[i].0 <= 1
                || eligible[i].1 == LtxLevel::L2
            {
                next_eligible.push(eligible[i].clone());
                i += 1;
                continue;
            }
            let mut end = i + 1;
            while end < eligible.len() && eligible[end].1 != LtxLevel::L2 {
                end += 1;
            }
            let run_len = end - i;
            if run_len < 2 {
                next_eligible.extend_from_slice(&eligible[i..end]);
                i = end;
                continue;
            }

            let slice_end = if l2_bucket_ms > 0 {
                // Wall-clock 1-hour bucket mode: 1 Range GET on oldest non-L2 entry; stop if recent!
                let Some(first_ts) = cached_ts(&eligible[i].2, &mut header_cache) else {
                    next_eligible.extend_from_slice(&eligible[i..]);
                    break;
                };
                let first_bucket = first_ts.div_euclid(l2_bucket_ms);
                let bucket_end_ms = (first_bucket + 1).saturating_mul(l2_bucket_ms);
                if bucket_end_ms > l2_cutoff_ms {
                    next_eligible.extend_from_slice(&eligible[i..]);
                    break;
                }
                let limit = (i + l2_window).min(end);
                let mut k = i + 1;
                while k < limit {
                    let Some(ts) = cached_ts(&eligible[k].2, &mut header_cache) else {
                        break;
                    };
                    if ts.div_euclid(l2_bucket_ms) != first_bucket {
                        break;
                    }
                    k += 1;
                }
                if k - i < 2 {
                    next_eligible.push(eligible[i].clone());
                    i += 1;
                    continue;
                }
                k
            } else {
                // Count-only mode (when `l2_bucket_secs == 0`): requires `l2_window` consecutive L1s.
                let mut l1_end = i;
                while l1_end < end && eligible[l1_end].1 == LtxLevel::L1 {
                    l1_end += 1;
                }
                if l1_end - i < l2_window {
                    next_eligible.extend_from_slice(&eligible[i..l1_end.max(i + 1)]);
                    i = l1_end.max(i + 1);
                    continue;
                }
                let last_key = &eligible[i + l2_window - 1].2;
                let Some(ts) = cached_ts(last_key, &mut header_cache) else {
                    next_eligible.extend_from_slice(&eligible[i..]);
                    break;
                };
                if ts > l2_cutoff_ms {
                    next_eligible.extend_from_slice(&eligible[i..]);
                    break;
                }
                i + l2_window
            };

            match merge_and_write_rollup_window(
                s3,
                ltx_prefix,
                LtxLevel::L2,
                &eligible[i..slice_end],
                encryption_key,
                &mut header_cache,
                &mut listing,
                fail_on_delete_err,
                l2_bucket_ms,
            )? {
                RollupStepResult::Merged {
                    consumed,
                    rollup_entry,
                } => {
                    next_eligible.push(rollup_entry);
                    stats.rolled_up_ltx_files += consumed.saturating_sub(1) as u64;
                    windows_done += 1;
                    i += consumed;
                }
                RollupStepResult::SkipPast(skip) => {
                    let step = skip.max(1).min(slice_end - i);
                    next_eligible.extend_from_slice(&eligible[i..i + step]);
                    i += step;
                }
            }
        }
        eligible = next_eligible;
    }

    // -------------------------------------------------------------------------
    // Phase 3: O(0)-O(1) Snapshot Chunk Orphan GC (Fail-Closed)
    // -------------------------------------------------------------------------
    let mut live_snap_keys: HashSet<String> = HashSet::new();
    if !skip_live_snap_protection {
        if !manifest.snapshot_key.is_empty() {
            live_snap_keys.insert(manifest.snapshot_key.clone());
        }
        if let Some(ref bp_key) = manifest.boot_pack_key {
            live_snap_keys.insert(bp_key.clone());
        }
        for c in &manifest.chunks {
            live_snap_keys.insert(c.key.clone());
        }
    }

    // Somebody can be in the middle of a large commit that uses chunks of the manifest from before, and we only see
    // that once its frame is there. So they stay until the next swap. By then there are new commits, and theirs is
    // refused. Without a swap of our own we don't know which manifest that was.
    let Some(replaced) = replaced else { return Ok(stats) };
    // `history` still lists the expired commits that couldn't be deleted, and a large one has chunks of its own.
    if some_stay {
        return Ok(stats);
    }
    if !skip_live_snap_protection {
        live_snap_keys.extend(replaced.iter().map(|c| c.key.clone()));
    }
    // Separate `.lbp` boot-pack hints from `.ltx` snapshot chunks: `.lbp` files are never
    // referenced by `LTX_FLAG_CHUNK_COMMIT` L0 frames, so keeping them separate prevents
    // superseded boot packs from triggering Pass 3A/3B L0 header scans on every compaction!
    let mut orphan_candidates: Vec<(u64, String)> = Vec::new();
    let mut orphan_lbp_keys: Vec<String> = Vec::new();
    for obj in snap_objs {
        if live_snap_keys.contains(obj.key.as_str()) {
            continue;
        }
        if let Some(t) = parse_txid_from_key(&obj.key)
            && if skip_live_snap_protection {
                t < snap_txid
            } else {
                // Respect the `retain_txids` window (`t <= cutoff`) for superseded snapshot chunks
                // too so active readers on other pods scanning the previous snapshot don't get
                // their chunks deleted mid-query the instant a compaction completes!
                cutoff > 0 && t <= cutoff
            }
        {
            if obj.key.ends_with(".lbp") {
                orphan_lbp_keys.push(obj.key);
            } else if skip_live_snap_protection || !floor.needs_chunk(t, &obj.key) {
                orphan_candidates.push((t, obj.key));
            }
        }
    }

    // Apply Phase 0 branch pin chunk protection with 0 extra S3 calls (covers both chunks & `.lbp`)!
    if (!orphan_candidates.is_empty() || !orphan_lbp_keys.is_empty())
        && !skip_live_snap_protection
        && !skip_branch_pin_protection
    {
        for k in pinned_branch_snap_keys {
            live_snap_keys.insert(k);
        }
        orphan_candidates.retain(|(_, k)| !live_snap_keys.contains(k.as_str()));
        orphan_lbp_keys.retain(|k| !live_snap_keys.contains(k.as_str()));
    }

    // Respect `retain_duration_secs` for superseded snapshot chunks in O(log N) GETs (grouped by
    // compaction `txid` — all chunks from one compaction share the same creation timestamp!).
    // Fail-closed on unreadable headers so readers/PITR within the retention window never lose chunks.
    if retain_duration_secs > 0 && !orphan_candidates.is_empty() && !skip_live_snap_protection {
        let retain_ms = i64::try_from(retain_duration_secs)
            .ok()
            .and_then(|s| s.checked_mul(1_000))
            .unwrap_or(i64::MAX);
        let min_ts = Utc::now().timestamp_millis().saturating_sub(retain_ms);

        let mut by_txid: BTreeMap<u64, Vec<String>> = BTreeMap::new();
        for (t, key) in std::mem::take(&mut orphan_candidates) {
            by_txid.entry(t).or_default().push(key);
        }
        let groups: Vec<(u64, Vec<String>)> = by_txid.into_iter().collect();
        let fetch_snap_ts = |key: &str| -> Option<i64> {
            s3.get_range(key, 0, (LTX_HEADER_SIZE - 1) as u64)
                .ok()
                .and_then(|b| LtxHeader::decode(&b).ok())
                .map(|hdr| hdr.timestamp_ms)
        };
        let is_expired_ts = |ts: Option<i64>| ts.map(|v| v < min_ts).unwrap_or(false);

        if groups.len() <= 4 {
            // Small set (e.g. unit tests with backdated individual chunks): verify every chunk key
            // (parallel on real S3) for exact per-chunk accuracy.
            let all_pairs: Vec<(u64, String)> = groups
                .into_iter()
                .flat_map(|(t, ks)| ks.into_iter().map(move |k| (t, k)))
                .collect();
            if s3.supports_parallel_io() && all_pairs.len() > 1 {
                let workers = all_pairs.len().min(12);
                let next_idx = AtomicUsize::new(0);
                let keep_flags: Vec<AtomicBool> =
                    (0..all_pairs.len()).map(|_| AtomicBool::new(false)).collect();
                std::thread::scope(|scope| {
                    for _ in 0..workers {
                        let next_idx = &next_idx;
                        let all_pairs = &all_pairs;
                        let keep_flags = &keep_flags;
                        beside(scope, move || loop {
                            let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                            if idx >= all_pairs.len() {
                                break;
                            }
                            if is_expired_ts(fetch_snap_ts(&all_pairs[idx].1)) {
                                keep_flags[idx].store(true, Ordering::Relaxed);
                            }
                        });
                    }
                });
                for (pair, flag) in all_pairs.into_iter().zip(keep_flags) {
                    if flag.load(Ordering::Relaxed) {
                        orphan_candidates.push(pair);
                    }
                }
            } else {
                for (t, key) in all_pairs {
                    if is_expired_ts(fetch_snap_ts(&key)) {
                        orphan_candidates.push((t, key));
                    }
                }
            }
        } else {
            // O(log N) binary search across compaction `txid` groups (1 Range GET when oldest
            // snapshot chunk is still inside the retention window, ~8 GETs at the 72h boundary!).
            let mut ts_cache: HashMap<usize, Option<i64>> = HashMap::new();
            let mut group_ts = |idx: usize| -> Option<i64> {
                if let Some(&cached) = ts_cache.get(&idx) {
                    return cached;
                }
                let val = fetch_snap_ts(&groups[idx].1[0]);
                ts_cache.insert(idx, val);
                val
            };
            let ts0 = group_ts(0);
            let expired_groups = if !is_expired_ts(ts0) {
                0
            } else {
                let last_idx = groups.len() - 1;
                let ts_last = group_ts(last_idx);
                let mut lo = 1usize;
                let mut hi = if is_expired_ts(ts_last) {
                    let mid = groups.len() / 2;
                    let ts_mid = group_ts(mid);
                    let monotonic = match (ts0, ts_mid, ts_last) {
                        (Some(a), Some(b), Some(c)) => a <= b && b <= c,
                        _ => false,
                    };
                    if is_expired_ts(ts_mid) && monotonic {
                        lo = groups.len();
                        groups.len()
                    } else if is_expired_ts(ts_mid) {
                        last_idx
                    } else {
                        mid
                    }
                } else {
                    last_idx
                };
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let ts_mid = group_ts(mid);
                    let non_decreasing = match (ts0, ts_mid) {
                        (Some(a), Some(b)) => b >= a,
                        _ => false,
                    };
                    if is_expired_ts(ts_mid) && non_decreasing {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                lo
            };
            for (t, keys) in groups.into_iter().take(expired_groups) {
                for key in keys {
                    orphan_candidates.push((t, key));
                }
            }
        }
    }

    if safe_to_delete_orphans && !orphan_candidates.is_empty() && !skip_live_snap_protection {
        // Only L0 frames can ever be `LTX_FLAG_CHUNK_COMMIT` (L1/L2 rollups are strictly
        // incremental page merges), so every rolled-up L1/L2 frame is skipped with 0 S3 GETs!
        let retained_l0: Vec<(u64, String)> = eligible
            .iter()
            .chain(protected.iter())
            .filter(|(_, lvl, _)| *lvl == LtxLevel::L0)
            .map(|(t, _, k)| (*t, k.clone()))
            .collect();

        // Pass 3A: Check exact birth-txid L0 frames first (typically resolves long-lived `txid=1`
        // bootstrap chunks in 1 GET, narrowing Pass 3B to only recent L0 frames!).
        let orphan_txids: HashSet<u64> = orphan_candidates.iter().map(|(t, _)| *t).collect();
        let mut checked_txids: HashSet<u64> = HashSet::new();
        let birth_keys: Vec<String> = retained_l0
            .iter()
            .filter(|(t, _)| orphan_txids.contains(t))
            .map(|(t, k)| {
                checked_txids.insert(*t);
                k.clone()
            })
            .collect();
        if !birth_keys.is_empty() {
            if collect_chunk_commit_keys_for_subset(
                s3,
                &birth_keys,
                &mut header_cache,
                &listing,
                &mut live_snap_keys,
            )
            .is_err()
            {
                safe_to_delete_orphans = false;
            } else {
                orphan_candidates.retain(|(_, k)| !live_snap_keys.contains(k.as_str()));
            }
        }

        // Pass 3B: For any still-unclaimed orphan chunks, only L0 frames with
        // `txid >= min_remaining_birth_txid` could possibly reference them.
        if safe_to_delete_orphans && !orphan_candidates.is_empty() {
            let min_birth = orphan_candidates.iter().map(|(t, _)| *t).min().unwrap_or(0);
            let remaining_keys: Vec<String> = retained_l0
                .iter()
                .filter(|(t, _)| *t >= min_birth && !checked_txids.contains(t))
                .map(|(_, k)| k.clone())
                .collect();
            if !remaining_keys.is_empty()
                && collect_chunk_commit_keys_for_subset(
                    s3,
                    &remaining_keys,
                    &mut header_cache,
                    &listing,
                    &mut live_snap_keys,
                )
                .is_err()
            {
                safe_to_delete_orphans = false;
            }
        }
    }

    if safe_to_delete_orphans {
        // Keep the announcement alive through the entire batch. A published
        // preview may reference both immutable chunks and its parent's boot pack.
        let mut snap_delete_keys: Vec<String> = orphan_candidates
            .into_iter()
            .map(|(_, key)| key)
            .chain(orphan_lbp_keys)
            .filter(|key| !live_snap_keys.contains(key))
            .collect();
        let _retirement = if !snap_delete_keys.is_empty()
            && !skip_live_snap_protection
            && !skip_branch_pin_protection
        {
            match overlay::publish::protect_late_pins(
                s3.as_ref(),
                snapshots_prefix,
                &snap_delete_keys,
                &mut live_snap_keys,
            ) {
                Ok(guard) => Some(guard),
                Err(e) => {
                    warn!(error = %e, "skipping orphan deletion because preview pins could not be verified");
                    return Ok(stats);
                }
            }
        } else {
            None
        };
        snap_delete_keys.retain(|key| !live_snap_keys.contains(key));
        stats.deleted_snapshot_files += snap_delete_keys.len() as u64;
        delete_or_note(s3.as_ref(), snapshots_prefix, &snap_delete_keys, fail_on_delete_err, &mut stats.cannot_delete)?;
    }

    Ok(stats)
}

fn fetch_ltx_header_and_index_store(
    s3: &dyn BlockingObjectStore,
    key: &str,
) -> Result<(LtxHeader, Vec<u32>), VfsError> {
    fetch_ltx_entry_store(s3, key, None).map(|(hdr, pgnos, ..)| (hdr, pgnos))
}

/// Header, page numbers, the whole file if it is small, and the ETag. `None` for that: the store can't tell.
type FetchedLtxEntry = (LtxHeader, Vec<u32>, Option<bytes::Bytes>, Option<ETag>);

fn fetch_ltx_entry_store(
    s3: &dyn BlockingObjectStore,
    key: &str,
    inline_size: Option<u64>,
) -> Result<FetchedLtxEntry, VfsError> {
    if let Some(sz) = inline_size
        && sz > 0 && sz <= INLINE_LTX_MAX_BYTES {
            let (chunk, etag) = s3.get_range_with_etag(key, 0, sz - 1)?;
            let hdr = LtxHeader::decode(&chunk)?;
            let needed = LTX_HEADER_SIZE + hdr.index_byte_len();
            if chunk.len() >= needed {
                let pgnos = decode_index(&hdr, &chunk[LTX_HEADER_SIZE..needed])?;
                return Ok((hdr, pgnos, Some(chunk), etag.as_deref().map(ETag::new)));
            }
        }
    // Optimistically read first 4096 bytes (covers header + up to 1,008 dirty pages in 1 RTT!)
    let (chunk, etag) = s3.get_range_with_etag(key, 0, 4095)?;
    let etag = etag.as_deref().map(ETag::new);
    let hdr = LtxHeader::decode(&chunk)?;
    let needed = LTX_HEADER_SIZE + hdr.index_byte_len();
    if chunk.len() >= needed {
        let pgnos = decode_index(&hdr, &chunk[LTX_HEADER_SIZE..needed])?;
        return Ok((hdr, pgnos, None, etag));
    }
    // Large snapshot index (> 1,008 pages): fetch the remainder of the index in 1 extra Range GET
    let mut idx_buf = Vec::with_capacity(hdr.index_byte_len());
    idx_buf.extend_from_slice(&chunk[LTX_HEADER_SIZE..]);
    let start = chunk.len() as u64;
    let end = (needed - 1) as u64;
    let rest = read_file(s3, key, start, end, Some(FileId::new(&hdr, etag.unwrap_or_default())))?;
    idx_buf.extend_from_slice(&rest);
    let pgnos = decode_index(&hdr, &idx_buf)?;
    Ok((hdr, pgnos, None, etag))
}

/// Whether each file was still the one from the listing when it was read. `false`: some weren't, or nobody can tell.
fn as_listed(listed: &[ETag], fetched: &[FetchedLtxEntry]) -> bool {
    listed.iter().zip(fetched).all(|(listed, (.., etag))| etag.is_none_or(|etag| etag.proves(*listed)))
}

fn fetch_ltx_entries_batch(
    s3: &Arc<dyn BlockingObjectStore>,
    items: &[(String, Option<u64>)],
) -> Result<Vec<FetchedLtxEntry>, VfsError> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    if items.len() == 1 || !s3.supports_parallel_io() {
        let mut out = Vec::with_capacity(items.len());
        for (k, sz) in items {
            out.push(fetch_ltx_entry_store(s3.as_ref(), k, *sz)?);
        }
        return Ok(out);
    }

    let workers = items.len().min(12);
    let next_idx = AtomicUsize::new(0);
    let slots: Vec<Mutex<Option<Result<FetchedLtxEntry, VfsError>>>> =
        (0..items.len()).map(|_| Mutex::new(None)).collect();

    std::thread::scope(|s| {
        for _ in 0..workers {
            let s3 = Arc::clone(s3);
            let next_idx = &next_idx;
            let slots = &slots;
            beside(s, move || loop {
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= items.len() {
                    break;
                }
                let (ref k, sz) = items[i];
                let res = fetch_ltx_entry_store(s3.as_ref(), k, sz);
                *slots[i].lock() = Some(res);
            });
        }
    });

    let mut out = Vec::with_capacity(items.len());
    for slot in slots {
        let res = slot.into_inner().expect("missing fetched LTX entry")?;
        out.push(res);
    }
    Ok(out)
}

pub(crate) fn fetch_ltx_headers_batch_pub(
    s3: &Arc<dyn BlockingObjectStore>,
    keys: &[String],
) -> Result<Vec<(LtxHeader, Vec<u32>)>, VfsError> {
    fetch_ltx_headers_batch(s3, keys)
}

fn fetch_ltx_headers_batch(
    s3: &Arc<dyn BlockingObjectStore>,
    keys: &[String],
) -> Result<Vec<(LtxHeader, Vec<u32>)>, VfsError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    if keys.len() == 1 || !s3.supports_parallel_io() {
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            out.push(fetch_ltx_header_and_index_store(s3.as_ref(), k)?);
        }
        return Ok(out);
    }

    let workers = keys.len().min(12);
    let next_idx = AtomicUsize::new(0);
    type LtxHeaderSlot = Mutex<Option<Result<(LtxHeader, Vec<u32>), VfsError>>>;
    let slots: Vec<LtxHeaderSlot> = (0..keys.len()).map(|_| Mutex::new(None)).collect();

    std::thread::scope(|s| {
        for _ in 0..workers {
            let s3 = Arc::clone(s3);
            let next_idx = &next_idx;
            let slots = &slots;
            beside(s, move || loop {
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= keys.len() {
                    break;
                }
                let res = fetch_ltx_header_and_index_store(s3.as_ref(), &keys[i]);
                *slots[i].lock() = Some(res);
            });
        }
    });

    let mut out = Vec::with_capacity(keys.len());
    for slot in slots {
        let res = slot.into_inner().expect("missing fetched LTX header")?;
        out.push(res);
    }
    Ok(out)
}

type CoalescedPageRun = (Arc<str>, u64, u64, PageLocation, usize, Vec<(u32, u64)>);

/// Group contiguous page locations in `[start_pg..=end_pg]` stored in the same S3 object into
/// 256 KB coalesced Range GET runs.
fn coalesce_page_runs_range(
    index: &PageIndex,
    start_pg: u32,
    end_pg: u32,
    skip_pages: &HashSet<u32>,
    page_size: usize,
    max_run_pages: usize,
) -> Vec<CoalescedPageRun> {
    let mut runs = Vec::new();
    let mut pg = start_pg.max(1);
    while pg <= end_pg {
        if skip_pages.contains(&pg) {
            pg += 1;
            continue;
        }
        let Some(first) = index.get(pg) else {
            pg += 1;
            continue;
        };
        let slot_len = if first.encrypted {
            page_size + AES_GCM_OVERHEAD
        } else {
            page_size
        };
        let slot_u64 = slot_len as u64;
        let key = Arc::clone(&first.key);
        let start = first.start;
        let mut end = first.end;
        let mut entries = vec![(pg, first.start)];
        pg += 1;
        while pg <= end_pg && entries.len() < max_run_pages {
            if skip_pages.contains(&pg) {
                break;
            }
            let Some(next) = index.get(pg) else {
                break;
            };
            if next.key != key
                || next.encrypted != first.encrypted
                || next.start != end + 1
                || next.end.saturating_sub(next.start) + 1 != slot_u64
            {
                break;
            }
            end = next.end;
            entries.push((pg, next.start));
            pg += 1;
        }
        runs.push((key, start, end, first, slot_len, entries));
    }
    runs
}

/// Coalesce a sorted list of selected page numbers (such as manifest `hot_page_ranges`) into
/// gap-tolerant HTTP Range GET runs within the same S3 object (up to `max_span_pages` = 4 MiB
/// total span and `max_gap_pages` = 256 KiB gap tolerance between hot pages).
fn coalesce_selected_page_runs(
    index: &PageIndex,
    selected_pgnos: &[u32],
    skip_pages: &HashSet<u32>,
    page_size: usize,
    max_span_pages: usize,
    max_gap_pages: usize,
) -> Vec<CoalescedPageRun> {
    let mut items: Vec<(u32, PageLocation)> = Vec::with_capacity(selected_pgnos.len());
    for &pg in selected_pgnos {
        if skip_pages.contains(&pg) {
            continue;
        }
        if let Some(loc) = index.get(pg) {
            items.push((pg, loc));
        }
    }
    if items.is_empty() {
        return Vec::new();
    }
    // Sort by (S3 object key, byte start offset) so all hot pages inside a snapshot chunk
    // coalesce into a handful of large Range GETs!
    items.sort_unstable_by(|a, b| {
        a.1.key
            .as_ref()
            .cmp(b.1.key.as_ref())
            .then_with(|| a.1.start.cmp(&b.1.start))
            .then_with(|| a.0.cmp(&b.0))
    });

    let mut runs: Vec<CoalescedPageRun> = Vec::new();
    let mut i = 0;
    while i < items.len() {
        let (first_pg, first_loc) = items[i].clone();
        let slot_len = if first_loc.encrypted {
            page_size + AES_GCM_OVERHEAD
        } else {
            page_size
        };
        let slot_u64 = slot_len as u64;
        let max_span_bytes = (max_span_pages.max(1) as u64).saturating_mul(slot_u64);
        let max_gap_bytes = (max_gap_pages as u64).saturating_mul(slot_u64);
        let start = first_loc.start;
        let mut end = first_loc.end;
        let key = Arc::clone(&first_loc.key);
        let mut entries = vec![(first_pg, first_loc.start)];
        i += 1;

        while i < items.len() {
            let (pg, ref loc) = items[i];
            if loc.key != key
                || loc.encrypted != first_loc.encrypted
                || loc.min_txid != first_loc.min_txid
                || loc.txid != first_loc.txid
                || loc.is_snapshot != first_loc.is_snapshot
                || loc.end.saturating_sub(loc.start) + 1 != slot_u64
                || loc.start <= end
            {
                break;
            }
            let gap_bytes = loc.start.saturating_sub(end + 1);
            let new_span = loc.end.saturating_sub(start).saturating_add(1);
            if gap_bytes > max_gap_bytes || new_span > max_span_bytes {
                break;
            }
            entries.push((pg, loc.start));
            end = loc.end;
            i += 1;
        }
        runs.push((key, start, end, first_loc, slot_len, entries));
    }
    runs
}

/// The manifest in the bucket right now.
fn live_manifest(s3: &dyn BlockingObjectStore, prefix_slash: &str) -> Result<Option<SnapshotManifest>, VfsError> {
    match s3.get_object(&format!("{prefix_slash}manifest.json")) {
        Ok(obj) => serde_json::from_slice(&obj.body)
            .map(Some)
            .map_err(|e| VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))),
        Err(S3Error::NotFound(_)) => Ok(None),
        Err(e) => Err(VfsError::S3(e)),
    }
}

/// The stored pages of one chunk, in any order. Pages that were never written aren't among them.
///
/// Gap-tolerant, key-grouped parallel Range GET spans (same planner as `litebucket pull`), so fragmented LTX overlays over a 16 MB base
/// snapshot chunk coalesce into 1 bulk chunk GET + parallel small LTX GETs instead of hundreds of serial per-page round-trips!
fn fetch_pages(
    s3: &dyn BlockingObjectStore,
    index: &PageIndex,
    page_size: usize,
    encryption_key: Option<&EncryptionKey>,
    allow_plaintext_read: bool,
    pages: impl IntoIterator<Item = u32>,
    at_once: usize,
) -> Result<Vec<(u32, Vec<u8>)>, VfsError> {
    let (mut spans, _) = plan_parallel_pull_spans(index, pages);
    // The calling thread takes the largest one itself. glibc keeps freed memory for each thread, so if another one got it each time, a
    // process that restores a few times would hold several hundred MB.
    spans.sort_unstable_by_key(|span| std::cmp::Reverse(span.fetch_end - span.fetch_start));
    let fetch_span = |span: &PullSpan| -> Result<Vec<(u32, Vec<u8>)>, VfsError> {
        let bytes = span.fetch(s3)?;
        let mut decoded = Vec::with_capacity(span.pages.len());
        for (pgno, loc) in &span.pages {
            let off = loc.start.saturating_sub(span.fetch_start) as usize;
            let slot_len = loc.end.saturating_sub(loc.start).saturating_add(1) as usize;
            let end_off = off.saturating_add(slot_len).min(bytes.len());
            let raw = if off < bytes.len() {
                &bytes[off..end_off]
            } else {
                &[]
            };
            let page = decode_stored_page(raw, page_size, loc, *pgno, encryption_key, allow_plaintext_read)?;
            decoded.push((*pgno, page));
        }
        Ok(decoded)
    };
    let workers = if s3.supports_parallel_io() { spans.len().min(at_once) } else { 1 };
    if workers <= 1 {
        let mut all = Vec::new();
        for span in &spans {
            all.extend(fetch_span(span)?);
        }
        return Ok(all);
    }
    let next_span = AtomicUsize::new(1);
    type SpanFetchSlot = Mutex<Option<Result<Vec<(u32, Vec<u8>)>, VfsError>>>;
    let span_results: Vec<SpanFetchSlot> = (0..spans.len()).map(|_| Mutex::new(None)).collect();
    let fetch_from = |mut idx: usize| {
        while idx < spans.len() {
            *span_results[idx].lock() = Some(fetch_span(&spans[idx]));
            idx = next_span.fetch_add(1, Ordering::Relaxed);
        }
    };
    std::thread::scope(|span_scope| {
        for _ in 1..workers {
            beside(span_scope, || fetch_from(next_span.fetch_add(1, Ordering::Relaxed)));
        }
        fetch_from(0);
    });
    let mut all = Vec::new();
    for slot in span_results {
        all.extend(slot.into_inner().expect("span fetch result")?);
    }
    Ok(all)
}

/// The chunks that a compaction has uploaded. Each has a name that nobody else knows before the manifest is sent. If that never happens, they are
/// deleted at the end, or they would stay for as long as restore points do. Never look for them in the manifest instead: it can have chunks of
/// somebody else that are in use.
struct Unpublished<'a> {
    s3: &'a dyn BlockingObjectStore,
    keys: Mutex<Vec<String>>,
    stay: std::cell::Cell<bool>,
}

impl Unpublished<'_> {
    /// From the moment on when the manifest is sent, it can have arrived, whatever the answer is.
    fn stay(&self) {
        self.stay.set(true);
    }

    /// If the bucket gives no answer, asking it to delete something takes minutes, too.
    fn unless_answered(&self, e: VfsError) -> VfsError {
        if !matches!(e, VfsError::S3(S3Error::Status { .. })) {
            self.stay();
        }
        e
    }
}

impl Drop for Unpublished<'_> {
    fn drop(&mut self) {
        let keys = std::mem::take(&mut *self.keys.lock());
        if !self.stay.get() && !keys.is_empty() {
            // A `COMMIT` or an app can be waiting for us. If the bucket doesn't do it now, they go away with the restore points.
            let _ = self.s3.delete_objects_once(&keys, Duration::from_secs(5));
        }
    }
}

/// How many changed chunks an app builds and uploads at once.
const CHUNKS_AT_ONCE: usize = 4;

/// Incrementally build and upload ONLY the dirty 16 MB chunks (`chunk_pages` pages per chunk)
/// into immutable `snapshots/c{idx:08x}-{txid:016x}.ltx` objects. Untouched chunks keep their
/// existing immutable S3 keys & txids. Peak RAM is strictly bounded to ONE chunk (~16–32 MB)
/// regardless of whether the database is 50 MB, 9 GB, or 100 GB!
#[allow(clippy::too_many_arguments)]
fn build_chunked_manifest_and_upload(
    s3: &dyn BlockingObjectStore,
    s3_bucket: &str,
    prefix_slash: &str,
    page_size: usize,
    commit_pages: u32,
    txid: u64,
    chunk_pages: u32,
    encryption_key: Option<&EncryptionKey>,
    index: &PageIndex,
    object_tags: &HashMap<Arc<str>, u64>,
    disk_cache: Option<&Arc<DiskPageCache>>,
    mut dirty_override: Option<&mut DirtyPageBuffer>,
    hotlist_enabled: bool,
    prev_hot_ranges: &[[u32; 2]],
    prev_structural_pages: &BTreeSet<u32>,
    live_hot_pages: &[u32],
    chunks_at_once: usize,
    uploaded: &Mutex<Vec<String>>,
    still_ours: &(dyn Fn() -> Result<(), VfsError> + Sync),
) -> Result<(SnapshotManifest, BTreeSet<u32>), VfsError> {
    let chunk_pages = chunk_pages.max(1);
    let now_ms = Utc::now().timestamp_millis();
    if commit_pages == 0 {
        return Ok((
            SnapshotManifest {
                snapshot_txid: txid,
                snapshot_key: String::new(),
                page_size: page_size as u32,
                commit_pages: 0,
                updated_at_ms: now_ms,
                chunk_pages,
                chunks: Vec::new(),
                inline_chunk_b64: None,
                hot_page_ranges: Vec::new(),
                db_checksum: Some(0),
                boot_pack_key: None,
                parent_prefixes: Vec::new(),
                expires_at_ms: None,
                wrapped_dek: None,
                fork_parent_prefix: None,
                fork_txid: None,
                last_ltx: None,
                life: None,
            },
            BTreeSet::new(),
        ));
    }

    let total_chunks = commit_pages.div_ceil(chunk_pages);
    let mut dirty_chunks = index.dirty_chunk_indices(commit_pages, chunk_pages);
    if let Some(ref d) = dirty_override {
        for c in d.touched_chunks(chunk_pages) {
            if c < total_chunks {
                dirty_chunks.insert(c);
            }
        }
    }

    // Seed resulting chunk list from existing base chunks (only reused when chunk_pages matches).
    let mut out_chunks: Vec<Option<SnapshotChunk>> = vec![None; total_chunks as usize];
    if index.chunk_pages() == chunk_pages {
        for existing in index.chunks() {
            if (existing.chunk_idx as usize) < out_chunks.len()
                && !dirty_chunks.contains(&existing.chunk_idx)
            {
                out_chunks[existing.chunk_idx as usize] = Some(existing.clone());
            }
        }
    }

    let dirty_list: Vec<u32> = dirty_chunks
        .iter()
        .copied()
        .filter(|&c| c < total_chunks)
        .collect();
    let workers = if s3.supports_parallel_io() { dirty_list.len().min(chunks_at_once) } else { 1 };

    // Never overwrite an existing snapshot chunk object at the same `txid` when re-chunking
    // with a different `chunk_pages` (preserves strict S3 object immutability for self & peers!).
    let rechunk_collision = index.chunk_pages() != chunk_pages
        && index.chunks().iter().any(|c| c.txid == txid);

    // Capture Page 1 + B-tree structural + top live hot pages directly from chunks already in RAM
    // (0 extra S3 GETs!) to emit a 1-RTT `.lbp` boot pack for multi-chunk DBs (> 256 KiB).
    let live_hot_set: HashSet<u32> = live_hot_pages
        .iter()
        .copied()
        .take(BOOT_PACK_MAX_PAGES)
        .collect();
    let boot_pack_samples: Mutex<BTreeMap<u32, Vec<u8>>> = Mutex::new(BTreeMap::new());

    // Helper for processing & uploading ONE single 16 MB chunk (bounded to ~16-32 MB RAM).
    let upload_one_chunk = |cidx: u32,
                            dirty_slice: Option<BTreeMap<u32, Vec<u8>>>|
     -> Result<(SnapshotChunk, Option<String>, Vec<u32>), VfsError> {
        still_ours()?;
        let start_pg = cidx * chunk_pages + 1;
        let end_pg = ((cidx + 1) * chunk_pages).min(commit_pages);
        let count = (end_pg - start_pg + 1) as usize;

        let mut chunk_pages_vec: Vec<Option<Vec<u8>>> = vec![None; count];
        let mut have_pages: HashSet<u32> = HashSet::new();

        if let Some(ds) = dirty_slice {
            for (pg, bytes) in ds {
                chunk_pages_vec[(pg - start_pg) as usize] = Some(bytes);
                have_pages.insert(pg);
            }
        }

        if let Some(l2) = disk_cache {
            for pg in start_pg..=end_pg {
                if have_pages.contains(&pg) {
                    continue;
                }
                if let Some(loc) = index.get(pg) {
                    let l2_k = l2_scoped_key(s3_bucket, &loc.key, loc.file, object_tags);
                    if let Some(p) = l2.get_with_key(&l2_k, loc.start, encryption_key) {
                        chunk_pages_vec[(pg - start_pg) as usize] = Some(p);
                        have_pages.insert(pg);
                    }
                }
            }
        }

        let missing = (start_pg..=end_pg).filter(|pg| !have_pages.contains(pg));
        for (pgno, page) in fetch_pages(s3, index, page_size, encryption_key, false, missing, if workers > 1 { 4 } else { 8 })? {
            chunk_pages_vec[(pgno - start_pg) as usize] = Some(page);
        }

        let mut encoded_entries: Vec<(u32, Vec<u8>)> = Vec::with_capacity(count);
        let mut chunk_structural: Vec<u32> = Vec::new();
        let mut chunk_checksum: u64 = 0;
        let mut local_bp: Vec<(u32, Vec<u8>)> = Vec::new();
        for (i, slot) in chunk_pages_vec.into_iter().enumerate() {
            let pg = start_pg + (i as u32);
            let plain = slot.unwrap_or_else(|| vec![0u8; page_size]);
            chunk_checksum ^= page_checksum(pg, &plain);
            let is_struct = hotlist_enabled && is_sqlite_btree_structural_page(pg, &plain, commit_pages);
            if is_struct {
                chunk_structural.push(pg);
            }
            if hotlist_enabled
                && (pg == 1 || is_struct || live_hot_set.contains(&pg))
                && local_bp.len() < BOOT_PACK_MAX_PAGES
            {
                local_bp.push((pg, plain.clone()));
            }
            encoded_entries.push((pg, plain));
        }
        if !local_bp.is_empty() {
            let mut bp_g = boot_pack_samples.lock();
            for (pg, bytes) in local_bp {
                if bp_g.len() < BOOT_PACK_MAX_PAGES || pg == 1 {
                    bp_g.insert(pg, bytes);
                }
            }
        }

        let snap_bytes = encode_ltx_entries_with_key(
            LTX_FLAG_SNAPSHOT,
            page_size as u32,
            commit_pages,
            1,
            txid,
            now_ms,
            &encoded_entries,
            encryption_key,
        )?;
        let snap_hdr = LtxHeader::decode(&snap_bytes)?;
        let uniq = &uuid::Uuid::new_v4().simple().to_string()[..12];
        let snap_key = if rechunk_collision {
            format!("{prefix_slash}snapshots/c{cidx:08x}-r{chunk_pages}-{txid:016x}-{uniq}.ltx")
        } else {
            format!("{prefix_slash}snapshots/c{cidx:08x}-{txid:016x}-{uniq}.ltx")
        };
        let inline_b64 = if total_chunks == 1 {
            encode_inline_manifest_chunk(
                &encoded_entries,
                page_size as u32,
                commit_pages,
                txid,
                now_ms,
                encryption_key,
                &snap_bytes,
            )
        } else {
            None
        };
        let _ = s3.put_if_none_match(&snap_key, snap_bytes)?;
        uploaded.lock().push(snap_key.clone());
        // Keep L2 SSD cache 100% WARM under the newly uploaded immutable chunk key so subsequent
        // bulk transactions or post-compaction queries never suffer a cold-cache cliff!
        if let Some(l2) = disk_cache && count <= l2.max_slots() {
            let data_off = snap_hdr.data_start_offset();
            let slot_bytes = (page_size
                + if snap_hdr.is_encrypted() {
                    AES_GCM_OVERHEAD
                } else {
                    0
                }) as u64;
            let snap_l2_key = l2_scoped_key(s3_bucket, &snap_key, None, object_tags);
            l2.insert_batch_with_key(
                &snap_l2_key,
                encryption_key,
                encoded_entries
                    .iter()
                    .enumerate()
                    .map(|(slot, (_, plain))| {
                        (data_off + (slot as u64) * slot_bytes, plain.as_slice())
                    }),
            );
        }
        Ok((
            SnapshotChunk {
                chunk_idx: cidx,
                key: snap_key,
                txid,
                page_count: count as u32,
                data_offset: snap_hdr.data_start_offset(),
                encrypted: snap_hdr.is_encrypted(),
                checksum: Some(chunk_checksum),
            },
            inline_b64,
            chunk_structural,
        ))
    };

    // Preserve structural/hot pages inside untouched chunks; refresh rebuilt dirty chunks.
    let mut structural_set: BTreeSet<u32> = BTreeSet::new();
    let mut untouched_prev_hot: Vec<u32> = Vec::new();
    if hotlist_enabled {
        for &pg in prev_structural_pages {
            if pg >= 1 && pg <= commit_pages {
                let cidx = (pg - 1) / chunk_pages;
                if !dirty_chunks.contains(&cidx) {
                    structural_set.insert(pg);
                }
            }
        }
        for pg in expand_hot_page_ranges(prev_hot_ranges, commit_pages, DEFAULT_HOTLIST_MAX_PAGES) {
            let cidx = (pg - 1) / chunk_pages;
            if !dirty_chunks.contains(&cidx) {
                untouched_prev_hot.push(pg);
            }
        }
    }

    // Parallelize up to `chunks_at_once` concurrent 16 MB chunk uploads on real S3/R2 when multiple chunks are dirty
    // (3-4x faster over WAN for BOTH compaction AND huge bulk commits, capped to ~64 MB peak RAM!).
    // Deterministic simulators stay single-threaded.
    let mut inline_chunk_b64: Option<String> = None;
    if workers > 1 {
        type ChunkUploadSlot =
            Mutex<Option<Result<(SnapshotChunk, Option<String>, Vec<u32>), VfsError>>>;
        let next_pos = AtomicUsize::new(0);
        let mut results: Vec<ChunkUploadSlot> =
            (0..dirty_list.len()).map(|_| Mutex::new(None)).collect();
        let dirty_lock = Mutex::new(&mut dirty_override);
        let first_failed = OnceLock::new();
        std::thread::scope(|scope| {
            for _ in 0..workers {
                let first_failed = &first_failed;
                let next_pos = &next_pos;
                let dirty_list = &dirty_list;
                let results = &results;
                let dirty_lock = &dirty_lock;
                let upload_one_chunk = &upload_one_chunk;
                // Without all its chunks a snapshot is useless: after an error no new upload starts.
                beside(scope, move || while first_failed.get().is_none() {
                    let pos = next_pos.fetch_add(1, Ordering::Relaxed);
                    if pos >= dirty_list.len() {
                        break;
                    }
                    let cidx = dirty_list[pos];
                    let start_pg = cidx * chunk_pages + 1;
                    let end_pg = ((cidx + 1) * chunk_pages).min(commit_pages);
                    let dirty_slice_res = {
                        let mut guard = dirty_lock.lock();
                        if let Some(ref mut d) = **guard {
                            d.read_range(start_pg, end_pg)
                                .map(Some)
                                .map_err(|e| VfsError::S3(S3Error::Config(format!("spill read error: {e}"))))
                        } else {
                            Ok(None)
                        }
                    };
                    let res = match dirty_slice_res {
                        Ok(slice) => upload_one_chunk(cidx, slice),
                        Err(e) => Err(e),
                    };
                    if res.is_err() {
                        let _ = first_failed.set(pos);
                    }
                    *results[pos].lock() = Some(res);
                });
            }
        });
        if let Some(&pos) = first_failed.get() {
            results.swap(0, pos); // the error to report, and before all that never started
        }
        for (pos, slot) in results.into_iter().enumerate() {
            let (chunk, b64, chunk_struct) = slot.into_inner().expect("chunk worker result")?;
            if b64.is_some() {
                inline_chunk_b64 = b64;
            }
            for pg in chunk_struct {
                structural_set.insert(pg);
            }
            out_chunks[dirty_list[pos] as usize] = Some(chunk);
        }
    } else {
        for cidx in dirty_list {
            let start_pg = cidx * chunk_pages + 1;
            let end_pg = ((cidx + 1) * chunk_pages).min(commit_pages);
            let dirty_slice = if let Some(ref mut d) = dirty_override {
                Some(
                    d.read_range(start_pg, end_pg)
                        .map_err(|e| VfsError::S3(S3Error::Config(format!("spill read error: {e}"))))?,
                )
            } else {
                None
            };
            let (chunk, b64, chunk_struct) = upload_one_chunk(cidx, dirty_slice)?;
            if b64.is_some() {
                inline_chunk_b64 = b64;
            }
            for pg in chunk_struct {
                structural_set.insert(pg);
            }
            out_chunks[cidx as usize] = Some(chunk);
        }
    }

    // Two processes that compact give the same chunk two names. Only the one in the live manifest stays, and ours
    // may have been replaced at any time, also while we were uploading. So this comes last. It ends: without new
    // commits, others can't replace the manifest again and again, and with new ones ours is refused.
    while out_chunks.iter().flatten().any(|c| c.published_at() < txid)
        && let Some(live) = live_manifest(s3, prefix_slash)?
        && live.snapshot_txid < txid
    {
        let replaced: Vec<SnapshotChunk> = out_chunks.iter().flatten().filter(|c| live.has_replaced(c)).cloned().collect();
        if replaced.is_empty() {
            break;
        }
        for ours in replaced {
            let now = match live.same_chunk(&ours) {
                Some(live) => live.clone(),
                None => upload_one_chunk(ours.chunk_idx, None)?.0,
            };
            out_chunks[ours.chunk_idx as usize] = Some(now);
        }
    }

    let final_chunks: Vec<SnapshotChunk> = out_chunks
        .into_iter()
        .enumerate()
        .map(|(idx, c)| {
            c.ok_or_else(|| {
                VfsError::S3(S3Error::Config(format!(
                    "missing compacted snapshot chunk {idx}"
                )))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let snapshot_key = final_chunks
        .first()
        .map(|c| c.key.clone())
        .unwrap_or_default();

    // Bound in-memory `structural_set` so 50–100 GB DBs never bloat `DbInner` RAM.
    while structural_set.len() > MAX_HOT_PAGES_TOTAL as usize {
        structural_set.pop_last();
    }

    let hot_page_ranges = if hotlist_enabled {
        let mut structural_vec: Vec<u32> = structural_set.iter().copied().collect();
        if commit_pages >= 1 && !structural_set.contains(&1) {
            structural_vec.insert(0, 1);
        }
        let mut merged_hot = Vec::with_capacity(live_hot_pages.len() + untouched_prev_hot.len());
        merged_hot.extend_from_slice(live_hot_pages);
        merged_hot.extend(untouched_prev_hot);
        encode_hot_page_ranges(
            &structural_vec,
            &merged_hot,
            commit_pages,
            DEFAULT_HOTLIST_MAX_PAGES,
        )
    } else {
        Vec::new()
    };

    // Compute O(1) whole-database cumulative XOR checksum across all chunks (present whenever
    // every chunk carries its `checksum`, including untouched CoW chunks!).
    let db_checksum = if final_chunks.iter().all(|c| c.checksum.is_some()) {
        Some(
            final_chunks
                .iter()
                .fold(0u64, |acc, c| acc ^ c.checksum.unwrap_or(0)),
        )
    } else {
        None
    };

    // Emit a 1-RTT `.lbp` B-tree spine & hot-set boot pack when the DB didn't already fit inside
    // `inline_chunk_b64` and we have Page 1 + structural/hot pages ready in RAM!
    let boot_pack_key = if hotlist_enabled && inline_chunk_b64.is_none() && commit_pages > 1 {
        let mut bp_map = boot_pack_samples.into_inner();
        bp_map.retain(|&pg, _| pg >= 1 && pg <= commit_pages);
        if bp_map.contains_key(&1) {
            let bp_vec: Vec<(u32, Vec<u8>)> = bp_map.into_iter().take(BOOT_PACK_MAX_PAGES).collect();
            if let Ok(Some(bp_bytes)) =
                encode_boot_pack(page_size as u32, txid, &bp_vec, encryption_key)
            {
                let uniq = &uuid::Uuid::new_v4().simple().to_string()[..12];
                let bp_key = format!("{prefix_slash}snapshots/boot-{txid:016x}-{uniq}.lbp");
                if s3.put_if_none_match(&bp_key, bp_bytes).is_ok() {
                    Some(bp_key)
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };

    let mut parent_prefixes: Vec<String> = Vec::new();
    // `db-snapshots` and `prod/snapshots/x` are databases, too. The second one can be the parent of `prod`.
    let mut record_parent = |key: &str| {
        if let Some((owner_ps, _)) = key.rsplit_once("snapshots/")
            && owner_ps != prefix_slash
        {
            let p = owner_ps.trim_end_matches('/');
            if !p.is_empty() && !parent_prefixes.iter().any(|x| x == p) {
                parent_prefixes.push(p.to_string());
            }
        }
    };
    for c in &final_chunks {
        record_parent(&c.key);
    }
    if let Some(ref bp) = boot_pack_key {
        record_parent(bp);
    }

    Ok((
        SnapshotManifest {
            snapshot_txid: txid,
            snapshot_key,
            page_size: page_size as u32,
            commit_pages,
            updated_at_ms: now_ms,
            chunk_pages,
            chunks: final_chunks,
            inline_chunk_b64,
            hot_page_ranges,
            db_checksum,
            boot_pack_key,
            parent_prefixes,
            expires_at_ms: None,
            wrapped_dek: None,
            fork_parent_prefix: None,
            fork_txid: None,
            last_ltx: object_tags.get(format!("{prefix_slash}ltx/{txid:016x}.ltx").as_str()).copied(),
            life: None,
        },
        structural_set,
    ))
}

/// Spawn a non-blocking background thread that streams contiguous 256 KB runs of a newly opened
/// database into the L2 ephemeral-SSD cache right after boot (zero DbInner Mutex contention!).
#[allow(clippy::too_many_arguments)]
const GLOBAL_COMPACT_WORKERS: usize = 2;
const GLOBAL_PREFETCH_COORDINATORS: usize = 2;
const MAX_CONCURRENT_PREFETCH_STREAMS: usize = 8;

struct CompactionJob {
    s3: Arc<dyn BlockingObjectStore>,
    rollup: RollupConfig,
    s3_bucket: String,
    prefix_slash: String,
    prefix: String,
    page_size: usize,
    commit_pages: u32,
    txid: u64,
    retain_txids: u64,
    retain_duration_secs: u64,
    chunk_pages: u32,
    encryption_key: Option<EncryptionKey>,
    index_snap: PageIndex,
    object_tags_snap: HashMap<Arc<str>, u64>,
    disk_cache: Option<Arc<DiskPageCache>>,
    db_weak: Weak<Mutex<DbInner>>,
    given_up: Arc<AtomicBool>,
    flag: Arc<AtomicBool>,
    hotlist_enabled: bool,
    prev_hot_ranges: Vec<[u32; 2]>,
    prev_structural_pages: BTreeSet<u32>,
    live_hot_pages: Vec<u32>,
}

/// Jobs for a pool of worker threads.
struct JobQueue<T> {
    jobs: Mutex<VecDeque<T>>,
    added: Condvar,
}

impl<T> JobQueue<T> {
    fn new() -> Self {
        Self { jobs: Default::default(), added: Default::default() }
    }

    fn push(&self, job: T) {
        self.jobs.lock().push_back(job);
        self.added.notify_one();
    }

    /// Waits for a job.
    fn pop(&self) -> T {
        let mut jobs = self.jobs.lock();
        loop {
            if let Some(job) = jobs.pop_front() {
                return job;
            }
            jobs = self.added.wait(jobs);
        }
    }
}

fn global_compaction_queue() -> &'static JobQueue<CompactionJob> {
    static Q: PerProcess<JobQueue<CompactionJob>> = PerProcess::new();
    Q.get_or_init(JobQueue::new)
}

fn ensure_global_compaction_workers_started() {
    static INIT: PerProcess<Once> = PerProcess::new();
    INIT.get_or_init(Once::new).call_once(|| {
        let _ = global_compaction_queue();
        for idx in 0..GLOBAL_COMPACT_WORKERS {
            let _ = std::thread::Builder::new()
                .name(format!("litebucket-compact-{idx}"))
                .spawn(move || {
                    let q = global_compaction_queue();
                    loop {
                        let job = q.pop();
                        let _g = AtomicClearGuard(job.flag);
                        // Skip compaction cleanly if the DB has already been closed/dropped.
                        if job.db_weak.strong_count() == 0 {
                            continue;
                        }
                        let compaction = compact_and_gc_detached(
                            job.s3,
                            &job.s3_bucket,
                            &job.prefix_slash,
                            job.page_size,
                            job.commit_pages,
                            job.txid,
                            job.retain_txids,
                            job.retain_duration_secs,
                            job.chunk_pages,
                            job.encryption_key.as_ref(),
                            &job.index_snap,
                            &job.object_tags_snap,
                            job.disk_cache.as_ref(),
                            Some(&job.db_weak),
                            &job.given_up,
                            job.hotlist_enabled,
                            &job.prev_hot_ranges,
                            &job.prev_structural_pages,
                            &job.live_hot_pages,
                            job.rollup,
                        );
                        if let Some(growing) = job.db_weak.upgrade().map(|db| Arc::clone(&db.lock().growing)) {
                            growing.lock().after(&job.prefix, &compaction);
                        }
                        match compaction {
                            Ok(rep) => info!(
                                prefix = %job.prefix,
                                snapshot_txid = rep.manifest.snapshot_txid,
                                chunks = rep.manifest.chunks.len(),
                                deleted_ltx = rep.deleted_ltx_files,
                                "async background chunked compaction & LTX GC succeeded"
                            ),
                            Err(e) => warn!(
                                prefix = %job.prefix,
                                error = %e,
                                "async background compaction warning"
                            ),
                        }
                    }
                });
        }
    });
}

fn enqueue_global_compaction(job: CompactionJob) {
    ensure_global_compaction_workers_started();
    global_compaction_queue().push(job);
}

struct PrefetchPermitPool {
    avail: Mutex<usize>,
    cvar: Condvar,
}

fn prefetch_permit_pool() -> &'static PrefetchPermitPool {
    static POOL: PerProcess<PrefetchPermitPool> = PerProcess::new();
    POOL.get_or_init(|| PrefetchPermitPool {
        avail: Mutex::new(MAX_CONCURRENT_PREFETCH_STREAMS),
        cvar: Condvar::new(),
    })
}

struct PrefetchPermitGuard;

impl PrefetchPermitGuard {
    fn acquire() -> Self {
        let pool = prefetch_permit_pool();
        let mut avail = pool.avail.lock();
        while *avail == 0 {
            avail = pool.cvar.wait(avail);
        }
        *avail -= 1;
        Self
    }
}

impl Drop for PrefetchPermitGuard {
    fn drop(&mut self) {
        let pool = prefetch_permit_pool();
        let mut avail = pool.avail.lock();
        *avail += 1;
        pool.cvar.notify_one();
    }
}

struct BgWarmupDoneGuard(Arc<AtomicUsize>);

impl Drop for BgWarmupDoneGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct BgWarmupJob {
    inner_weak: Weak<Mutex<DbInner>>,
    s3: Arc<dyn BlockingObjectStore>,
    s3_bucket: String,
    disk_cache: Option<Arc<DiskPageCache>>,
    index: PageIndex,
    object_tags: HashMap<Arc<str>, u64>,
    commit_pages: u32,
    page_size: usize,
    expected_txid: u64,
    /// [`DbInner::pager_reset_gen`]: another load has begun since if it isn't the same any more.
    expected_load: u64,
    warm_l1: bool,
    warm_l2: bool,
    /// When `Some`, selectively warms ONLY these page numbers (from `manifest.hot_page_ranges`)
    /// using gap-tolerant coalescing; when `None`, warms all pages `1..=commit_pages`.
    selected_pages: Option<Vec<u32>>,
    /// When `selected_pages` is `None` (full-DB warmup), optional priority hotlist pages warmed in
    /// Phase 1 (into S3-FIFO `Main`) before streaming the remaining bulk pages in Phase 2 (zero
    /// duplicate downloads).
    priority_pages: Option<Vec<u32>>,
    is_hotlist: bool,
    /// When `true` (`WarmupMode::Auto`), speculative warmup only fills *free* L1 headroom and
    /// stops cleanly rather than evicting live hot pages from this or other open databases.
    no_evict: bool,
    encryption_key: Option<EncryptionKey>,
    skip_pages: HashSet<u32>,
    _inflight_guard: BgWarmupDoneGuard,
}

fn global_prefetch_queue() -> &'static JobQueue<BgWarmupJob> {
    static Q: PerProcess<JobQueue<BgWarmupJob>> = PerProcess::new();
    Q.get_or_init(JobQueue::new)
}

fn run_bg_warmup_job(job: BgWarmupJob) {
    let BgWarmupJob {
        inner_weak,
        s3,
        s3_bucket,
        disk_cache,
        index,
        object_tags,
        commit_pages,
        page_size,
        expected_txid,
        expected_load,
        warm_l1,
        warm_l2,
        selected_pages,
        priority_pages,
        is_hotlist,
        no_evict,
        encryption_key,
        mut skip_pages,
        _inflight_guard,
    } = job;
    if commit_pages == 0
        || (!warm_l1 && !warm_l2)
        || (selected_pages.is_none() && skip_pages.len() >= commit_pages as usize)
    {
        return;
    }

    let execute_runs = |runs: &[CoalescedPageRun], prefer_main: bool, mark_hotlist: bool| -> bool {
        if runs.is_empty() {
            return true;
        }
        let process_run = |(key, start, end, sample_loc, slot_len, entries): &CoalescedPageRun| -> bool {
            // Acquire the global prefetch concurrency permit BEFORE inserting into `in_flight_pages`
            // so a foreground `main_read` never stalls behind another tenant's warmup permit wait!
            let _permit = PrefetchPermitGuard::acquire();
            // Abort cleanly if the DB closed or advanced to a newer txid before starting this run.
            // Also register uncached pages into `in_flight_pages` (singleflight!) so a foreground
            // sequential scan or concurrent query that reaches this window mid-flight coalesces
            // onto our already-in-flight Range GET instead of firing a duplicate S3 request!
            let Some(arc) = inner_weak.upgrade() else {
                return false;
            };
            let flight_guard = {
                let mut g = arc.lock();
                if (g.current_txid, g.pager_reset_gen) != (expected_txid, expected_load) {
                    return false;
                }
                if warm_l1 && !warm_l2 {
                    if no_evict && g.cache.available_bytes(page_size) < page_size {
                        return false;
                    }
                    if entries
                        .iter()
                        .all(|&(pgno, _)| g.cache.contains(pgno) || g.in_flight_pages.contains_key(&pgno))
                    {
                        return true;
                    }
                }
                if warm_l1 {
                    let flight = Arc::new(PageFlight::new());
                    let mut reg = Vec::with_capacity(entries.len());
                    for &(pgno, _) in entries {
                        if !g.cache.contains(pgno)
                            && let std::collections::hash_map::Entry::Vacant(e) =
                                g.in_flight_pages.entry(pgno)
                        {
                            e.insert(Arc::clone(&flight));
                            reg.push(pgno);
                        }
                    }
                    Some(PageFlightGuard {
                        inner: Arc::clone(&arc),
                        pgnos: reg,
                        flight,
                        cleaned: false,
                    })
                } else {
                    None
                }
            };
            drop(arc);

            let started = Instant::now();
            let Ok(bytes) = read_file(s3.as_ref(), key, *start, *end, sample_loc.file) else {
                return false;
            };
            let elapsed = started.elapsed();
            let l2_k = l2_scoped_key(&s3_bucket, key, sample_loc.file, &object_tags);
            let mut decoded: Vec<(u32, u64, Vec<u8>)> = Vec::with_capacity(entries.len());
            for &(pgno, p_start) in entries {
                let off = p_start.saturating_sub(*start) as usize;
                if off + slot_len <= bytes.len()
                    && let Ok(plain) = decode_stored_page(
                        &bytes[off..off + slot_len],
                        page_size,
                        sample_loc,
                        pgno,
                        encryption_key.as_ref(),
                        false,
                    )
                {
                    decoded.push((pgno, p_start, plain));
                }
            }
            if decoded.is_empty() {
                return true;
            }
            if warm_l2
                && let Some(ref l2) = disk_cache
            {
                l2.insert_batch_with_key(
                    &l2_k,
                    encryption_key.as_ref(),
                    decoded.iter().map(|(_, s, p)| (*s, p.as_slice())),
                );
            }
            if warm_l1 {
                let Some(arc) = inner_weak.upgrade() else {
                    return false;
                };
                let mut g = arc.lock();
                g.range_latency.record(elapsed);
                if (g.current_txid, g.pager_reset_gen) != (expected_txid, expected_load) {
                    return false;
                }
                let mut warmed_here = 0u64;
                let mut l1_full = false;
                // Insert high-to-low so page 1 & B-tree roots stay freshest. Structural & hotlist
                // pages enter S3-FIFO `Main` directly so scans cannot evict them.
                for (pgno, _, plain) in decoded.into_iter().rev() {
                    if !g.dirty_pages.contains_key(pgno)
                        && !g.staged_pages.contains_key(&pgno)
                        && !g.flushing_pages.contains_key(&pgno)
                        && !g.cache.contains(pgno)
                    {
                        let to_main = prefer_main
                            || is_sqlite_btree_structural_page(pgno, &plain, commit_pages);
                        if no_evict {
                            let inserted = if to_main {
                                g.cache.insert_main_if_room(pgno, plain)
                            } else {
                                g.cache.insert_if_room(pgno, plain)
                            };
                            if inserted {
                                warmed_here += 1;
                            } else {
                                l1_full = true;
                                break;
                            }
                        } else {
                            if to_main {
                                g.cache.insert_main(pgno, plain);
                            } else {
                                g.cache.insert(pgno, plain);
                            }
                            warmed_here += 1;
                        }
                    }
                }
                if mark_hotlist && warmed_here > 0 {
                    g.hotlist_pages_warmed = g.hotlist_pages_warmed.saturating_add(warmed_here);
                }
                if let Some(fg) = flight_guard {
                    fg.finish_with_guard(&mut g);
                }
                if l1_full && !warm_l2 {
                    return false;
                }
            }
            true
        };

        if s3.supports_parallel_io() && runs.len() > 1 {
            let workers = runs.len().min(MAX_CONCURRENT_PREFETCH_STREAMS);
            let next_idx = AtomicUsize::new(0);
            let aborted = AtomicBool::new(false);
            std::thread::scope(|scope| {
                for _ in 0..workers {
                    let next_idx = &next_idx;
                    let aborted = &aborted;
                    let process_run = &process_run;
                    beside(scope, move || loop {
                        if aborted.load(Ordering::Relaxed) {
                            break;
                        }
                        let i = next_idx.fetch_add(1, Ordering::Relaxed);
                        if i >= runs.len() {
                            break;
                        }
                        if !process_run(&runs[i]) {
                            aborted.store(true, Ordering::Relaxed);
                            break;
                        }
                    });
                }
            });
            !aborted.load(Ordering::Relaxed)
        } else {
            for run in runs {
                if !process_run(run) {
                    return false;
                }
            }
            true
        }
    };

    // 1024-page (4 MB) coalesced runs: streams full DBs OR gap-tolerant manifest hotlists
    // straight into L1 RAM across up to 8 parallel workers with zero `/tmp` disk footprint!
    match selected_pages {
        Some(ref pgnos) => {
            let runs =
                coalesce_selected_page_runs(&index, pgnos, &skip_pages, page_size, 1024, 64);
            let _ = execute_runs(&runs, is_hotlist, is_hotlist);
        }
        None => {
            // Two-phase priority warmup: when `manifest.hot_page_ranges` is available during a
            // full-DB warmup, warm page 1 + hot B-tree interior + hot working-set pages FIRST
            // (~50–100 ms into S3-FIFO `Main`), then stream the remaining bulk pages with zero
            // duplicate Range GETs!
            if let Some(ref prio) = priority_pages {
                let prio_runs =
                    coalesce_selected_page_runs(&index, prio, &skip_pages, page_size, 1024, 64);
                if !execute_runs(&prio_runs, true, true) {
                    return;
                }
                for (_, _, _, _, _, entries) in &prio_runs {
                    for &(pgno, _) in entries {
                        skip_pages.insert(pgno);
                    }
                }
            }
            let bulk_runs =
                coalesce_page_runs_range(&index, 1, commit_pages, &skip_pages, page_size, 1024);
            let _ = execute_runs(&bulk_runs, false, false);
        }
    }
}

fn ensure_global_prefetch_workers_started() {
    static INIT: PerProcess<Once> = PerProcess::new();
    INIT.get_or_init(Once::new).call_once(|| {
        let _ = global_prefetch_queue();
        for idx in 0..GLOBAL_PREFETCH_COORDINATORS {
            let _ = std::thread::Builder::new()
                .name(format!("litebucket-warmup-{idx}"))
                .spawn(move || {
                    let q = global_prefetch_queue();
                    loop {
                        let job = q.pop();
                        run_bg_warmup_job(job);
                    }
                });
        }
    });
}

fn enqueue_bg_warmup(job: BgWarmupJob) {
    if job.commit_pages == 0
        || (!job.warm_l1 && !job.warm_l2)
        || (job.selected_pages.is_none() && job.skip_pages.len() >= job.commit_pages as usize)
    {
        return;
    }
    ensure_global_prefetch_workers_started();
    global_prefetch_queue().push(job);
}

#[allow(clippy::too_many_arguments)]
fn compact_and_gc_detached(
    s3: Arc<dyn BlockingObjectStore>,
    s3_bucket: &str,
    prefix_slash: &str,
    page_size: usize,
    commit_pages: u32,
    txid: u64,
    retain_txids: u64,
    retain_duration_secs: u64,
    chunk_pages: u32,
    encryption_key: Option<&EncryptionKey>,
    index: &PageIndex,
    object_tags: &HashMap<Arc<str>, u64>,
    disk_cache: Option<&Arc<DiskPageCache>>,
    db_weak: Option<&Weak<Mutex<DbInner>>>,
    given_up: &AtomicBool,
    hotlist_enabled: bool,
    prev_hot_ranges: &[[u32; 2]],
    prev_structural_pages: &BTreeSet<u32>,
    live_hot_pages: &[u32],
    rollup: RollupConfig,
) -> Result<CompactGcReport, VfsError> {
    let ours = Unpublished { s3: s3.as_ref(), keys: Mutex::default(), stay: std::cell::Cell::new(false) };
    let age_before = disk_cache.map_or(0, |l2| l2.age());
    let still_ours = || if given_up.load(Ordering::SeqCst) { Err(VfsError::Fenced) } else { Ok(()) };
    let build = |index: &PageIndex, object_tags: &HashMap<Arc<str>, u64>| {
        build_chunked_manifest_and_upload(
            s3.as_ref(),
            s3_bucket,
            prefix_slash,
            page_size,
            commit_pages,
            txid,
            chunk_pages,
            encryption_key,
            index,
            object_tags,
            disk_cache,
            None,
            hotlist_enabled,
            prev_hot_ranges,
            prev_structural_pages,
            live_hot_pages,
            CHUNKS_AT_ONCE,
            &ours.keys,
            &still_ours,
        )
    };
    let mut built = build(index, object_tags);
    if matches!(built, Err(VfsError::S3(S3Error::NotFound(_))))
        && let Some(db) = db_weak.and_then(Weak::upgrade)
    {
        let found = {
            let mut g = db.lock();
            g.reindex_for_compaction(txid)?.then(|| (g.page_index.clone(), g.object_tags.clone()))
        };
        if let Some((index, object_tags)) = found {
            built = build(&index, &object_tags);
        }
    }
    let (mut manifest, discovered_structural) = built.map_err(|e| ours.unless_answered(e))?;
    if let Some(weak) = db_weak
        && let Some(arc) = weak.upgrade()
    {
        let g = arc.lock();
        manifest.wrapped_dek = g.manifest_wrapped_dek.clone();
    }
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    let mkey = format!("{prefix_slash}manifest.json");

    // The manifest that is there afterwards, and the chunks of the one that ours has replaced. `None`: somebody else has just written it.
    type Swapped = Option<(SnapshotManifest, Option<Vec<SnapshotChunk>>)>;
    let swap = || -> Result<Swapped, VfsError> {
        let there = s3.get_object(&mkey);
        still_ours()?;
        match there {
            Err(S3Error::NotFound(_)) => {
                ours.stay();
                match s3.put_if_none_match(&mkey, manifest_bytes.clone()) {
                    Ok(_) => Ok(Some((manifest.clone(), Some(Vec::new())))),
                    Err(S3Error::PreconditionFailed(_)) => Ok(None),
                    Err(e) => Err(VfsError::S3(e)),
                }
            }
            Ok(existing) => {
                if let Ok(cur) = serde_json::from_slice::<SnapshotManifest>(&existing.body)
                    && cur.snapshot_txid >= txid {
                        return Ok(Some((cur, None)));
                    }
                let mut cas_manifest = manifest.clone();
                let prev: SnapshotManifest = serde_json::from_slice(&existing.body)
                    .map_err(|e| VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}"))))?;
                if manifest.chunks.iter().any(|c| prev.has_replaced(c)) {
                    return Ok(Some((prev, None))); // others have just compacted, and the next one starts from there
                }
                if prev.wrapped_dek.is_some() {
                    cas_manifest.wrapped_dek = prev.wrapped_dek.clone();
                }
                cas_manifest.keep_from(&prev);
                let cas_bytes = serde_json::to_vec(&cas_manifest).unwrap();
                restore_base::keep(s3.as_ref(), &mkey, &existing)?;
                ours.stay();
                match s3.put_if_match(&mkey, cas_bytes, &existing.etag) {
                    Ok(_) => {
                        release_retired_branch_pins(
                            s3.as_ref(),
                            prefix_slash,
                            &prev.parent_prefixes,
                            &cas_manifest.parent_prefixes,
                        );
                        Ok(Some((cas_manifest, Some(prev.chunks))))
                    }
                    Err(S3Error::PreconditionFailed(_)) => Ok(None),
                    Err(e) => {
                        // Ambiguous 503 recovery: if our CAS PUT actually landed in S3 before
                        // the 503 response, release any newly retired parent branch pins!
                        if let Ok(prev) = serde_json::from_slice::<SnapshotManifest>(&existing.body)
                            && !prev.parent_prefixes.is_empty()
                        {
                            for _ in 0..4 {
                                if let Ok(live) = s3.get_object(&mkey) {
                                    if let Ok(cur) =
                                        serde_json::from_slice::<SnapshotManifest>(&live.body)
                                    {
                                        release_retired_branch_pins(
                                            s3.as_ref(),
                                            prefix_slash,
                                            &prev.parent_prefixes,
                                            &cur.parent_prefixes,
                                        );
                                    }
                                    break;
                                }
                            }
                        }
                        Err(VfsError::S3(e))
                    }
                }
            }
            Err(e) => Err(VfsError::S3(e)),
        }
    };
    // All pieces are up. If the bucket is out for a moment just now, only this step is repeated, not the whole upload. Each time, it looks
    // first: ours can have landed without an answer, or somebody else's has. But a bucket that gives no answer has kept this thread for two
    // minutes by then, because the client asks four times by itself. So not after that.
    let (mut conflicts, mut pauses) = (0, [250, 1_000, 2_000].map(Duration::from_millis).into_iter());
    let began = Instant::now();
    let (applied_manifest, replaced) = loop {
        match swap() {
            Ok(Some(done)) => break done,
            Ok(None) if conflicts < 3 => conflicts += 1,
            Ok(None) => return Err(VfsError::Fenced),
            Err(e) => match pauses.next() {
                Some(pause) if began.elapsed() < Duration::from_secs(10) && matches!(&e, VfsError::S3(e) if e.is_retryable()) => {
                    std::thread::sleep(pause);
                }
                // Somebody else's write is still under way. That's no outage.
                _ if matches!(&e, VfsError::S3(e) if e.is_refused_for_now()) => {
                    warn!(key = %mkey, error = %e, "the cleanup has given up, because the bucket says each time that somebody else is just writing the manifest");
                    return Err(VfsError::Fenced);
                }
                _ => return Err(ours.unless_answered(e)),
            },
        }
    };

    let snap_txid = applied_manifest.snapshot_txid;
    let cutoff = snap_txid.saturating_sub(retain_txids.max(1));

    // BEFORE deleting any superseded LTX files, re-point live PageIndex base chunks so in-flight
    // readers in this process never hit a 404 on a deleted LTX frame!
    // Never regress newer base chunks (e.g. from a newer CHUNK_COMMIT or compaction) and always
    // trim to `g.commit_pages` so VACUUM-truncated pages are never resurrected!
    if let Some(weak) = db_weak
        && let Some(arc) = weak.upgrade()
        && !applied_manifest.chunks.is_empty()
        && applied_manifest.snapshot_txid == txid
    {
        let mut g = arc.lock();
        if txid > g.page_index.base_snapshot_txid() && g.last_compacted_txid <= txid {
            // The same number proves nothing: it can be somebody else's snapshot, or we have loaded another database meanwhile.
            if replaced.is_none() || !g.page_index.goes_on_from(index, txid) {
                g.page_index.is_unproven();
            }
            g.page_index.set_base_chunks_at(
                applied_manifest.chunk_pages,
                applied_manifest.chunks.clone(),
                txid,
            );
            let cp = g.commit_pages;
            g.page_index.prune_overlay_up_to_txid(txid);
            g.page_index.retain_up_to(cp);
            g.last_compacted_txid = g.last_compacted_txid.max(txid);
            g.compactions += 1;
            g.had_manifest = true;
            if hotlist_enabled {
                g.structural_pages = discovered_structural;
                g.manifest_hot_ranges = applied_manifest.hot_page_ranges.clone();
            }
            drop(g);
            // Reads went on meanwhile, and what they have fetched is in the disk cache under its old name. As the youngest, it would push out the new pages. What was
            // there before goes by age: an open read of another connection can still need it, and its file may soon be gone from the bucket. With `sync=strict`, each
            // connection has a state of its own. It still knows the old names, and its next read can begin with them, too. So nothing is forgotten then.
            let its_cache = disk_cache.map(|l2| Arc::as_ptr(l2) as usize);
            let is_another = |open: &OpenDb| open.disk_cache == its_cache && open.prefix.trim_matches('/') == prefix_slash.trim_matches('/') && !open.db.ptr_eq(weak);
            let others_know_them = open_dbs().lock().iter().any(|open| is_another(open) && open.strong_count() > 0);
            for chunk in applied_manifest.chunks.iter().filter(|chunk| chunk.txid == txid && !others_know_them) {
                let first = chunk.chunk_idx * applied_manifest.chunk_pages + 1;
                for loc in (first..first + chunk.page_count).filter_map(|pgno| index.get(pgno)) {
                    if let Some(l2) = disk_cache {
                        l2.forget_since(age_before, &l2_scoped_key(s3_bucket, &loc.key, loc.file, object_tags), loc.start);
                    }
                }
            }
        }
    }

    still_ours()?;
    let gc = gc_and_rollup_ltx_history_with_config(
        &s3,
        &format!("{prefix_slash}ltx/"),
        &format!("{prefix_slash}snapshots/"),
        &applied_manifest,
        replaced.as_deref(),
        cutoff,
        retain_duration_secs,
        encryption_key,
        false,
        false,
        rollup,
    )?;
    let total_reduced = gc.deleted_ltx_files + gc.deleted_snapshot_files + gc.rolled_up_ltx_files;
    if total_reduced > 0
        && let Some(weak) = db_weak
            && let Some(arc) = weak.upgrade() {
                arc.lock().gc_deleted_files += total_reduced;
            }
    Ok(CompactGcReport {
        manifest: applied_manifest,
        deleted_ltx_files: gc.deleted_ltx_files,
        deleted_snapshot_files: gc.deleted_snapshot_files,
        rolled_up_ltx_files: gc.rolled_up_ltx_files,
        cannot_delete: gc.cannot_delete,
    })
}

/// Shared handle registered with our custom SQLite VFS.
#[derive(Clone)]
struct S3DbState {
    inner: Arc<Mutex<DbInner>>,
    fast_read: Arc<RwLock<FastReadState>>,
    fast_read_hits: Arc<AtomicU64>,
    /// A handle must not be used in a forked child: it holds the parent's lease, staged commits,
    /// locks and file offsets.
    made_in: MadeIn,
    /// Counts the connections, see `DbInner::connections`.
    _connection: Arc<()>,
}

impl S3DbState {
    fn from_inner(inner: Arc<Mutex<DbInner>>) -> Self {
        let (fast_read, fast_read_hits, connection) = {
            let g = inner.lock();
            g.sync_fast_read();
            (Arc::clone(&g.fast_read), Arc::clone(&g.fast_read_hits), Arc::clone(&g.connections))
        };
        Self {
            inner,
            fast_read,
            fast_read_hits,
            made_in: MadeIn::this_process(),
            _connection: connection,
        }
    }

    /// Whether a forked child inherited this handle. If so, says why the call fails.
    fn is_inherited(&self) -> bool {
        if self.made_in.is_this_process() {
            return false;
        }
        report_inherited_handle();
        true
    }

    /// Lock-free reads don't check for a fork: SQLite takes a lock before it reads, and `main_lock`
    /// checks. That leaves a read that was under way during the fork. It may find a lock that is
    /// held by a thread of the parent, and gets `None` instead of waiting forever.
    #[inline]
    fn lock_fast_read(&self) -> Option<RwLockReadGuard<'_, FastReadState>> {
        match self.fast_read.try_read() {
            Some(guard) => Some(guard),
            None if self.made_in.is_this_process() => Some(self.fast_read.read()),
            None => None,
        }
    }
}

/// How long a line for stderr may wait for its reader.
const STDERR_WAIT: Duration = Duration::from_secs(1);

/// See [`litebucket_cas::stderr::say_soon`]. For whoever holds a database's lock, or renews its lease.
pub(crate) fn say_soon(line: &str) -> bool {
    #[cfg(test)]
    WHILE_SAYING.with_borrow_mut(|act| act.iter_mut().for_each(|act| act(line)));
    litebucket_cas::stderr::say_soon(line)
}

/// See [`litebucket_cas::stderr::say`]. NEVER with a lock in hand that a commit, an upload or a lease needs: that is for `say_soon`.
pub fn say_on_stderr(line: &str, until: Instant) -> bool {
    #[cfg(test)]
    WHILE_SAYING.with_borrow_mut(|act| act.iter_mut().for_each(|act| act(line)));
    litebucket_cas::stderr::say(line, until)
}

/// The bucket's error can be a whole page from a proxy. Then there may be no room for it on stderr, and writing would wait for good.
fn in_short(why: &str) -> String {
    why.chars().map(|c| if c.is_control() { ' ' } else { c }).take(300).collect()
}

/// Why a replicator refuses to upload. Nothing changes by itself then, and every pass fails with the same words, about once a second.
/// So they are said at once, and then every five minutes.
#[derive(Default)]
pub struct Refusals(HashMap<(String, String), Instant>);

impl Refusals {
    pub fn is_one(error: &str) -> bool {
        ["refusing to overwrite populated remote DB", "NOTHING IS UPLOADED"].iter().any(|why| error.contains(why))
    }

    /// Without the numbers: a refused database can grow at every pass, and that is no other reason.
    pub fn is_due(&mut self, prefix: &str, error: &str, now: Instant) -> bool {
        let said = (prefix.to_string(), error.replace(|c: char| c.is_ascii_digit(), ""));
        let due = self.0.get(&said).is_none_or(|at| now.duration_since(*at) >= Duration::from_secs(300));
        if due {
            self.0.insert(said, now);
        }
        due
    }
}

/// SQLite has a fixed text for each error code, so the reason goes to [`last_vfs_error`] and, once
/// per process, to stderr.
#[cold]
fn report_inherited_handle() {
    const WHY: &str = "this connection was opened before fork() and can't be used in the child \
                       process: open a new one there";
    static SAID: AtomicBool = AtomicBool::new(false);
    set_last_vfs_error(WHY);
    if !SAID.swap(true, Ordering::Relaxed) {
        say_on_stderr(WHY, Instant::now() + STDERR_WAIT);
    }
}

/// SQLite only says "unable to open database file", and that sounds as if the database were gone. Every five minutes at most for the same kind of
/// error: during an outage, an app can try it with each request and for a thousand customers.
#[cold]
fn say_why_nothing_opens(path: &str, why: &VfsError) {
    static SAID: PerProcess<Mutex<HashMap<String, Instant>>> = PerProcess::new();
    let kind = match why {
        VfsError::S3(S3Error::Status { status, .. }) => status.to_string(),
        VfsError::S3(error) => format!("{:?}", std::mem::discriminant(error)),
        error => format!("{:?}", std::mem::discriminant(error)),
    };
    let (why, now) = (why.to_string(), Instant::now());
    let mut said = SAID.get_or_init(Mutex::default).lock();
    if said.get(&kind).is_some_and(|last| now - *last < Duration::from_secs(300)) || has_its_own_line(&why) {
        return;
    }
    said.insert(kind, now);
    drop(said);
    let line = format!("'{}' can't be opened: {}. SQLite only says \"unable to open database file\" about this", path.trim_matches('/'), in_short(&why));
    say_soon(&line); // SQLite is in the middle of opening, and with a shared cache, all other openings wait for that
}

/// `litebucket run` sets it for its app, and relies on it.
fn lease_is_asked_for() -> bool {
    env_flag("LITEBUCKET_WRITE_LEASE")
}

/// Before the first commit without the write lease: says so if the variable asks for one, or somebody else has one, once per
/// database and process. Costs one small GET.
#[cold]
fn warn_if_others_use_the_lease(s3: &dyn BlockingObjectStore, lock_key: &str) {
    static LOOKED: PerProcess<Mutex<HashSet<String>>> = PerProcess::new();
    let first = LOOKED.get_or_init(Mutex::default).lock().insert(lock_key.to_string());
    if first && lease_is_asked_for() {
        let db = lock_key.trim_end_matches("/write_lock.json");
        let line = format!(
            "{db}: LITEBUCKET_WRITE_LEASE asks for the write lease, but this process has opened the database without it. If another server \
             writes at the same time, commits that said OK can be lost. Look for write_lease=0 in the address, or for the option in the code"
        );
        say_soon(&line);
    } else if first
        && let Ok(obj) = s3.get_object(lock_key)
        && let Ok(rec) = serde_json::from_slice::<WriteLockRecord>(&obj.body)
        && !rec.owner.is_empty()
        && rec.expires_at_ms > s3.unix_ms()
    {
        let db = lock_key.trim_end_matches("/write_lock.json");
        let line = format!(
            "{db}: another process uses the write lease for this database: set LITEBUCKET_WRITE_LEASE=1 here too, or \
             commits can be lost"
        );
        say_soon(&line);
    }
}

// Every global with state is `PerProcess`: a forked child that found its parent's databases here
// would commit, flush and hold the lease under the parent's node id.
static REGISTRY: PerProcess<RwLock<HashMap<String, S3DbState>>> = PerProcess::new();
static SHARED_BATCHED: PerProcess<RwLock<HashMap<String, Weak<Mutex<DbInner>>>>> = PerProcess::new();
static OPEN_DBS: PerProcess<Mutex<Vec<OpenDb>>> = PerProcess::new();
/// Databases that were closed with commits that said OK and could not be uploaded. Nothing else holds
/// them, and the background uploader goes on trying.
static UNSAVED: PerProcess<Mutex<Vec<Arc<Mutex<DbInner>>>>> = PerProcess::new();
/// With this many of them, batched commits are refused. Each holds less than `flush_max_pages`, 256 KB by
/// default, and as much again while an upload is under way.
const MAX_UNSAVED: usize = 100;
/// [`place`] of those whose commits were lost in the end. The next flush there reports it.
static LOST_WHILE_CLOSED: PerProcess<Mutex<HashSet<String>>> = PerProcess::new();
static VFS_INIT: Once = Once::new();

static OPEN_IN_FLIGHT: PerProcess<Mutex<HashMap<String, Arc<OpenFlight>>>> = PerProcess::new();

struct OpenFlight {
    done: Mutex<bool>,
    cvar: Condvar,
}

impl OpenFlight {
    fn new() -> Self {
        Self {
            done: Mutex::new(false),
            cvar: Condvar::new(),
        }
    }

    fn wait(&self) {
        let mut done = self.done.lock();
        while !*done {
            done = self.cvar.wait(done);
        }
    }

    fn finish(&self) {
        *self.done.lock() = true;
        self.cvar.notify_all();
    }
}

struct OpenFlightGuard {
    key: String,
    flight: Arc<OpenFlight>,
}

impl Drop for OpenFlightGuard {
    fn drop(&mut self) {
        open_in_flight().lock().remove(&self.key);
        self.flight.finish();
    }
}

fn open_in_flight() -> &'static Mutex<HashMap<String, Arc<OpenFlight>>> {
    OPEN_IN_FLIGHT.get_or_init(|| Mutex::new(HashMap::new()))
}

fn registry() -> &'static RwLock<HashMap<String, S3DbState>> {
    REGISTRY.get_or_init(|| RwLock::new(HashMap::new()))
}

fn shared_batched() -> &'static RwLock<HashMap<String, Weak<Mutex<DbInner>>>> {
    SHARED_BATCHED.get_or_init(|| RwLock::new(HashMap::new()))
}

/// An open database, and its prefix, which never changes and can be read while the database is busy.
#[derive(Clone)]
struct OpenDb {
    prefix: String,
    /// The address of the one that it uses.
    disk_cache: Option<usize>,
    db: Weak<Mutex<DbInner>>,
}

impl OpenDb {
    fn strong_count(&self) -> usize {
        self.db.strong_count()
    }
    fn upgrade(&self) -> Option<Arc<Mutex<DbInner>>> {
        self.db.upgrade()
    }
}

fn open_dbs() -> &'static Mutex<Vec<OpenDb>> {
    OPEN_DBS.get_or_init(|| Mutex::new(Vec::new()))
}

/// The open databases with this prefix, or all of them. Nobody may wait for a database while the list is locked: whoever
/// opens one, or asks for the status, needs the list too.
fn open_dbs_with(prefix: Option<&str>) -> Vec<Arc<Mutex<DbInner>>> {
    let clean = prefix.map(name_in_bucket);
    let clean = clean.as_deref().map(|p| p.trim_matches('/'));
    let mut list = open_dbs().lock();
    list.retain(|open| open.strong_count() > 0);
    let wanted = |open: &&OpenDb| clean.is_none_or(|clean| open.prefix.trim_matches('/') == clean);
    list.iter().filter(wanted).filter_map(OpenDb::upgrade).collect()
}

fn unsaved() -> &'static Mutex<Vec<Arc<Mutex<DbInner>>>> {
    UNSAVED.get_or_init(Mutex::default)
}

fn lost_while_closed() -> &'static Mutex<HashSet<String>> {
    LOST_WHILE_CLOSED.get_or_init(Mutex::default)
}

/// Endpoint, bucket and prefix. One process can have the same prefix open in two buckets.
fn place(db: &DbInner) -> String {
    format!("{}|{}", db.s3.bucket_scope().unwrap_or_default(), db.prefix)
}

/// `false` if it is in the list already.
fn hold_unsaved(inner: &Arc<Mutex<DbInner>>) -> bool {
    let mut list = unsaved().lock();
    let new = !list.iter().any(|db| Arc::ptr_eq(db, inner));
    if new {
        list.push(Arc::clone(inner));
    }
    new
}

/// A connection was closed, and its last upload failed.
fn keep_until_saved(inner: &Arc<Mutex<DbInner>>) {
    // Without a background uploader, nobody would try again, and it would stay on the list for good.
    if inner.lock().flush_interval_ms == 0 {
        let g = inner.lock();
        let commits = g.commits_that_wait();
        // Another connection that is open can still upload them.
        let is_the_last = Arc::strong_count(&g.connections) == 2;
        if is_the_last && commits > 0 {
            let line = format!(
                "{}: closed, and the upload of commits that said OK isn't confirmed: up to {commits}. Nobody tries it again, so they may \
                 be lost. Look for their rows before you write them again.",
                g.prefix.trim_matches('/')
            );
            drop(g);
            say_on_stderr(&line, Instant::now() + STDERR_WAIT);
        }
        return;
    }
    if !hold_unsaved(inner) {
        return;
    }
    let_go_if_saved(inner); // The background uploader may just have done it.
    let waiting = {
        let g = inner.lock();
        (!g.unsettled_commits.is_empty()).then(|| g.prefix.clone())
    };
    if let Some(prefix) = waiting {
        let line = format!(
            "{prefix}: closed while commits that said OK could not be uploaded. This process keeps them and goes on trying"
        );
        say_on_stderr(&line, Instant::now() + STDERR_WAIT);
    }
}

/// After every upload, and whenever a connection is closed.
fn let_go_if_saved(inner: &Arc<Mutex<DbInner>>) {
    let db = {
        let mut list = unsaved().lock();
        let Some(at) = list.iter().position(|db| Arc::ptr_eq(db, inner)) else { return };
        list.swap_remove(at)
    };
    // Only now that it is off the list: somebody may open it, commit and close it again at any time, and
    // relies on the list if it is on it.
    let waiting = {
        let mut g = inner.lock();
        let waiting = !g.unsettled_commits.is_empty();
        if !waiting && g.loss_unreported {
            // Still with the lock: a flush in between would find the report in neither place, and say OK.
            lost_while_closed().lock().insert(place(&g));
            g.loss_unreported = false;
        }
        waiting
    };
    if waiting {
        // Nobody has it open, and the upload doesn't need its page cache. A shared cache has one limit for
        // all databases, and with it the app can go on during the outage when it opens this one again.
        if Arc::strong_count(inner) == 2
            && let DbPageCache::Local(pages) = &mut inner.lock().cache
        {
            pages.clear();
        }
        hold_unsaved(inner);
        return;
    }
    drop(db);
    release_write_lease_if_nobody_is_there(inner);
}

struct AtomicClearGuard(Arc<AtomicBool>);
impl Drop for AtomicClearGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// What became of batched commits that SQLite has already reported as committed. Commits uploaded in
/// the same LTX object share one fate, which is settled once and never changes again.
type CommitFate = Arc<AtomicU8>;
const COMMIT_PENDING: u8 = 0;
const COMMIT_DURABLE: u8 = 1;
/// Dropped from RAM before it reached the bucket, because another writer took over.
const COMMIT_LOST: u8 = 2;
/// Waits like `COMMIT_PENDING`, but hasn't said OK: `COMMIT` itself does the upload, and tells the app. It has sent
/// off everything that waited before it, so it never shares its fate with commits that had said OK.
const COMMIT_UPLOADS_ITSELF: u8 = 3;

fn is_lost(fate: &CommitFate) -> bool {
    fate.load(Ordering::Acquire) == COMMIT_LOST
}

/// What a flush says about a lost commit, in every language. Neither the text nor the result code
/// (`SQLITE_ABORT_ROLLBACK`) may look like a conflict ("busy", "locked", "412"): code that repeats on
/// those would write its last row twice when the lost commit is an earlier one.
const LOST_COMMIT: &CStr = c"LITEBUCKET_LOST_COMMIT: another writer took over, and a commit made since the last flush is gone. It can be an earlier one than the last, so check what is there before you write again.";

/// The text for an error that a flush returned. Bindings show it instead of [`VfsError::Fenced`]'s own.
pub fn flush_error_message(error: &VfsError) -> String {
    match error {
        VfsError::Fenced => LOST_COMMIT.to_string_lossy().into_owned(),
        error => error.to_string(),
    }
}

/// Functions of the SQLite that uses the VFS. Memory that it frees has to come from it, and only it knows its connections.
#[derive(Clone, Copy)]
pub struct HostSqlite {
    /// Copies a text into memory that SQLite can free.
    pub text: unsafe extern "C" fn(*const c_char) -> *mut c_char,
    /// `sqlite3_db_filename`.
    pub db_filename: unsafe extern "C" fn(*mut ffi::sqlite3, *const c_char) -> *const c_char,
    /// `sqlite3_txn_state`, or -2 before SQLite 3.34, which doesn't have it.
    pub txn_state: unsafe extern "C" fn(*mut ffi::sqlite3, *const c_char) -> c_int,
    /// Whether a page that is missing may interrupt what runs right now. If not, it's an I/O error, and that ends the transaction.
    pub may_interrupt: unsafe extern "C" fn(*mut ffi::sqlite3) -> c_int,
}

/// The SQLite that loaded this library as an extension: the VFS it was given, and its functions. No lock: a child that is forked
/// while the parent writes this would wait for it for good.
static HOST: std::sync::atomic::AtomicPtr<(usize, HostSqlite)> = std::sync::atomic::AtomicPtr::new(ptr::null_mut());

/// Call this before `vfs` is registered in another SQLite than the one linked in here.
pub fn set_host_sqlite(vfs: *mut ffi::sqlite3_vfs, host: HostSqlite) {
    HOST.store(Box::into_raw(Box::new((vfs as usize, host))), Ordering::Release); // once per load, and never freed
}

unsafe extern "C" fn own_sqlite_text(text: *const c_char) -> *mut c_char {
    unsafe { ffi::sqlite3_mprintf(c"%s".as_ptr(), text) }
}

unsafe extern "C" fn own_db_filename(db: *mut ffi::sqlite3, name: *const c_char) -> *const c_char {
    unsafe { ffi::sqlite3_db_filename(db, name) }
}

unsafe extern "C" fn own_txn_state(db: *mut ffi::sqlite3, name: *const c_char) -> c_int {
    unsafe { ffi::sqlite3_txn_state(db, name) }
}

/// **Only a query that is alone,** in a transaction that the app has begun. SQLite doesn't say which statement asks for a page. If there are two, the other
/// one can be half through with something that it writes, and that must not be saved. Full-text search, an R-Tree, and a function of the app with SQL of
/// its own always read with a second statement.
///
/// **Or statements that write, and beside them nothing but blobs that are read.** That's how FTS5 reads during a write (see `no_such_page`). A function of the
/// app that reads a blob during a write looks the same. It hears of the error. If it keeps that to itself, the write goes on with what the function gives,
/// as after any other error in a function. After an I/O error, SQLite would end that transaction all the same.
///
/// A statement counts from its first step until it's done or reset, also while it only holds a row. A query has a text and gives columns. An open blob has
/// no text. `ROLLBACK TO` only reads for SQLite, too, but if it stops half-way, the transaction has to end: it gives no columns. With a shared cache, only
/// this connection's statements count, and only its transaction would end.
unsafe extern "C" fn own_may_interrupt(db: *mut ffi::sqlite3) -> c_int {
    unsafe {
        let (mut queries, mut blobs, mut writes) = (0, 0, false);
        let mut statement = ffi::sqlite3_next_stmt(db, ptr::null_mut());
        while !statement.is_null() {
            if ffi::sqlite3_stmt_busy(statement) != 0 {
                if ffi::sqlite3_stmt_readonly(statement) == 0 {
                    writes = true;
                } else if ffi::sqlite3_sql(statement).is_null() {
                    blobs += 1;
                } else if ffi::sqlite3_column_count(statement) == 0 {
                    return 0;
                } else {
                    queries += 1;
                }
            }
            statement = ffi::sqlite3_next_stmt(db, statement);
        }
        c_int::from(if writes { queries == 0 && blobs > 0 } else { queries == 1 && blobs == 0 && ffi::sqlite3_get_autocommit(db) == 0 })
    }
}

fn sqlite_for(vfs: *mut ffi::sqlite3_vfs) -> HostSqlite {
    let own = HostSqlite { text: own_sqlite_text, db_filename: own_db_filename, txn_state: own_txn_state, may_interrupt: own_may_interrupt };
    // Somebody can register a copy of our VFS under another name. Only what is registered in our own SQLite belongs to it.
    let is_own = || [c"litebucket", c"litebucket-router"].iter().any(|name| unsafe { ffi::sqlite3_vfs_find(name.as_ptr()) } == vfs);
    let host = unsafe { HOST.load(Ordering::Acquire).as_ref() };
    host.filter(|(host, _)| *host == vfs as usize || !is_own()).map_or(own, |(_, host)| *host)
}

/// How often this process lost commits of a database, and how many that had said OK, by prefix. Outlives the open
/// database.
fn losses_by_prefix() -> &'static Mutex<HashMap<String, (u64, u64)>> {
    static LOSSES: PerProcess<Mutex<HashMap<String, (u64, u64)>>> = PerProcess::new();
    LOSSES.get_or_init(Mutex::default)
}

/// How often this process has lost batched commits of the database at `prefix` to another writer.
///
/// For callers that commit on one thread and flush on another: read it before the first write, and pass
/// it to [`flush_prefix_since`].
pub fn lost_commits_for_prefix(prefix: &str) -> u64 {
    losses_by_prefix().lock().get(prefix.trim_matches('/')).map_or(0, |(times, _)| *times)
}

/// How many batched commits of the database at `prefix` said OK in this process and were then lost to another writer.
///
/// Counts a loss once this process has noticed it, and remembers it after the database was closed. It can be too high:
/// an upload that got no answer may have landed, and once a snapshot has passed it, nobody can tell. So look for the
/// rows before you write them again. [`all_open_dbs_prometheus_metrics`] has it for open databases, as
/// `litebucket_lost_commits_total`.
pub fn number_of_lost_commits(prefix: &str) -> u64 {
    losses_by_prefix().lock().get(prefix.trim_matches('/')).map_or(0, |(_, commits)| *commits)
}

/// What a connection or a thread knows about its batched commits since a flush last reported on them.
struct OwnCommits {
    /// Fate of its last commit, or of the first one that was lost.
    fate: CommitFate,
    /// A flush has returned the loss. Holds until the next transaction.
    reported: bool,
}

impl OwnCommits {
    /// The last commit usually speaks for those before it, because a fence drops all that wait. It says
    /// nothing about one that was lost before it was made: that loss stays until a flush reports it.
    fn add(own: Option<Self>, fate: &CommitFate) -> Self {
        own.filter(|own| is_lost(&own.fate) && !own.reported)
            .unwrap_or_else(|| Self { fate: Arc::clone(fate), reported: false })
    }
}

thread_local! {
    /// The calling thread's batched commits, by database.
    static THREAD_COMMITS: std::cell::RefCell<Vec<(Weak<Mutex<DbInner>>, OwnCommits)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn add_thread_commit(inner: &Arc<Mutex<DbInner>>, fate: &CommitFate) {
    let _ = THREAD_COMMITS.try_with(|commits| {
        let mut commits = commits.borrow_mut();
        let own = commits.iter().position(|(db, _)| std::ptr::eq(db.as_ptr(), Arc::as_ptr(inner)));
        let own = own.map(|i| commits.swap_remove(i).1);
        commits.retain(|(db, own)| db.strong_count() > 0 && own.fate.load(Ordering::Acquire) != COMMIT_DURABLE);
        commits.push((Arc::downgrade(inner), OwnCommits::add(own, fate)));
    });
}

/// The calling thread has just been told that `fate` is a loss.
fn mark_thread_loss_reported(fate: &CommitFate) {
    let _ = THREAD_COMMITS.try_with(|commits| {
        for (_, own) in commits.borrow_mut().iter_mut() {
            own.reported |= Arc::ptr_eq(&own.fate, fate);
        }
    });
}

/// A transaction on `inner` starts on this thread: a loss that the thread was told about is behind it.
fn take_reported_thread_loss(inner: &Arc<Mutex<DbInner>>) -> Option<CommitFate> {
    THREAD_COMMITS
        .try_with(|commits| {
            let mut commits = commits.borrow_mut();
            let told = commits
                .iter()
                .position(|(db, own)| own.reported && std::ptr::eq(db.as_ptr(), Arc::as_ptr(inner)))?;
            Some(commits.swap_remove(told).1.fate)
        })
        .unwrap_or(None)
}

/// Upload everything staged on `inner`, and fail if a commit that this flush speaks for was lost:
/// `own` (see [`OwnCommits`]), or any commit that was still waiting when the flush began.
///
/// An empty buffer alone proves nothing. The background uploader is usually the first to find out
/// that another writer took over. It drops the commits, and the flush after it has nothing to do.
fn flush_and_confirm(
    inner: &Arc<Mutex<DbInner>>,
    own: Option<&CommitFate>,
) -> Result<bool, VfsError> {
    let (newest, idle) = {
        let g = inner.lock();
        // One that uploads itself hasn't said OK. What becomes of it is its own answer.
        let newest = g.unsettled_commits.last().filter(|_| !g.waits_for_an_open_commit()).map(|(_, _, fate, _)| Arc::clone(fate));
        (newest, !g.has_staged() && g.flushing_pages.is_empty())
    };
    // Once is enough for what waits now. Until nothing waits any more may be never: others go on writing.
    // While draining it ends, because every new commit uploads itself. One that began before that can still
    // say OK from memory, and nobody may come after us to upload it.
    let uploaded = match idle {
        true => false,
        false if is_draining() => drain_all_staged_unlocked(inner, false)?,
        false => flush_staged_unlocked(inner)?,
    };
    for fate in own.into_iter().chain(&newest) {
        match fate.load(Ordering::Acquire) {
            COMMIT_DURABLE => {}
            COMMIT_LOST => return Err(VfsError::Fenced),
            _ => return Err(VfsError::S3(S3Error::Config("commit is not known to be durable".into()))),
        }
    }
    Ok(uploaded)
}

type FlushDb = fn(&Arc<Mutex<DbInner>>) -> Result<bool, VfsError>;

/// [`flush_and_confirm`] for a caller that names the database and not its connection.
///
/// Speaks for the calling thread's commits. A thread without any gets the loss of anybody's commits,
/// once: it may be flushing on behalf of the thread that made them.
fn flush_db_and_confirm(inner: &Arc<Mutex<DbInner>>) -> Result<bool, VfsError> {
    let own = THREAD_COMMITS
        .try_with(|commits| {
            let commits = commits.borrow();
            let own = commits.iter().find(|(db, _)| std::ptr::eq(db.as_ptr(), Arc::as_ptr(inner)));
            own.map(|(_, own)| Arc::clone(&own.fate))
        })
        .unwrap_or(None);
    let mut result = flush_and_confirm(inner, own.as_ref());
    let mut g = inner.lock();
    if own.is_none()
        && result.is_ok()
        && (lost_while_closed().lock().remove(&place(&g)) || g.loss_unreported)
    {
        result = Err(VfsError::Fenced);
    }
    if matches!(result, Err(VfsError::Fenced)) {
        g.loss_unreported = false;
        drop(g);
        if let Some(own) = own.filter(is_lost) {
            mark_thread_loss_reported(&own);
        }
    }
    result
}

#[inline]
fn page1_change_counter(page1: &[u8]) -> Option<u32> {
    if page1.len() >= 28 {
        Some(u32::from_be_bytes([page1[24], page1[25], page1[26], page1[27]]))
    } else {
        None
    }
}

/// Extract SQLite's validated in-header database size from Page 1 (bytes `28..32`), in *our* pages. SQLite counts in its
/// own, and an app can choose another size for those: with `PRAGMA page_size`, or by copying such a file into the bucket.
/// Per SQLite file format spec §1.3.4, this field is valid iff it is non-zero AND the 4-byte
/// File Change Counter (bytes `24..28`) equals the 4-byte version-valid-for number (bytes `92..96`).
/// Allows `VACUUM` shrinks to commit their final `commit_pages` atomically inside `xSync`
/// (one single LTX frame instead of a half-truncated `xSync` followed by a 0-page `xTruncate`).
#[inline]
fn page1_validated_db_size(page1: &[u8]) -> Option<u32> {
    if page1.len() < 96 || page1[24..28] != page1[92..96] {
        return None;
    }
    let db_size = u32::from_be_bytes([page1[28], page1[29], page1[30], page1[31]]);
    let bytes = u64::from(db_size) * u64::from(crate::local_snapshot::page_size_of(page1));
    u32::try_from(bytes.div_ceil(page1.len() as u64)).ok().filter(|&pages| pages > 0)
}

/// Lock-free `xSync` commit: holds `inner.lock()` only for sub-millisecond in-memory encoding
/// and index updates, releasing the mutex across the blocking S3 `PUT If-None-Match: *` so
/// concurrent readers in the same process continue reading L1/L2 pages at sub-millisecond speed!
fn sync_commit_unlocked(inner: &Arc<Mutex<DbInner>>, overtaken: bool) -> Result<(), VfsError> {
    let mut g = inner.lock();
    if g.pin_txid.is_some() {
        return Err(VfsError::Fenced);
    }
    if g.failed_sync_in_txn && !g.mutant_hooks.disable_rollback_sync_suppression {
        if !g.mutant_hooks.skip_dirty_clear_on_fence {
            g.dirty_pages.clear();
            g.pending_truncate_pages = None;
        }
        g.failed_sync_in_txn = false; // `locking_mode=EXCLUSIVE` never unlocks to say so
        return Ok(());
    }
    // Only here, never in `xWrite`: that can be a rollback, and SQLite would stop halfway through it.
    if overtaken || g.sync_mode == SyncMode::Batched && g.fenced {
        g.dirty_pages.clear();
        g.pending_truncate_pages = None;
        g.failed_sync_in_txn = true;
        return Err(VfsError::Fenced);
    }
    if g.dirty_pages.is_empty() && g.pending_truncate_pages.is_none() {
        return Ok(());
    }

    // DEFENSE-IN-DEPTH CORRUPTION BARRIER #1:
    // Verify the database state `(commits, pager_reset_gen)` has NOT advanced since this
    // writer validated its SQLite `PCache` and acquired `RESERVED`.
    let base_mismatch = g.writer_base_commits != Some(g.commits)
        || g.writer_base_reset_gen != Some(g.pager_reset_gen);
    if base_mismatch && !g.mutant_hooks.skip_cache_invalidation {
        tracing::error!(
            prefix = %g.prefix,
            commits = g.commits,
            writer_base_commits = ?g.writer_base_commits,
            pager_reset_gen = g.pager_reset_gen,
            writer_base_reset_gen = ?g.writer_base_reset_gen,
            "BLOCKED STALE WRITER COMMIT: DB state advanced after RESERVED lock"
        );
        g.dirty_pages.clear();
        g.pending_truncate_pages = None;
        g.fenced = true;
        g.fenced_events += 1;
        g.stale_pcache_blocks += 1;
        g.failed_sync_in_txn = true;
        g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
        g.lease_held_until = None;
        g.lease_etag = None;
        g.sync_fast_read();
        return Err(VfsError::Fenced);
    }

    // DEFENSE-IN-DEPTH CORRUPTION BARRIER #2 (Page 1 File Change Counter Monotonicity):
    // Every SQLite commit on a non-empty DB increments Page 1 bytes `24..28` (`change_counter`).
    // A stale SQLite `PCache` writing on top of a newer remote commit produces `new_cc <= prev_cc`
    // (or writes without ever reading Page 1 at `current_txid`). Hard-fence BEFORE uploading a
    // single byte to S3/R2!
    let page1_dirty = g
        .dirty_pages
        .get(1)
        .map_err(|e| VfsError::S3(S3Error::Config(format!("dirty spill read error: {e}"))))?;
    let new_page1_cc = page1_dirty.as_deref().and_then(page1_change_counter);
    let new_page1_db_size = page1_dirty.as_deref().and_then(page1_validated_db_size);
    if g.commit_pages > 0
        && !g.mutant_hooks.skip_cache_invalidation
        && let Some(new_cc) = new_page1_cc
    {
        let prev_cc = g
            .staged_pages
            .get(&1)
            .and_then(|p| page1_change_counter(p))
            .or_else(|| g.flushing_pages.get(&1).and_then(|p| page1_change_counter(p)))
            .or_else(|| g.cache.peek_with(1, page1_change_counter).flatten())
            .or(g.last_committed_change_counter);
        let stale_cc = match prev_cc {
            None => true,
            Some(prev) => {
                let delta = new_cc.wrapping_sub(prev);
                delta == 0 || delta > 64
            }
        };
        if stale_cc {
            tracing::error!(
                prefix = %g.prefix,
                current_txid = g.current_txid,
                prev_change_counter = ?prev_cc,
                new_change_counter = new_cc,
                "BLOCKED STALE SQLITE PCACHE COMMIT: Page 1 File Change Counter did not advance monotonically"
            );
            g.dirty_pages.clear();
            g.pending_truncate_pages = None;
            g.fenced = true;
            g.fenced_events += 1;
            g.stale_pcache_blocks += 1;
            g.failed_sync_in_txn = true;
            g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
            g.lease_held_until = None;
            g.lease_etag = None;
            g.sync_fast_read();
            return Err(VfsError::Fenced);
        }
    }

    // Atomic 1-commit `VACUUM` / `auto_vacuum` shrink:
    // SQLite writes Page 1 with the exact shrunk `db_size` (bytes 28..32, validated by
    // `version_valid_for` at bytes 92..96) BEFORE `xSync`, and only calls `xTruncate` AFTER `xSync`.
    // Adopting `hdr_db_size` right inside `xSync` publishes the shrunk `commit_pages` atomically
    // in ONE single LTX frame instead of leaving a half-truncated intermediate txid in S3/R2!
    if g.pending_truncate_pages.is_none()
        && let Some(hdr_db_size) = new_page1_db_size
        && hdr_db_size < g.effective_pages_for(true)
    {
        g.dirty_pages.retain_up_to(hdr_db_size); // written out while the transaction was larger
        g.pending_truncate_pages = Some(hdr_db_size);
    }

    if g.local.is_some() {
        return g.commit_local(new_page1_cc);
    }
    let made_on = g.pager_reset_gen;

    // Huge transaction path (e.g. bulk load, CREATE INDEX on multi-GB table, or VACUUM):
    // When a single transaction dirties > `snapshot_chunk_pages` (16 MB) or has already spilled
    // to `/tmp`, stream ONLY the touched 16 MB chunks directly into immutable snapshot chunks
    // and commit atomically via `LTX_FLAG_CHUNK_COMMIT` (`PUT If-None-Match: *`) — peak RAM
    // stays bounded to ~32 MB even for a multi-GB single transaction!
    let huge_chunk_commit = g.dirty_pages.is_spilled()
        || g.dirty_pages.len() > (g.snapshot_chunk_pages as usize);
    if huge_chunk_commit {
        if g.has_staged() || !g.flushing_pages.is_empty() {
            // Drain prior small staged/in-flight batched commits first so txid ordering is strictly monotonic.
            drop(g);
            drain_all_staged_unlocked(inner, false)?;
            g = inner.lock();
            g.refuse_if_overtaken(made_on)?;
        }
        let new_commit_pages = g.effective_pages_for(true);
        let next_txid = g.current_txid + 1;
        let s3_bucket = g.s3_bucket.clone();
        let prefix_slash = g.prefix_slash();
        let page_size = g.page_size;
        let chunk_pages = g.snapshot_chunk_pages;
        let s3 = Arc::clone(&g.s3);
        let enc_key = g.encryption_key.clone();
        let own_key = g.manifest_wrapped_dek.clone();
        let disk_cache = g.disk_cache.clone();
        let index_snap = g.page_index.clone();
        let object_tags_snap = g.object_tags.clone();
        let mkey = g.manifest_key();
        let ltx_key = g.ltx_key(next_txid);
        let corrupt_chunk_crc = g.mutant_hooks.corrupt_chunk_commit_manifest_crc;
        let prefix = g.prefix.clone();
        let hotlist_enabled = g.hotlist_enabled;
        let prev_hot_ranges = g.manifest_hot_ranges.clone();
        let prev_structural = g.structural_pages.clone();
        let live_hot = if hotlist_enabled {
            g.cache.hottest_pages(DEFAULT_HOTLIST_MAX_PAGES)
        } else {
            Vec::new()
        };
        let mut dirty_buf = std::mem::replace(
            &mut g.dirty_pages,
            DirtyPageBuffer::new_with_key(page_size, DEFAULT_DIRTY_SPILL_PAGES, enc_key.clone()),
        );
        drop(g);

        let build = |index: &PageIndex, object_tags: &HashMap<Arc<str>, u64>, dirty: &mut DirtyPageBuffer| {
            build_chunked_manifest_and_upload(
                s3.as_ref(),
                &s3_bucket,
                &prefix_slash,
                page_size,
                new_commit_pages,
                next_txid,
                chunk_pages,
                enc_key.as_ref(),
                index,
                object_tags,
                disk_cache.as_ref(),
                Some(dirty),
                hotlist_enabled,
                &prev_hot_ranges,
                &prev_structural,
                &live_hot,
                CHUNKS_AT_ONCE,
                &Mutex::default(),
                &|| Ok(()),
            )
        };
        let mut built = build(&index_snap, &object_tags_snap, &mut dirty_buf);
        if matches!(built, Err(VfsError::S3(S3Error::NotFound(_)))) {
            // Another process has compacted, and cleaned up pages that we need around the changed ones. Its
            // snapshot has them, as in `read_page_for`. If it has newer commits as well, we are fenced.
            let mut g = inner.lock();
            std::mem::swap(&mut g.dirty_pages, &mut dirty_buf);
            let found = g.reindex_from_manifest_on_gc_404();
            std::mem::swap(&mut g.dirty_pages, &mut dirty_buf);
            let (index, object_tags) = (g.page_index.clone(), g.object_tags.clone());
            drop(g);
            match found {
                Ok(true) => built = build(&index, &object_tags, &mut dirty_buf),
                Ok(false) => {}
                Err(e) => built = Err(e),
            }
        }
        let (manifest, discovered_structural) = match built {
            Ok(res) => res,
            Err(e) => {
                let mut g = inner.lock();
                g.dirty_pages = dirty_buf;
                g.failed_sync_in_txn = true;
                return Err(e);
            }
        };
        if hotlist_enabled {
            let mut g = inner.lock();
            g.structural_pages = discovered_structural;
            g.manifest_hot_ranges = manifest.hot_page_ranges.clone();
        }
        let manifest_json = serde_json::to_vec(&manifest).unwrap();
        let mut ltx_bytes = encode_chunk_commit_ltx(
            page_size as u32,
            new_commit_pages,
            next_txid,
            manifest.updated_at_ms,
            &manifest_json,
        );
        if corrupt_chunk_crc && ltx_bytes.len() > LTX_HEADER_SIZE + 4 {
            let last = ltx_bytes.len() - 1;
            ltx_bytes[last] ^= 0x01;
        }

        let tag = LtxHeader::decode(&ltx_bytes)?.tag();
        let mut seen = None;
        let verified_res: Result<(), VfsError> = settle_first_key(inner, Some(own_key)).and_then(|()| {
            match put_commit_ltx_resolving_ambiguity(s3.as_ref(), &prefix, &ltx_key, ltx_bytes) {
                Ok(_) => DbInner::check_not_behind_compacted_snapshot(
                    s3.as_ref(),
                    &mkey,
                    &ltx_key,
                    tag,
                    Some((&manifest, &crate::ops::written_for(&manifest))),
                    &mut seen,
                ),
                Err(S3Error::PreconditionFailed(_)) => Err(VfsError::Fenced),
                Err(e) => Err(VfsError::S3(e)),
            }
        });

        // Best-effort monotonic CAS on `manifest.json` so future cold boots see the new chunks in Wave 1!
        if verified_res.is_ok() {
            let mut observed_prev_parents: Vec<String> = Vec::new();
            let mut released_pins = false;
            for _ in 0..4 {
                match s3.get_object(&mkey) {
                    Err(S3Error::NotFound(_)) => {
                        if s3.put_if_none_match(&mkey, manifest_json.clone()).is_ok() {
                            break;
                        }
                    }
                    Ok(existing) => {
                        if let Ok(cur) = serde_json::from_slice::<SnapshotManifest>(&existing.body) {
                            if cur.snapshot_txid >= next_txid {
                                // Handles ambiguous 503 where our prior `put_if_match` landed in S3!
                                if !observed_prev_parents.is_empty() && !released_pins {
                                    release_retired_branch_pins(
                                        s3.as_ref(),
                                        &prefix_slash,
                                        &observed_prev_parents,
                                        &cur.parent_prefixes,
                                    );
                                    released_pins = true;
                                }
                                break;
                            }
                            for p in &cur.parent_prefixes {
                                if !observed_prev_parents.iter().any(|x| x == p) {
                                    observed_prev_parents.push(p.clone());
                                }
                            }
                        }
                        let mut cas_manifest = manifest.clone();
                        // The commit is complete without a new manifest.
                        let Ok(prev) = serde_json::from_slice::<SnapshotManifest>(&existing.body) else { break };
                        if prev.wrapped_dek.is_some() {
                            cas_manifest.wrapped_dek = prev.wrapped_dek.clone();
                        }
                        cas_manifest.keep_from(&prev);
                        let cas_json = serde_json::to_vec(&cas_manifest).unwrap();
                        if restore_base::keep(s3.as_ref(), &mkey, &existing).is_ok()
                            && s3.put_if_match(&mkey, cas_json, &existing.etag).is_ok()
                        {
                            if !observed_prev_parents.is_empty() {
                                release_retired_branch_pins(
                                    s3.as_ref(),
                                    &prefix_slash,
                                    &observed_prev_parents,
                                    &cas_manifest.parent_prefixes,
                                );
                                released_pins = true;
                            }
                            break;
                        }
                    }
                    Err(_) => continue,
                }
            }
            if !observed_prev_parents.is_empty() && !released_pins {
                for _ in 0..4 {
                    if let Ok(live) = s3.get_object(&mkey) {
                        if let Ok(cur) = serde_json::from_slice::<SnapshotManifest>(&live.body) {
                            release_retired_branch_pins(
                                s3.as_ref(),
                                &prefix_slash,
                                &observed_prev_parents,
                                &cur.parent_prefixes,
                            );
                        }
                        break;
                    }
                }
            }
        }

        let dirty_pgnos = dirty_buf.dirty_pgnos();
        let mut g = wait_for_commit_publish_slot(inner);
        // Restore the spill buffer (preserving configured spill_threshold_pages & spill_events counter).
        dirty_buf.clear();
        g.dirty_pages = dirty_buf;
        let res = match verified_res {
            Ok(()) if g.current_txid >= next_txid => {
                g.own_commit_is_loaded();
                Ok(())
            }
            Ok(()) => {
                // Local huge_chunk_commit: untouched clean pages in L1 remain 100% valid, and
                // dirty pages were already warmed into L2 under the new chunk keys! Invalidate
                // ONLY the modified + truncated pages in L1 instead of wiping the whole L1 cache.
                g.apply_chunk_manifest(&manifest, true);
                if let Some(cc) = new_page1_cc {
                    g.last_committed_change_counter = Some(cc);
                }
                if !g.mutant_hooks.skip_cache_invalidation {
                    for pg in dirty_pgnos {
                        g.cache.invalidate(pg);
                    }
                    g.cache.invalidate_above(new_commit_pages);
                }
                g.pending_truncate_pages = None;
                g.commits += 1;
                g.writer_base_commits = Some(g.commits);
                g.writer_base_reset_gen = Some(g.pager_reset_gen);
                g.flushes += 1;
                // If others are further already, the next write has to load that first.
                g.fenced = seen.is_some_and(|snapshot| snapshot.txid > next_txid);
                g.last_write_at = Some(g.s3.now());
                Ok(())
            }
            Err(VfsError::Fenced) => {
                warn!(
                    %prefix,
                    attempted_txid = next_txid,
                    "HUGE CHUNK COMMIT FENCED BY S3 412 If-None-Match: *"
                );
                g.pending_truncate_pages = None;
                g.fenced = true;
                g.fenced_events += 1;
                g.failed_sync_in_txn = true;
                g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
                g.lease_held_until = None;
                g.lease_etag = None;
                Err(VfsError::Fenced)
            }
            Err(e) => {
                g.pending_truncate_pages = None;
                g.failed_sync_in_txn = true;
                g.failed_commit_in_doubt = Some(next_txid);
                Err(e)
            }
        };
        if res.is_err() {
            g.own_commit_failed();
        }
        g.publishing_commit = false;
        g.sync_fast_read();
        drop(g);
        if res.is_ok() {
            fire_commit_push_hook(&prefix, next_txid);
        }
        res
    } else if g.sync_mode == SyncMode::Batched {
        // If an MVCC reader entered SHARED while this writer was in xWrite, briefly wait for it
        // to finish before publishing dirty pages into `staged_pages` so it never sees a torn tree!
        if g.shared_readers.iter().any(|&id| Some(id) != g.writer_owner) {
            g.publishing_commit = true;
            g.sync_fast_read();
            let cvar = Arc::clone(&g.readers_drained);
            let writer = g.writer_owner;
            while g.shared_readers.iter().any(|&id| Some(id) != writer) {
                g = cvar.wait_for(g, Duration::from_millis(50));
            }
            g.publishing_commit = false;
        }
        let new_commit_pages = g.effective_pages_for(true);
        let schema_changed = if g.write_lease_enabled {
            let p1_opt = g
                .dirty_pages
                .get(1)
                .map_err(|e| VfsError::S3(S3Error::Config(format!("dirty spill read error: {e}"))))?;
            if let Some(new_p1) = p1_opt {
                if new_p1.len() >= 44 {
                    let old_cookie: Option<[u8; 4]> = g
                        .staged_pages
                        .get(&1)
                        .or_else(|| g.flushing_pages.get(&1))
                        .and_then(|p| p.get(40..44).and_then(|s| s.try_into().ok()))
                        .or_else(|| {
                            g.cache
                                .peek_with(1, |p| p.get(40..44).and_then(|s| s.try_into().ok()))
                                .flatten()
                        });
                    old_cookie.as_ref().map(|c| c.as_slice()) != Some(&new_p1[40..44])
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };
        if (g.max_unflushed_pages > 0
            && g.staged_pages.len() + g.flushing_pages.len() >= g.max_unflushed_pages)
            || unsaved().lock().len() >= MAX_UNSAVED
        {
            g.dirty_pages.clear();
            g.pending_truncate_pages = None;
            g.failed_sync_in_txn = true;
            return Err(VfsError::Backpressure);
        }
        let projected_staged = g.staged_pages.len().saturating_add(g.dirty_pages.len());
        let should_flush = schema_changed
            || new_commit_pages < g.commit_pages
            || is_draining()
            || (g.failed_commit_in_doubt == Some(g.current_txid + 1)
                && !g.mutant_hooks.acknowledge_over_failed_commit)
            || g.unclean_takeover
            // It was there when the transaction got its lock, which SQLite asks for only once.
            || (g.write_lease_enabled && !g.has_the_lease())
            // They get the lease as soon as they ask for it, and if this upload failed then, it would have no place any more.
            || g.lease_is_shared()
            || g.slow_lease
            // Or the bucket has only just become slow: the check that would renew the lease hasn't come back for too long.
            || (g.lease_poll_in_flight.load(Ordering::SeqCst)
                && g.last_lease_poll.is_some_and(|at| is_too_slow(g.write_lease_ttl_ms, g.s3.now() - at, SLOW_RENEWAL)))
            // Whatever the lease says: the app must not go on hearing OK while nothing gets out of here.
            || g.is_stuck()
            || (g.flush_max_pages > 0 && projected_staged >= g.flush_max_pages)
            // Acknowledged from RAM, a commit is lost if a peer takes the lease over before it is
            // uploaded. So only one database may wait for a thread, and then commits upload themselves.
            || (g.write_lease_enabled
                && g.flush_interval_ms > 0
                && !enqueue_global_flush(inner, &g.bg_flush_queued, GLOBAL_FLUSH_WORKERS + 1));
        // If this commit will flush synchronously (`should_flush`) and prior batched commits are
        // still staged/in-flight/ambiguous, drain prior commits FIRST so rolling back this
        // transaction on a transient S3 503 can NEVER drop already-committed prior transactions!
        if should_flush
            && (g.has_staged()
                || !g.flushing_pages.is_empty()
                || g.pending_ambiguous_flush.is_some())
        {
            drop(g);
            if let Err(e) = drain_all_staged_unlocked(inner, false) {
                let mut g = inner.lock();
                g.dirty_pages.clear();
                g.pending_truncate_pages = None;
                g.failed_sync_in_txn = true;
                g.sync_fast_read();
                return Err(e);
            }
            g = inner.lock();
            if g.shared_readers.iter().any(|&id| Some(id) != g.writer_owner) {
                g.publishing_commit = true;
                g.sync_fast_read();
                let cvar = Arc::clone(&g.readers_drained);
                let writer = g.writer_owner;
                while g.shared_readers.iter().any(|&id| Some(id) != writer) {
                    g = cvar.wait_for(g, Duration::from_millis(50));
                }
                g.publishing_commit = false;
            }
        }
        g.refuse_if_overtaken(made_on)?;
        let new_commit_pages = g.effective_pages_for(true);
        let dirty = g
            .dirty_pages
            .take_all_to_map()
            .map_err(|e| VfsError::S3(S3Error::Config(format!("dirty spill read error: {e}"))))?;
        let pre_merge_snapshot = if should_flush {
            Some((
                g.staged_pages.clone(),
                g.staged_commit_pages,
                g.staged_commits,
                g.staged_since,
                g.commits,
                g.last_committed_change_counter,
            ))
        } else {
            None
        };
        for (pgno, bytes) in dirty {
            g.staged_pages.insert(pgno, bytes);
        }
        g.staged_pages.retain(|&pg, _| pg <= new_commit_pages);
        g.staged_commit_pages = Some(new_commit_pages);
        if let Some(cc) = new_page1_cc {
            g.last_committed_change_counter = Some(cc);
        }
        g.pending_truncate_pages = None;
        g.commits += 1;
        g.writer_base_commits = Some(g.commits);
        g.staged_commits += 1;
        if g.staged_since.is_none() {
            g.staged_since = Some(Instant::now());
        }
        let fate = g.track_staged_commit();
        if should_flush {
            fate.store(COMMIT_UPLOADS_ITSELF, Ordering::Release);
        }
        let loss_unreported = g.loss_unreported;
        // What becomes of a commit that flushes itself is SQLite's answer to `COMMIT`.
        if !should_flush && let Some(file_id) = g.writer_owner {
            let hide = g.mutant_hooks.later_commit_hides_lost_one;
            let own = g.connection_commits.remove(&file_id).filter(|_| !hide);
            g.connection_commits.insert(file_id, OwnCommits::add(own, &fate));
        }
        g.last_write_at = Some(g.s3.now());
        g.last_activity_at = Instant::now();
        g.sync_fast_read();
        let bg_flush_enabled = g.flush_interval_ms > 0;
        let bg_flush_queued = Arc::clone(&g.bg_flush_queued);
        drop(g);
        if should_flush {
            // The background uploader may have picked this commit up first, and lost it.
            let flushed = flush_staged_once(inner, false, true)
                .and_then(|_| if is_lost(&fate) { Err(VfsError::Fenced) } else { Ok(()) });
            if let Err(e) = flushed {
                // Roll back this failed transaction's pages from `staged_pages` (unless already
                // fenced and cleared) AND suppress SQLite's rollback `pager_playback` writes so
                // rollback pages can never overwrite `staged_pages` or commit rolled-back state!
                let mut g = wait_for_commit_publish_slot(inner);
                if !g.mutant_hooks.skip_batched_should_flush_rollback_suppression {
                    if let Some(txid) = g.pending_ambiguous_flush.as_ref().map(|flush| flush.txid) {
                        // An app that swallows the error leaves no other trace.
                        let line = format!(
                            "{}: a COMMIT has failed (txid {txid}), but its upload may have arrived, or still arrive. Look \
                             for its rows before you write them again, both in one transaction.",
                            g.prefix.trim_matches('/')
                        );
                        say_soon(&line);
                        // PUT may have landed in S3 before the transient error: NEVER leave
                        // `pending_ambiguous_flush` or restore `prev_staged` while SQLite rolls
                        // back this transaction — fence so the next op catches up cleanly from S3!
                        g.settle_lost_commits(0);
                        g.staged_pages.clear();
                        g.staged_commit_pages = None;
                        g.staged_commits = 0;
                        g.staged_since = None;
                        g.disown_ambiguous_flush();
                        g.fenced = true;
                        g.fenced_events += 1;
                        g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
                        g.last_committed_change_counter = None;
                        g.lease_held_until = None;
                        g.lease_etag = None;
                        if g.write_lease_enabled {
                            (g.no_answer, g.look_failed, g.looked_at) = (true, false, None);
                        }
                    } else if !g.fenced
                        && let Some((
                            prev_staged,
                            prev_staged_commit_pages,
                            prev_staged_commits,
                            prev_staged_since,
                            prev_commits,
                            prev_cc,
                        )) = pre_merge_snapshot
                    {
                        g.settle_lost_commits(prev_commits);
                        g.staged_pages = prev_staged;
                        g.staged_commit_pages = prev_staged_commit_pages;
                        g.staged_commits = prev_staged_commits;
                        g.staged_since = prev_staged_since;
                        g.commits = prev_commits;
                        g.writer_base_commits = Some(prev_commits);
                        g.last_committed_change_counter = prev_cc;
                        g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
                    }
                    g.dirty_pages.clear();
                    g.pending_truncate_pages = None;
                    g.failed_sync_in_txn = true;
                }
                g.loss_unreported = loss_unreported;
                g.publishing_commit = false;
                g.sync_fast_read();
                return Err(e);
            }
        } else if bg_flush_enabled {
            // Wake shared global background flusher immediately at t=0ms (zero per-DB OS threads!).
            enqueue_global_flush(inner, &bg_flush_queued, usize::MAX);
        }
        add_thread_commit(inner, &fate);
        Ok(())
    } else {
        // Strict mode (normal transaction <= 16 MB): prepare immutable LTX frame under lock, upload LOCK-FREE!
        let new_commit_pages = g.effective_pages_for(true);
        let next_txid = g.current_txid + 1;
        let now_ms = Utc::now().timestamp_millis();
        let dirty = g
            .dirty_pages
            .take_all_to_map()
            .map_err(|e| VfsError::S3(S3Error::Config(format!("dirty spill read error: {e}"))))?;
        let mut ltx_bytes = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            g.page_size as u32,
            new_commit_pages,
            next_txid,
            next_txid,
            now_ms,
            &dirty,
            g.encryption_key.as_ref(),
        )?;
        let hdr = LtxHeader::decode(&ltx_bytes)?;
        if g.mutant_hooks.corrupt_uploaded_ltx_bit && ltx_bytes.len() > LTX_HEADER_SIZE + 8 {
            let idx = ltx_bytes.len() - 1;
            ltx_bytes[idx] ^= 0x01;
        }
        let key = g.ltx_key(next_txid);
        let mkey = g.manifest_key();
        let s3 = Arc::clone(&g.s3);
        let prefix = g.prefix.clone();
        let mut seen = g.seen_snapshot.clone();
        let own_key = g.manifest_wrapped_dek.clone();
        drop(g);

        // Blocking network PUT runs WITHOUT holding DbInner's Mutex!
        // Then the upload has to turn out to be part of the history, whatever the write lease says.
        let mut etag = ETag::default();
        let verified_res: Result<(), VfsError> = match settle_first_key(inner, Some(own_key)) {
            Err(e) => Err(e),
            Ok(()) => match put_commit_ltx_resolving_ambiguity(
                s3.as_ref(),
                &prefix,
                &key,
                ltx_bytes,
            ) {
                Ok(uploaded) => {
                    etag = uploaded;
                    DbInner::check_not_behind_compacted_snapshot(
                        s3.as_ref(),
                        &mkey,
                        &key,
                        hdr.tag(),
                        None,
                        &mut seen,
                    )
                }
                Err(S3Error::PreconditionFailed(_)) => Err(VfsError::Fenced),
                Err(e) => Err(VfsError::S3(e)),
            },
        };

        let mut for_disk = None;
        let mut g = wait_for_commit_publish_slot(inner);
        let res = match verified_res {
            Ok(()) if g.current_txid >= next_txid => {
                g.own_commit_is_loaded();
                Ok(())
            }
            Ok(()) => {
                let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
                g.object_tags.insert(Arc::from(key.as_str()), tag);
                let l2_k = l2_scoped_key(&g.s3_bucket, &key, Some(FileId::new(&hdr, etag)), &g.object_tags);
                for_disk = g.for_disk_cache(l2_k);
                for (slot, (pgno, page_bytes)) in dirty.into_iter().enumerate() {
                    let (start, _end) = hdr.page_byte_range(slot);
                    if let Some(ref mut new) = for_disk {
                        new.pages.push((start, page_bytes.clone()));
                    }
                    g.page_index.insert_overlay(
                        pgno,
                        &key,
                        start,
                        hdr.min_txid,
                        hdr.max_txid,
                        hdr.is_encrypted(),
                        hdr.is_snapshot(),
                    );
                    g.cache.insert_main(pgno, page_bytes);
                }
                g.page_index.set_file(&key, FileId::new(&hdr, etag));
                g.page_index.retain_up_to(new_commit_pages);
                g.cache.invalidate_above(new_commit_pages);
                g.commit_pages = new_commit_pages;
                g.current_txid = next_txid;
                g.unclean_takeover = false;
                if let Some(cc) = new_page1_cc {
                    g.last_committed_change_counter = Some(cc);
                }
                g.pending_truncate_pages = None;
                g.commits += 1;
                g.writer_base_commits = Some(g.commits);
                g.flushes += 1;
                g.fenced = false;
                g.had_manifest |= seen.is_some();
                g.seen_snapshot = seen;
                g.last_write_at = Some(g.s3.now());
                g.standby_unchanged_polls = 0;
                g.maybe_auto_compact();
                Ok(())
            }
            Err(VfsError::Fenced) => {
                warn!(
                    %prefix,
                    attempted_txid = next_txid,
                    "FENCED BY S3 412 If-None-Match: *! Discarding uncommitted dirty pages"
                );
                if g.mutant_hooks.skip_dirty_clear_on_fence {
                    g.dirty_pages.restore_from_map(dirty);
                } else {
                    g.dirty_pages.clear();
                    g.pending_truncate_pages = None;
                }
                g.fenced = true;
                g.fenced_events += 1;
                g.failed_sync_in_txn = true;
                g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
                g.lease_held_until = None;
                g.lease_etag = None;
                Err(VfsError::Fenced)
            }
            Err(e) => {
                g.dirty_pages.clear();
                g.pending_truncate_pages = None;
                g.failed_sync_in_txn = true;
                Err(e)
            }
        };
        if res.is_err() {
            g.own_commit_failed();
        }
        g.publishing_commit = false;
        g.sync_fast_read();
        drop(g);
        if res.is_ok() {
            fire_commit_push_hook(&prefix, next_txid);
        }
        for_disk.into_iter().for_each(ForDiskCache::write);
        res
    }
}

/// Bounded attempts for a synchronous commit `PUT If-None-Match: *` that fails with a
/// transient (transport / 5xx / 429) S3 error.
const COMMIT_PUT_MAX_ATTEMPTS: u32 = 4;

/// Default base per-attempt timeout for a synchronous commit PUT
/// (override with `LITEBUCKET_COMMIT_PUT_TIMEOUT_MS`).
const COMMIT_PUT_TIMEOUT_BASE_MS_DEFAULT: u64 = 5_000;

/// Per-attempt timeout for a synchronous commit PUT of `ltx_len` bytes: a base (default 5 s)
/// plus 1 s per whole MiB, so large chunk commits still get room to upload.
///
/// The commit PUT runs while SQLite holds the write lock. Without this bound a pooled connection
/// that silently hangs blocks every other writer for the client-wide `request_timeout_ms`
/// (30 s by default) before [`put_commit_ltx_resolving_ambiguity`] can retry; a timed-out
/// attempt is a retryable transport error that the ambiguity probe resolves safely.
fn commit_put_timeout(ltx_len: usize) -> Duration {
    static BASE_MS: OnceLock<u64> = OnceLock::new();
    let base_ms = *BASE_MS.get_or_init(|| {
        env_parse::<u64>("LITEBUCKET_COMMIT_PUT_TIMEOUT_MS")
            .filter(|&ms| ms > 0)
            .unwrap_or(COMMIT_PUT_TIMEOUT_BASE_MS_DEFAULT)
    });
    let per_mib_ms = (ltx_len as u64 / (1024 * 1024)).saturating_mul(1_000);
    Duration::from_millis(base_ms.saturating_add(per_mib_ms))
}

/// Before the first upload of a new encrypted database, `manifest.json` says which key it has: one of its own, wrapped, or none,
/// and then it is the main key. Every upload path calls this. Whoever comes second finds out while nothing is lost: with
/// two keys, nobody could open the database. And if the process ended before its own key was saved, nobody could ever read
/// what it had uploaded.
///
/// `Fenced` if somebody else has chosen another key. Theirs counts, and the next query loads it. `used`: the own key that the
/// upload is encrypted with already, if it has one. Another connection may have loaded the database since, and then this one
/// doesn't count any more.
fn settle_first_key(inner: &Arc<Mutex<DbInner>>, used: Option<Option<WrappedDek>>) -> Result<(), VfsError> {
    {
        let g = inner.lock();
        if g.encryption_key.is_none() {
            let (bucket, db, tenant, envelope) = (g.s3_bucket.clone(), g.prefix.clone(), g.tenant_key_id.clone(), g.envelope_encryption);
            let empty = g.from_env.key_is_empty;
            drop(g);
            say_that_it_is_in_clear_text(&bucket, &db, tenant.as_deref(), envelope, empty, true);
        }
    }
    let (s3, prefix, mkey, seed) = {
        let g = inner.lock();
        if g.current_txid > 0 {
            return Ok(()); // `rekey` may have wrapped the same key anew
        }
        if used.is_some_and(|used| used != g.manifest_wrapped_dek) {
            return Err(VfsError::Fenced);
        }
        if !g.has_open_key() {
            return Ok(());
        }
        let seed =
            manifest_without_commits(g.page_size as u32, g.snapshot_chunk_pages.max(1), g.manifest_wrapped_dek.clone());
        (Arc::clone(&g.s3), g.prefix.clone(), g.manifest_key(), seed)
    };
    // It is a part of the commit, so it gets the same tries.
    match put_commit_ltx_resolving_ambiguity(s3.as_ref(), &prefix, &mkey, serde_json::to_vec(&seed).unwrap()) {
        Ok(_) => {}
        Err(S3Error::PreconditionFailed(_)) => {
            // It is our own if an earlier commit has failed after this step. And the main key is the same for everybody.
            let there = s3.get_object(&mkey).map_err(VfsError::S3)?;
            let same = serde_json::from_slice::<SnapshotManifest>(&there.body)
                .is_ok_and(|m| m.wrapped_dek == seed.wrapped_dek);
            if !same {
                inner.lock().stash_pending_refresh(PendingRemoteRefresh::NeedsReload);
                return Err(VfsError::Fenced);
            }
        }
        Err(e) => return Err(VfsError::S3(e)),
    }
    inner.lock().manifest_dek_persisted = true;
    Ok(())
}

/// Publish a synchronous commit LTX with `PUT If-None-Match: *`, resolving transient S3 errors
/// instead of failing the SQLite commit with `SQLITE_IOERR_FSYNC`. The first `manifest.json` goes the same way.
///
/// Conditional PUTs are deliberately never blind-retried by the S3 client: a lost response to a
/// PUT that actually landed would turn the retry into a false `412` fence. Instead, after a
/// retryable error this probes `key`:
/// - object holds byte-identical LTX → our PUT landed, the commit succeeded;
/// - object holds different bytes → a competing writer owns this txid (`412` fence);
/// - `404` (or a transient probe error) → back off and PUT again.
///
/// A `412` on a re-PUT is resolved the same way, because it may be our own earlier PUT landing late.
///
/// `PreconditionFailed`, too, if every try got a `409`: somebody else's upload takes a while, and none of ours can still land. But never while one can
/// have landed that got no clear no: whoever hears "database is locked" writes the same row again.
fn put_commit_ltx_resolving_ambiguity(
    s3: &dyn BlockingObjectStore,
    prefix: &str,
    key: &str,
    ltx_bytes: Vec<u8>,
) -> Result<ETag, S3Error> {
    let timeout = commit_put_timeout(ltx_bytes.len());
    put_commit_ltx_within(|| timeout, s3, prefix, key, ltx_bytes)
}

/// `time`: how long the next try may take. None is left if it says zero.
///
/// A try that has run out of time goes on beside the next one, because on a slow line it is the furthest. Whatever comes out here, none is sent any
/// further after that.
fn put_commit_ltx_within(
    time: impl Fn() -> Duration,
    s3: &dyn BlockingObjectStore,
    prefix: &str,
    key: &str,
    ltx_bytes: Vec<u8>,
) -> Result<ETag, S3Error> {
    let mut on_the_way = StillOnTheWay::default();
    // What a try has heard that can still land.
    let mut unclear = None;
    let mut attempt: u32 = 0;
    let gives_up = |unclear: Option<S3Error>| Err(unclear.unwrap_or_else(|| S3Error::PreconditionFailed(key.to_string())));
    loop {
        let timeout = time();
        let is_last = timeout.is_zero() || attempt + 1 >= COMMIT_PUT_MAX_ATTEMPTS;
        let err = if timeout.is_zero() {
            match unclear.take() {
                Some(err) => err,
                None if attempt == 0 => return Err(S3Error::Config("there was no time left for the upload".into())),
                None => return gives_up(None),
            }
        } else {
            attempt += 1;
            match s3.put_if_none_match_again(key, ltx_bytes.clone(), Some(timeout), &mut on_the_way) {
                Ok(etag) => {
                    if attempt > 1 {
                        info!(%prefix, %key, attempt, "commit PUT succeeded after transient S3 error");
                    }
                    return Ok(ETag::new(&etag));
                }
                Err(S3Error::PreconditionFailed(msg)) if attempt == 1 => {
                    return Err(S3Error::PreconditionFailed(msg));
                }
                Err(e) => e,
            }
        };
        if is_last {
            // Before the last look. Otherwise one could get through after it, and we would say that it has failed.
            on_the_way.end();
        }
        if matches!(err, S3Error::PreconditionFailed(_)) || err.is_retryable() {
            match s3.get_object(key) {
                Ok(obj) if obj.body.as_ref() == ltx_bytes.as_slice() => {
                    info!(%prefix, %key, attempt, error = %err, "commit PUT reported an error but landed (byte-identical LTX)");
                    return Ok(ETag::new(&obj.etag));
                }
                Ok(_) => return Err(S3Error::PreconditionFailed(key.to_string())),
                Err(S3Error::NotFound(_)) => {}
                Err(probe) if probe.is_retryable() => {}
                Err(probe) => return Err(probe),
            }
        } else {
            return Err(err);
        }
        if is_last {
            warn!(%prefix, %key, attempt, error = %err, "commit PUT failed after transient S3 errors; failing SQLite commit");
            return gives_up(if err.is_refused_for_now() { unclear } else { Some(err) });
        }
        warn!(%prefix, %key, attempt, error = %err, "transient S3 error on commit PUT; retrying");
        if !err.is_refused_for_now() {
            unclear = Some(err);
        }
        std::thread::sleep(Duration::from_millis(50u64 << (attempt - 1)));
    }
}

/// Commits a whole new version of a database, as `rekey`, `promote` and `restore` make one. S3 also takes it under a
/// txid that others have used and cleaned up meanwhile, so the manifest has to confirm it, as for every commit. After
/// that, whoever publishes a newer manifest has it in there: its txid is taken.
///
/// `commit`: its own manifest, if it went up in pieces. `uploaded`: what was written for it. That goes again if nothing
/// was committed, but never after an unclear answer: too many chunks only cost storage. `if_unclear`: what to look for
/// after an unclear answer. `until`: no upload of it may still be on its way then.
pub(crate) fn commit_version(
    s3: &dyn BlockingObjectStore,
    ps: &str,
    (txid, until): (u64, Option<Instant>),
    ltx: Vec<u8>,
    commit: Option<&SnapshotManifest>,
    uploaded: &[String],
    if_unclear: &str,
) -> Result<(), VfsError> {
    let prefix = ps.trim_end_matches('/');
    let (key, mkey) = (format!("{ps}ltx/{txid:016x}.ltx"), format!("{ps}manifest.json"));
    let tag = LtxHeader::decode(&ltx)?.tag();
    // No app's `COMMIT` waits for this one. So it has as much time for its size as every other upload: a large one needs that over a slow line.
    let limit = Duration::from_secs(10 + ltx.len() as u64 / (128 * 1024));
    let time = || until.map_or(limit, |until| limit.min(until.saturating_duration_since(Instant::now())));
    // Others had the whole upload to write on. Before our commit, it is certain that nothing has changed.
    let put = match DbInner::snapshot_contains(s3, &mkey, txid)? {
        true => Err(S3Error::PreconditionFailed(key.clone())),
        false => put_commit_ltx_within(time, s3, prefix, &key, ltx),
    };
    if let Err(S3Error::PreconditionFailed(_)) = put {
        for key in uploaded {
            let _ = s3.delete_object(key);
        }
        return Err(overtaken_in_the_bucket(format!("others have written to '{prefix}' meanwhile, so nothing was changed. Stop the app's writes and run it again")));
    }
    let pieces = commit.map(|commit| (commit, uploaded));
    put.map_err(VfsError::S3)
        .and_then(|_| DbInner::check_not_behind_compacted_snapshot(s3, &mkey, &key, tag, pieces, &mut None))
        .map_err(|e| {
            VfsError::S3(S3Error::Config(format!(
                "it is not clear whether '{prefix}' has changed ({e}). Stop the app's writes and look before you run it again{if_unclear}"
            )))
        })
}

/// Acquire `inner`'s mutex for publishing a committed transaction, briefly waiting for any
/// concurrent MVCC reader that entered `SHARED` during an off-lock S3 `PUT` to finish its query
/// so publishing new pages can NEVER tear an active reader's B-tree scan.
fn wait_for_commit_publish_slot(
    inner: &Arc<Mutex<DbInner>>,
) -> MutexGuard<'_, DbInner> {
    // A reader that becomes the writer meanwhile needs the pages it has seen, until its `COMMIT`. That may wait for us.
    let at_first = inner.lock().writer_owner;
    let until = None;
    wait_for_readers_but(inner, until, |g| {
        let commits = g.writer_lock_level == ffi::SQLITE_LOCK_EXCLUSIVE;
        g.writer_owner.filter(|&writer| commits || Some(writer) == at_first)
    })
    .expect("it waits as long as it takes")
}

/// How long [`S3SqliteDb::catch_up`] waits for others to end their transactions, at least.
const CATCH_UP_WAITS: Duration = Duration::from_secs(5);

/// `None`: somebody still reads, and it is too late.
fn wait_for_readers_but(
    inner: &Arc<Mutex<DbInner>>,
    until: Option<Instant>,
    writer: impl Fn(&DbInner) -> Option<usize>,
) -> Option<MutexGuard<'_, DbInner>> {
    let mut g = inner.lock();
    let cvar = Arc::clone(&g.readers_drained);
    loop {
        // Each time: somebody else who waited may have let them in again.
        g.publishing_commit = true;
        g.sync_fast_read();
        if g.shared_readers.iter().all(|&id| Some(id) == writer(&g)) {
            return Some(g);
        }
        if until.is_some_and(|until| Instant::now() >= until) {
            g.publishing_commit = false;
            g.sync_fast_read();
            return None;
        }
        g = cvar.wait_for(g, Duration::from_millis(50));
    }
}

/// Lock-free `SyncMode::Batched` flush: moves `staged_pages` into `flushing_pages`, drops
/// `inner.lock()` across `s3.put_if_none_match`, and merges results back without blocking
/// concurrent reads OR new local batched commits!
/// Fully drain ALL staged AND currently in-flight `flushing_pages` commits to S3.
/// Unlike checking `has_staged()` before flushing, this acquires the `flush_in_flight` barrier
/// unconditionally and loops until BOTH `staged_pages` and `flushing_pages` are completely empty.
fn drain_all_staged_unlocked(
    inner: &Arc<Mutex<DbInner>>,
    lease_already_verified: bool,
) -> Result<bool, VfsError> {
    let (mut flushed_any, mut failed) = (false, 0);
    loop {
        let did_flush = match flush_staged_once(inner, lease_already_verified, false) {
            Ok(did_flush) => did_flush,
            Err(e) if the_end::tries_again(inner, &e, failed) => {
                failed += 1;
                continue;
            }
            Err(e) => return Err(e),
        };
        flushed_any |= did_flush;
        let g = inner.lock();
        if !g.has_staged() && g.flushing_pages.is_empty() || !did_flush && g.waits_for_an_open_commit() {
            return Ok(flushed_any);
        }
    }
}

fn flush_staged_unlocked(inner: &Arc<Mutex<DbInner>>) -> Result<bool, VfsError> {
    flush_staged_once(inner, false, false)
}

/// `own_commit`: a `COMMIT` that uploads itself does this for its own pages.
fn flush_staged_once(inner: &Arc<Mutex<DbInner>>, lease_already_verified: bool, own_commit: bool) -> Result<bool, VfsError> {
    let res = flush_staged_unlocked_impl(inner, lease_already_verified, own_commit);
    if let Err(e) = &res {
        let mut g = inner.lock();
        let now = g.s3.now();
        g.no_upload.get_or_insert_with(|| NoUpload::from(now)).failed = Some(waits::in_a_few_words(e));
    }
    res
}

fn flush_staged_unlocked_impl(
    inner: &Arc<Mutex<DbInner>>,
    lease_already_verified: bool,
    own_commit: bool,
) -> Result<bool, VfsError> {
    let flush_gate = Arc::clone(&inner.lock().flush_gate);
    let _guard = flush_gate.lock();

    // While we have the lease, there is nothing to check. If our time is over, somebody else can have it. That alone doesn't
    // cost us the commits that wait here: they may not be able to upload either. Only once a commit of theirs has our number,
    // ours have no place any more. Two uploads can't get the same number, and whoever takes the lease over from a process that
    // hasn't given it up says OK only after an upload of their own has landed.
    // But we mustn't upload to a number that others have used and cleaned up meanwhile: the manifest covers that one. Having the
    // lease back says nothing about it: `fenced` and `look_again` do. Nor into another database: somebody may be restoring this
    // one, or have deleted it and made a new one with the same name, whose numbers begin again. If we can't tell, it is one.
    let verify_lease = {
        let g = inner.lock();
        if !g.has_staged() || !own_commit && g.waits_for_an_open_commit() {
            return Ok(false);
        }
        let lapsed = !lease_already_verified
            && !g.has_the_lease();
        if g.write_lease_enabled && (lapsed || g.fenced || g.look_again) {
            let next_txid = g.current_txid + 1;
            let key = g.ltx_key(next_txid);
            let last = g.ltx_key(g.current_txid);
            let ours = (g.life, g.object_tags.get(last.as_str()).copied(), last);
            Some((Arc::clone(&g.s3), g.write_lock_key(), g.node_id.clone(), g.manifest_key(), key, next_txid, g.failed_commits, ours))
        } else {
            None
        }
    };
    if let Some((s3_l, lock_key, my_node_id, mkey, key, next_txid, failed_commits, (life, tag, last))) = verify_lease {
        match s3_l.get_object(&lock_key) {
            Ok(obj) => {
                let owner = serde_json::from_slice::<WriteLockRecord>(&obj.body).map(|rec| rec.owner).unwrap_or_default();
                let manifest = match s3_l.get_object(&mkey) {
                    Ok(obj) => serde_json::from_slice::<SnapshotManifest>(&obj.body).ok(),
                    Err(S3Error::NotFound(_)) => None,
                    Err(e) => return Err(VfsError::S3(e)),
                };
                let used = manifest.as_ref().is_some_and(|m| m.snapshot_txid >= next_txid);
                let theirs = !owner.is_empty() && owner != my_node_id;
                let is_ours = || DbInner::is_the_same_database(s3_l.as_ref(), manifest.as_ref(), life, &last, tag);
                if used || owner == "__ops_fence__" || theirs && next_txid > 1 && !is_ours()? {
                    let in_doubt = inner.lock().pending_ambiguous_flush.clone();
                    let landed = in_doubt.is_some_and(|flush| flush.landed(s3_l.as_ref(), &mkey, &key));
                    let mut g = wait_for_commit_publish_slot(inner);
                    if g.failed_commits != failed_commits {
                        // A `COMMIT` has given up meanwhile, and what waits here now is newer than the answer.
                        g.publishing_commit = false;
                        g.sync_fast_read();
                        drop(g);
                        drop(_guard);
                        return flush_staged_unlocked_impl(inner, lease_already_verified, own_commit);
                    }
                    let lost = !landed || g.staged_commits > 0;
                    if lost {
                        warn!(next_txid, "others wrote while the write lease was away: dropping the commits that wait here");
                    }
                    if !g.mutant_hooks.skip_staged_clear_on_batched_fence {
                        if landed {
                            g.settle_uploaded_commits();
                        }
                        g.forget_the_version_of_an_open_writer();
                        g.settle_lost_commits(0);
                        g.staged_pages.clear();
                        g.staged_commit_pages = None;
                        g.staged_commits = 0;
                    }
                    g.fenced = true;
                    g.fenced_events += 1;
                    g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
                    g.last_committed_change_counter = None;
                    g.lease_held_until = None;
                    g.lease_etag = None;
                    g.disown_ambiguous_flush();
                    g.publishing_commit = false;
                    g.sync_fast_read();
                    return if lost || g.has_staged() { Err(VfsError::Fenced) } else { Ok(false) };
                }
            }
            Err(S3Error::NotFound(_)) => {}
            Err(e) => return Err(VfsError::S3(e)),
        }
    }

    // If this fails, the commits wait. If somebody else has created the database, they are lost (below).
    let key_saved = match settle_first_key(inner, None) {
        Err(e) if !matches!(e, VfsError::Fenced) => return Err(e),
        saved => saved,
    };

    // Phase 0: If the previous Batched flush ended in an ambiguous 503/network error, probe
    // `ltx/{attempted_txid}` first so we distinguish OUR OWN committed PUT (same header!)
    // from a competing container's 412 fence and never discard newer `staged_pages`!
    let ambig_probe = {
        let g = inner.lock();
        g.pending_ambiguous_flush
            .clone()
            .filter(|f| f.txid == g.current_txid + 1)
            .map(|f| {
                (
                    Arc::clone(&g.s3),
                    g.ltx_key(f.txid),
                    g.manifest_key(),
                    f,
                    g.mutant_hooks.forget_ambiguous_flush,
                )
            })
    };
    if let Some((s3_p, key_p, mkey_p, flush_p, forget)) = ambig_probe {
        let txid_p = flush_p.txid;
        let mut found = fetch_ltx_entry_store(s3_p.as_ref(), &key_p, None);
        if matches!(found, Err(VfsError::S3(S3Error::NotFound(_)))) && !forget {
            // It has not landed so far, but still can. Send the same bytes again: whichever of the
            // two lands, it is this flush, and newer commits go to the next txid.
            match s3_p.put_if_none_match_again(&key_p, flush_p.ltx.to_vec(), None, &mut flush_p.on_the_way.lock()) {
                // S3 has it, so there is nothing to read back: a read that fails would leave it in doubt.
                Ok(etag) => {
                    let hdr = LtxHeader::decode(&flush_p.ltx)?;
                    let index = &flush_p.ltx[LTX_HEADER_SIZE..LTX_HEADER_SIZE + hdr.index_byte_len()];
                    found = Ok((hdr, decode_index(&hdr, index)?, None, Some(ETag::new(&etag))));
                }
                Err(S3Error::PreconditionFailed(_)) => {
                    found = fetch_ltx_entry_store(s3_p.as_ref(), &key_p, None);
                }
                Err(e) => return Err(VfsError::S3(e)),
            }
        }
        match found {
            Ok((hdr_p, pgnos_p, _, etag_p)) => {
                if hdr_p == flush_p.hdr {
                    if let Err(e) = DbInner::check_not_behind_compacted_snapshot(
                        s3_p.as_ref(),
                        &mkey_p,
                        &key_p,
                        hdr_p.tag(),
                        None,
                        &mut None,
                    ) {
                        if matches!(e, VfsError::Fenced) {
                            let mut g = wait_for_commit_publish_slot(inner);
                            if g.has_given_up(&flush_p) {
                                g.publishing_commit = false;
                                g.sync_fast_read();
                                drop(g);
                                drop(_guard);
                                return flush_staged_unlocked_impl(inner, lease_already_verified, own_commit);
                            }
                            g.pending_ambiguous_flush = None;
                            if !g.mutant_hooks.skip_staged_clear_on_batched_fence {
                                g.forget_the_version_of_an_open_writer();
                                g.settle_lost_commits(0);
                                g.staged_pages.clear();
                                g.staged_commit_pages = None;
                                g.staged_commits = 0;
                            }
                            g.fenced = true;
                            g.fenced_events += 1;
                            g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
                            g.last_committed_change_counter = None;
                            g.lease_held_until = None;
                            g.lease_etag = None;
                            g.publishing_commit = false;
                            g.sync_fast_read();
                        }
                        return Err(e);
                    }
                    // Our own ambiguous PUT succeeded! Advance current_txid, update page_locations
                    // AND invalidate/promote L1 cache so `g.cache` never serves stale pre-PUT pages!
                    // As after any upload that worked, open queries can go on: every page they can
                    // read keeps its bytes, and only the place it is read from changes.
                    let mut g = inner.lock();
                    if g.has_given_up(&flush_p) {
                        drop(g);
                        drop(_guard);
                        return flush_staged_unlocked_impl(inner, lease_already_verified, own_commit);
                    }
                    g.pending_ambiguous_flush = None;
                    let tag = hdr_p.payload_crc64 ^ (hdr_p.timestamp_ms as u64);
                    g.object_tags.insert(Arc::from(key_p.as_str()), tag);
                    for (slot, &pgno) in pgnos_p.iter().enumerate() {
                        let (start, _end) = hdr_p.page_byte_range(slot);
                        g.page_index.insert_overlay(
                            pgno,
                            &key_p,
                            start,
                            hdr_p.min_txid,
                            hdr_p.max_txid,
                            hdr_p.is_encrypted(),
                            hdr_p.is_snapshot(),
                        );
                        g.cache.invalidate(pgno);
                    }
                    g.page_index.set_file(&key_p, FileId::new(&hdr_p, etag_p.unwrap_or_default()));
                    g.page_index.retain_up_to(hdr_p.commit_pages);
                    g.cache.invalidate_above(hdr_p.commit_pages);
                    g.commit_pages = hdr_p.commit_pages;
                    g.current_txid = txid_p;
                    g.settle_uploaded_commits();
                    g.flushes += 1;
                    g.own_upload_landed();
                    if g.staged_commits == 0 {
                        // Zero newer commits arrived after the ambiguous PUT: promote staged pages
                        // cleanly into L1 cache and clear the staged buffer!
                        let promoted = std::mem::take(&mut g.staged_pages);
                        for (pgno, page_bytes) in promoted {
                            if pgno <= hdr_p.commit_pages {
                                g.cache.insert_main(pgno, page_bytes);
                            }
                        }
                        g.staged_commit_pages = None;
                        g.staged_since = None;
                        g.sync_fast_read();
                        g.maybe_auto_compact();
                        let prefix = g.prefix.clone();
                        drop(g);
                        fire_commit_push_hook(&prefix, txid_p);
                        return Ok(true);
                    }
                    g.sync_fast_read();
                    // Newer commits arrived after the ambiguous PUT: fall through and flush them as txid+1!
                } else {
                    // Another header at `txid_p`: a competing writer truly beat us -> fence!
                    let mut g = wait_for_commit_publish_slot(inner);
                    if g.has_given_up(&flush_p) {
                        g.publishing_commit = false;
                        g.sync_fast_read();
                        drop(g);
                        drop(_guard);
                        return flush_staged_unlocked_impl(inner, lease_already_verified, own_commit);
                    }
                    g.pending_ambiguous_flush = None;
                    if !g.mutant_hooks.skip_staged_clear_on_batched_fence {
                        g.forget_the_version_of_an_open_writer();
                        g.settle_lost_commits(0);
                        g.staged_pages.clear();
                        g.staged_commit_pages = None;
                        g.staged_commits = 0;
                    }
                    g.fenced = true;
                    g.fenced_events += 1;
                    g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
                    g.last_committed_change_counter = None;
                    g.lease_held_until = None;
                    g.lease_etag = None;
                    g.publishing_commit = false;
                    g.sync_fast_read();
                    return Err(VfsError::Fenced);
                }
            }
            Err(VfsError::S3(S3Error::NotFound(_))) if forget => {
                inner.lock().pending_ambiguous_flush = None;
            }
            Err(e) => return Err(e),
        }
    }

    let (s3, key, mkey, ltx_bytes, hdr, next_txid, new_commit_pages, prefix, mut seen, unclean_takeover, commit_waits) = {
        let mut g = inner.lock();
        if !g.has_staged() {
            return Ok(false);
        }
        if g.pin_txid.is_some() {
            return Err(VfsError::Fenced);
        }
        let max_staged = g.staged_pages.keys().next_back().copied().unwrap_or(0);
        let new_commit_pages = g
            .staged_commit_pages
            .unwrap_or(g.commit_pages)
            .max(max_staged);
        let next_txid = g.current_txid + 1;
        let now_ms = Utc::now().timestamp_millis();
        let mut ltx_bytes = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            g.page_size as u32,
            new_commit_pages,
            next_txid,
            next_txid,
            now_ms,
            &g.staged_pages,
            g.encryption_key.as_ref(),
        )?;
        let hdr = LtxHeader::decode(&ltx_bytes)?;
        if g.mutant_hooks.corrupt_uploaded_ltx_bit && ltx_bytes.len() > LTX_HEADER_SIZE + 8 {
            let idx = ltx_bytes.len() - 1;
            ltx_bytes[idx] ^= 0x01;
        }
        let key = g.ltx_key(next_txid);
        let mkey = g.manifest_key();
        g.flushing_pages = std::mem::take(&mut g.staged_pages);
        g.flushing_commit_pages = g.staged_commit_pages.take();
        g.staged_commits = 0;
        g.sync_fast_read();
        (
            Arc::clone(&g.s3),
            key,
            mkey,
            ltx_bytes,
            hdr,
            next_txid,
            new_commit_pages,
            g.prefix.clone(),
            g.seen_snapshot.clone(),
            g.unclean_takeover,
            g.unsettled_commits.iter().any(|(_, _, fate, _)| fate.load(Ordering::Acquire) == COMMIT_UPLOADS_ITSELF),
        )
    };

    let ltx = Arc::new(ltx_bytes);
    let mut etag = ETag::default();
    let mut on_the_way = StillOnTheWay::default();
    let verified_res: Result<(), VfsError> = key_saved.and_then(|()| match s3.put_if_none_match_again(&key, ltx.to_vec(), None, &mut on_the_way) {
        Ok(uploaded) => {
            etag = ETag::new(&uploaded);
            DbInner::check_not_behind_compacted_snapshot(
                s3.as_ref(),
                &mkey,
                &key,
                hdr.tag(),
                None,
                &mut seen,
            )
        }
        Err(S3Error::PreconditionFailed(_)) => Err(VfsError::Fenced),
        // Without a `COMMIT` that waits, the next flush looks. At a shutdown, a look for each database would add up.
        Err(e) if commit_waits && e.is_retryable() => {
            let began = Instant::now();
            etag = find_own_upload(s3.as_ref(), &mkey, &key, &ltx, &mut seen, &mut on_the_way).ok_or_else(|| {
                if began.elapsed() >= LOOK_FOR_OWN_UPLOAD {
                    // The next query doesn't have to wait for the same silence once more.
                    looks_fail().lock().insert(s3.bucket_scope(), Instant::now());
                }
                VfsError::S3(e)
            })?;
            Ok(())
        }
        Err(e) => Err(VfsError::S3(e)),
    });

    match verified_res {
        Ok(()) => {
            let mut g = inner.lock();
            let flushed = std::mem::take(&mut g.flushing_pages);
            g.flushing_commit_pages = None;
            let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
            g.object_tags.insert(Arc::from(key.as_str()), tag);
            let l2_k = l2_scoped_key(&g.s3_bucket, &key, Some(FileId::new(&hdr, etag)), &g.object_tags);
            let mut for_disk = g.for_disk_cache(l2_k);
            for (slot, (pgno, page_bytes)) in flushed.into_iter().enumerate() {
                let (start, _end) = hdr.page_byte_range(slot);
                if let Some(ref mut new) = for_disk {
                    new.pages.push((start, page_bytes.clone()));
                }
                g.page_index.insert_overlay(
                    pgno,
                    &key,
                    start,
                    hdr.min_txid,
                    hdr.max_txid,
                    hdr.is_encrypted(),
                    hdr.is_snapshot(),
                );
                // CRITICAL L1 CACHE INVARIANT: `g.cache` MUST ALWAYS reflect the committed state
                // at `g.current_txid` (`page_index`), NEVER lagging behind even if a newer local
                // commit is currently buffered in `g.staged_pages`! (`try_copy_page_cached` always
                // checks `staged_pages` BEFORE `g.cache`, so newer staged writes stay visible;
                // skipping this update left stale pre-flush `v0` pages in `g.cache` whenever a
                // later `staged_pages` flush got 412-fenced and cleared, splitting table vs index
                // pages!)
                if !g.mutant_hooks.skip_cache_update_when_staged
                    || !g.staged_pages.contains_key(&pgno)
                {
                    g.cache.insert_main(pgno, page_bytes);
                }
            }
            g.page_index.set_file(&key, FileId::new(&hdr, etag));
            g.page_index.retain_up_to(new_commit_pages);
            g.cache.invalidate_above(new_commit_pages);
            g.commit_pages = new_commit_pages;
            g.current_txid = next_txid;
            g.settle_uploaded_commits();
            g.flushes += 1;
            // Unless a claim has set it during the upload: that is about the next number.
            if unclean_takeover && !g.fenced {
                g.unclean_takeover = false;
            }
            g.own_upload_landed();
            g.seen_snapshot = seen;
            g.pending_ambiguous_flush = None;
            if g.staged_pages.is_empty() && g.flushing_pages.is_empty() {
                g.staged_since = None;
            }
            g.sync_fast_read();
            g.standby_unchanged_polls = 0;
            g.maybe_auto_compact();
            drop(g);
            fire_commit_push_hook(&prefix, next_txid);
            // Whoever closes the database waits for `flush_gate`, so also for this.
            for_disk.into_iter().for_each(ForDiskCache::write);
            Ok(true)
        }
        Err(VfsError::Fenced) => {
            warn!(
                %prefix,
                attempted_txid = next_txid,
                "BATCHED FLUSH FENCED BY S3 412 If-None-Match: *! Clearing staged write-back buffer"
            );
            let mut g = wait_for_commit_publish_slot(inner);
            if !g.mutant_hooks.skip_staged_clear_on_batched_fence {
                g.forget_the_version_of_an_open_writer();
                g.settle_lost_commits(0);
                g.flushing_pages.clear();
                g.flushing_commit_pages = None;
                g.staged_pages.clear();
                g.staged_commit_pages = None;
                g.staged_commits = 0;
                g.staged_since = None;
            } else {
                // Mutant #9: simulate forgetting to clear staged pages on 412 fence.
                let prev_flushing = std::mem::take(&mut g.flushing_pages);
                for (pgno, bytes) in prev_flushing {
                    g.staged_pages.entry(pgno).or_insert(bytes);
                }
            }
            g.fenced = true;
            g.fenced_events += 1;
            g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
            g.last_committed_change_counter = None;
            g.lease_held_until = None;
            g.lease_etag = None;
            g.pending_ambiguous_flush = None;
            g.publishing_commit = false;
            g.sync_fast_read();
            Err(VfsError::Fenced)
        }
        Err(e) => {
            let mut g = inner.lock();
            // Merge flushing_pages back UNDER any newer staged_pages so next flush retries safely,
            // and trim to `staged_commit_pages` so truncated pages from the earlier flush cannot resurrect!
            let prev_flushing = std::mem::take(&mut g.flushing_pages);
            for (pgno, bytes) in prev_flushing {
                g.staged_pages.entry(pgno).or_insert(bytes);
            }
            if g.staged_commit_pages.is_none() {
                g.staged_commit_pages = g.flushing_commit_pages.take();
            } else {
                g.flushing_commit_pages = None;
            }
            if let Some(cp) = g.staged_commit_pages {
                g.staged_pages.retain(|&pg, _| pg <= cp);
            }
            g.pending_ambiguous_flush =
                Some(AmbiguousFlush { txid: next_txid, hdr, ltx, on_the_way: Arc::new(Mutex::new(on_the_way)) });
            g.sync_fast_read();
            Err(e)
        }
    }
}

/// Non-blocking background refresh triggered when `refresh_interval_ms > 0`: dispatches onto
/// the shared global background worker pool (zero per-refresh OS thread spawns!) and performs
/// `ListObjectsV2(start-after)` + parallel LTX header fetches WITHOUT holding `inner.lock()`,
/// keeping warm `GET` reads at sub-millisecond latency even across refresh boundaries!
fn spawn_background_catch_up(inner: Arc<Mutex<DbInner>>) {
    let (flag, in_turn) = {
        let g = inner.lock();
        (Arc::clone(&g.refresh_in_flight), g.mutant_hooks.loads_in_turn)
    };
    if !in_turn {
        enqueue_catch_up(inner, flag);
    } else if inner.lock().begins_a_look() {
        run_background_catch_up(inner, flag);
    }
}

fn enqueue_catch_up(inner: Arc<Mutex<DbInner>>, flag: Arc<AtomicBool>) {
    if inner.lock().begins_a_look() {
        enqueue_global_bg_task(GlobalBgTask::Refresh(inner, flag));
    }
}

/// How long the first query after a pause waits for its look at the bucket, or after a `COMMIT` without an answer. Then it answers with what
/// is there.
const WAITS_FOR_A_LOOK: Duration = Duration::from_secs(1);

/// After a look without an answer, no database of the process waits for so long.
const NOBODY_WAITS_AFTER_A_FAILURE: Duration = Duration::from_secs(30);

/// When a look at a bucket has failed last, or a query has waited for one in vain. For all databases together: an app with one for each
/// customer would wait for each of them, one after the other, and in Ruby the whole process stands still meanwhile.
fn looks_fail() -> &'static Mutex<HashMap<Option<String>, Instant>> {
    static SINCE: PerProcess<Mutex<HashMap<Option<String>, Instant>>> = PerProcess::new();
    SINCE.get_or_init(Default::default)
}

/// The first query after a pause would get a version as old as the last look, for example the one from the evening before. So it looks
/// first. Not in the queue: that has a few threads for all databases, and all of them can be asked at once after a quiet night.
fn wait_for_a_look<'a>(inner: &'a Arc<Mutex<DbInner>>, mut g: MutexGuard<'a, DbInner>) -> MutexGuard<'a, DbInner> {
    let mut arrived = None;
    while g.look_is_overdue() {
        let now = Instant::now();
        let arrived = *arrived.get_or_insert(now);
        // One that hangs holds up nobody who comes later.
        if now >= g.look_began.map_or(arrived, |began| began.min(arrived)) + WAITS_FOR_A_LOOK && g.refresh_in_flight.load(Ordering::SeqCst) {
            looks_fail().lock().insert(g.s3.bucket_scope(), now);
            break;
        }
        if g.begins_a_look() {
            g.last_refresh = Some(now);
            let (inner, flag) = (Arc::clone(inner), Arc::clone(&g.refresh_in_flight));
            let look = std::thread::Builder::new().name("litebucket-look".into());
            if look.spawn(move || run_background_catch_up(inner, flag)).is_err() {
                g.refresh_in_flight.store(false, Ordering::SeqCst);
                break;
            }
        }
        drop(g);
        std::thread::sleep(Duration::from_millis(1));
        g = inner.lock();
    }
    g
}

/// The frames after `base` in a listing that starts with `base`'s own. `None`: load the manifest instead. That's also the way across a
/// merged frame (L1, L2): the ones before it that it was made of are gone. Whether they are the real ones, [`fetch_the_real_ones`] tells.
fn frames_after(
    mut objects: Vec<litebucket_cas::ListedObject>,
    base: u64,
    pin: Option<u64>,
) -> Option<Vec<litebucket_cas::ListedObject>> {
    objects.sort_by(|a, b| a.key.cmp(&b.key));
    let mut base_is_there = false;
    let mut newer = Vec::new();
    for obj in objects {
        let Some(txid) = parse_txid_from_key(&obj.key) else {
            continue;
        };
        if txid <= base {
            base_is_there |= txid == base;
            continue;
        }
        if pin.is_some_and(|pin| txid > pin) {
            break;
        }
        let next = base + 1 + newer.len() as u64;
        if !base_is_there || txid != next || ltx_level_from_key(&obj.key) != LtxLevel::L0 {
            return None;
        }
        newer.push(obj);
    }
    Some(newer)
}

/// Fetches the commits that a refresh has listed. `None`: not all of them are surely the ones of the history, so load it all again.
///
/// Once a cleanup has deleted a commit, its number is free, and an upload that was refused can land there. In which order the files of a
/// delete request go is up to the server, and some can stay. So which others are there proves nothing. But a cleanup first publishes a
/// manifest with a snapshot of the commits, whichever version it is. So with a manifest from after the listing: a commit beyond its
/// snapshot was never free. The snapshot's own last commit is known by its tag, and nothing else about those in it.
///
/// That doesn't go for commands that take a whole database away, like `shred`: apps have to be stopped before those.
///
/// The manifest is asked for at the same time as the files. It costs a request, mostly a `304`, but no time.
fn fetch_the_real_ones(
    s3: &Arc<dyn BlockingObjectStore>,
    manifest_key: &str,
    items: &[(String, Option<u64>)],
    listed: &[ETag],
    seen: &mut Option<SeenSnapshot>,
) -> Result<Option<Vec<FetchedLtxEntry>>, VfsError> {
    let (fetched, looked) = if s3.supports_parallel_io() {
        std::thread::scope(|scope| {
            let look = beside(scope, || SeenSnapshot::look(seen, s3.as_ref(), manifest_key));
            (fetch_ltx_entries_batch(s3, items), look.join().expect("the look at the manifest panicked"))
        })
    } else {
        let looked = SeenSnapshot::look(seen, s3.as_ref(), manifest_key);
        (fetch_ltx_entries_batch(s3, items), looked)
    };
    looked?;
    let fetched = fetched?;
    let real = |seen: &Option<SeenSnapshot>| {
        fetched.iter().all(|(hdr, ..)| {
            seen.as_ref().is_none_or(|snapshot| hdr.max_txid > snapshot.txid || snapshot.ends_with(hdr.max_txid, hdr.tag()))
        })
    };
    if !real(seen) {
        return Ok(None);
    }
    // One could have been freed and used again after the look, before we read it. Not if it is still the file from the listing.
    if !as_listed(listed, &fetched) {
        SeenSnapshot::look(seen, s3.as_ref(), manifest_key)?;
        if !real(seen) {
            return Ok(None);
        }
    }
    Ok(Some(fetched))
}

/// When new readers wait, so that the ones before them come to an end and a refresh gets its turn: 0.1, 0.4 and 1.6 seconds
/// after it was ready, and then every five seconds. A quarter of a second at most, or one if it is urgent.
///
/// Often that is no use: somebody keeps a transaction open for long, or nobody else can go on while one waits. That is so in
/// Ruby with a `busy_timeout`, and in Node. Then nobody comes to an end, and after 50 ms it is over until the next time.
///
/// If the bucket has gone away meanwhile, the old version is worth more than a new one whose pages nobody can fetch. So a refresh
/// that doesn't bring all of them asks the bucket once more when its turn comes, and the turn begins with the answer.
#[derive(Default)]
struct MakingWay {
    since: Option<Instant>,
    /// When the bucket last answered all that a refresh asked.
    answered: Option<Instant>,
    /// And when it last didn't.
    failed: Option<Instant>,
    /// The next one who begins to read asks it again.
    ask: bool,
    /// The turn that waits for that answer: its beginning after `since`.
    asked: Option<Duration>,
    /// Somebody needed a page that others have cleaned up. `fenced` alone can also be a refused commit.
    pages_are_gone: bool,
    /// Of the last wait: its beginning after `since`, how many still read, and when that was last fewer than before.
    last: Option<(Duration, usize, Instant)>,
}

impl MakingWay {
    fn waits(&mut self, now: Instant, readers: usize, urgent: bool, brings_all_pages: impl Fn() -> bool) -> bool {
        let ms = Duration::from_millis;
        // It has only just failed, and can be gone again in a moment. With the old version, everything that was read so far stays here.
        if !urgent && self.failed.is_some_and(|at| now < at + ms(2_000)) && !brings_all_pages() {
            (self.since, self.asked, self.last) = (None, None, None);
            return false;
        }
        let since = *self.since.get_or_insert(now);
        let waited = now - since;
        let (from, long) = match waited {
            w if w < ms(400) => (ms(100), 50),
            w if w < ms(1_600) => (ms(400), 200),
            w => (ms(1_600 + (w - ms(1_600)).as_secs() / 5 * 5_000), 250),
        };
        if !(from..from + ms(if urgent { long * 4 } else { long })).contains(&waited) {
            return false;
        }
        if !urgent && self.answered.is_none_or(|at| at < since + from) && !brings_all_pages() {
            self.ask |= self.asked != Some(from);
            self.asked = Some(from);
            return false;
        }
        let (_, still, fewer) = self.last.filter(|(begun, ..)| *begun == from).unwrap_or((from, readers, now));
        let (still, fewer) = if readers < still { (readers, now) } else { (still, fewer) };
        let in_vain = !urgent && now - fewer >= ms(50);
        // Nobody starts it again: there are never fewer than none.
        self.last = Some((from, if in_vain { 0 } else { still }, fewer));
        !in_vain
    }

    /// It can have taken long, or the bucket was away. Then the turn that waited for it begins now.
    fn bucket_has_answered(&mut self, now: Instant) {
        self.answered = Some(now);
        if let Some(from) = self.asked.take() {
            self.since = now.checked_sub(from);
            self.last = None;
        }
    }
}

/// Fail when commits between `current_txid` and the frame at `key` are missing. The manifest and the
/// listing are read at different moments, and another node's cleanup can land in between.
pub(crate) fn check_follows(key: &str, hdr: &LtxHeader, current_txid: u64) -> Result<(), VfsError> {
    let next = current_txid.saturating_add(1);
    if hdr.min_txid <= next || hdr.is_chunk_commit() || hdr.is_snapshot() {
        return Ok(());
    }
    let last = hdr.min_txid - 1;
    Err(VfsError::S3(S3Error::NotFound(format!("{COMMITS_ARE_MISSING} {next}..={last}, before {key}"))))
}

const COMMITS_ARE_MISSING: &str = "no commits for txid";

/// Commit `taken` holds every page, so it can be read without the ones before it. But it can be one of an app that had read another
/// database, see [`with_the_one_below`].
fn say_that_some_are_missing(prefix: &str, first: u64, taken: u64) {
    let line = format!(
        "'{}': this begins with commit {taken}, which holds every page. The commits {first} to {} before it are missing, so rows of \
         another database can be in it, and some of its own can be missing. Look at the rows first: `litebucket push --force` deletes \
         everything that the bucket has of '{0}'",
        prefix.trim_matches('/'),
        taken - 1
    );
    say_soon(&line);
}

/// A database below `folder`, an `ltx/`, that has come as far as `last`. Up to v0.8.1, the one above has counted its commits, too.
pub(crate) fn one_below(s3: &dyn BlockingObjectStore, folder: &str, last: u64) -> Option<String> {
    let own = crate::ops::database_of(folder);
    let files = s3.list_prefix(folder).unwrap_or_default();
    let mut far = files.iter().filter(|o| parse_txid_from_key(&o.key).is_some_and(|txid| txid >= last));
    far.find_map(|o| crate::ops::database_of(&o.key).filter(|db| Some(*db) != own)).map(|db| db.trim_end_matches('/').to_string())
}

/// Up to v0.8.1, a database took the commits of one below its `ltx/` for its own and went on counting after them. Then commits
/// seem to be missing. SQLite only tells the app that it can't open the file, so stderr says why, once per process.
///
/// That also stops a backup by `replicate`, whose rows are right: in the bucket it looks like a small database that an app has
/// written on top of the other one's rows.
fn with_the_one_below(s3: &Arc<dyn BlockingObjectStore>, ltx_prefix: &str, e: VfsError) -> VfsError {
    let VfsError::S3(S3Error::NotFound(what)) = &e else { return e };
    let gap = what.strip_prefix(COMMITS_ARE_MISSING).and_then(|gap| gap.split(',').next());
    let gap = gap.and_then(|gap| gap.trim().split_once("..=")).map(|(next, last)| (next.parse::<u64>(), last.parse::<u64>()));
    let Some((Ok(next), Ok(last))) = gap else { return e };
    let folder = name_in_bucket(ltx_prefix);
    let Some(below) = one_below(s3.as_ref(), &folder, last) else { return e };
    // `pull --txid` gets this far: after each gap, the first commit has to hold every page.
    let header = |key: &str| fetch_ltx_header_only_store(s3.as_ref(), key).ok();
    let mut commits = list_own_files(s3.as_ref(), &folder).unwrap_or_default();
    commits.retain(|o| parse_txid_from_key(&o.key).is_some_and(|txid| txid > last));
    commits.sort_by(|a, b| a.key.cmp(&b.key));
    let mut newest = None;
    for (key, txid) in commits.iter().filter_map(|o| Some((&o.key, parse_txid_from_key(&o.key)?))) {
        if newest.is_none_or(|newest| txid > newest + 1) && header(key).is_none_or(|header| !header.holds_every_page()) {
            break;
        }
        newest = Some(txid);
    }
    let encrypted = commits.first().and_then(|o| header(&o.key)).is_some_and(|header| header.is_encrypted());
    let own = crate::ops::database_of(&folder).unwrap_or_default().trim_end_matches('/').to_string();
    // The state from before the gap can be a mix already, if the other one had as many commits as this one.
    let before = match Mix::up_to(s3, &folder, next.saturating_sub(1), next.saturating_sub(1)) {
        Ok(Some(mix)) => mix.before.or(mix.newest),
        _ => next.checked_sub(1).filter(|txid| *txid > 0),
    };
    let mix = Mix { own, below, before, newest, encrypted };
    let why = mix.way_back(what);
    say_once_per_process(&why);
    VfsError::S3(S3Error::NotFound(why))
}

fn say_once_per_process(why: &str) {
    static SAID: AtomicBool = AtomicBool::new(false);
    if !SAID.swap(true, Ordering::Relaxed) {
        say_soon(why);
    }
}

/// How long an app waits for [`is_sound`] when it opens a database. A deploy must not fail because of it.
const LOOK_FOR_A_MIX: Duration = Duration::from_secs(10);

/// What SQLite also reports in a sound database: rows from before a constraint, and a full-text index if the app has a tokenizer of its own.
const NO_DAMAGE: [&str; 3] = [" value in ", "CHECK constraint failed", "inverted index for FTS"];

/// An error is the damage that SQLite has found. `Some`: why it couldn't read everything, perhaps for lack of time.
fn is_sound(conn: &mut Connection, within: Duration) -> Result<Option<String>, String> {
    let until = Instant::now() + within;
    let _ = conn.progress_handler(100, Some(move || Instant::now() >= until));
    let found = conn.prepare("PRAGMA integrity_check").and_then(|mut check| {
        let mut found = check.query_map([], |r| r.get::<_, String>(0))?;
        found.find(|line| !line.as_ref().is_ok_and(|line| NO_DAMAGE.iter().any(|no_damage| line.contains(no_damage)))).transpose()
    });
    match found {
        Ok(damage) => damage.filter(|line| line != "ok").map_or(Ok(None), Err),
        Err(e) if matches!(e.sqlite_error_code(), Some(rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase)) => Err(e.to_string()),
        Err(e) if e.sqlite_error_code() == Some(rusqlite::ErrorCode::OperationInterrupted) => Ok(Some(format!("after {within:?}"))),
        Err(e) => Ok(Some(e.to_string())),
    }
}

/// `own` can have the rows of `below`, a database below its `ltx/`, because v0.8.1 or older took the commits of both for its own.
struct Mix {
    own: String,
    below: String,
    /// The last commit from before that.
    before: Option<u64>,
    /// The newest one that can be read, with the rows of both.
    newest: Option<u64>,
    encrypted: bool,
}

impl Mix {
    /// Was anybody below there before commit `txid` of the database whose `ltx/` this is? The way back leads to commit `good` at most.
    fn up_to(s3: &Arc<dyn BlockingObjectStore>, ltx_prefix: &str, txid: u64, good: u64) -> Result<Option<Self>, VfsError> {
        let folder = name_in_bucket(ltx_prefix);
        let own = crate::ops::database_of(&folder);
        let mut files = s3.list_prefix(&folder)?;
        files.sort_by(|a, b| a.key.cmp(&b.key));
        let is_commit = |o: &litebucket_cas::ListedObject| o.key.ends_with(".ltx") && parse_txid_from_key(&o.key).is_some();
        let (mut commits, others) = own_files_and_others(&folder, files)?;
        commits.retain(|o| is_commit(o) && parse_txid_from_key(&o.key).is_some_and(|t| t <= txid));
        // `None`: a cleanup has just deleted it, or it is damaged. The others' files must not keep this database from being opened.
        let header = |key: &str| match fetch_ltx_header_only_store(s3.as_ref(), key) {
            Ok(header) => Ok(Some(header)),
            Err(VfsError::S3(S3Error::NotFound(_)) | VfsError::Ltx(_)) => Ok(None),
            Err(e) => Err(e),
        };
        let newest = commits.last().map(|o| header(&o.key)).transpose()?.flatten();

        // The first commit of each of them that can be read.
        let mut below: BTreeMap<&str, Option<(LtxHeader, bool)>> = BTreeMap::new();
        for (o, db) in others.iter().filter_map(|o| Some((o, crate::ops::database_of(&o.key)?))) {
            let first = below.entry(db).or_default();
            if first.is_none() && is_commit(o) {
                let is_first = |hdr: &LtxHeader| o.key[db.len()..].starts_with("ltx/") && hdr.max_txid <= 1;
                *first = header(&o.key)?.map(|hdr| (hdr, is_first(&hdr)));
            }
        }
        // The clocks of two servers differ. And if its first commit is gone, it can have been there all along: up to v0.8.1, the
        // cleanup of the one above deletes its files. Then only the manifest is left, perhaps.
        let too_late = |hdr: &LtxHeader| newest.is_some_and(|newest| hdr.timestamp_ms > newest.timestamp_ms + 3_600_000);
        let there = below.into_iter().filter(|(_, first)| !first.as_ref().is_some_and(|(hdr, is_first)| *is_first && too_late(hdr)));
        let first = there.map(|(db, first)| (first.map_or(0, |(hdr, _)| hdr.timestamp_ms), db)).min();
        let Some((when, below)) = first else { return Ok(None) };
        let own = own.unwrap_or_default().trim_end_matches('/').to_string();
        // Only the points that can still be restored. If `txid` isn't damaged, or nobody knows what was before, then the newest one, too.
        let mut points = crate::ops::list_ltx_history_with_store(Arc::clone(s3), &own).unwrap_or_default();
        points.retain(|point| point.txid <= good);
        let newest_point = points.last().map(|point| point.txid).filter(|_| good == txid || when == 0);
        points.retain(|point| point.timestamp_ms < when);
        Ok(Some(Self {
            own,
            below: below.trim_end_matches('/').into(),
            before: points.last().map(|point| point.txid),
            newest: newest_point,
            encrypted: newest.is_some_and(|hdr| hdr.is_encrypted()),
        }))
    }

    fn name(&self) -> String {
        crate::ops::in_quotes(&self.own)
    }

    /// `what` is wrong, and what to do. What a command deletes has to stand before that command: people type while they read.
    fn way_back(&self, what: &str) -> String {
        let (Self { own, below, .. }, name) = (self, self.name());
        let before = self.before.filter(|txid| self.newest.is_none_or(|newest| *txid < newest));
        let before = before.map(|txid| format!("`litebucket pull --prefix {name} --txid {txid} -o before.sqlite3`"));
        let (steps, file) = match (self.newest, before) {
            (Some(newest), before) => {
                let all = format!("`litebucket pull --prefix {name} --txid {newest} -o newest.sqlite3` gets commit {newest}.");
                let more = before.map(|before| format!(" Rows that are missing in it can be in the state from before that: {before}. Copy those over."));
                (all + &more.unwrap_or_default(), "newest.sqlite3")
            }
            (None, Some(before)) => (format!("{before} gets the state from before that."), "before.sqlite3"),
            (None, None) => (format!("There is no state from before that, so make new.sqlite3 yourself, with the tables of '{own}'."), "new.sqlite3"),
        };
        // Many type such commands over ssh, without the variables of the app.
        let key = format!("'{own}' is encrypted, so do this where LITEBUCKET_ENCRYPTION_KEY is set as for your app: without it, the push would upload clear text. ");
        let key = if self.encrypted { key } else { String::new() };
        format!(
            "{what}. That can come from '{below}', which lies in a folder of '{own}': LiteBucket v0.8.1 or older took the commits of '{below}' \
             for some of '{own}', so '{own}' can have the rows of both. The way back: don't push yet. An app on an older version may still show \
             rows that the next commands don't get. v0.8.0 shows the most: https://github.com/cole-robertson/litebucket/releases/tag/v0.8.0. \
             Copy them out there first, and write nothing there. {key}Then, while nothing uses '{own}': {steps} Delete the rows of '{below}' from \
             {file}, and add the ones that you have copied out. The last command deletes everything that the bucket has of '{own}', so type it \
             only once every row that you need is in that file: `litebucket push --prefix {name} --force {file}`. After that, '{own}' only has \
             what is in that file"
        )
    }
}

/// For a check that has `found` something in commit `txid`: the way back, if this can come from a database below.
fn with_the_way_back(s3: &Arc<dyn BlockingObjectStore>, prefix: &str, txid: u64, found: String) -> String {
    if found == "ok" {
        return found;
    }
    let folder = crate::ops::canonical_prefix_slash(prefix, true).map(|ps| format!("{ps}ltx/"));
    match folder.and_then(|folder| Mix::up_to(s3, &folder, txid, txid.saturating_sub(1))) {
        Ok(Some(mix)) => mix.way_back(&format!("{} is damaged: {}", mix.name(), found.lines().take(2).collect::<Vec<_>>().join(" "))),
        _ => found,
    }
}

/// Build a complete `PreloadedRemoteSnapshot` entirely OFF-LOCK (never holding `DbInner`'s mutex!)
/// so background gap reloads (after peer compaction + GC) NEVER stall warm readers and NEVER tear
/// an active reader's B-tree scan!
#[allow(clippy::too_many_arguments)]
fn fetch_full_index_off_lock(
    s3: &Arc<dyn BlockingObjectStore>,
    prefix_slash: &str,
    manifest_key: &str,
    ltx_prefix: &str,
    pin_txid: Option<u64>,
    snapshot_chunk_pages: u32,
    encryption_key: Option<&EncryptionKey>,
    allow_plaintext_read: bool,
) -> Result<PreloadedRemoteSnapshot, VfsError> {
    let require_encrypted = encryption_key.is_some() && !allow_plaintext_read;
    let (mut manifest_res, list_res) = if s3.supports_parallel_io() {
        let s3_a = Arc::clone(s3);
        let s3_b = Arc::clone(s3);
        let mk = manifest_key.to_string();
        let lp = ltx_prefix.to_string();
        std::thread::scope(|s| {
            let h_manifest = beside(s, move || s3_a.get_object(&mk));
            let h_list = beside(s, move || list_own_files(s3_b.as_ref(), &lp));
            (
                h_manifest.join().expect("bg reload manifest thread panicked"),
                h_list.join().expect("bg reload list thread panicked"),
            )
        })
    } else {
        let m = s3.get_object(manifest_key);
        let l = match &m {
            Err(S3Error::NotFound(_)) | Ok(_) => list_own_files(s3.as_ref(), ltx_prefix),
            Err(_) => Ok(Vec::new()),
        };
        (m, l)
    };

    let mut objects = list_res?;
    objects.sort_by(|a, b| a.key.cmp(&b.key));
    // As in `load_index`: the manifest has to be from after the listing. Nobody waits here, so one after the other.
    if let Err(e) = &manifest_res
        && !matches!(e, S3Error::NotFound(_))
    {
        return Err(VfsError::S3(manifest_res.unwrap_err()));
    }
    let used = manifest_res.as_ref().ok();
    let snapshot = used.and_then(|obj| serde_json::from_slice::<SnapshotManifest>(&obj.body).ok()).map_or(0, |m| m.snapshot_txid);
    if objects.iter().any(|obj| parse_txid_from_key(&obj.key) > Some(snapshot))
        && let Some(newer) = manifest_if_newer(s3.as_ref(), manifest_key, used)?
    {
        manifest_res = Wave1::after(used, newer, Vec::new()).ok_or_else(|| S3Error::NotFound(manifest_key.into()))?.manifest;
    }
    let used_manifest = manifest_res.as_ref().ok().cloned();
    let usable_manifest: Option<SnapshotManifest> = match manifest_res {
        Ok(obj) => {
            let parsed: SnapshotManifest = serde_json::from_slice(&obj.body).map_err(|e| {
                VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
            })?;
            validate_snapshot_manifest(&parsed, prefix_slash, require_encrypted)?;
            Some(parsed).filter(|m| pin_txid.map(|pin| m.snapshot_txid <= pin).unwrap_or(true))
        }
        Err(S3Error::NotFound(_)) => None,
        Err(e) => return Err(VfsError::S3(e)),
    };

    let mut page_size = DEFAULT_PAGE_SIZE;
    let mut commit_pages = 0u32;
    let mut current_txid = 0u64;
    let mut last_compacted_txid = 0u64;
    let mut page_index = PageIndex::new(DEFAULT_PAGE_SIZE);
    let mut object_tags: HashMap<Arc<str>, u64> = HashMap::new();
    let mut inline_bodies: HashMap<String, bytes::Bytes> = HashMap::new();
    let mut inline_candidate_pgnos: Vec<u32> = Vec::new();
    let mut wrapped_dek = usable_manifest.as_ref().and_then(|m| m.wrapped_dek.clone());

    let base_txid = usable_manifest.as_ref().map(|m| m.snapshot_txid).unwrap_or(0);
    let mut items_to_fetch: Vec<(String, Option<u64>)> = Vec::new();
    let mut has_legacy_snapshot = false;
    let mut has_inline_chunk = false;
    let mut inline_budget_used: u64 = 0;
    let mut inline_manifest_pages: Option<(String, DecodedPageList)> = None;

    if let Some(ref m) = usable_manifest {
        if !m.chunks.is_empty() {
            page_size = m.page_size as usize;
            page_index.set_page_size(page_size);
            commit_pages = m.commit_pages;
            current_txid = m.snapshot_txid;
            last_compacted_txid = m.snapshot_txid;
            let cp = if m.chunk_pages > 0 {
                m.chunk_pages
            } else {
                snapshot_chunk_pages
            };
            page_index.set_base_chunks_at(cp, m.chunks.clone(), m.snapshot_txid);
            page_index.prune_overlay_up_to_txid(m.snapshot_txid);
            page_index.retain_up_to(commit_pages);

            let mut warmed_from_manifest = false;
            if m.chunks.len() == 1
                && let Some(ref b64) = m.inline_chunk_b64
                && let Some((tag, decoded_pages)) =
                    decode_inline_manifest_chunk(b64, m, encryption_key, require_encrypted)
            {
                let key = &m.chunks[0].key;
                object_tags.insert(Arc::from(key.as_str()), tag);
                inline_manifest_pages = Some((key.clone(), decoded_pages));
                warmed_from_manifest = true;
            }
            if !warmed_from_manifest && m.chunks.len() == 1 {
                let c = &m.chunks[0];
                let slot_bytes = (m.page_size as u64)
                    + if c.encrypted {
                        AES_GCM_OVERHEAD as u64
                    } else {
                        0
                    };
                let chunk_bytes = c
                    .data_offset
                    .saturating_add((c.page_count as u64).saturating_mul(slot_bytes));
                if chunk_bytes > 0 && chunk_bytes <= INLINE_LTX_MAX_BYTES {
                    inline_budget_used = inline_budget_used.saturating_add(chunk_bytes);
                    items_to_fetch.push((c.key.clone(), Some(chunk_bytes)));
                    has_inline_chunk = true;
                }
            }
        } else if !m.snapshot_key.is_empty() {
            items_to_fetch.push((m.snapshot_key.clone(), None));
            has_legacy_snapshot = true;
        }
    }

    let not_commits = items_to_fetch.len();
    let mut listed = Vec::new();
    for obj in objects {
        let Some(txid) = parse_txid_from_key(&obj.key) else {
            continue;
        };
        if txid <= base_txid {
            continue;
        }
        if let Some(pin) = pin_txid
            && txid > pin
        {
            break;
        }
        let inline_sz = if obj.size > 0
            && obj.size <= INLINE_LTX_MAX_BYTES
            && inline_budget_used.saturating_add(obj.size) <= INLINE_LTX_TOTAL_BUDGET
        {
            inline_budget_used = inline_budget_used.saturating_add(obj.size);
            Some(obj.size)
        } else {
            None
        };
        listed.push(ETag::new(&obj.etag));
        items_to_fetch.push((obj.key, inline_sz));
    }

    if !items_to_fetch.is_empty() {
        let fetched = fetch_ltx_entries_batch(s3, &items_to_fetch)?;
        // The next refresh tries again.
        if !as_listed(&listed, &fetched[not_commits..])
            && manifest_if_newer(s3.as_ref(), manifest_key, used_manifest.as_ref())?.is_some()
        {
            return Err(S3Error::NotFound("commits that a cleanup has deleted".into()).into());
        }
        for (idx, (hdr, pgnos, inline_body, etag)) in fetched.into_iter().enumerate() {
            let key = &items_to_fetch[idx].0;
            if has_inline_chunk && idx == 0 {
                let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
                object_tags.insert(Arc::from(key.as_str()), tag);
                if let Some(body) = inline_body {
                    inline_candidate_pgnos.extend(pgnos.iter().copied());
                    inline_bodies.insert(key.clone(), body);
                }
                continue;
            }
            check_follows(key, &hdr, current_txid)?;
            if hdr.is_chunk_commit() {
                let body = match inline_body {
                    Some(b) => b,
                    None => read_file(s3.as_ref(), key, 0, hdr.chunk_commit_len() - 1, Some(FileId::new(&hdr, etag.unwrap_or_default())))?,
                };
                let (_, json_bytes) = decode_chunk_commit_payload(&body)?;
                let m: SnapshotManifest = serde_json::from_slice(json_bytes).map_err(|e| {
                    VfsError::S3(S3Error::Config(format!("invalid chunk commit manifest: {e}")))
                })?;
                validate_snapshot_manifest(&m, prefix_slash, require_encrypted)?;
                page_size = m.page_size as usize;
                page_index.set_page_size(page_size);
                commit_pages = m.commit_pages;
                current_txid = m.snapshot_txid;
                last_compacted_txid = last_compacted_txid.max(m.snapshot_txid);
                wrapped_dek = m.wrapped_dek.or(wrapped_dek);
                let cp = if m.chunk_pages > 0 {
                    m.chunk_pages
                } else {
                    snapshot_chunk_pages
                };
                page_index.set_base_chunks_at(cp, m.chunks.clone(), m.snapshot_txid);
                page_index.prune_overlay_up_to_txid(m.snapshot_txid);
                page_index.retain_up_to(commit_pages);
            } else {
                page_size = hdr.page_size as usize;
                page_index.set_page_size(page_size);
                commit_pages = hdr.commit_pages;
                current_txid = hdr.max_txid;
                let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
                object_tags.insert(Arc::from(key.as_str()), tag);
                for (slot, &pgno) in pgnos.iter().enumerate() {
                    let (start, _end) = hdr.page_byte_range(slot);
                    page_index.insert_overlay(
                        pgno,
                        key,
                        start,
                        hdr.min_txid,
                        hdr.max_txid,
                        hdr.is_encrypted(),
                        hdr.is_snapshot(),
                    );
                }
                page_index.set_file(key, FileId::new(&hdr, etag.unwrap_or_default()));
                page_index.retain_up_to(commit_pages);
                if let Some(body) = inline_body {
                    inline_candidate_pgnos.extend(pgnos.iter().copied());
                    inline_bodies.insert(key.clone(), body);
                }
            }
            if has_legacy_snapshot && idx == 0 {
                last_compacted_txid = hdr.max_txid;
            }
        }
    }

    let mut warm_pages = Vec::new();
    if let Some((chunk_key, pages_map)) = inline_manifest_pages {
        for (pgno, plain) in pages_map {
            if pgno <= commit_pages
                && page_index
                    .get(pgno)
                    .is_some_and(|loc| loc.key.as_ref() == chunk_key.as_str())
            {
                warm_pages.push((pgno, plain));
            }
        }
    }
    if !inline_bodies.is_empty() && !inline_candidate_pgnos.is_empty() && commit_pages > 0 {
        inline_candidate_pgnos.sort_unstable();
        inline_candidate_pgnos.dedup();
        for pgno in inline_candidate_pgnos {
            if pgno == 0 || pgno > commit_pages {
                continue;
            }
            let Some(loc) = page_index.get(pgno) else {
                continue;
            };
            let Some(raw) = inline_bodies.get(loc.key.as_ref()) else {
                continue;
            };
            let start = loc.start as usize;
            let end = loc.end as usize;
            if end < raw.len()
                && start <= end
                && let Ok(plain) = decode_stored_page(
                    &raw[start..=end],
                    page_size,
                    &loc,
                    pgno,
                    encryption_key,
                    allow_plaintext_read,
                )
            {
                warm_pages.push((pgno, plain));
            }
        }
    }

    Ok(PreloadedRemoteSnapshot {
        page_size,
        commit_pages,
        current_txid,
        last_compacted_txid,
        page_index,
        object_tags,
        warm_pages,
        wrapped_dek,
        has_manifest: used_manifest.is_some(),
        starts_over: false,
    })
}

fn run_background_catch_up(inner: Arc<Mutex<DbInner>>, flag: Arc<AtomicBool>) {
    let _guard = AtomicClearGuard(flag);
    let began = Instant::now();
    inner.lock().look_began = Some(began);
    if let Some(answered) = look_for_newer_commits(&inner) {
        inner.lock().looked(began, answered);
    }
}

/// Whether the bucket has answered. `None`: it wasn't asked, or our own commits came first.
fn look_for_newer_commits(inner: &Arc<Mutex<DbInner>>) -> Option<bool> {
            let (
                s3,
                prefix_slash,
                manifest_key,
                ltx_prefix,
                start_after,
                base_txid,
                mut seen,
                pin_txid,
                snapshot_chunk_pages,
                encryption_key,
                allow_plaintext_read,
                force_full_reload,
                failed_commits,
                starts_over,
                mut here,
            ) = {
                let g = inner.lock();
                if g.has_staged() || !g.flushing_pages.is_empty() {
                    return None;
                }
                let sa = g.current_txid.checked_sub(1).map(|before| g.ltx_key(before));
                let force_reload = matches!(g.pending_refresh, Some(PendingRemoteRefresh::NeedsReload));
                (
                    Arc::clone(&g.s3),
                    g.prefix_slash(),
                    g.manifest_key(),
                    g.ltx_prefix(),
                    sa,
                    g.current_txid,
                    g.seen_snapshot.clone(),
                    g.pin_txid,
                    g.snapshot_chunk_pages,
                    g.encryption_key.clone(),
                    g.allow_plaintext_read,
                    force_reload,
                    g.failed_commits,
                    g.starts_over(),
                    g.waiting_commits(),
                )
            };
            if starts_over {
                // Mostly, nothing has changed. Then there's nothing to load, and what is in memory stays: the bucket can be gone again in a
                // moment, and then it's all that the app can still read.
                let Ok(listing) = list_own_files(s3.as_ref(), &ltx_prefix) else { return Some(false) };
                let snapshot = match s3.get_object(&manifest_key) {
                    Ok(obj) => serde_json::from_slice::<SnapshotManifest>(&obj.body).ok().map(|m| (m.snapshot_txid, m.chunks)),
                    Err(S3Error::NotFound(_)) => Some((0, Vec::new())),
                    Err(_) => return Some(false),
                };
                let mut g = inner.lock();
                if g.has_staged() || !g.flushing_pages.is_empty() || !g.starts_over() || g.failed_commits != failed_commits {
                    return None;
                }
                if snapshot.is_some_and(|(txid, chunks)| g.page_index.is_what_is_there((txid, &chunks), &listing)) {
                    (g.empty_starts, g.pending_refresh) = (0, None);
                    g.refreshed();
                    g.last_refresh = Some(Instant::now());
                    return Some(true);
                }
            }
            let mut has_gap = force_full_reload || starts_over;
            let mut items = Vec::new();
            let mut fetched = Vec::new();
            if !has_gap {
                let Ok(objects) = list_own_files_after(s3.as_ref(), &ltx_prefix, start_after.as_deref()) else {
                    return Some(false);
                };
                match frames_after(objects, base_txid, pin_txid) {
                    // The newest first: of a page that several of them have, only the last one is read.
                    Some(newer) => {
                        let mut left = INLINE_LTX_TOTAL_BUDGET;
                        for obj in newer.into_iter().rev() {
                            let small = obj.size > 0 && obj.size <= INLINE_LTX_MAX_BYTES.min(left);
                            left -= if small { obj.size } else { 0 };
                            let etag = ETag::new(&obj.etag);
                            // While somebody reads, they wait, and each look finds them again. The same file under the same name was a real one
                            // when it was fetched, and stays it.
                            let waits = here.remove(&obj.key).filter(|(.., known)| !obj.etag.is_empty() && known.as_ref() == Some(&etag));
                            fetched.push(waits.map(|(hdr, pgnos, body, etag)| (hdr, pgnos, body.filter(|_| small), etag)));
                            items.push((obj.key, small.then_some(obj.size), etag));
                        }
                        items.reverse();
                        fetched.reverse();
                    }
                    None => has_gap = true,
                }
                let (missing, listed): (Vec<_>, Vec<_>) =
                    items.iter().zip(&fetched).filter(|(_, here)| here.is_none()).map(|((key, small, etag), _)| ((key.clone(), *small), *etag)).unzip();
                if !missing.is_empty() {
                    let found = fetch_the_real_ones(&s3, &manifest_key, &missing, &listed, &mut seen);
                    inner.lock().seen_snapshot = seen;
                    match found {
                        Ok(Some(real)) => {
                            let mut real = real.into_iter();
                            fetched.iter_mut().filter(|here| here.is_none()).for_each(|here| *here = real.next());
                        }
                        Ok(None) => has_gap = true,
                        Err(_) => return Some(false),
                    }
                }
            }
            if has_gap || !items.is_empty() {
                let mut g = inner.lock();
                if g.has_open_key() {
                    // Only a reload under the lock brings the key too.
                    g.stash_pending_refresh(PendingRemoteRefresh::NeedsReload);
                    return Some(true);
                }
            }
            if has_gap {
                // Fetch the full compacted snapshot + tail LTX OFF-LOCK, then apply immediately
                // ONLY if no SQLite connection currently holds `SHARED`; otherwise defer until
                // `shared_readers` drops to 0 so active B-tree scans NEVER see torn pages!
                let Ok(mut snap) = fetch_full_index_off_lock(
                    &s3,
                    &prefix_slash,
                    &manifest_key,
                    &ltx_prefix,
                    pin_txid,
                    snapshot_chunk_pages,
                    encryption_key.as_ref(),
                    allow_plaintext_read,
                ) else {
                    return Some(false);
                };
                let mut g = inner.lock();
                if g.has_staged() || !g.flushing_pages.is_empty() {
                    return None;
                }
                if starts_over {
                    // Refused again meanwhile: the next look starts over once more.
                    if !g.starts_over() || g.failed_commits != failed_commits {
                        return None;
                    }
                    if g.was_deleted(&snap) {
                        let line = format!(
                            "{}: this app can't write any more. Its last COMMIT failed, and the database has been deleted since, or \
                             somebody is deleting it. If there is a new one under this name, restart the app, or close all its connections.",
                            g.prefix.trim_matches('/')
                        );
                        // Once for each refused commit: it looks again up to ten times a second.
                        let refusal = g.fenced_events;
                        let said = std::mem::replace(&mut g.said_deleted, refusal) == refusal;
                        drop(g);
                        if !said {
                            say_soon(&line);
                        }
                        return Some(true);
                    }
                    if snap.current_txid == 0 {
                        g.fenced = false; // it was never written
                        return Some(true);
                    }
                    snap.starts_over = true;
                }
                // After a gap, it can't have seen the number. But it also comes here for `NeedsReload`.
                if g.failed_commits != failed_commits {
                    g.stash_pending_refresh(PendingRemoteRefresh::NeedsReload);
                    return Some(true);
                }
                g.making_way.bucket_has_answered(Instant::now());
                if g.shared_readers.is_empty() && g.writer_owner.is_none() {
                    g.pending_refresh = None;
                    let prev_tx = g.current_txid;
                    let _ = g.apply_preloaded_snapshot(snap);
                    if g.current_txid > prev_tx {
                        g.standby_unchanged_polls = 0;
                    } else {
                        g.standby_unchanged_polls = g.standby_unchanged_polls.saturating_add(1).min(3);
                    }
                } else if starts_over || snap.current_txid > g.current_txid {
                    g.standby_unchanged_polls = 0;
                    g.stash_pending_refresh(PendingRemoteRefresh::Snapshot(Box::new(snap)));
                } else {
                    g.standby_unchanged_polls = g.standby_unchanged_polls.saturating_add(1).min(3);
                }
                return Some(true);
            }
            if items.is_empty() {
                let mut g = inner.lock();
                g.standby_unchanged_polls = g.standby_unchanged_polls.saturating_add(1).min(3);
                return Some(true);
            }
            // Pre-fetch any `LTX_FLAG_CHUNK_COMMIT` manifests OFF-LOCK so we never block readers
            // and never skip applying chunked manifests (>16 MB txns, restores, or rekeys)!
            let mut frames = Vec::with_capacity(items.len());
            for ((key, ..), (hdr, pgnos, body, etag)) in items.into_iter().zip(fetched.into_iter().flatten()) {
                let etag = etag.unwrap_or_default();
                if hdr.is_chunk_commit() {
                    let Ok(body) = read_file(s3.as_ref(), &key, 0, hdr.chunk_commit_len() - 1, Some(FileId::new(&hdr, etag))) else {
                        return Some(false);
                    };
                    let Ok((_, json_bytes)) = decode_chunk_commit_payload(&body) else {
                        return Some(false);
                    };
                    let Ok(manifest) = serde_json::from_slice::<SnapshotManifest>(json_bytes) else {
                        return Some(false);
                    };
                    frames.push(FetchedRemoteFrame::ChunkCommit {
                        max_txid: hdr.max_txid,
                        manifest: Box::new(manifest),
                    });
                } else {
                    frames.push(FetchedRemoteFrame::Standard { key, hdr, pgnos, etag, body });
                }
            }
            let mut g = inner.lock();
            if g.has_staged() || !g.flushing_pages.is_empty() {
                return None;
            }
            if g.failed_commits != failed_commits {
                g.stash_pending_refresh(PendingRemoteRefresh::NeedsReload);
                return Some(true);
            }
            g.making_way.bucket_has_answered(Instant::now());
            // Drop any frames already superseded by a local commit that landed while this
            // background refresh was in flight, so we never stash a no-op pending refresh.
            let frames: Vec<FetchedRemoteFrame> = frames
                .into_iter()
                .filter(|f| match f {
                    FetchedRemoteFrame::Standard { hdr, .. } => hdr.max_txid > g.current_txid,
                    FetchedRemoteFrame::ChunkCommit { max_txid, .. } => *max_txid > g.current_txid,
                })
                .collect();
            if frames.is_empty() {
                g.last_refresh = Some(Instant::now());
                return Some(true);
            }
            // CRITICAL SNAPSHOT ISOLATION: never swap `page_index` / evict `cache` while any
            // connection holds `SQLITE_LOCK_SHARED`! Defer until `shared_readers` becomes empty.
            g.standby_unchanged_polls = 0;
            if g.shared_readers.is_empty() && g.writer_owner.is_none() {
                let _ = g.apply_fetched_frames(frames);
            } else {
                g.stash_pending_refresh(PendingRemoteRefresh::Frames(frames));
            }
            Some(true)
}

enum LeaseClaim {
    Claimed {
        /// What we wrote into its file, and the ETag we got for that. `None`: we had it already.
        written: Option<(WriteLockRecord, String)>,
        epoch: u64,
        /// Somebody else has had it since we did, or waits for it.
        shared: bool,
    },
    Busy {
        owner_id: Option<String>,
        owner_addr: Option<String>,
        unsaved: Option<u64>,
        /// It was given the lease and hasn't claimed it yet.
        given: bool,
    },
    Error,
}

/// Who wants the write lease.
struct Claimant<'a> {
    node_id: &'a str,
    advertise_addr: Option<&'a str>,
    ttl_ms: i64,
    /// The last epoch we had it with.
    last_epoch: u64,
    /// Write our wish over somebody else's: whoever is in there may be gone.
    insist: bool,
    /// None of our uploads gets through, so whoever has asked for the lease gets it, even if ours has run out.
    stuck: bool,
}

/// `unclean` runs before a claim is sent that takes the lease from an owner who hasn't given it up with everything
/// uploaded. Not after it: a claim can land without an answer, and the next one only finds our own name.
fn try_claim_or_request_yield(
    s3: &Arc<dyn BlockingObjectStore>,
    lock_key: &str,
    claimant: Claimant<'_>,
    unclean: impl FnOnce(Option<&WriteLockRecord>),
) -> LeaseClaim {
    let Claimant { node_id, advertise_addr, ttl_ms, last_epoch, insist, stuck } = claimant;
    let now = s3.unix_ms();
    let addr_opt = advertise_addr.map(|s| s.to_string());
    match s3.get_object(lock_key) {
        Err(S3Error::NotFound(_)) => {
            let rec = WriteLockRecord {
                owner: node_id.to_string(),
                epoch: 1,
                expires_at_ms: now + ttl_ms,
                yield_to: None,
                owner_addr: addr_opt,
                unsaved: None,
                given: false,
                takes_turn: false,
            };
            let body = serde_json::to_vec(&rec).unwrap();
            match s3.put_if_none_match(lock_key, body) {
                Ok(etag) => LeaseClaim::Claimed { written: Some((rec, etag)), epoch: 1, shared: false },
                Err(e) if e.is_refused_for_now() => LeaseClaim::Busy {
                    owner_id: None,
                    owner_addr: None,
                    unsaved: None,
                    given: false,
                },
                Err(_) => LeaseClaim::Error,
            }
        }
        Ok(obj) => {
            let Ok(mut rec) = serde_json::from_slice::<WriteLockRecord>(&obj.body) else {
                // Corrupt lock record: overwrite cleanly via If-Match.
                let fresh = WriteLockRecord {
                    owner: node_id.to_string(),
                    epoch: 1,
                    expires_at_ms: now + ttl_ms,
                    yield_to: None,
                    owner_addr: addr_opt,
                    unsaved: None,
                    given: false,
                    takes_turn: false,
                };
                unclean(None);
                return match s3.put_if_match(lock_key, serde_json::to_vec(&fresh).unwrap(), &obj.etag) {
                    Ok(etag) => LeaseClaim::Claimed { written: Some((fresh, etag)), epoch: 1, shared: false },
                    Err(e) if e.is_refused_for_now() => LeaseClaim::Busy {
                        owner_id: None,
                        owner_addr: None,
                        unsaved: None,
                        given: false,
                    },
                    Err(_) => LeaseClaim::Error,
                };
            };

            // Already handed off to us, or free, or expired (e.g., old container SIGKILLed)!
            // Others may want it back before we have claimed it. It's still our turn, and they get it after that: if
            // we left it, nobody could write until it has expired.
            let asked = rec.yield_to.take_if(|other| other.as_str() != node_id);
            let ours = rec.owner == node_id && (asked.is_none() || rec.epoch != last_epoch);
            // Unless it was just given to us: then it's our turn to find out whether uploads work again. And whoever has asked may be
            // gone. They have as long as another lease lasts to fetch it: without an upload, we would leave it to them for good.
            let time_to_fetch = rec.expires_at_ms.saturating_add(ttl_ms) > now;
            let leaves_it = stuck && !rec.given && rec.owner == node_id && asked.is_some() && time_to_fetch;
            if !leaves_it && (ours || rec.owner.is_empty() || rec.expires_at_ms <= now) {
                let next_epoch = rec.epoch.saturating_add(1);
                // Giving it back is one more, too. So with two more, there was another owner in between.
                let shared = asked.is_some()
                    || rec.owner != node_id && !rec.owner.is_empty()
                    || last_epoch > 0 && rec.epoch > last_epoch.saturating_add(1);
                let claimed = WriteLockRecord {
                    owner: node_id.to_string(),
                    epoch: next_epoch,
                    expires_at_ms: now + ttl_ms,
                    takes_turn: rec.takes_turn && ours && asked.is_some(),
                    yield_to: asked.filter(|_| ours),
                    owner_addr: addr_opt,
                    unsaved: None,
                    given: false,
                };
                if rec.owner != node_id && !rec.owner.is_empty() {
                    unclean(Some(&rec));
                }
                match s3.put_if_match(lock_key, serde_json::to_vec(&claimed).unwrap(), &obj.etag) {
                    Ok(etag) => LeaseClaim::Claimed { written: Some((claimed, etag)), epoch: next_epoch, shared },
                    Err(e) if e.is_refused_for_now() => LeaseClaim::Busy {
                        owner_id: None,
                        owner_addr: None,
                        unsaved: None,
                        given: false,
                    },
                    Err(_) => LeaseClaim::Error,
                }
            } else if rec.owner == node_id {
                // Another peer wrote `yield_to = Some(peer)` onto our lease: DO NOT overwrite
                // `yield_to`! Return Busy so `poll_write_lease_unlocked` completes the handoff.
                LeaseClaim::Busy {
                    owner_id: Some(rec.owner),
                    owner_addr: sanitize_owner_addr(rec.owner_addr),
                    unsaved: None,
                    given: false,
                }
            } else {
                let owner_id = Some(rec.owner.clone());
                let owner_addr = sanitize_owner_addr(rec.owner_addr.clone());
                // Another live container currently owns the lease: request cooperative handoff!
                // One wish is enough. Each one changes the file, so if all who wait wrote over each other's, the owner
                // could hardly renew the lease. And the new owner has to claim it first, if it would leave it otherwise.
                let mine = rec.yield_to.is_some();
                let leaves_it = rec.given && !rec.takes_turn;
                if !leaves_it && if asked.is_some() { insist } else { !mine } {
                    rec.yield_to = Some(node_id.to_string());
                    rec.takes_turn = true;
                    let _ = s3.put_if_match(lock_key, serde_json::to_vec(&rec).unwrap(), &obj.etag);
                }
                LeaseClaim::Busy {
                    owner_id,
                    owner_addr,
                    unsaved: rec.unsaved,
                    given: rec.given,
                }
            }
        }
        Err(_) => LeaseClaim::Error,
    }
}

/// How long we may use the lease after a request for it. That ends before the time that the others see: clocks differ.
fn lease_use(ttl_ms: i64) -> Duration {
    Duration::from_millis(((ttl_ms * 3) / 4).min(ttl_ms - 800).max(400) as u64)
}

/// Percent of that time that a claim may take, which is four requests: 1.95 s with the usual lease. The first renewal is two requests, and
/// two more if somebody writes their wish in between. The last of them has to reach the bucket before the lease ends there, after 4 s. So
/// if each request takes its time on the way there, eight of them have to fit into 4 s.
const SLOW_CLAIM: u32 = 65;
/// The same for a renewal, which is two requests: 1.2 s. With just below 0.6 s each, the next one can still come too late if somebody
/// writes their wish in between. A lower limit would cost nearly all commits there.
const SLOW_RENEWAL: u32 = 40;

/// It took so long that the next renewal can come too late.
fn is_too_slow(ttl_ms: i64, took: Duration, percent: u32) -> bool {
    took > lease_use(ttl_ms) * percent / 100
}

/// While somebody waits, there is none: with it, the next check would only say "unchanged", and miss them.
fn etag_to_ask_with(written: Option<(WriteLockRecord, String)>) -> Option<String> {
    written.filter(|(rec, _)| rec.yield_to.is_none()).map(|(_, etag)| etag)
}

/// With a slow bucket, our claim is over before we have looked what others wrote. Beginning again would take as long, so nobody would
/// ever write. But whoever takes the lease changes its file. So if that is still the one that we wrote, nobody else has had the
/// lease since, and what we have seen still holds. Returns until when we may use it now.
fn renew_claim(
    s3: &dyn BlockingObjectStore,
    lock_key: &str,
    ttl_ms: i64,
    (rec, etag): &mut (WriteLockRecord, String),
) -> Option<Instant> {
    for _ in 0..2 {
        let req_started = s3.now();
        rec.expires_at_ms = s3.unix_ms() + ttl_ms;
        match s3.put_if_match(lock_key, serde_json::to_vec(rec).unwrap(), etag) {
            Ok(new) => {
                *etag = new;
                return Some(req_started + lease_use(ttl_ms));
            }
            // Somebody who waits writes their wish into it. Without this, two processes would throw each other out for good. Every
            // owner counts the epoch up, so with ours, nobody else has had it.
            Err(e) if e.is_refused_for_now() => {
                let there = s3.get_object(lock_key).ok()?;
                let theirs: WriteLockRecord = serde_json::from_slice(&there.body).ok()?;
                if theirs.owner != rec.owner || theirs.epoch != rec.epoch {
                    return None;
                }
                (*rec, *etag) = (theirs, there.etag);
            }
            Err(_) => return None,
        }
    }
    None
}

/// Single cooperative lease poll/handoff/renewal step for deterministic simulation (`litebucket-sim`). Returns `true`
/// if the lease was handed off to another waiting container.
fn poll_write_lease_unlocked(arc: &Arc<Mutex<DbInner>>) -> bool {
    poll_write_lease(arc).is_some_and(Handover::run)
}

/// How often a renewal, or giving the lease back, is tried again at once.
const RENEWAL_TRIES: u32 = 8;

/// Renews the lease in time. `Some`: another container waits for it, and the handover has to run.
fn poll_write_lease(arc: &Arc<Mutex<DbInner>>) -> Option<Handover> {
    let called = Instant::now();
    let (started, held, epoch, prev_held_until, prev_etag, s3, lock_key, node_id, advertise_addr, ttl_ms) = {
        let g = arc.lock();
        (
            g.s3.now() - called.elapsed(), // the lock can take a while, too
            g.lease_held_until.is_some(),
            g.lease_epoch,
            g.lease_held_until,
            g.lease_etag.clone(),
            Arc::clone(&g.s3),
            g.write_lock_key(),
            g.node_id.clone(),
            g.advertise_addr.clone(),
            g.write_lease_ttl_ms,
        )
    };
    if !held {
        return None;
    }

    // Fast path: when our lease still has > half of its TTL left and we know the last ETag,
    // send `If-None-Match: <etag>` so an unchanged lease returns HTTP `304 Not Modified` (0 bytes!).
    let needs_renewal = prev_held_until
        .is_none_or(|until| until.saturating_duration_since(s3.now()) <= Duration::from_millis((ttl_ms.max(1_000) / 2) as u64));
    let mut obj = if !needs_renewal
        && let Some(ref etag) = prev_etag
    {
        match s3.get_object_if_none_match(&lock_key, etag) {
            Ok(None) => return None, // 304 Not Modified: lease unchanged, nobody asked us to yield!
            Ok(Some(o)) => o,
            Err(S3Error::NotFound(_)) => {
                {
                    let mut g = arc.lock();
                    g.lease_held_until = None;
                    g.lease_etag = None;
                    g.known_owner_id = None;
                    g.known_owner_addr = None;
                }
                spawn_background_catch_up(Arc::clone(arc));
                return None;
            }
            Err(_) => return None,
        }
    } else {
        match s3.get_object(&lock_key) {
            Ok(o) => o,
            Err(S3Error::NotFound(_)) => {
                // Lease object was explicitly deleted (e.g. out-of-band `litebucket restore`):
                // drop our local lease immediately and trigger a background catch-up!
                {
                    let mut g = arc.lock();
                    g.lease_held_until = None;
                    g.lease_etag = None;
                    g.known_owner_id = None;
                    g.known_owner_addr = None;
                }
                spawn_background_catch_up(Arc::clone(arc));
                return None;
            }
            Err(_) => return None,
        }
    };
    let mut tries = 0;
    let (rec, asked, etag) = loop {
        let Ok(rec) = serde_json::from_slice::<WriteLockRecord>(&obj.body) else {
            return None;
        };
        if rec.owner != node_id {
            let is_ops_fence = rec.owner == "__ops_fence__" || rec.owner.is_empty();
            {
                let mut g = arc.lock();
                g.lease_held_until = None;
                g.lease_etag = None;
                if is_ops_fence {
                    g.known_owner_id = None;
                    g.known_owner_addr = None;
                } else {
                    g.known_owner_id = Some(rec.owner);
                    g.known_owner_addr = sanitize_owner_addr(rec.owner_addr);
                }
            }
            if is_ops_fence {
                spawn_background_catch_up(Arc::clone(arc));
            }
            return None;
        }
        let asked = rec.yield_to.clone().filter(|target| target != &node_id);
        // Renew lease if less than half of TTL remains. While others wait for it, only for commits that said OK and aren't
        // uploaded yet: a transaction that is still open must not keep them out for good, and neither must uploads that never
        // get through. For those commits, begin earlier: it
        // can take several tries.
        let now = s3.unix_ms();
        let (unsaved, tell, stuck) = {
            let mut g = arc.lock();
            // One that uploads itself hasn't said OK. Its app hears whether it got through, so nobody has to wait for that.
            let unsaved = g.commits_that_wait();
            let long = asked.is_some() && Wait::goes_on(&mut g.lease_wanted, ttl_ms, s3.now());
            if asked.is_some() {
                g.lease_shared_at = Some(s3.now());
            }
            (unsaved, long && (unsaved > 0 || g.writer_owner.is_some()), g.is_stuck())
        };
        if tell && let Some(ref other) = asked {
            let why = match unsaved {
                0 => "a transaction is still open here".to_string(),
                n => format!("commits that said OK here aren't uploaded yet ({n})"),
            };
            let line = format!(
                "{}: another process ({other}) has been waiting for the write lease for {} s, because {why}. It can read, but \
                 not write. If this process ends, it can write a few seconds later at the latest.",
                arc.lock().prefix.trim_matches('/'),
                ttl_ms / 1000,
            );
            say_soon(&line);
        }
        let renew_at = if asked.is_some() { ttl_ms * 3 / 4 } else { ttl_ms / 2 };
        let mut etag = obj.etag;
        if rec.expires_at_ms - now <= renew_at && (asked.is_none() || unsaved > 0 && !stuck) {
            if rec.epoch != epoch {
                // Another node had the lease since our last renewal, and may have committed. The next
                // write has to claim it again, which loads those commits.
                let mut g = arc.lock();
                g.lease_held_until = None;
                g.lease_etag = None;
                g.known_owner_id = None;
                g.known_owner_addr = None;
                return None;
            }
            // Not `now`: the lock and the line on stderr can have taken a second, and that is all there is between our time
            // and the one in the bucket.
            let req_started = s3.now();
            let renewed = WriteLockRecord {
                owner: node_id.clone(),
                epoch: rec.epoch,
                expires_at_ms: s3.unix_ms() + ttl_ms,
                yield_to: asked.clone(),
                owner_addr: advertise_addr.clone(),
                unsaved: asked.as_ref().map(|_| unsaved),
                given: false,
                takes_turn: rec.takes_turn && asked.is_some(),
            };
            match s3.put_if_match(&lock_key, serde_json::to_vec(&renewed).unwrap(), &etag) {
                Ok(new_etag) => {
                    etag = new_etag;
                    let mut g = arc.lock();
                    if g.lease_held_until.is_some() {
                        // It can be over by the time the answer is here. In the bucket the lease is still ours, so the next
                        // check has to go on from there.
                        g.lease_held_until = Some(req_started + lease_use(ttl_ms));
                        g.slow_lease = is_too_slow(ttl_ms, s3.now() - started, SLOW_RENEWAL);
                        // With the ETag, the next check would only say "unchanged", and forget who waits.
                        g.lease_etag = asked.is_none().then(|| etag.clone());
                    }
                }
                // Somebody has written their wish into it meanwhile, or it is no longer ours. Not only at the next check:
                // with several who wait, that would be too late every time.
                Err(e) if e.is_refused_for_now() && tries < RENEWAL_TRIES => {
                    tries += 1;
                    obj = s3.get_object(&lock_key).ok()?;
                    continue;
                }
                Err(_) => {}
            }
        }
        break (rec, asked, etag);
    };
    let target = asked?;
    // Another container requested write handoff! From now on, NEW writers immediately get `SQLITE_BUSY` and cannot start
    // new transactions or re-claim `write_lock.json` mid-handoff, while `lease_held_until` stays, so any ALREADY-ACTIVE
    // `RESERVED` writer finishes its `RESERVED -> EXCLUSIVE` commit in milliseconds instead of livelocking!
    // If it is under way already, it waits for an upload. Then there is only the lease to renew.
    {
        let mut g = arc.lock();
        // Whoever has just claimed it has to load what others wrote, and SQLite asks again only up to 100 ms later. If it
        // were gone by then, that was no turn at all.
        if g.lease_unused_since.is_some_and(|since| s3.now() - since < Duration::from_millis(250)) {
            return None;
        }
        g.turn_is_awaited = g.is_our_turn();
        if g.turn_is_awaited || std::mem::replace(&mut g.yielding, true) {
            return None;
        }
    }
    Some(Handover { db: Arc::clone(arc), target, takes_turn: rec.takes_turn, etag, epoch: rec.epoch })
}

/// Another container waits for the write lease, and gets it once everything here is uploaded. That can take long, so the
/// lease goes on being renewed meanwhile: if it ran out, commits that said OK would be lost to whoever takes it.
struct Handover {
    db: Arc<Mutex<DbInner>>,
    target: String,
    takes_turn: bool,
    etag: String,
    epoch: u64,
}

impl Drop for Handover {
    fn drop(&mut self) {
        let mut g = self.db.lock();
        g.yielding = false;
        g.handing_over = false;
    }
}

impl Handover {
    /// Returns `true` if the lease was handed off.
    fn run(self) -> bool {
        let arc = &self.db;
        let (s3, lock_key, node_id, ttl_ms) = {
            let g = arc.lock();
            (Arc::clone(&g.s3), g.write_lock_key(), g.node_id.clone(), g.write_lease_ttl_ms)
        };
        // Wait briefly for any active in-flight SQLite commit to finish.
        for _ in 0..80 {
            if arc.lock().writer_owner.is_none() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        if arc.lock().writer_owner.is_some() {
            // Active SQLite write transaction is still open — NEVER hand off `write_lock.json`
            // while a local writer holds `RESERVED`/`EXCLUSIVE`; retry on next poll tick!
            return false;
        }
        // Unconditionally drain ALL staged AND in-flight `flushing_pages` commits so
        // the target container gets 100% of our writes before handoff!
        match drain_all_staged_unlocked(arc, false) {
            // Forget the lease before its record is written: the write can land, and its answer get lost.
            Ok(_) => {
                let mut g = arc.lock();
                g.lease_held_until = None;
                g.handing_over = true;
            }
            Err(VfsError::Fenced) => {
                let mut g = arc.lock();
                g.lease_held_until = None;
                g.lease_etag = None;
                return false;
            }
            Err(_) => {
                // Transient 503 during pre-handoff drain: the next tick retries it. Leave the lease in memory
                // as it is: if it is gone, a shutdown has given it back meanwhile.
                return false;
            }
        }
        // Hand off write_lock.json directly to target container (with bounded retry on
        // transient S3 503 so a single blip never leaves the peer waiting for full TTL).
        // CRITICAL: Abort handoff if local `writer_owner` or `staged_pages` became active or
        // if the remote lease epoch changed mid-handoff!
        let initial_epoch = self.epoch;
        let mut cur_etag = self.etag.clone();
        let mut cur_epoch = self.epoch;
        let mut cur_target = self.target.clone();
        let mut takes_turn = self.takes_turn;
        let mut ok = false;
        for attempt in 0..RENEWAL_TRIES {
            let in_doubt = {
                let g = arc.lock();
                if g.needs_write_lease() {
                    return false;
                }
                g.upload_in_doubt()
            };
            if attempt > 0 {
                match s3.get_object(&lock_key) {
                    Ok(fresh) => {
                        if let Ok(fresh_rec) = serde_json::from_slice::<WriteLockRecord>(&fresh.body) {
                            if fresh_rec.owner != node_id {
                                // Ambiguous earlier PUT already succeeded (or peer took over)!
                                ok = true;
                                break;
                            }
                            if fresh_rec.epoch != initial_epoch {
                                // Lease epoch changed mid-handoff: abort and let next tick re-drain!
                                return false;
                            }
                            cur_etag = fresh.etag;
                            cur_epoch = fresh_rec.epoch;
                            if let Some(t) = fresh_rec.yield_to
                                && t != node_id {
                                    cur_target = t;
                                    takes_turn = fresh_rec.takes_turn;
                                }
                        } else {
                            break;
                        }
                    }
                    Err(_) => continue,
                }
            }
            let now = s3.unix_ms();
            let handoff = WriteLockRecord {
                // In doubt: let it expire under our name, as in `release_write_lease_unlocked`.
                owner: if in_doubt { node_id.clone() } else { cur_target.clone() },
                epoch: cur_epoch.saturating_add(1),
                expires_at_ms: if in_doubt { 0 } else { now + ttl_ms },
                yield_to: None,
                owner_addr: None,
                unsaved: None,
                given: !in_doubt,
                takes_turn: takes_turn && !in_doubt,
            };
            if s3
                .put_if_match(
                    &lock_key,
                    serde_json::to_vec(&handoff).unwrap(),
                    &cur_etag,
                )
                .is_ok()
            {
                ok = true;
                break;
            }
        }
        let mut g = arc.lock();
        g.lease_held_until = None;
        g.lease_etag = None;
        if ok {
            g.lease_handoffs += 1;
            g.lease_wanted = None;
        }
        ok
    }
}

/// Immediately release `{prefix}/write_lock.json` if owned by this process (called on graceful
/// shutdown / `flush_all_open_dbs`) so an overlapping container takes over without waiting for TTL.
fn release_write_lease_unlocked(inner: &Arc<Mutex<DbInner>>) {
    release_write_lease(inner, inner.lock());
    let_others_give_it_back(inner);
}

/// The last connection was closed, so another container shouldn't have to wait until the lease runs out.
fn release_write_lease_if_nobody_is_there(inner: &Arc<Mutex<DbInner>>) {
    if Arc::strong_count(inner) == 1 || inner.lock().is_left_behind() {
        release_write_lease_unlocked(inner);
    }
}

/// A handover, or another thread, is just giving the lease back. If the process ended before that, whoever waits for it would have to wait
/// until it runs out, and would take us for killed. Only look after our own release: until then, somebody else can still begin.
///
/// A shutdown comes here for every database, and once more for each of its hooks. All of them share the two seconds.
fn let_others_give_it_back(inner: &Arc<Mutex<DbInner>>) {
    static LIMIT: PerProcess<SharedLimit> = PerProcess::new();
    let some_do = || {
        let g = inner.lock();
        g.handing_over || g.giving_back > 0
    };
    if !some_do() {
        return;
    }
    let until = LIMIT.get_or_init(SharedLimit::default).until(Duration::from_secs(2), is_draining());
    while some_do() && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// One time limit for whatever comes one after another. A process that ends has only one, however late a hook comes.
#[derive(Default)]
struct SharedLimit(Mutex<Option<(Instant, bool)>>);

impl SharedLimit {
    /// In a process that goes on: whoever comes this soon after its end still belongs to it, and gets no time any more.
    const BELONGS: Duration = Duration::from_secs(2);

    fn until(&self, limit: Duration, ends: bool) -> Instant {
        let mut last = self.0.lock();
        let now = Instant::now();
        *last = last.filter(|(until, ended)| *ended == ends && (ends || now < *until + Self::BELONGS));
        last.get_or_insert((now + limit, ends)).0
    }
}

/// After a flush in a process that goes on. Others may have committed meanwhile, or be about to: they keep the lease
/// until the next release, or a handover, which waits for them and uploads first.
fn release_write_lease_unless_needed(inner: &Arc<Mutex<DbInner>>) {
    let ends = is_draining();
    {
        let g = inner.lock();
        if ends || !g.needs_write_lease() {
            release_write_lease(inner, g);
        }
    }
    if ends {
        let_others_give_it_back(inner);
    }
}

fn release_write_lease(inner: &Arc<Mutex<DbInner>>, mut g: MutexGuard<'_, DbInner>) {
    // A handover is under way, and still uploads commits that said OK. It gives the lease back once they are saved.
    if g.yielding && (g.has_staged() || !g.flushing_pages.is_empty()) {
        return;
    }
    let was_held = g.lease_held_until.take().is_some();
    g.lease_etag = None;
    if !g.write_lease_enabled || !was_held {
        return;
    }
    g.giving_back += 1;
    // A transaction that is open, or in the middle of its COMMIT, can still upload.
    let in_doubt = g.upload_in_doubt() || g.writer_owner.is_some();
    let (s3, lock_key) = (Arc::clone(&g.s3), g.write_lock_key());
    let (node_id, epoch) = (g.node_id.clone(), g.lease_epoch);
    drop(g);
    give_lease_back(s3.as_ref(), &lock_key, &node_id, epoch, in_doubt);
    inner.lock().giving_back -= 1;
}

fn give_lease_back(s3: &dyn BlockingObjectStore, lock_key: &str, node_id: &str, epoch: u64, in_doubt: bool) {
    let started = Instant::now();
    for _ in 0..RENEWAL_TRIES {
        let Ok(obj) = s3.get_object(lock_key) else { return };
        let Ok(rec) = serde_json::from_slice::<WriteLockRecord>(&obj.body) else { return };
        // With another epoch, a transaction has claimed the lease again since, and needs it.
        if rec.owner != node_id || rec.epoch != epoch {
            return;
        }
        // In doubt: let it expire under our name, so the next owner sees an unclean takeover.
        let has_yield = rec.yield_to.is_some() && !in_doubt;
        let next_owner = if in_doubt { node_id.to_string() } else { rec.yield_to.unwrap_or_default() };
        let now = s3.unix_ms();
        let released = WriteLockRecord {
            owner: next_owner,
            epoch: rec.epoch.saturating_add(1),
            expires_at_ms: if has_yield { now + 4_000 } else { 0 },
            yield_to: None,
            owner_addr: None,
            unsaved: None,
            given: has_yield,
            takes_turn: rec.takes_turn && has_yield,
        };
        match s3.put_if_match(lock_key, serde_json::to_vec(&released).unwrap(), &obj.etag) {
            // Somebody has written their wish into it meanwhile. Without another try, all of them would wait until it runs out.
            Err(S3Error::PreconditionFailed(_)) => {}
            Err(_) if started.elapsed() < Duration::from_secs(1) => {}
            _ => return,
        }
    }
}

/// Runs `write` with the write lease of `ps`, for a command that has no database open there. Apps with the lease wait for it as for any
/// other writer. It lasts `ttl_ms` and isn't renewed. `write` hears when it has to be done: a second before that, because the clocks of two
/// servers differ a little. `None`: somebody else has it, and nothing was written.
pub(crate) fn with_write_lease<T>(
    s3: &Arc<dyn BlockingObjectStore>,
    ps: &str,
    ttl_ms: u64,
    write: impl FnOnce(Instant) -> Result<T, VfsError>,
) -> Result<Option<T>, VfsError> {
    let (lock_key, node_id) = (format!("{ps}write_lock.json"), format!("command-{}", uuid::Uuid::new_v4().simple()));
    // A claim would ask the owner to hand it over, and we don't wait for that.
    let taken = match s3.get_object(&lock_key) {
        Ok(obj) => serde_json::from_slice::<WriteLockRecord>(&obj.body)
            .is_ok_and(|rec| !rec.owner.is_empty() && rec.expires_at_ms > s3.unix_ms()),
        Err(S3Error::NotFound(_)) => false,
        Err(e) => return Err(VfsError::S3(e)),
    };
    if taken {
        return Ok(None);
    }
    let until = Instant::now() + Duration::from_millis(ttl_ms).saturating_sub(Duration::from_secs(1));
    let claimant = Claimant { node_id: &node_id, advertise_addr: None, ttl_ms: ttl_ms as i64, last_epoch: 0, insist: false, stuck: false };
    let epoch = match try_claim_or_request_yield(s3, &lock_key, claimant, |_| {}) {
        LeaseClaim::Claimed { epoch, .. } => epoch,
        LeaseClaim::Busy { .. } => return Ok(None),
        LeaseClaim::Error => return Err(VfsError::S3(S3Error::Config(format!("no answer about {lock_key}. Try again")))),
    };
    let done = write(until);
    give_lease_back(s3.as_ref(), &lock_key, &node_id, epoch, done.is_err());
    done.map(Some)
}

/// Acquire (or verify in-RAM ownership of) the distributed `{prefix}/write_lock.json` inside
/// `xLock(RESERVED)`. On steady-state single-container writes this is a ~50 ns RAM check.
/// During rolling-deploy overlap it cooperatively requests yield from the previous container,
/// returns `SQLITE_BUSY` so SQLite's native `PRAGMA busy_timeout` retries transparently (ZERO
/// app-level retry wrapper!), and runs `catch_up_inner()` before granting the write lock!
fn ensure_write_lease_unlocked(
    inner: &Arc<Mutex<DbInner>>,
    file_id: usize,
    prev_lock: c_int,
    shared_commits: u64,
    shared_reset_gen: u64,
    last_seen_reset_gen: u64,
) -> Result<(), c_int> {
    let held_reserved_before = prev_lock >= ffi::SQLITE_LOCK_RESERVED;
    let release_tentative_writer = |g: &mut DbInner| {
        // NEVER clear `writer_owner` if SQLite ALREADY held `RESERVED`/`PENDING` before this call:
        // SQLite retains that lock across `SQLITE_BUSY` retries and releases it via `main_unlock`.
        if !held_reserved_before && g.writer_owner == Some(file_id) {
            g.writer_owner = None;
            g.writer_lock_level = ffi::SQLITE_LOCK_NONE;
            g.writer_base_commits = None;
            g.own_commit_loaded = false;
            g.writer_base_reset_gen = None;
        }
    };
    let (s3, lock_key, node_id, advertise_addr, ttl_ms, ltx_prefix, start_after, base_txid, manifest_key, last_manifest_etag, pin_txid, held, look_first, last_epoch, insist, stuck) = {
        let mut g = inner.lock();
        if let Some(owner) = g.writer_owner
            && owner != file_id {
                return Err(ffi::SQLITE_BUSY);
            }
        let already_writer = held_reserved_before && g.writer_owner == Some(file_id);
        // Cooperative lease yield in progress: fail fast with SQLITE_BUSY for NEW writers so
        // SQLite's busy_timeout retries cleanly AFTER handoff, while allowing an ALREADY-ACTIVE
        // `RESERVED` writer to finish its `RESERVED -> EXCLUSIVE` upgrade in <5 ms!
        if g.yielding && !already_writer {
            return Err(ffi::SQLITE_BUSY);
        }
        // CRITICAL SNAPSHOT & PCACHE SAFETY:
        // If another pooled connection committed (`commits` changed), a remote refresh/fence
        // updated our index (`pager_reset_gen` changed), this connection has not yet observed
        // the current `pager_reset_gen` via `dbFileVers` (`last_seen_reset_gen`), or a deferred
        // `pending_refresh` (Frames / Snapshot / NeedsReload) is waiting, SQLite's pager cache
        // may hold stale B-tree/freelist pages! Return `SQLITE_BUSY` so SQLite drops its lock,
        // refreshes its pager cache via `dbFileVers`, and retries cleanly — while NOT falsely
        // triggering when our own Batched background flusher persists already-staged local pages.
        let snapshot_stale = (prev_lock >= ffi::SQLITE_LOCK_SHARED
            && (g.commits != shared_commits
                || g.pager_reset_gen != shared_reset_gen
                // Only block NEW writers (`!held_reserved_before`) on `pending_refresh`:
                // once a writer already holds `RESERVED`, SQLite retains `RESERVED` across
                // `SQLITE_BUSY` retries (so `apply_pending_refresh_if_idle()` could never run
                // while `writer_owner.is_some()`, causing a self-deadlock!). Letting the
                // already-RESERVED writer proceed to `xSync` is 100% safe because S3 CAS
                // (`If-None-Match: *`) fences any genuinely stale remote txid cleanly.
                || (!held_reserved_before && g.pending_refresh.is_some())))
            || last_seen_reset_gen != g.pager_reset_gen;
        if snapshot_stale {
            if held_reserved_before {
                return Err(ffi::SQLITE_BUSY_SNAPSHOT); // see `main_lock`
            }
            release_tentative_writer(&mut g);
            return Err(ffi::SQLITE_BUSY);
        }
        if !g.write_lease_enabled || g.pin_txid.is_some() {
            if g.fenced && g.pin_txid.is_none() {
                // Force fenced non-lease writer to drop SHARED and catch up before writing.
                release_tentative_writer(&mut g);
                return Err(ffi::SQLITE_BUSY);
            }
            g.writer_owner = Some(file_id);
            g.writer_lock_level = g.writer_lock_level.max(ffi::SQLITE_LOCK_RESERVED);
            g.writer_base_commits = Some(g.commits);
            g.writer_base_reset_gen = Some(g.pager_reset_gen);
            g.lease_unused_since = None;
            return Ok(());
        }
        let lease_is_valid = g.has_the_lease();
        if !g.fenced && !g.look_again && lease_is_valid {
            g.writer_owner = Some(file_id);
            g.writer_lock_level = g.writer_lock_level.max(ffi::SQLITE_LOCK_RESERVED);
            g.writer_base_commits = Some(g.commits);
            g.writer_base_reset_gen = Some(g.pager_reset_gen);
            g.lease_unused_since = None;
            return Ok(());
        }
        if g.fenced && prev_lock >= ffi::SQLITE_LOCK_SHARED {
            // Must drop SHARED so `main_lock(SHARED)` catches up cleanly before writing. It doesn't while commits wait here that have lost their
            // place to somebody else's. An upload settles that, and without the uploader (`flush_interval_ms` 0), nobody else begins one.
            release_tentative_writer(&mut g);
            if g.has_staged() && g.mutant_hooks.loads_in_turn {
                g.bg_flush_queued.store(true, Ordering::SeqCst); // see `upload_once`
            } else if g.has_staged() {
                enqueue_global_flush(inner, &g.bg_flush_queued, usize::MAX);
            }
            return Err(ffi::SQLITE_BUSY);
        }
        // If this connection ALREADY held `RESERVED` and the lease expired while yielding,
        // return `SQLITE_BUSY` without clearing `writer_owner` so SQLite unlocks cleanly.
        if g.yielding {
            return Err(ffi::SQLITE_BUSY);
        }
        let look_again = g.look_again && prev_lock >= ffi::SQLITE_LOCK_SHARED;
        let ttl_ms = g.write_lease_ttl_ms;
        let now = g.s3.now();
        let insist = Wait::insists(&mut g.lease_wait, ttl_ms, now);
        // Reserve local writer slot while acquiring remote lease lock-free.
        g.writer_owner = Some(file_id);
        g.writer_lock_level = g.writer_lock_level.max(ffi::SQLITE_LOCK_RESERVED);
        let sa = if g.current_txid > 0 {
            Some(g.ltx_key(g.current_txid))
        } else {
            None
        };
        (
            Arc::clone(&g.s3),
            g.write_lock_key(),
            g.node_id.clone(),
            g.advertise_addr.clone(),
            g.write_lease_ttl_ms,
            g.ltx_prefix(),
            sa,
            g.current_txid,
            g.manifest_key(),
            g.last_manifest_etag.clone(),
            g.pin_txid,
            // Still ours: a look is enough. Another claim would get in the way of the renewal.
            (look_again && lease_is_valid).then_some(g.lease_epoch),
            look_again && !lease_is_valid,
            g.lease_epoch,
            insist,
            g.is_stuck(),
        )
    };

    // Has nobody else committed after our state? `None`: no answer, so nobody knows.
    let look = || match list_own_files_after(s3.as_ref(), &ltx_prefix, start_after.as_deref()) {
        Ok(objs) => {
            let any_newer_ltx = objs.iter().any(|o| {
                parse_txid_from_key(&o.key).is_some_and(|t| t > base_txid)
            });
            if any_newer_ltx {
                Some(false)
            } else if pin_txid.is_none() {
                if last_manifest_etag
                    .as_ref()
                    .is_some_and(|(_, stx)| *stx > base_txid)
                {
                    Some(false)
                } else {
                    let m_res = if let Some((ref et, _)) = last_manifest_etag {
                        s3.get_object_if_none_match(&manifest_key, et)
                    } else {
                        s3.get_object(&manifest_key).map(Some)
                    };
                    match m_res {
                        Ok(None) | Err(S3Error::NotFound(_)) => Some(true),
                        Ok(Some(obj)) => Some(
                            serde_json::from_slice::<SnapshotManifest>(&obj.body)
                                .map(|m| m.snapshot_txid <= base_txid)
                                .unwrap_or(false),
                        ),
                        Err(_) => None,
                    }
                }
            } else {
                Some(true)
            }
        }
        Err(_) => None,
    };
    // The last look didn't settle it. Look before we ask for the lease: while we get no answer, we couldn't use it, and
    // others would have to wait for it.
    if look_first && look().is_none() {
        release_tentative_writer(&mut inner.lock());
        return Err(ffi::SQLITE_BUSY);
    }

    let req_started = s3.now();
    let claimant = Claimant { node_id: &node_id, advertise_addr: advertise_addr.as_deref(), ttl_ms, last_epoch, insist, stuck };
    let claim = match held {
        Some(epoch) => LeaseClaim::Claimed { written: None, epoch, shared: false },
        None => try_claim_or_request_yield(&s3, &lock_key, claimant, |last| {
            let mut g = inner.lock();
            g.unclean_takeover = true;
            let db = g.prefix.trim_matches('/').to_string();
            // It has run out, and the owner itself wrote down that commits wait there. Without that, a healthy process can
            // just have been too slow. One that ends gives the lease back, even if it isn't sure about its last upload.
            let last = last.filter(|last| last.expires_at_ms != 0 && g.sync_mode == SyncMode::Batched);
            drop(g);
            if let Some((last, unsaved)) = last.and_then(|last| Some((last, last.unsaved.filter(|n| *n > 0)?))) {
                let line = format!(
                    "{db}: the process that had the write lease before ({}) hasn't given it back in time. It was \
                     killed, can't reach the bucket, has had a transaction open for too long, or its clock is seconds \
                     behind ours. Commits that said OK there and weren't uploaded may be lost. As far as we know: {unsaved}.",
                    last.owner
                );
                say_soon(&line);
            }
        }),
    };
    match claim {
        LeaseClaim::Claimed { mut written, epoch, shared } => {
            {
                let mut g = inner.lock();
                if shared {
                    g.lease_shared_at = Some(s3.now());
                }
                g.lease_wait = None;
                g.no_answer = false;
                // Even if it is over before it can be used. If somebody waits, that was our turn: claiming again and again
                // would keep the lease from them for good.
                g.lease_epoch = epoch;
                if held.is_none() {
                    g.lease_unused_since = Some(s3.now());
                    g.lease_claimed_at = g.lease_unused_since;
                    // Whoever waits has begun to only now: they may have had it in between.
                    g.lease_wanted = None;
                }
            }
            if prev_lock >= ffi::SQLITE_LOCK_SHARED {
                // This connection ALREADY holds `SHARED` (or `RESERVED`) — e.g., an autocommit
                // write, `BEGIN IMMEDIATE`, or `BEGIN DEFERRED` whose SELECT hit SQLite's `PCache`!
                // NEVER mutate `page_index`/`cache` in-place while `file_id` holds `SHARED`
                // (a `BEGIN DEFERRED` keeps `SHARED` after `SQLITE_BUSY`!). Instead probe S3
                // read-only off-lock: if ZERO newer commits exist, adopt the lease immediately;
                // if S3 advanced, save our claimed lease, mark `fenced = true` so the next
                // `NONE -> SHARED` lock catches up cleanly after `SHARED` unlocks, and return
                // `SQLITE_BUSY`!
                let remote_unchanged = look();
                let mut candidate = req_started + lease_use(ttl_ms);
                if remote_unchanged.is_some()
                    && candidate <= s3.now()
                    && let Some(written) = &mut written
                    && let Some(until) = renew_claim(s3.as_ref(), &lock_key, ttl_ms, written)
                {
                    candidate = until;
                }
                let mut g = inner.lock();
                if g.yielding || (held.is_none() && candidate <= s3.now()) {
                    if !held_reserved_before {
                        release_tentative_writer(&mut g);
                    }
                    if held.is_none() && candidate <= s3.now() {
                        g.lease_held_until = None;
                        g.lease_etag = None;
                    }
                    return Err(ffi::SQLITE_BUSY);
                }
                if held.is_none() {
                    // Record the newly claimed lease so the immediate retry after `SHARED` unlocks
                    // catches up via `force_fence_catchup` and re-enters `RESERVED` in ~50 ns!
                    g.lease_held_until = Some(candidate);
                    g.slow_lease = is_too_slow(ttl_ms, s3.now() - req_started, SLOW_CLAIM);
                    g.lease_etag = etag_to_ask_with(written);
                    g.lease_epoch = epoch;
                    g.known_owner_id = Some(g.node_id.clone());
                    g.known_owner_addr = g.advertise_addr.clone();
                } else if g.lease_epoch != epoch || !g.has_the_lease() {
                    // Gone during the look, so others may have written since.
                    release_tentative_writer(&mut g);
                    return Err(ffi::SQLITE_BUSY);
                }
                // An upload of ours that has landed meanwhile may be all that the look has seen. The next one starts after it.
                let Some(remote_unchanged) = remote_unchanged.filter(|_| g.current_txid == base_txid) else {
                    g.look_again = true;
                    release_tentative_writer(&mut g);
                    return Err(ffi::SQLITE_BUSY);
                };
                g.look_again = false;
                if !remote_unchanged
                    || (!held_reserved_before && g.pending_refresh.is_some())
                    || g.commits != shared_commits
                    || g.pager_reset_gen != shared_reset_gen
                    || last_seen_reset_gen != g.pager_reset_gen
                {
                    if !remote_unchanged {
                        g.fenced = true;
                        g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
                        g.sync_fast_read();
                    }
                    if !held_reserved_before {
                        release_tentative_writer(&mut g);
                    }
                    return Err(ffi::SQLITE_BUSY);
                }
                g.fenced = false;
                g.last_write_at = Some(g.s3.now());
                g.writer_base_commits = Some(g.commits);
                g.writer_base_reset_gen = Some(g.pager_reset_gen);
                g.lease_unused_since = None;
                return Ok(());
            }
            let mut g = inner.lock();
            if g.yielding {
                release_tentative_writer(&mut g);
                return Err(ffi::SQLITE_BUSY);
            }
            // Never tear OTHER active SHARED readers in the same pool (or a DEFERRED transaction
            // on this connection that has already read B-tree data pages)!
            let other_readers = g.shared_readers.iter().any(|&id| id != file_id);
            let self_read_data = g.readers_with_data_reads.contains(&file_id);
            if other_readers || self_read_data {
                release_tentative_writer(&mut g);
                return Err(ffi::SQLITE_BUSY);
            }
            // Apply ALL variants of any already-fetched pending refresh (including `NeedsReload`)
            // BEFORE checking S3 for any newer frames or manifest updates!
            let pre_claim_txid = g.current_txid;
            let pre_claim_reset_gen = g.pager_reset_gen;
            match g.pending_refresh.take() {
                Some(PendingRemoteRefresh::Frames(frames)) => {
                    let _ = g.apply_fetched_frames(frames);
                }
                Some(PendingRemoteRefresh::Snapshot(snap)) => {
                    let _ = g.apply_preloaded_snapshot(*snap);
                }
                Some(PendingRemoteRefresh::NeedsReload) if g.load_initial_index().is_err() => {
                    release_tentative_writer(&mut g);
                    return Err(ffi::SQLITE_BUSY);
                }
                Some(PendingRemoteRefresh::NeedsReload) | None => {}
            }
            let catch_up_applied = match g.catch_up_inner_opts(true) {
                Ok(n) => n,
                Err(_) => {
                    release_tentative_writer(&mut g);
                    return Err(ffi::SQLITE_BUSY);
                }
            };
            let remote_advanced = catch_up_applied > 0
                || g.current_txid != pre_claim_txid
                || g.pager_reset_gen != pre_claim_reset_gen;
            if remote_advanced {
                // Another container advanced S3 while we didn't hold the write lease: any
                // leftover local `staged_pages` belonged to a superseded pre-freeze timeline
                // and MUST be discarded so they can never overwrite the newer S3 commits!
                // An upload still in flight settles its own commits.
                let in_flight =
                    if g.flushing_pages.is_empty() { 0 } else { g.commits.saturating_sub(g.staged_commits) };
                // Unless what we have just loaded contains an upload of ours that got no answer.
                if let Some(flush) = g.pending_ambiguous_flush.take()
                    && flush.landed(g.s3.as_ref(), &g.manifest_key(), &g.ltx_key(flush.txid))
                {
                    g.settle_uploaded_commits();
                }
                g.settle_lost_commits(in_flight);
                g.staged_pages.clear();
                g.staged_commit_pages = None;
                g.staged_commits = 0;
                g.staged_since = None;
                g.pending_ambiguous_flush = None;
                g.sync_fast_read();
            }
            let candidate = req_started + lease_use(ttl_ms);
            if candidate <= s3.now() {
                // Claim + catch-up took longer than our lease safety margin; force a clean retry!
                release_tentative_writer(&mut g);
                g.lease_held_until = None;
                g.lease_etag = None;
                return Err(ffi::SQLITE_BUSY);
            }
            g.lease_held_until = Some(candidate);
            // Loading what others wrote takes more than four requests. Rather upload once too often.
            g.slow_lease = is_too_slow(ttl_ms, s3.now() - req_started, SLOW_CLAIM);
            g.lease_etag = etag_to_ask_with(written);
            g.lease_epoch = epoch;
            g.known_owner_id = Some(g.node_id.clone());
            g.known_owner_addr = g.advertise_addr.clone();
            g.fenced = false;
            g.look_again = false;
            g.last_write_at = Some(g.s3.now());
            // CRITICAL SQLITE PAGER SAFETY (applies to SHARED, RESERVED, PENDING, AND stale NONE!):
            // If ANY remote txid or pending_refresh advanced `pager_reset_gen` since this
            // connection last validated `dbFileVers`, return `SQLITE_BUSY` ONCE (while KEEPING our
            // newly acquired lease in RAM!) so SQLite releases its lock, re-reads Page 1's File
            // Change Counter (receiving our synthetic `pager_reset_gen` token and purging 100% of
            // stale `PCache` pages!), and re-enters `RESERVED` in ~50 ns!
            let state_changed = remote_advanced
                || (prev_lock >= ffi::SQLITE_LOCK_SHARED
                    && (g.pager_reset_gen != shared_reset_gen
                        || g.commits != shared_commits))
                || last_seen_reset_gen != g.pager_reset_gen;
            if state_changed {
                release_tentative_writer(&mut g);
                return Err(ffi::SQLITE_BUSY);
            }
            g.writer_base_commits = Some(g.commits);
            g.writer_base_reset_gen = Some(g.pager_reset_gen);
            g.lease_unused_since = None;
            Ok(())
        }
        LeaseClaim::Busy {
            owner_id,
            owner_addr,
            unsaved,
            given,
        } => {
            let mut g = inner.lock();
            let mut line = None;
            if let Some(owner) = owner_id {
                if owner != node_id {
                    g.lease_shared_at = Some(s3.now());
                }
                if owner != node_id && Wait::goes_on(&mut g.lease_wait, ttl_ms, s3.now()) {
                    let why = match unsaved {
                        _ if given => "it was given the lease and hasn't used it yet".to_string(),
                        Some(n) if n > 0 => format!("commits that said OK there aren't uploaded yet ({n})"),
                        _ => "it still writes, or has a transaction open".to_string(),
                    };
                    line = Some(format!(
                        "{}: writes have been waiting for {} s for the write lease of another process ({owner}): {why}. \
                         Reading goes on. Stopping that process ends the wait.",
                        g.prefix.trim_matches('/'),
                        ttl_ms / 1000,
                    ));
                }
                g.known_owner_id = Some(owner);
                g.known_owner_addr = owner_addr;
            }
            release_tentative_writer(&mut g);
            drop(g);
            if let Some(line) = line {
                say_soon(&line);
            }
            Err(ffi::SQLITE_BUSY)
        }
        LeaseClaim::Error => {
            let mut g = inner.lock();
            release_tentative_writer(&mut g);
            Err(ffi::SQLITE_BUSY)
        }
    }
}

const GLOBAL_FLUSH_WORKERS: usize = 4;
/// They renew the leases. Four, and with more open databases one for each, up to 16.
const GLOBAL_BG_WORKERS: std::ops::RangeInclusive<usize> = 4..=16;

fn standby_idle_timeout() -> Option<Duration> {
    let secs = env_parse::<u64>("LITEBUCKET_STANDBY_IDLE_SECS").unwrap_or(30);
    if secs == 0 {
        None
    } else {
        Some(Duration::from_secs(secs))
    }
}

/// How many databases have a background upload queued or running.
fn bg_flushes() -> &'static AtomicUsize {
    static N: PerProcess<AtomicUsize> = PerProcess::new();
    N.get_or_init(|| AtomicUsize::new(0))
}

fn global_flush_queue() -> &'static JobQueue<Weak<Mutex<DbInner>>> {
    static Q: PerProcess<JobQueue<Weak<Mutex<DbInner>>>> = PerProcess::new();
    Q.get_or_init(JobQueue::new)
}

fn ensure_global_flush_workers_started() {
    static INIT: PerProcess<Once> = PerProcess::new();
    INIT.get_or_init(Once::new).call_once(|| {
        let _ = global_flush_queue();
        for idx in 0..GLOBAL_FLUSH_WORKERS {
            let _ = std::thread::Builder::new()
                .name(format!("litebucket-flush-{idx}"))
                .spawn(move || {
                    let q = global_flush_queue();
                    loop {
                        let weak = q.pop();
                        let Some(arc) = weak.upgrade() else {
                            bg_flushes().fetch_sub(1, Ordering::SeqCst);
                            continue;
                        };
                        let (paused_bg, queued_flag) = {
                            let g = arc.lock();
                            (Arc::clone(&g.paused_bg), Arc::clone(&g.bg_flush_queued))
                        };
                        // Pipelined drain: immediately coalesce any commits that arrived during PUT #1
                        // into PUT #2 with zero sleep lag!
                        loop {
                            if paused_bg.load(Ordering::SeqCst) {
                                queued_flag.store(false, Ordering::SeqCst);
                                break;
                            }
                            if !arc.lock().has_staged() {
                                queued_flag.store(false, Ordering::SeqCst);
                                // Re-check once after clearing flag to eliminate any lost wakeup.
                                if arc.lock().has_staged()
                                    && !paused_bg.load(Ordering::SeqCst)
                                    && queued_flag
                                        .compare_exchange(
                                            false,
                                            true,
                                            Ordering::SeqCst,
                                            Ordering::SeqCst,
                                        )
                                        .is_ok()
                                {
                                    continue;
                                }
                                break;
                            }
                            match flush_staged_unlocked(&arc) {
                                Ok(true) => continue,
                                Ok(false) => {
                                    queued_flag.store(false, Ordering::SeqCst);
                                    break;
                                }
                                Err(e) => {
                                    queued_flag.store(false, Ordering::SeqCst);
                                    let prefix = arc.lock().prefix.clone();
                                    warn!(%prefix, error = %e, "background s3ltx flush error");
                                    break;
                                }
                            }
                        }
                        let_go_if_saved(&arc);
                        bg_flushes().fetch_sub(1, Ordering::SeqCst);
                    }
                });
        }
    });
}

/// Queue this database for the upload threads, unless it already is, or `most` others are. Says
/// whether a commit may leave its upload to them. A database keeps its thread for as long as new
/// commits come in, so it may not leave any while another one waits for a thread.
fn enqueue_global_flush(inner: &Arc<Mutex<DbInner>>, queued: &AtomicBool, most: usize) -> bool {
    if queued
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return bg_flushes().load(Ordering::SeqCst) <= GLOBAL_FLUSH_WORKERS;
    }
    if bg_flushes().fetch_add(1, Ordering::SeqCst) >= most {
        bg_flushes().fetch_sub(1, Ordering::SeqCst);
        queued.store(false, Ordering::SeqCst);
        return false;
    }
    ensure_global_flush_workers_started();
    global_flush_queue().push(Arc::downgrade(inner));
    true
}

enum GlobalBgTask {
    Refresh(Arc<Mutex<DbInner>>, Arc<AtomicBool>),
    LeasePoll(Arc<Mutex<DbInner>>, Arc<AtomicBool>),
    StandbyPeerProbe(Arc<Mutex<DbInner>>, Arc<AtomicBool>),
}

fn global_bg_queue() -> &'static JobQueue<GlobalBgTask> {
    static Q: PerProcess<JobQueue<GlobalBgTask>> = PerProcess::new();
    Q.get_or_init(JobQueue::new)
}

fn ensure_global_bg_workers_started() {
    static STARTED: PerProcess<Mutex<usize>> = PerProcess::new();
    let needed = open_dbs().lock().len().clamp(*GLOBAL_BG_WORKERS.start(), *GLOBAL_BG_WORKERS.end());
    let mut started = STARTED.get_or_init(Default::default).lock();
    while *started < needed {
        let thread = std::thread::Builder::new()
            .name(format!("litebucket-bg-{started}"))
            .spawn(move || {
                let q = global_bg_queue();
                loop {
                    let task = q.pop();
                    match task {
                        GlobalBgTask::Refresh(arc, flag) => {
                            run_background_catch_up(arc, flag);
                        }
                        GlobalBgTask::LeasePoll(arc, flag) => {
                            let _guard = AtomicClearGuard(flag);
                            if let Some(handover) = poll_write_lease(&arc) {
                                // It waits for uploads. This thread has other leases to renew, and this one.
                                let thread = std::thread::Builder::new().name("litebucket-bg-handover".into());
                                let _ = thread.spawn(move || handover.run());
                            }
                        }
                        GlobalBgTask::StandbyPeerProbe(arc, flag) => {
                            let _guard = AtomicClearGuard(flag);
                            let peer_probe = {
                                let g = arc.lock();
                                if g.advertise_addr.is_some() {
                                    Some((
                                        Arc::clone(&g.s3),
                                        g.write_lock_key(),
                                        g.node_id.clone(),
                                    ))
                                } else {
                                    None
                                }
                            };
                            if let Some((s3_p, lock_key, my_id)) = peer_probe
                                && let Ok(obj) = s3_p.get_object(&lock_key)
                                && let Ok(rec) =
                                    serde_json::from_slice::<WriteLockRecord>(&obj.body)
                            {
                                let now = s3_p.unix_ms();
                                let mut g = arc.lock();
                                if !rec.owner.is_empty()
                                    && rec.owner != my_id
                                    && rec.expires_at_ms > now
                                {
                                    g.known_owner_id = Some(rec.owner);
                                    g.known_owner_addr = sanitize_owner_addr(rec.owner_addr);
                                } else if rec.owner.is_empty() || rec.expires_at_ms <= now {
                                    g.known_owner_id = None;
                                    g.known_owner_addr = None;
                                }
                            }
                        }
                    }
                }
            });
        if thread.is_err() {
            break;
        }
        *started += 1;
    }
}

fn enqueue_global_bg_task(task: GlobalBgTask) {
    ensure_global_bg_workers_started();
    global_bg_queue().push(task);
}

fn ensure_global_scheduler_started() {
    static INIT: PerProcess<Once> = PerProcess::new();
    INIT.get_or_init(Once::new).call_once(|| {
        // Not in the thread: if the app changes its environment just then, `getenv` reads memory that is gone, and the process crashes.
        let idle_limit = standby_idle_timeout();
        let _ = std::thread::Builder::new()
            .name("litebucket-sched".into())
            .spawn(move || loop {
                std::thread::sleep(Duration::from_millis(35));
                let arcs: Vec<Arc<Mutex<DbInner>>> = {
                    let mut list = open_dbs().lock();
                    list.retain(|w| w.strong_count() > 0);
                    list.iter().filter_map(|w| w.upgrade()).collect()
                };
                let mut look = waits::Look::default();
                for arc in arcs {
                    let (
                        needs_retry_flush,
                        standby_refresh,
                        standby_peer_probe,
                        lease_poll_flag,
                    ) = {
                        // One database that keeps its lock during a slow request must not hold up
                        // the lease renewals of all others. Its own turn comes with the next pass.
                        let Some(mut g) = arc.try_lock_until(Instant::now() + Duration::from_millis(1)) else {
                            look.missed_one = true;
                            continue;
                        };
                        look.at(&g);
                        if g.paused_bg.load(Ordering::SeqCst) {
                            continue;
                        }
                        // Safety-net re-enqueue for Batched DBs after transient S3 errors or
                        // un-pausing `paused_bg`.
                        let retry_flush = g.sync_mode == SyncMode::Batched
                            && g.flush_interval_ms > 0
                            && g.has_staged()
                            && g.staged_since
                                .map(|t| t.elapsed() >= Duration::from_millis(g.flush_interval_ms))
                                .unwrap_or(true);
                        let retry_flush = retry_flush.then(|| Arc::clone(&g.bg_flush_queued));

                        if !g.write_lease_enabled {
                            (retry_flush, None, None, None)
                        } else {
                            let held = g.lease_held_until.is_some();
                            if !held {
                                // Activity-gated standby polling: active tenants stay fresh in
                                // background, while dormant tenants idle > 30s stop burning R2
                                // LIST/GET requests until the next query touches them!
                                let recently_active = idle_limit
                                    .map(|lim| g.last_activity_at.elapsed() < lim)
                                    .unwrap_or(true);
                                let eff_refresh_ms = g
                                    .refresh_interval_ms
                                    .saturating_mul(1u64 << g.standby_unchanged_polls.min(3))
                                    .min(5_000)
                                    .max(g.refresh_interval_ms);
                                let do_refresh = recently_active
                                    && g.auto_refresh_on_lock
                                    && g.refresh_interval_ms > 0
                                    && g.pin_txid.is_none()
                                    && !g.has_staged()
                                    && g.flushing_pages.is_empty()
                                    && g.last_refresh
                                        .map(|t| {
                                            t.elapsed()
                                                >= Duration::from_millis(eff_refresh_ms)
                                        })
                                        .unwrap_or(true);
                                let peer_flag = if do_refresh {
                                    g.last_refresh = Some(Instant::now());
                                    if g.advertise_addr.is_some()
                                        && g.lease_poll_in_flight
                                            .compare_exchange(
                                                false,
                                                true,
                                                Ordering::SeqCst,
                                                Ordering::SeqCst,
                                            )
                                            .is_ok()
                                    {
                                        Some(Arc::clone(&g.lease_poll_in_flight))
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                };
                                let refresh = do_refresh.then(|| Arc::clone(&g.refresh_in_flight));
                                (retry_flush, refresh, peer_flag, None)
                            } else {
                                let active_recently = g
                                    .last_write_at
                                    .is_some_and(|t| g.s3.now() - t < Duration::from_secs(5));
                                let max_poll_ms =
                                    ((g.write_lease_ttl_ms.max(400) as u64) / 4).clamp(100, 800);
                                let poll_interval = if active_recently {
                                    Duration::from_millis(max_poll_ms.min(200))
                                } else {
                                    Duration::from_millis(max_poll_ms)
                                };
                                let poll_flag = if g.lease_poll_is_due(poll_interval)
                                    && g.lease_poll_in_flight
                                        .compare_exchange(
                                            false,
                                            true,
                                            Ordering::SeqCst,
                                            Ordering::SeqCst,
                                        )
                                        .is_ok()
                                {
                                    g.last_lease_poll = Some(g.s3.now());
                                    Some(Arc::clone(&g.lease_poll_in_flight))
                                } else {
                                    None
                                };
                                (retry_flush, None, None, poll_flag)
                            }
                        }
                    };
                    if let Some(queued) = needs_retry_flush {
                        enqueue_global_flush(&arc, &queued, usize::MAX);
                    }
                    if let Some(flag) = standby_refresh {
                        enqueue_catch_up(Arc::clone(&arc), flag);
                    }
                    if let Some(flag) = standby_peer_probe {
                        enqueue_global_bg_task(GlobalBgTask::StandbyPeerProbe(
                            Arc::clone(&arc),
                            flag,
                        ));
                    }
                    if let Some(flag) = lease_poll_flag {
                        enqueue_global_bg_task(GlobalBgTask::LeasePoll(arc, flag));
                    }
                }
                look.says();
            });
    });
}

fn track_open_db(
    inner: &Arc<Mutex<DbInner>>,
    prefix: String,
    sync_mode: SyncMode,
    flush_interval_ms: u64,
    write_lease_enabled: bool,
) {
    static ATEXIT_INIT: Once = Once::new();
    extern "C" fn atexit_flush_cb() {
        // First of all: from now on every commit uploads itself, also in a database that another thread is just opening.
        DRAINING.store(true, Ordering::Release);
        ENDS.store(true, Ordering::Release);
        // This thread has lost its thread-locals already. `std` panics without them on a Mac, and Tokio does in debug
        // builds, and then the last commits would never be uploaded. So another thread does it there. Only there: this
        // one waits for it without a limit, and may hold a lock of the app that the other one would need.
        let panics_here = cfg!(any(target_vendor = "apple", debug_assertions));
        // A forked child has none of its parent's databases, and needs no thread.
        let uploaded = panics_here
            && open_dbs().lock().iter().any(|db| db.strong_count() > 0)
            && std::thread::Builder::new()
                .spawn(|| quietly_at_the_end(upload_the_rest))
                .is_ok_and(|upload| upload.join().is_ok());
        if !uploaded {
            quietly_at_the_end(upload_the_rest);
        }
    }
    fn upload_the_rest() {
        let _ = begin_shutdown_drain();
        // Nobody uploads what still waits now, or looks whether an upload without an answer has landed. An app that just
        // ends learns it from nobody else.
        let dbs: Vec<_> = open_dbs().lock().iter().filter_map(OpenDb::upgrade).collect();
        litebucket_cas::stderr::let_them_out();
        let mut look = waits::Look::default();
        dbs.iter().for_each(|db| look.at(&db.lock()));
        look.says();
        let unconfirmed = dbs.iter().filter_map(|db| {
            let g = db.lock();
            let commits = g.commits_that_wait();
            (commits > 0).then(|| (g.prefix.trim_matches('/').to_string(), commits))
        });
        let until = Instant::now() + STDERR_WAIT; // for all databases together
        for (db, commits) in unconfirmed {
            let line = format!(
                "{db}: the process ends, and the upload of commits that said OK isn't confirmed: up to {commits}. They may be lost. Look \
                 for their rows before you write them again."
            );
            if !say_on_stderr(&line, until) {
                break;
            }
        }
        litebucket_cas::stderr::let_them_out();
    }
    unsafe extern "C" {
        fn atexit(cb: extern "C" fn()) -> c_int;
    }

    {
        let disk_cache = inner.lock().disk_cache.as_ref().map(|l2| Arc::as_ptr(l2) as usize);
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.push(OpenDb { prefix, disk_cache, db: Arc::downgrade(inner) });
    }
    if (sync_mode == SyncMode::Batched && flush_interval_ms > 0) || write_lease_enabled {
        call_once(&ATEXIT_INIT, || unsafe {
            let _ = atexit(atexit_flush_cb);
        });
        ensure_global_scheduler_started();
    }
    if sync_mode == SyncMode::Batched && flush_interval_ms > 0 {
        ensure_global_flush_workers_started();
    }
    if write_lease_enabled {
        ensure_global_bg_workers_started();
    }
}

/// Synchronously flush all staged AND in-flight write-back buffers across every open `litebucket`
/// database in this process **without** releasing distributed write leases.
///
/// Ideal for request-boundary read-your-writes durability in `SyncMode::Batched` (keeps write
/// leases hot in RAM for 50 ns steady-state writes instead of paying 2-4 S3 RTTs per request to
/// release and re-acquire `write_lock.json`). For graceful process shutdown / rolling-deploy
/// handoff, use [`flush_all_open_dbs`] instead.
pub fn flush_staged_dbs() -> usize {
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter().filter_map(|w| w.upgrade()).collect()
    };
    let mut flushed = 0usize;
    for arc in arcs {
        // The caller doesn't see errors, so an older loss stays for a flush that can report it.
        match flush_and_confirm(&arc, None) {
            Ok(true) => flushed += 1,
            Ok(false) => {}
            Err(e) => {
                let prefix = arc.lock().prefix.clone();
                warn!(%prefix, error = %e, "flush_staged_dbs error");
            }
        }
    }
    flushed
}

/// Synchronously flush staged AND in-flight write-back buffers for a single open `litebucket`
/// database matching `prefix` **without** releasing its distributed write lease.
///
/// Returns `Ok(true)` if staged writes were flushed to S3/R2, or `Ok(false)` if no open DB
/// matched or it had nothing staged.
///
/// Fails with [`VfsError::Fenced`] if a commit that this thread made to the database since its last
/// flush was lost to another writer. If you flush on another thread than you commit on, use
/// [`flush_prefix_since`]: this call then reports a loss only to the first caller.
pub fn flush_prefix(prefix: &str) -> Result<bool, VfsError> {
    flush_prefix_with(prefix, flush_db_and_confirm)
}

/// [`flush_prefix`] for callers that commit and flush on different threads. `losses` is what
/// [`lost_commits_for_prefix`] returned before the first commit.
///
/// Fails with [`VfsError::Fenced`] if any commit to the database was lost since then. It may have been
/// somebody else's. Older losses are not this caller's, and stay for a flush that has to report them.
pub fn flush_prefix_since(prefix: &str, losses: u64) -> Result<bool, VfsError> {
    let flushed = flush_prefix_with(prefix, |db| flush_and_confirm(db, None))?;
    if lost_commits_for_prefix(prefix) != losses {
        return Err(VfsError::Fenced);
    }
    Ok(flushed)
}

fn flush_prefix_with(prefix: &str, flush: FlushDb) -> Result<bool, VfsError> {
    let arcs = open_dbs_with(Some(prefix));
    let mut flushed_any = false;
    let mut failure = None;
    for arc in arcs {
        match flush(&arc) {
            Ok(flushed) => flushed_any |= flushed,
            Err(e) => failure = failure.or(Some(e)),
        }
    }
    failure.map_or(Ok(flushed_any), Err)
}

/// Flush staged write-back buffers for `prefix` (or all open DBs when `prefix` is `None`)
/// **without** releasing distributed write leases, returning the highest committed `txid`.
///
/// Used on primary replicas when serving forwarded writes so the new LTX frame is already durable
/// in S3/R2 before the forwarding replica triggers read-your-writes catch-up.
///
/// Reports a lost commit like [`flush_prefix`]. One failing database doesn't keep the others from
/// being flushed.
pub fn flush_staged_prefix_or_all(prefix: Option<&str>) -> Result<u64, VfsError> {
    let arcs = open_dbs_with(prefix);
    let mut max_txid = 0u64;
    let mut failure = None;
    for arc in arcs {
        if let Err(e) = flush_db_and_confirm(&arc) {
            set_last_vfs_error(flush_error_message(&e));
            failure = failure.or(Some(e));
        }
        max_txid = max_txid.max(arc.lock().current_txid);
    }
    failure.map_or(Ok(max_txid), Err)
}

type CommitPushHook = Arc<dyn Fn(&str, u64) + Send + Sync>;

static COMMIT_PUSH_HOOK: OnceLock<RwLock<Option<CommitPushHook>>> = OnceLock::new();

/// Register a non-blocking process-wide callback invoked right after any local commit is
/// durably published to S3/R2 (`(prefix, new_txid)`). Used by `WriteForwardingMiddleware` to push
/// sub-RTT invalidation notices to standby replicas.
pub fn set_commit_push_hook(hook: Option<CommitPushHook>) {
    *COMMIT_PUSH_HOOK
        .get_or_init(|| RwLock::new(None))
        .write() = hook;
}

pub(crate) fn fire_commit_push_hook(prefix: &str, txid: u64) {
    let hook = COMMIT_PUSH_HOOK
        .get()
        .and_then(|lock| lock.read().clone());
    if let Some(cb) = hook {
        cb(prefix, txid);
    }
}

/// Immediately wake standby catch-up for any open read-replica DB matching `prefix` whose
/// `current_txid < min_txid`, bypassing adaptive standby polling backoff for sub-RTT freshness.
/// Returns `true` if at least one open DB was woken.
pub fn notify_remote_commit(prefix: &str, min_txid: u64) -> bool {
    if prefix.trim_matches('/').is_empty() {
        return false;
    }
    let arcs = open_dbs_with(Some(prefix));
    let mut woke = false;
    for arc in arcs {
        let should_wake = {
            let mut g = arc.lock();
            g.standby_unchanged_polls = 0;
            g.last_activity_at = Instant::now();
            if g.pin_txid.is_none()
                && !g.has_staged()
                && g.flushing_pages.is_empty()
                && g.current_txid < min_txid
            {
                g.last_refresh = Some(Instant::now());
                true
            } else {
                false
            }
        };
        if should_wake {
            spawn_background_catch_up(arc);
            woke = true;
        }
    }
    woke
}

/// Synchronously catch up open read-replica DB(s) matching `prefix` (or all open DBs when `None`)
/// from S3/R2 so immediately-following reads see freshly committed remote writes (read-your-writes
/// after horizontal write forwarding!). Returns the highest `current_txid` observed.
pub fn catch_up_prefix(prefix: Option<&str>) -> Result<u64, VfsError> {
    let arcs = open_dbs_with(prefix);
    let mut max_txid = 0u64;
    for arc in arcs {
        let wait_deadline = Instant::now() + Duration::from_millis(500);
        loop {
            let mut g = arc.lock();
            g.last_activity_at = Instant::now();
            if g.pin_txid.is_none() && !g.has_staged() && g.flushing_pages.is_empty() {
                if g.shared_readers.is_empty() && g.writer_owner.is_none() {
                    let _ = g.apply_pending_refresh_if_idle();
                    let _ = g.catch_up_inner()?;
                } else if Instant::now() < wait_deadline {
                    drop(g);
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                } else {
                    drop(g);
                    spawn_background_catch_up(Arc::clone(&arc));
                    let cur = arc.lock().current_txid;
                    if cur > max_txid {
                        max_txid = cur;
                    }
                    break;
                }
            }
            if g.current_txid > max_txid {
                max_txid = g.current_txid;
            }
            break;
        }
    }
    Ok(max_txid)
}

/// Return the highest effective `txid` for open DB(s) matching `prefix` (or all open DBs when
/// `None`), accounting for staged and in-flight `SyncMode::Batched` commits that will land at
/// `current_txid + 1` (or `+ 2` if both a flush is in-flight and new pages are staged).
///
/// Returns `None` if no matching database is currently open in this process.
/// Used by horizontal write-forwarding middleware to stamp a signed `_lb_txid` read-your-writes
/// watermark cookie without blocking Primary `POST` requests on S3/R2!
pub fn effective_txid_for_prefix(prefix: Option<&str>) -> Option<u64> {
    let arcs = open_dbs_with(prefix);
    if arcs.is_empty() {
        return None;
    }
    let mut max_txid = 0u64;
    for arc in arcs {
        let g = arc.lock();
        let pending = u64::from(!g.flushing_pages.is_empty()) + u64::from(g.has_staged());
        let eff = g.current_txid.saturating_add(pending);
        if eff > max_txid {
            max_txid = eff;
        }
    }
    Some(max_txid)
}

/// Ensure open read-replica DB(s) matching `prefix` (or all open DBs when `None`) are caught up
/// to at least `target_txid` before serving a read request.
///
/// Compute a deterministic 32-bit hash of a normalized database prefix for causal session bookmarks.
pub fn bookmark_prefix_hash(prefix: &str) -> u32 {
    let clean = name_in_bucket(prefix);
    let clean = clean.trim_matches('/');
    (page_checksum(0, clean.as_bytes()) & 0xFFFF_FFFF) as u32
}

/// Encode a compact, URL-safe causal session bookmark (`lb1_<8-hex-prefix-hash>_<txid>`).
/// Pass between microservices, browser cookies, or HTTP headers for zero-proxy read-your-writes
/// causal consistency on raw S3/R2!
pub fn encode_bookmark(prefix: &str, txid: u64) -> String {
    format!("lb1_{:08x}_{txid}", bookmark_prefix_hash(prefix))
}

/// Decode a causal session bookmark into `(prefix_hash, txid)`. Returns `None` on malformed tokens.
pub fn decode_bookmark(token: &str) -> Option<(u32, u64)> {
    let rest = token.trim().strip_prefix("lb1_")?;
    let (hex_hash, tx_str) = rest.split_once('_')?;
    if hex_hash.len() != 8 || !hex_hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let hash = u32::from_str_radix(hex_hash, 16).ok()?;
    let txid = tx_str.parse::<u64>().ok()?;
    Some((hash, txid))
}

/// Catch up any open pooled handle matching `prefix` to at least the transaction recorded in
/// `token` (`0` RTTs when already caught up; rejects cross-prefix or malformed bookmarks fail-closed).
pub fn catch_up_to_bookmark(
    prefix: &str,
    token: &str,
    max_wait_ms: u64,
) -> Result<u64, VfsError> {
    let (expected_hash, target_txid) = decode_bookmark(token).ok_or_else(|| {
        VfsError::S3(S3Error::Config(format!("invalid litebucket bookmark {token:?}")))
    })?;
    if expected_hash != bookmark_prefix_hash(prefix) {
        return Err(VfsError::S3(S3Error::Config(format!(
            "bookmark {token:?} does not match prefix {prefix:?}"
        ))));
    }
    catch_up_to_txid(Some(prefix), target_txid, max_wait_ms)
}

/// Fast path (~50 ns, zero S3 calls): if `effective_txid_for_prefix(prefix) >= target_txid`,
/// returns immediately. Otherwise polls `catch_up_inner()` in a bounded loop up to `max_wait_ms`
/// (capped at 2000 ms, sleeping 25 ms between polls) so a Standby replica seamlessly waits for
/// Primary's `t=0ms` batched background flush to land in S3/R2 and guarantees cross-replica
/// read-your-writes!
pub fn catch_up_to_txid(
    prefix: Option<&str>,
    target_txid: u64,
    max_wait_ms: u64,
) -> Result<u64, VfsError> {
    if target_txid == 0 {
        return Ok(effective_txid_for_prefix(prefix).unwrap_or(0));
    }
    let arcs = open_dbs_with(prefix);
    if arcs.is_empty() {
        return Ok(0);
    }

    // Fast path: check in-RAM txid across ALL matching DBs before doing any S3 I/O.
    let mut all_caught_up = true;
    let mut max_eff = 0u64;
    for arc in &arcs {
        let g = arc.lock();
        let pending = u64::from(!g.flushing_pages.is_empty()) + u64::from(g.has_staged());
        let eff = g.current_txid.saturating_add(pending);
        if eff < target_txid {
            all_caught_up = false;
        }
        if eff > max_eff {
            max_eff = eff;
        }
    }
    if all_caught_up {
        return Ok(max_eff);
    }

    let deadline = Instant::now() + Duration::from_millis(max_wait_ms.min(2_000));
    loop {
        let mut all_reached = true;
        let mut max_txid = 0u64;
        for arc in &arcs {
            let mut g = arc.lock();
            g.last_activity_at = Instant::now();
            let pending = u64::from(!g.flushing_pages.is_empty()) + u64::from(g.has_staged());
            let eff = g.current_txid.saturating_add(pending);
            if eff < target_txid
                && g.pin_txid.is_none()
                && pending == 0
                && g.shared_readers.is_empty()
                && g.writer_owner.is_none()
            {
                let _ = g.apply_pending_refresh_if_idle();
                let _ = g.catch_up_inner()?;
            }
            let now_eff = g.current_txid.saturating_add(
                u64::from(!g.flushing_pages.is_empty()) + u64::from(g.has_staged()),
            );
            if now_eff < target_txid {
                all_reached = false;
            }
            if now_eff > max_txid {
                max_txid = now_eff;
            }
        }
        if all_reached || Instant::now() >= deadline {
            return Ok(max_txid);
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// Best-effort monotonic CAS update of `manifest.json`'s `hot_page_ranges` with the DB's live
/// hottest L1 pages merged over its structural B-tree pages (never modifying `snapshot_txid` or
/// `chunks`, and skipping cleanly on concurrent compaction).
///
/// Returns the total number of hot pages encoded into `manifest.json` (0 if skipped/unchanged).
fn update_manifest_hotlist_unlocked(arc: &Arc<Mutex<DbInner>>) -> Result<usize, VfsError> {
    let (s3, mkey, prefix_slash, require_enc, commit_pages, structural_pages, prev_ranges, live_hot) = {
        let g = arc.lock();
        if !g.hotlist_enabled || g.pin_txid.is_some() || g.commit_pages == 0 {
            return Ok(0);
        }
        let live_hot = g.cache.hottest_pages(DEFAULT_HOTLIST_MAX_PAGES);
        if live_hot.is_empty() && g.structural_pages.is_empty() {
            return Ok(0);
        }
        (
            Arc::clone(&g.s3),
            g.manifest_key(),
            g.prefix_slash(),
            g.require_encrypted(),
            g.commit_pages,
            g.structural_pages.clone(),
            g.manifest_hot_ranges.clone(),
            live_hot,
        )
    };
    let existing = match s3.get_object(&mkey) {
        Ok(obj) => obj,
        Err(S3Error::NotFound(_)) => return Ok(0),
        Err(e) => return Err(VfsError::S3(e)),
    };
    let mut cur: SnapshotManifest = serde_json::from_slice(&existing.body)
        .map_err(|e| VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}"))))?;
    validate_snapshot_manifest(&cur, &prefix_slash, require_enc)?;
    if cur.commit_pages == 0 || cur.chunks.is_empty() {
        return Ok(0);
    }
    let effective_cp = cur.commit_pages.min(commit_pages);
    let mut structural_vec: Vec<u32> = structural_pages.into_iter().collect();
    if effective_cp >= 1 && !structural_vec.contains(&1) {
        structural_vec.insert(0, 1);
    }
    let mut merged_hot = live_hot;
    merged_hot.extend(expand_hot_page_ranges(
        &cur.hot_page_ranges,
        effective_cp,
        DEFAULT_HOTLIST_MAX_PAGES,
    ));
    merged_hot.extend(expand_hot_page_ranges(
        &prev_ranges,
        effective_cp,
        DEFAULT_HOTLIST_MAX_PAGES,
    ));
    let new_ranges = encode_hot_page_ranges(
        &structural_vec,
        &merged_hot,
        effective_cp,
        DEFAULT_HOTLIST_MAX_PAGES,
    );
    if new_ranges == cur.hot_page_ranges {
        return Ok(new_ranges.iter().map(|r| r[1] as usize).sum());
    }
    cur.hot_page_ranges = new_ranges.clone();
    let manifest_bytes = serde_json::to_vec(&cur).unwrap();
    match s3.put_if_match(&mkey, manifest_bytes, &existing.etag) {
        Ok(_) => {
            let total: usize = new_ranges.iter().map(|r| r[1] as usize).sum();
            arc.lock().manifest_hot_ranges = new_ranges;
            Ok(total)
        }
        Err(e) if e.is_refused_for_now() => Ok(0),
        Err(e) => Err(VfsError::S3(e)),
    }
}

/// Begin graceful shutdown drain: sets [`is_draining`] to `true` (promoting any late in-flight
/// `SyncMode::Batched` commits to synchronous S3/R2 flushes so no data is stranded in RAM), then
/// drains all staged buffers, persists updated hotlists (best-effort), and releases distributed
/// write leases in parallel across all open DBs.
pub fn begin_shutdown_drain() -> usize {
    DRAINING.store(true, Ordering::Release);
    let flushed = flush_all_open_dbs();
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter().filter_map(|w| w.upgrade()).collect()
    };
    for arc in arcs {
        let should_persist = {
            let g = arc.lock();
            g.hotlist_enabled
                && g.pin_txid.is_none()
                && g.cache.hits() > 0
                && !g.page_index.chunks().is_empty()
        };
        if should_persist {
            let _ = update_manifest_hotlist_unlocked(&arc);
        }
    }
    litebucket_cas::stderr::wait_for_the_lines(); // some apps end without `atexit` right after this
    flushed
}

fn flush_all_open_dbs_inner(flush: FlushDb) -> (usize, Vec<(String, VfsError)>) {
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter().filter_map(|w| w.upgrade()).collect()
    };
    if arcs.is_empty() {
        return (0, Vec::new());
    }
    let _says = SaysWhatWaits::of(&arcs);
    let ends = is_draining();
    if ends {
        the_end::wait_for_their_first_try(arcs.len());
    }
    if arcs.len() == 1 {
        let arc = &arcs[0];
        if ends {
            the_end::one_gets_its_first_try();
        }
        let mut errors = Vec::new();
        let flushed = match flush(arc) {
            Ok(true) => 1,
            Ok(false) => 0,
            Err(e) => {
                let prefix = arc.lock().prefix.clone();
                warn!(%prefix, error = %e, "shutdown flush_all_open_dbs error");
                errors.push((prefix, e));
                0
            }
        };
        release_write_lease_unless_needed(arc);
        return (flushed, errors);
    }

    let next_idx = AtomicUsize::new(0);
    let flushed = AtomicUsize::new(0);
    let errors: Mutex<Vec<(String, VfsError)>> = Mutex::new(Vec::new());
    let workers = arcs.len().min(16);
    let again: Mutex<VecDeque<(usize, VfsError)>> = Mutex::default();
    std::thread::scope(|s| {
        for _ in 0..workers {
            beside(s, || quietly_at_the_end(|| loop {
                let next = next_idx.fetch_add(1, Ordering::Relaxed);
                let is_first = next < arcs.len();
                let (i, before) = if is_first {
                    if ends {
                        the_end::one_gets_its_first_try();
                    }
                    (next, None)
                } else {
                    let Some((i, error)) = again.lock().pop_front() else { break };
                    (i, Some(error))
                };
                let arc = &arcs[i];
                let result = match before {
                    Some(error) if !the_end::is_worth_a_try(arc, &error) => Err(error),
                    _ => flush(arc),
                };
                match result {
                    Err(e) if is_first && ends => {
                        again.lock().push_back((i, e));
                        continue;
                    }
                    Ok(true) => {
                        flushed.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(false) => {}
                    Err(e) => {
                        let prefix = arc.lock().prefix.clone();
                        warn!(%prefix, error = %e, "shutdown flush_all_open_dbs error");
                        errors.lock().push((prefix, e));
                    }
                }
                release_write_lease_unless_needed(arc);
            }));
        }
    });
    (flushed.load(Ordering::Relaxed), errors.into_inner())
}

/// Synchronously flush all staged AND in-flight write-back buffers AND release distributed write
/// leases across every open `litebucket` database in this process.
///
/// A database keeps its lease if others have written to it meanwhile: they still need it. A drain gives
/// it back in any case.
///
/// When multiple databases are open (e.g. multi-tenant deployments), drains up to 16 databases in
/// parallel over the shared HTTP/2 connection pool so rolling deploys stay well inside `SIGTERM`
/// grace windows. For full graceful shutdown (also engaging the [`is_draining`] write barrier),
/// call [`begin_shutdown_drain`]. For error reporting, call [`try_flush_all_open_dbs`].
pub fn flush_all_open_dbs() -> usize {
    // The caller doesn't see errors, so an older loss stays for a flush that can report it.
    flush_all_open_dbs_inner(|db| flush_and_confirm(db, None)).0
}

/// Fallible variant of [`flush_all_open_dbs`]: synchronously flushes all staged AND in-flight
/// write-back buffers AND releases distributed write leases across every open `litebucket`
/// database in this process.
///
/// Returns `Ok(flushed_count)` when every open database flushed cleanly, or `Err(failures)`
/// listing each `(prefix, VfsError)` that failed to flush (still attempting to flush and release
/// leases on every remaining open database so one failing DB never blocks shutdown of healthy
/// tenants).
pub fn try_flush_all_open_dbs() -> Result<usize, Vec<(String, VfsError)>> {
    let (flushed, errors) = flush_all_open_dbs_inner(flush_db_and_confirm);
    if errors.is_empty() {
        Ok(flushed)
    } else {
        Err(errors)
    }
}

/// Snapshot `VfsStats` for every currently open `litebucket` database in this process.
///
/// Waits for each database, and one can be busy with the bucket for minutes. A status with a time limit needs
/// [`all_open_dbs_stats_within`].
pub fn all_open_dbs_stats() -> Vec<VfsStats> {
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter().filter_map(|w| w.upgrade()).collect()
    };
    arcs.into_iter()
        .map(|arc| {
            let g = arc.lock();
            stats_from_inner(&g)
        })
        .collect()
}

/// What [`all_open_dbs_stats_within`] found out in time.
#[derive(Debug, Clone, Default)]
pub struct OpenDbsStats {
    pub stats: Vec<VfsStats>,
    /// The prefixes of open databases that stayed busy, for example with a request to the bucket. They are not in
    /// `stats`.
    pub busy: Vec<String>,
}

/// [`all_open_dbs_stats`], but it waits for `limit` at most, for all databases together.
pub fn all_open_dbs_stats_within(limit: Duration) -> OpenDbsStats {
    let until = Instant::now() + limit;
    let open = open_dbs().lock().clone();
    // First whoever is free: a database that is stuck must not use up the time of the others.
    let (mut found, mut later) = (OpenDbsStats::default(), Vec::new());
    // Only one at a time: a database that is closed meanwhile keeps its write lease if it still seems to be in use.
    for open in open {
        let Some(db) = open.upgrade() else { continue };
        let stats = db.try_lock().map(|g| stats_from_inner(&g));
        match stats {
            Some(stats) => found.stats.push(stats),
            None => later.push(open),
        }
    }
    for open in later {
        let Some(db) = open.upgrade() else { continue };
        let stats = db.try_lock_until(until).map(|g| stats_from_inner(&g));
        match stats {
            Some(stats) => found.stats.push(stats),
            None => found.busy.push(open.prefix),
        }
    }
    found
}

/// Render Prometheus exposition metrics (`text/plain; version=0.0.4`) for all open LiteBucket DBs.
///
/// Never waits for the bucket: a database that is busy with it has only `litebucket_database_busy 1`, and none of the
/// other lines.
pub fn all_open_dbs_prometheus_metrics() -> String {
    let OpenDbsStats { stats, busy } = all_open_dbs_stats_within(Duration::from_millis(50));
    let mut out = crate::ops::format_prometheus_metrics(&stats);
    out.push_str("# HELP litebucket_database_busy 1 if the database was busy, for example with a request to S3/R2. Its other metrics are missing then.\n");
    out.push_str("# TYPE litebucket_database_busy gauge\n");
    for (prefix, busy) in stats.iter().map(|s| (&s.prefix, 0)).chain(busy.iter().map(|p| (p, 1))) {
        let p = crate::ops::escape_prom_label(prefix);
        out.push_str(&format!("litebucket_database_busy{{prefix=\"{p}\"}} {busy}\n"));
    }
    out
}

/// Fast ~50 ns lookup for write-forwarding middleware: returns `Some(peer_http_url)` if another
/// live replica currently holds `write_lock.json` and advertises an `owner_addr`, or `None` if
/// this process is the active writer (or no peer owner is known).
pub fn current_write_owner_addr(prefix_filter: Option<&str>) -> Option<String> {
    for arc in open_dbs_with(prefix_filter) {
        let g = arc.lock();
        if g.has_the_lease() {
            return None; // We own the write lease locally!
        }
        if let Some(ref addr) = g.known_owner_addr
            && g.advertise_addr.as_deref() != Some(addr.as_str())
        {
            return Some(addr.clone());
        }
    }
    None
}

const COLD_OWNER_CACHE_TTL: Duration = Duration::from_secs(3);
type ColdOwnerCacheMap = HashMap<String, (Instant, Option<String>)>;

fn cold_owner_cache() -> &'static Mutex<ColdOwnerCacheMap> {
    static CACHE: PerProcess<Mutex<ColdOwnerCacheMap>> = PerProcess::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Remove any cached cold-tenant write-owner entry for `prefix` (called when forwarding to a
/// cached peer fails with a connection error so subsequent requests fail over immediately).
pub fn invalidate_cached_write_owner(prefix: &str) {
    let clean = name_in_bucket(prefix);
    let clean = clean.trim_matches('/');
    if clean.is_empty() {
        return;
    }
    cold_owner_cache().lock().remove(clean);
}

/// Like [`current_write_owner_addr`], but when `prefix` is not yet open locally on this replica
/// (cold multi-tenant DB) and `LITEBUCKET_ADVERTISE_ADDR` is configured, performs a single cached
/// (3-second TTL) `GET {prefix}/write_lock.json` probe via the shared HTTP/2 S3 client to discover
/// an existing live write owner before opening locally — preventing multi-tenant lease ping-pong!
///
/// Completely inert (returns `None` with zero S3 calls) when `LITEBUCKET_ADVERTISE_ADDR` is unset.
pub fn current_write_owner_addr_or_probe(prefix: &str) -> Option<String> {
    let clean = name_in_bucket(prefix);
    let clean = clean.trim_matches('/');
    if clean.is_empty() {
        return None;
    }
    // 1. Fast ~50 ns check if `prefix` is already open locally in this process.
    if !open_dbs_with(Some(clean)).is_empty() {
        return current_write_owner_addr(Some(clean));
    }

    // 2. Single-replica setups (no LITEBUCKET_ADVERTISE_ADDR) never probe S3.
    let my_addr = std::env::var("LITEBUCKET_ADVERTISE_ADDR")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())?;

    // Check 3s RAM cache BEFORE constructing S3 client (~100 ns cache hit).
    {
        let cache = cold_owner_cache().lock();
        if let Some((fetched_at, cached)) = cache.get(clean)
            && fetched_at.elapsed() < COLD_OWNER_CACHE_TTL
        {
            return cached.clone();
        }
    }

    let s3_cfg = S3Config::from_env().ok()?;
    let client = BlockingS3Client::new(s3_cfg).ok()?;
    current_write_owner_addr_or_probe_with_store(clean, &my_addr, &client)
}

/// Deterministic/testable core of [`current_write_owner_addr_or_probe`].
pub fn current_write_owner_addr_or_probe_with_store(
    prefix: &str,
    my_advertise_addr: &str,
    store: &dyn BlockingObjectStore,
) -> Option<String> {
    let clean = name_in_bucket(prefix);
    let clean = clean.trim_matches('/');
    if clean.is_empty() {
        return None;
    }
    let my_clean = my_advertise_addr.trim().trim_end_matches('/');

    // Check 3s RAM cache first.
    {
        let cache = cold_owner_cache().lock();
        if let Some((fetched_at, cached)) = cache.get(clean)
            && fetched_at.elapsed() < COLD_OWNER_CACHE_TTL
        {
            return cached.clone();
        }
    }

    let lock_key = format!("{clean}/write_lock.json");
    let now_ms = store.unix_ms();
    let discovered = match store.get_object(&lock_key) {
        Ok(obj) => serde_json::from_slice::<WriteLockRecord>(&obj.body)
            .ok()
            .and_then(|rec| {
                if !rec.owner.is_empty() && rec.expires_at_ms > now_ms {
                    sanitize_owner_addr(rec.owner_addr)
                        .filter(|a| !a.is_empty() && a != my_clean)
                } else {
                    None
                }
            }),
        Err(_) => None,
    };

    let now = Instant::now();
    let mut cache = cold_owner_cache().lock();
    if cache.len() >= 512 {
        cache.retain(|_, (t, _)| now.saturating_duration_since(*t) < COLD_OWNER_CACHE_TTL);
        if cache.len() >= 512 {
            cache.clear();
        }
    }
    cache.insert(clean.to_string(), (now, discovered.clone()));
    discovered
}

fn stats_from_inner(g: &DbInner) -> VfsStats {
    let (dc_pages, dc_hits, dc_misses) = g
        .disk_cache
        .as_ref()
        .map(|l2| (l2.len(), l2.hits(), l2.misses()))
        .unwrap_or((0, 0, 0));
    VfsStats {
        prefix: g.prefix.clone(),
        sync_mode: g.sync_mode,
        current_txid: g.current_txid,
        commit_pages: g.commit_pages,
        db_logical_bytes: (g.commit_pages as u64) * (g.page_size as u64),
        cached_pages: g.cache.len(),
        cache_hits: g.cache.hits().saturating_add(g.fast_read_hits.load(Ordering::Relaxed)),
        cache_misses: g.cache.misses(),
        cache_evictions: g.cache.evictions(),
        hotlist_pages_warmed: g.hotlist_pages_warmed,
        warmup_in_progress: g.bg_warmup_inflight.load(Ordering::Acquire) > 0,
        singleflight_coalesced: g.singleflight_coalesced,
        cold_scatter_warnings: g.cold_scatter_warnings,
        range_latency: g.range_latency,
        disk_cache_pages: dc_pages,
        disk_cache_hits: dc_hits,
        disk_cache_misses: dc_misses,
        snapshot_chunks: g.page_index.chunks().len(),
        overlay_pages: g.page_index.overlay_len(),
        page_index_bytes: g.page_index.estimated_ram_bytes(),
        dirty_spill_events: g.dirty_pages.spill_events(),
        commits: g.commits,
        flushes: g.flushes,
        staged_pages: g.staged_pages.len(),
        staged_commits: g.staged_commits,
        unflushed_age_ms: g.waits_since().map_or(0, |since| since.elapsed().as_millis() as u64),
        unsaved_commits: g.commits_that_wait(),
        compactions: g.compactions,
        gc_deleted_files: g.gc_deleted_files,
        fenced_events: g.fenced_events,
        stale_pcache_blocks: g.stale_pcache_blocks,
        lease_handoffs: g.lease_handoffs,
        lease_wait_ms: Wait::ms(&g.lease_wait, g.s3.now()),
        lease_wanted_ms: Wait::ms(&g.lease_wanted, g.s3.now()),
        batched_fences: g.batched_fences,
        s3: g.s3.metrics_snapshot(),
    }
}

fn ensure_vfs_registered() {
    call_once(&VFS_INIT, || unsafe {
        register_s3ltx_vfs();
    });
}

/// High-level handle to a SQLite database backed directly by S3/R2 LTX files with
/// synchronous `If-None-Match: *` TXID fencing and lazy HTTP Range page faulting.
///
/// A forked child can't use a handle from before the fork. SQL on its connections returns an error there, but `flush`,
/// `stats` and the other methods can wait forever, for a lock that a thread of the parent held. Open the database again.
pub struct S3SqliteDb {
    reg_key: String,
    state: S3DbState,
    conn: Connection,
}

impl DbInner {
    fn configured(s3: Arc<dyn BlockingObjectStore>, opts: &S3VfsOptions) -> Result<Self, VfsError> {
        let effective_key = match (&opts.encryption_key, &opts.tenant_key_id) {
            (Some(k), Some(tid)) => Some(
                k.derive_for_tenant(tid)
                    .map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?,
            ),
            (Some(k), None) => Some(k.clone()),
            (None, _) => None,
        };
        let s3_bucket = s3.bucket_scope().unwrap_or_default();
        Ok(Self {
            local: None,
            s3,
            s3_bucket,
            prefix: crate::ops::real_prefix(&opts.prefix),
            page_size: DEFAULT_PAGE_SIZE,
            pin_txid: opts.pin_txid,
            base_manifest_override: opts.base_manifest_override.clone(),
            behind_a_gap: opts.behind_a_gap,
            auto_refresh_on_lock: opts.auto_refresh_on_lock,
            refresh_interval_ms: opts.refresh_interval_ms,
            last_refresh: None,
            looked_at: None,
            look_failed: false,
            look_began: None,
            standby_unchanged_polls: 0,
            sync_mode: opts.sync_mode,
            flush_interval_ms: opts.flush_interval_ms,
            flush_max_pages: opts.flush_max_pages,
            compact_every_txids: opts.compact_every_txids,
            retain_txids: opts.retain_txids,
            retain_duration_secs: opts.retain_duration_secs,
            snapshot_chunk_pages: opts.snapshot_chunk_pages.max(1),
            encryption_key: effective_key.clone(),
            kek_encryption_key: effective_key.clone(),
            tenant_key_id: opts.tenant_key_id.clone(),
            known_keys: Vec::new(),
            connections: Arc::default(),
            given_up: Arc::default(),
            envelope_encryption: opts.envelope_encryption
                || env_flag("LITEBUCKET_ENCRYPTION_ENVELOPE"),
            manifest_wrapped_dek: None,
            manifest_dek_persisted: false,
            allow_plaintext_read: opts.allow_plaintext_read,
            advertise_addr: opts.advertise_addr.clone(),
            known_owner_id: None,
            known_owner_addr: None,
            last_compacted_txid: 0,
            async_compact: opts.async_compact,
            readahead_pages: opts.readahead_pages.max(1),
            ra_streams: std::array::from_fn(|_| RaStream::default()),
            ra_seq: 0,
            compacting_in_flight: Arc::new(AtomicBool::new(false)),
            flush_gate: Arc::default(),
            to_disk: Arc::default(),
            bg_flush_queued: Arc::new(AtomicBool::new(false)),
            lease_poll_in_flight: Arc::new(AtomicBool::new(false)),
            refresh_in_flight: Arc::new(AtomicBool::new(false)),
            self_weak: Weak::new(),
            mutant_hooks: opts.mutant_hooks,
            current_txid: 0,
            commit_pages: 0,
            page_index: PageIndex::new(DEFAULT_PAGE_SIZE),
            object_tags: HashMap::new(),
            cache: match opts.shared_ram_cache {
                Some(ref pool) => DbPageCache::shared_pool(pool),
                None => DbPageCache::local(opts.cache_pages),
            },
            disk_cache: None,
            warmup_mode: opts.warmup_mode,
            hotlist_enabled: opts.hotlist,
            manifest_hot_ranges: Vec::new(),
            structural_pages: BTreeSet::new(),
            hotlist_pages_warmed: 0,
            bg_warmup_inflight: Arc::new(AtomicUsize::new(0)),
            in_flight_pages: HashMap::new(),
            singleflight_coalesced: 0,
            scatter_window_start: None,
            scatter_single_misses: 0,
            last_scatter_warn: None,
            cold_scatter_warnings: 0,
            range_latency: RangeLatencyStats::default(),
            last_manifest_etag: None,
            life: None,
            schema_shift: 0,
            last_manifest_db_checksum: None,
            dirty_pages: {
                let mut dbuf = DirtyPageBuffer::new_with_key(
                    DEFAULT_PAGE_SIZE,
                    opts.dirty_spill_pages,
                    effective_key,
                );
                dbuf.skip_spill_overwrite_update = opts.mutant_hooks.skip_spill_overwrite_update;
                dbuf
            },
            pending_truncate_pages: None,
            staged_pages: BTreeMap::new(),
            staged_commit_pages: None,
            staged_commits: 0,
            staged_since: None,
            unsettled_commits: Vec::new(),
            said_that_wait: 0,
            no_upload: None,
            connection_commits: HashMap::new(),
            loss_unreported: false,
            max_unflushed_pages: opts.max_unflushed_pages,
            flushing_pages: BTreeMap::new(),
            flushing_commit_pages: None,
            commits: 0,
            flushes: 0,
            compactions: 0,
            gc_deleted_files: 0,
            fenced: false,
            may_be_behind: false,
            seen_snapshot: None,
            said_deleted: 0,
            had_manifest: false,
            next_start: Instant::now(),
            empty_starts: 0,
            no_answer: false,
            fenced_events: 0,
            stale_pcache_blocks: 0,
            lease_handoffs: 0,
            batched_fences: 0,
            failed_sync_in_txn: false,
            lost_pages: BTreeSet::new(),
            writer_owner: None,
            writer_lock_level: ffi::SQLITE_LOCK_NONE,
            writer_base_commits: None,
            writer_base_reset_gen: None,
            last_committed_change_counter: None,
            shared_readers: HashSet::new(),
            readers_with_data_reads: HashSet::new(),
            growing: Arc::default(),
            left_behind: HashSet::new(),
            gone_pages: HashMap::new(),
            own_commit_loaded: false,
            pending_refresh: None,
            making_way: MakingWay::default(),
            failed_commits: 0,
            publishing_commit: false,
            readers_drained: Arc::new(Condvar::new()),
            write_lease_enabled: opts.write_lease,
            look_for_lease: !opts.write_lease && lease_is_asked_for(),
            from_env: FromEnv::read(),
            write_lease_ttl_ms: opts.write_lease_ttl_ms.max(1_000),
            node_id: format!("lv-{}", &uuid::Uuid::new_v4().to_string()[..12]),
            lease_held_until: None,
            lease_etag: None,
            lease_epoch: 0,
            lease_unused_since: None,
            lease_claimed_at: None,
            turn_is_awaited: false,
            handing_over: false,
            giving_back: 0,
            yielding: false,
            lease_wait: None,
            lease_wanted: None,
            lease_shared_at: None,
            slow_lease: false,
            last_write_at: None,
            last_activity_at: Instant::now(),
            last_lease_poll: None,
            paused_bg: Arc::new(AtomicBool::new(false)),
            pager_reset_gen: 0,
            pending_ambiguous_flush: None,
            failed_commit_in_doubt: None,
            unclean_takeover: false,
            look_again: false,
            fast_read: Arc::new(RwLock::new(FastReadState::default())),
            fast_read_hits: Arc::new(AtomicU64::new(0)),
        })
    }
}

impl S3SqliteDb {
    pub fn open(s3_cfg: S3Config, mut opts: S3VfsOptions) -> Result<Self, VfsError> {
        if opts.encryption_key.is_none() {
            opts.encryption_key =
                EncryptionKey::from_env().map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
        }
        if opts.tenant_key_id.is_none() {
            opts.tenant_key_id = std::env::var("LITEBUCKET_TENANT_KEY_ID")
                .ok()
                .filter(|s| !s.trim().is_empty());
        }
        let s3 = BlockingS3Client::new(s3_cfg)?;
        Self::open_with_client(s3, opts)
    }

    pub fn open_with_client(s3: BlockingS3Client, opts: S3VfsOptions) -> Result<Self, VfsError> {
        Self::open_with_store(Arc::new(s3), opts)
    }

    pub fn open_with_store(
        s3: Arc<dyn BlockingObjectStore>,
        opts: S3VfsOptions,
    ) -> Result<Self, VfsError> {
        ensure_vfs_registered();
        let disk_cache_dir_opt = opts.disk_cache_dir.clone();
        let mut inner = DbInner::configured(Arc::clone(&s3), &opts)?;
        match inner.load_initial_index() {
            Ok(()) => {}
            Err(VfsError::S3(S3Error::Status { status: 404, .. })) if opts.create_bucket && opts.pin_txid.is_none() => {
                // Bucket does not exist yet (e.g. fresh RustFS/MinIO): auto-create and retry once.
                inner.s3.ensure_bucket()?;
                inner.load_initial_index()?;
            }
            Err(e) => return Err(e),
        }

        // Open process-wide shared L2 DiskPageCache AFTER `load_initial_index()` so it uses the
        // database's actual `page_size` and enforces ONE bounded disk cap across ALL open DBs
        // (5 app DBs or 500 tenant DBs share one bounded ring file on disk!).
        let disk_cache = if opts.disk_cache_bytes > 0 {
            let dir = disk_cache_dir_opt
                .unwrap_or_else(crate::disk_cache::default_disk_cache_dir);
            DiskPageCache::open_shared(
                &dir,
                inner.page_size,
                opts.disk_cache_bytes,
                opts.disk_cache_persistent,
                inner.encryption_key.is_some(),
            )
            .ok()
        } else {
            None
        };
        inner.disk_cache = disk_cache.clone();

        let skip_pages = inner.seed_l2_and_collect_skip_pages();
        let logical_bytes = (inner.commit_pages as usize).saturating_mul(inner.page_size);
        let remaining_pages = inner.commit_pages.saturating_sub(skip_pages.len() as u32);
        let remaining_bytes = (remaining_pages as usize).saturating_mul(inner.page_size);
        let l1_cap_bytes = inner.cache.capacity().saturating_mul(inner.page_size);
        let no_evict = opts.warmup_mode == WarmupMode::Auto;
        // `WarmupMode::Auto` only fills *free* L1 headroom so opening a new tenant/DB never
        // evicts live hot pages belonging to other active DBs in a shared L1 pool.
        let l1_budget_bytes = if no_evict {
            inner.cache.available_bytes(inner.page_size)
        } else {
            l1_cap_bytes
        };
        let full_l1 = matches!(opts.warmup_mode, WarmupMode::Auto | WarmupMode::Full)
            && l1_budget_bytes > 0
            && remaining_pages > 0
            && remaining_bytes <= l1_budget_bytes;
        let priority_hot_pages = if full_l1
            && !inner.manifest_hot_ranges.is_empty()
            && remaining_pages > 0
        {
            let max_hot =
                (l1_budget_bytes / inner.page_size.max(512)).min(inner.cache.capacity());
            let expanded = expand_hot_page_ranges(
                &inner.manifest_hot_ranges,
                inner.commit_pages,
                max_hot,
            );
            (!expanded.is_empty()).then_some(expanded)
        } else {
            None
        };
        let selected_hot_pages = if !full_l1
            && opts.warmup_mode != WarmupMode::Off
            && l1_budget_bytes > 0
            && remaining_pages > 0
            && !inner.manifest_hot_ranges.is_empty()
        {
            let max_hot =
                (l1_budget_bytes / inner.page_size.max(512)).min(inner.cache.capacity());
            let expanded = expand_hot_page_ranges(
                &inner.manifest_hot_ranges,
                inner.commit_pages,
                max_hot,
            );
            (!expanded.is_empty()).then_some(expanded)
        } else {
            None
        };
        let warm_l1 = full_l1 || selected_hot_pages.is_some();
        let is_hotlist = selected_hot_pages.is_some();
        let warm_l2 = opts.warmup_mode != WarmupMode::Off
            && opts.warmup_mode != WarmupMode::Hotlist
            && inner.commit_pages > 0
            && disk_cache.as_ref().is_some_and(|l2| {
                (l2.is_persistent() || opts.warmup_mode == WarmupMode::Full)
                    && logical_bytes <= l2.max_bytes()
            });
        let warmup_meta = if warm_l1 || warm_l2 {
            Some((
                inner.s3_bucket.clone(),
                inner.page_index.clone(),
                inner.object_tags.clone(),
                inner.commit_pages,
                inner.page_size,
                inner.current_txid,
                inner.encryption_key.clone(),
            ))
        } else {
            None
        };

        let is_empty_db = inner.commit_pages == 0;
        let prefix = inner.prefix.clone();
        let inner_arc = Arc::new(Mutex::new(inner));
        inner_arc.lock().self_weak = Arc::downgrade(&inner_arc);
        if let Some((s3_bucket, index, object_tags, commit_pages, page_size, expected_txid, encryption_key)) =
            warmup_meta
        {
            let inflight = Arc::clone(&inner_arc.lock().bg_warmup_inflight);
            inflight.fetch_add(1, Ordering::AcqRel);
            enqueue_bg_warmup(BgWarmupJob {
                inner_weak: Arc::downgrade(&inner_arc),
                s3: Arc::clone(&s3),
                s3_bucket,
                disk_cache,
                index,
                object_tags,
                commit_pages,
                page_size,
                expected_txid,
                expected_load: inner_arc.lock().pager_reset_gen,
                warm_l1,
                warm_l2,
                selected_pages: if full_l1 { None } else { selected_hot_pages },
                priority_pages: priority_hot_pages,
                is_hotlist,
                no_evict,
                encryption_key,
                skip_pages,
                _inflight_guard: BgWarmupDoneGuard(inflight),
            });
        }
        track_open_db(
            &inner_arc,
            prefix,
            opts.sync_mode,
            opts.flush_interval_ms,
            opts.write_lease,
        );
        let state = S3DbState::from_inner(inner_arc);
        let reg_key = format!("s3ltx-{}", uuid::Uuid::new_v4());
        registry().write().insert(reg_key.clone(), state.clone());

        let flags = if opts.pin_txid.is_some() {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        } else {
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
        };

        let conn = Connection::open_with_flags_and_vfs(&reg_key, flags, VFS_NAME)?;
        if opts.pin_txid.is_none() {
            let busy_ms = if opts.write_lease { 15_000 } else { 0 };
            if is_empty_db {
                conn.execute_batch(&format!(
                    "PRAGMA busy_timeout = {busy_ms}; PRAGMA page_size = 4096; PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL; PRAGMA cache_size = 1000;"
                ))?;
            } else {
                // Skip `PRAGMA journal_mode = DELETE` on already-initialized DBs so booting a
                // new rolling-deploy container never steals `write_lock.json` during health checks!
                conn.execute_batch(&format!(
                    "PRAGMA busy_timeout = {busy_ms}; PRAGMA synchronous = FULL; PRAGMA cache_size = 1000;"
                ))?;
            }
        }

        Ok(Self {
            reg_key,
            state,
            conn,
        })
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    pub fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    /// Open an additional pooled `rusqlite::Connection` sharing the exact same underlying
    /// `DbInner` (L1 RAM cache, L2 SSD cache, write lock, and S3 client), mirroring `sqlx::SqlitePool`.
    pub fn open_pooled_conn(&self) -> Result<Connection, VfsError> {
        let flags = if self.state.inner.lock().pin_txid.is_some() {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        } else {
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
        };
        let conn = Connection::open_with_flags_and_vfs(&self.reg_key, flags, VFS_NAME)?;
        if self.state.inner.lock().pin_txid.is_none() {
            conn.execute_batch("PRAGMA busy_timeout = 15000;")?;
        }
        Ok(conn)
    }

    pub fn current_txid(&self) -> u64 {
        self.state.inner.lock().current_txid
    }

    pub fn was_fenced(&self) -> bool {
        self.state.inner.lock().fenced
    }

    /// Simulation/test hook: pause or resume this handle's background threads (`s3ltx-flusher`
    /// and `s3ltx-lease`) to deterministically model an OS `SIGSTOP`/`SIGCONT` process freeze.
    pub fn set_simulated_sigstop(&self, paused: bool) {
        self.state
            .inner
            .lock()
            .paused_bg
            .store(paused, Ordering::SeqCst);
    }

    /// Execute one cooperative `write_lock.json` poll/yield/renewal step synchronously (used
    /// by deterministic simulation to drive lease handoffs without wall-clock sleeps).
    pub fn poll_write_lease_once(&self) -> bool {
        poll_write_lease_unlocked(&self.state.inner)
    }

    /// What an upload thread does, for the simulator: always, as with the uploader, or only if a write has asked for it. Unlike [`Self::flush`],
    /// nobody gets an answer: a loss is reported at the next flush.
    pub fn upload_once(&self, always: bool) {
        let was_asked = self.state.inner.lock().bg_flush_queued.swap(false, Ordering::SeqCst);
        if always || was_asked {
            let _ = flush_staged_unlocked(&self.state.inner);
        }
    }

    /// Explicitly release `{prefix}/write_lock.json` if held by this handle (graceful shutdown).
    pub fn release_write_lease(&self) {
        release_write_lease_unlocked(&self.state.inner);
    }

    /// Returns whether this handle currently believes it owns the distributed write lease.
    pub fn holds_write_lease(&self) -> bool {
        self.state.inner.lock().has_the_lease()
    }

    /// Returns the advertised private LAN HTTP URL of the current write-lease owner if it is a
    /// *different* replica (used by write-forwarding middleware to route mutations with zero ping-pong).
    pub fn remote_write_owner_addr(&self) -> Option<String> {
        let g = self.state.inner.lock();
        if g.has_the_lease() {
            return None;
        }
        if let Some(ref addr) = g.known_owner_addr
            && g.advertise_addr.as_deref() != Some(addr.as_str()) {
                return Some(addr.clone());
            }
        None
    }

    /// Actively query `{prefix}/write_lock.json` to discover the current write owner's advertised
    /// URL (refreshes `known_owner_addr` in RAM).
    pub fn discover_write_owner_addr(&self) -> Option<String> {
        let (s3, lock_key, my_id, my_addr) = {
            let g = self.state.inner.lock();
            if g.has_the_lease() {
                return None;
            }
            (
                Arc::clone(&g.s3),
                g.write_lock_key(),
                g.node_id.clone(),
                g.advertise_addr.clone(),
            )
        };
        let obj = s3.get_object(&lock_key).ok()?;
        let rec = serde_json::from_slice::<WriteLockRecord>(&obj.body).ok()?;
        let now = s3.unix_ms();
        let mut g = self.state.inner.lock();
        if !rec.owner.is_empty() && rec.owner != my_id && rec.expires_at_ms > now {
            let safe_addr = sanitize_owner_addr(rec.owner_addr);
            g.known_owner_id = Some(rec.owner);
            g.known_owner_addr = safe_addr.clone();
            if my_addr.as_deref() != safe_addr.as_deref() {
                return safe_addr;
            }
        }
        None
    }

    /// Read all live pages `1..=commit_pages` into memory (small DB fast path).
    #[allow(clippy::type_complexity)]
    pub(crate) fn snapshot_all_pages(&self) -> Result<(usize, u32, BTreeMap<u32, Vec<u8>>), VfsError> {
        let mut g = self.state.inner.lock();
        let cp = g.commit_pages;
        let ps = g.page_size;
        let mut pages = BTreeMap::new();
        for pgno in 1..=cp {
            pages.insert(pgno, g.read_page(pgno)?);
        }
        Ok((ps, cp, pages))
    }

    /// The key this database is encrypted with: with an envelope, the one that the caller's key unwraps.
    pub(crate) fn data_key(&self) -> Option<EncryptionKey> {
        self.state.inner.lock().encryption_key.clone()
    }

    /// The pages that have changed since `snapshot`, all of them in memory. `None` if that is more than four chunks (64 MB), or if the
    /// database isn't built on this snapshot any more.
    pub(crate) fn changes_since(&self, snapshot: &SnapshotManifest) -> Result<Option<BTreeMap<u32, Vec<u8>>>, VfsError> {
        let g = self.state.inner.lock();
        let changed = g.page_index.overlay_pgnos();
        if changed.len() > 4 * g.snapshot_chunk_pages as usize
            || !g.page_index.chunks().iter().map(|c| &c.key).eq(snapshot.chunks.iter().map(|c| &c.key))
        {
            return Ok(None);
        }
        let pages = fetch_pages(g.s3.as_ref(), &g.page_index, g.page_size, g.encryption_key.as_ref(), false, changed, 8)?;
        Ok(Some(pages.into_iter().collect()))
    }

    /// Stream this database's state into immutable 16 MB snapshot chunks at `next_txid`
    /// without buffering the entire DB in RAM (used for large-DB in-place PITR restore).
    /// They go into the database `ps`: `clone` gives another one. Chunks that haven't changed since the last
    /// snapshot are not written, and still have their old names.
    pub(crate) fn stream_snapshot_to(&self, ps: &str, next_txid: u64) -> Result<SnapshotManifest, VfsError> {
        let mut g = self.state.inner.lock();
        // Every app that starts later downloads these at once. The check has read all pages, so its large cache says nothing about
        // the app: no more of them than the usual cache holds.
        let live_hot = if g.hotlist_enabled {
            g.cache.hottest_pages(DEFAULT_CACHE_PAGES)
        } else {
            Vec::new()
        };
        g.end_whole_check();
        let (manifest, _) = build_chunked_manifest_and_upload(
            g.s3.as_ref(),
            &g.s3_bucket,
            ps,
            g.page_size,
            g.commit_pages,
            next_txid,
            g.snapshot_chunk_pages,
            g.encryption_key.as_ref(),
            &g.page_index,
            &g.object_tags,
            g.disk_cache.as_ref(),
            None,
            g.hotlist_enabled,
            &g.manifest_hot_ranges,
            &g.structural_pages,
            &live_hot,
            2, // four need 800 MB with pages of 16 KB
            &Mutex::default(),
            &|| Ok(()),
        )?;
        Ok(manifest)
    }

    pub(crate) fn has_own_key(&self) -> bool {
        self.state.inner.lock().manifest_wrapped_dek.is_some()
    }

    /// Stream ALL chunks of this database re-encrypted with `new_key` at `next_txid`
    /// (used for the AES-256-GCM key rotation `litebucket rekey`).
    pub(crate) fn stream_rekey_all_chunks_to_txid(
        &self,
        next_txid: u64,
        new_key: &EncryptionKey,
    ) -> Result<SnapshotManifest, VfsError> {
        let mut g = self.state.inner.lock();
        let cp = g.commit_pages;
        let ps = g.page_size;
        let chunk_pages = g.snapshot_chunk_pages.max(1);
        let prefix_slash = g.prefix_slash();
        let now_ms = Utc::now().timestamp_millis();
        if cp == 0 {
            return Ok(SnapshotManifest {
                snapshot_txid: next_txid,
                snapshot_key: String::new(),
                page_size: ps as u32,
                commit_pages: 0,
                updated_at_ms: now_ms,
                chunk_pages,
                chunks: Vec::new(),
                inline_chunk_b64: None,
                hot_page_ranges: Vec::new(),
                db_checksum: Some(0),
                boot_pack_key: None,
                parent_prefixes: Vec::new(),
                expires_at_ms: None,
                wrapped_dek: None,
                fork_parent_prefix: None,
                fork_txid: None,
                last_ltx: None,
                life: None,
            });
        }
        let total_chunks = cp.div_ceil(chunk_pages);
        let mut chunks = Vec::with_capacity(total_chunks as usize);
        let mut discovered_structural = Vec::new();
        let mut total_checksum = 0u64;
        g.end_whole_check();
        for cidx in 0..total_chunks {
            let start_pg = cidx * chunk_pages + 1;
            let end_pg = ((cidx + 1) * chunk_pages).min(cp);
            let count = (end_pg - start_pg + 1) as usize;
            let fetch = |g: &DbInner| {
                fetch_pages(g.s3.as_ref(), &g.page_index, ps, g.encryption_key.as_ref(), g.allow_plaintext_read, start_pg..=end_pg, 8)
            };
            let mut fetched = fetch(&g);
            if matches!(fetched, Err(VfsError::S3(S3Error::NotFound(_)))) && g.reindex_from_manifest_on_gc_404()? {
                fetched = fetch(&g); // another process has compacted and cleaned up, as in `read_page_for`
            }
            let mut entries: Vec<(u32, Vec<u8>)> = (start_pg..=end_pg).map(|pg| (pg, Vec::new())).collect();
            for (pg, plain) in fetched? {
                entries[(pg - start_pg) as usize].1 = plain;
            }
            let mut chunk_checksum = 0u64;
            for (pg, plain) in &mut entries {
                if plain.is_empty() {
                    plain.resize(ps, 0);
                }
                chunk_checksum ^= page_checksum(*pg, plain);
                if g.hotlist_enabled && is_sqlite_btree_structural_page(*pg, plain, cp) {
                    discovered_structural.push(*pg);
                }
            }
            total_checksum ^= chunk_checksum;
            let snap_bytes = encode_ltx_entries_with_key(
                LTX_FLAG_SNAPSHOT,
                ps as u32,
                cp,
                1,
                next_txid,
                now_ms,
                &entries,
                Some(new_key),
            )?;
            let snap_hdr = LtxHeader::decode(&snap_bytes)?;
            let uniq = &uuid::Uuid::new_v4().simple().to_string()[..12];
            let snap_key = format!("{prefix_slash}snapshots/c{cidx:08x}-{next_txid:016x}-{uniq}.ltx");
            g.s3.put_if_none_match(&snap_key, snap_bytes)?;
            chunks.push(SnapshotChunk {
                chunk_idx: cidx,
                key: snap_key,
                txid: next_txid,
                page_count: count as u32,
                data_offset: snap_hdr.data_start_offset(),
                encrypted: true,
                checksum: Some(chunk_checksum),
            });
        }
        let snapshot_key = chunks.first().map(|c| c.key.clone()).unwrap_or_default();
        let hot_page_ranges = if g.hotlist_enabled {
            if g.mutant_hooks.skip_rekey_hotlist_clamp {
                g.manifest_hot_ranges.clone()
            } else {
                // Re-encode and clamp strictly to `1..=cp` so a prior `VACUUM` shrink before `rekey`
                // can never leave out-of-bounds `hot_page_ranges` that fail `validate_snapshot_manifest`!
                let prev_hot =
                    expand_hot_page_ranges(&g.manifest_hot_ranges, cp, DEFAULT_HOTLIST_MAX_PAGES);
                encode_hot_page_ranges(
                    &discovered_structural,
                    &prev_hot,
                    cp,
                    DEFAULT_HOTLIST_MAX_PAGES,
                )
            }
        } else {
            Vec::new()
        };
        Ok(SnapshotManifest {
            snapshot_txid: next_txid,
            snapshot_key,
            page_size: ps as u32,
            commit_pages: cp,
            updated_at_ms: now_ms,
            chunk_pages,
            chunks,
            inline_chunk_b64: None,
            hot_page_ranges,
            db_checksum: Some(total_checksum),
            boot_pack_key: None,
            parent_prefixes: Vec::new(),
            expires_at_ms: None,
            wrapped_dek: None,
            fork_parent_prefix: None,
            fork_txid: None,
            last_ltx: None,
            life: None,
        })
    }

    pub(crate) fn commit_pages_count(&self) -> u32 {
        self.state.inner.lock().commit_pages
    }

    /// Read a raw 1-based SQLite page directly from the VFS cache / backing chunks (used by
    /// O(changed tables) B-tree interior-spine dirty-table discovery in `logical`).
    pub(crate) fn read_page_raw(&self, pgno: u32) -> Result<Vec<u8>, VfsError> {
        self.state.inner.lock().read_page(pgno)
    }

    /// Export this database's metrics in standard Prometheus text format (`0.0.4`).
    pub fn prometheus_metrics(&self) -> String {
        crate::ops::format_prometheus_metrics(&[self.stats()])
    }

    /// Simulation/test hook: expire this handle's in-RAM `lease_held_until` timestamp (modeling
    /// monotonic clock advancement past `write_lease_ttl_ms` without sleeping wall-clock seconds,
    /// while leaving any buffered `staged_pages` intact so `SIGCONT` flush fencing is still tested!).
    pub fn expire_local_lease_for_sim(&self) {
        self.state.inner.lock().lease_held_until = None;
    }

    pub fn stats(&self) -> VfsStats {
        let g = self.state.inner.lock();
        stats_from_inner(&g)
    }

    /// Return a compact causal session bookmark (`lb1_<prefix_hash>_<txid>`) representing this
    /// handle's current durable S3/R2 state (Cloudflare D1 Sessions API parity on raw S3/R2!).
    pub fn bookmark(&self) -> String {
        let g = self.state.inner.lock();
        encode_bookmark(&g.prefix, g.current_txid)
    }

    /// Flush any staged `SyncMode::Batched` commits to S3/R2 and return a durable causal session
    /// bookmark guaranteed to include every write committed on this handle.
    pub fn flush_and_bookmark(&self) -> Result<String, VfsError> {
        self.flush()?;
        Ok(self.bookmark())
    }

    /// Ensure this handle has observed at least the transaction recorded in `bookmark`
    /// (`0` RTTs when `current_txid >= target_txid`; targeted catch-up otherwise). Rejects
    /// malformed or cross-prefix bookmarks fail-closed.
    pub fn at_least_bookmark(&mut self, token: &str) -> Result<u64, VfsError> {
        let (expected_hash, target_txid) = decode_bookmark(token).ok_or_else(|| {
            VfsError::S3(S3Error::Config(format!("invalid litebucket bookmark {token:?}")))
        })?;
        let my_hash = {
            let g = self.state.inner.lock();
            bookmark_prefix_hash(&g.prefix)
        };
        if expected_hash != my_hash {
            return Err(VfsError::S3(S3Error::Config(format!(
                "bookmark {token:?} does not match this database prefix"
            ))));
        }
        let cur = self.state.inner.lock().current_txid;
        if cur >= target_txid {
            return Ok(cur);
        }
        let deadline = Instant::now() + Duration::from_millis(500);
        loop {
            self.catch_up()?;
            let now_txid = self.state.inner.lock().current_txid;
            if now_txid >= target_txid || Instant::now() >= deadline {
                return Ok(now_txid);
            }
            std::thread::sleep(Duration::from_millis(15));
        }
    }

    /// Force an immediate S3 durability barrier for any staged or in-flight `SyncMode::Batched` commits.
    /// Returns `Ok(true)` if staged pages were uploaded, `Ok(false)` if already clean. Fails with
    /// [`VfsError::Fenced`] if a commit that this thread made since its last flush was lost, even if
    /// there is nothing to upload.
    pub fn flush(&self) -> Result<bool, VfsError> {
        flush_db_and_confirm(&self.state.inner)
    }

    pub fn reset_s3_metrics(&self) {
        self.state.inner.lock().s3.reset_metrics();
    }

    /// Verify the S3 snapshot (if compacted) and every remaining LTX file in S3 for this prefix
    /// pass full header + payload CRC64 checksums with zero missing gaps up to `max_txid`.
    pub fn verify_ltx_chain(&self) -> Result<u64, VfsError> {
        let g = self.state.inner.lock();
        let (mut snap_txid, mut from_parent) = (0u64, false);
        match g.s3.get_object(&g.manifest_key()) {
            Ok(obj) => {
                let manifest: SnapshotManifest = serde_json::from_slice(&obj.body).map_err(|e| {
                    VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
                })?;
                validate_snapshot_manifest(&manifest, &g.prefix_slash(), g.require_encrypted())?;
                if !manifest.chunks.is_empty() {
                    for chunk in &manifest.chunks {
                        let snap_raw = g.s3.get_object(&chunk.key)?;
                        let (shdr, _) = verify_full_ltx(&snap_raw.body)?;
                        if shdr.max_txid != chunk.txid {
                            return Err(VfsError::S3(S3Error::Config(format!(
                                "snapshot chunk {} header max_txid {} != manifest {}",
                                chunk.chunk_idx, shdr.max_txid, chunk.txid
                            ))));
                        }
                    }
                } else if !manifest.snapshot_key.is_empty() {
                    let snap_raw = g.s3.get_object(&manifest.snapshot_key)?;
                    let (shdr, _) = verify_full_ltx(&snap_raw.body)?;
                    if shdr.max_txid != manifest.snapshot_txid {
                        return Err(VfsError::S3(S3Error::Config(format!(
                            "snapshot header max_txid {} != manifest {}",
                            shdr.max_txid, manifest.snapshot_txid
                        ))));
                    }
                }
                snap_txid = manifest.snapshot_txid;
                // Up to the fork, the commits are the parent's and not in this prefix.
                from_parent = manifest.fork_txid.is_some_and(|fork| snap_txid <= fork);
            }
            Err(S3Error::NotFound(_)) => {}
            Err(e) => return Err(VfsError::S3(e)),
        }

        let mut objects = list_own_files(g.s3.as_ref(), &g.ltx_prefix())?;
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        let mut expected_txid: Option<u64> = if snap_txid == 0 { Some(1) } else { None };
        let mut max_verified = snap_txid;
        let mut to_verify: Vec<(u64, String)> = Vec::new();

        let mut saw_snap_watermark = snap_txid == 0 || from_parent;
        for obj in objects {
            let Some(txid) = parse_txid_from_key(&obj.key) else {
                continue;
            };
            if snap_txid > 0 && txid <= snap_txid {
                if txid == snap_txid {
                    saw_snap_watermark = true;
                }
                // Superseded by the verified CRC64 snapshot at `snap_txid` (may have partial GC
                // remnants if an earlier LTX GC hit a transient S3 503); still verify its CRC64!
                to_verify.push((txid, obj.key));
                continue;
            }
            let exp = expected_txid.unwrap_or(snap_txid + 1);
            if txid != exp {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "gap in LTX chain: expected txid {exp}, found {txid}"
                ))));
            }
            expected_txid = Some(txid + 1);
            if txid > max_verified {
                max_verified = txid;
            }
            to_verify.push((txid, obj.key));
        }
        if !saw_snap_watermark {
            return Err(VfsError::S3(S3Error::Config(format!(
                "snapshot watermark LTX txid {snap_txid} was erroneously deleted by GC"
            ))));
        }

        // Verify full LTX CRC64 checksums (in parallel up to 8 workers on real S3/R2!)
        let verify_one = |s3: &dyn BlockingObjectStore, txid: u64, key: &str| -> Result<(), VfsError> {
            let raw = s3.get_object(key)?;
            let (hdr, _pgnos) = verify_full_ltx(&raw.body)?;
            let is_rolled_up = txid <= snap_txid && ltx_level_from_key(key) != LtxLevel::L0;
            let valid_txid = if is_rolled_up {
                hdr.max_txid == txid && hdr.min_txid >= 1 && hdr.min_txid <= txid
            } else {
                hdr.min_txid == txid && hdr.max_txid == txid
            };
            if !valid_txid {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "mismatched LTX header txid for key {key}: header {}..{}",
                    hdr.min_txid, hdr.max_txid
                ))));
            }
            Ok(())
        };

        if to_verify.len() <= 1 || !g.s3.supports_parallel_io() {
            for (txid, key) in &to_verify {
                verify_one(g.s3.as_ref(), *txid, key)?;
            }
        } else {
            let workers = to_verify.len().min(8);
            let next_idx = AtomicUsize::new(0);
            let first_err: Mutex<Option<VfsError>> = Mutex::new(None);
            std::thread::scope(|s| {
                for _ in 0..workers {
                    let s3 = Arc::clone(&g.s3);
                    let to_verify = &to_verify;
                    let next_idx = &next_idx;
                    let first_err = &first_err;
                    beside(s, move || loop {
                        if first_err.lock().is_some() {
                            break;
                        }
                        let i = next_idx.fetch_add(1, Ordering::Relaxed);
                        if i >= to_verify.len() {
                            break;
                        }
                        let (txid, ref key) = to_verify[i];
                        if let Err(e) = verify_one(s3.as_ref(), txid, key) {
                            let mut err_slot = first_err.lock();
                            if err_slot.is_none() {
                                *err_slot = Some(e);
                            }
                            break;
                        }
                    });
                }
            });
            if let Some(e) = first_err.into_inner() {
                return Err(e);
            }
        }
        Ok(max_verified)
    }

    /// Pull any newer LTX headers/indices from S3 (invalidating modified pages in our LRU cache)
    /// and reset SQLite's lightweight pager/schema cache whenever remote txid advanced.
    ///
    /// Batched commits that wait for their upload are uploaded first. [`VfsError::Fenced`] means that
    /// another writer was faster and they are lost. With a transaction open on this handle the answer is
    /// `SQLITE_BUSY`: the upload can wait for open reads, and would wait for this very handle. It is the same if
    /// another connection still reads after five seconds, or after the `busy_timeout` of this one if that is longer.
    pub fn catch_up(&mut self) -> Result<u64, VfsError> {
        if !self.conn.is_autocommit() {
            return Err(busy("cannot catch up while this handle has a transaction open: end it first"));
        }
        // Whoever reads now and writes later needs the version it has read to the end.
        let writer = self.state.inner.lock().writer_owner;
        // By default, a handle has none.
        let patience: i64 = self.conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0)).unwrap_or(0);
        let until = || Some(Instant::now() + Duration::from_millis(patience as u64).max(CATCH_UP_WAITS));
        let too_late = || busy("cannot catch up while another connection reads: end its transaction, and try again");
        // From here no new transaction begins, so nothing new is staged while the upload runs.
        if wait_for_readers_but(&self.state.inner, until(), |_| writer).is_none() {
            return Err(too_late());
        }
        // Not `flush()`: that also reports older losses, and catching up is how to go on after one.
        let flushed = drain_all_staged_unlocked(&self.state.inner, false);
        let Some(mut g) = wait_for_readers_but(&self.state.inner, until(), |_| writer) else {
            return Err(flushed.err().unwrap_or_else(too_late));
        };
        let res = flushed.and_then(|_| g.catch_up_inner());
        if res.as_ref().is_ok_and(|applied| *applied > 0) {
            let writer = g.shared_readers.clone();
            g.left_behind = writer; // it can't commit any more, either
        }
        g.publishing_commit = false;
        g.sync_fast_read();
        drop(g);
        let applied = res?;
        if applied > 0 {
            self.reopen_conn()?;
        }
        Ok(applied)
    }

    pub(crate) fn recover_conn(&mut self) -> Result<(), VfsError> {
        self.reopen_conn()
    }

    /// Reopen the lightweight rusqlite Connection on the same registered `S3DbState`
    /// (preserves the warm LRU page cache while resetting SQLite's internal pager & schema cache).
    fn reopen_conn(&mut self) -> Result<(), VfsError> {
        let (is_ro, write_lease_enabled, is_empty_db) = {
            let g = self.state.inner.lock();
            (g.pin_txid.is_some(), g.write_lease_enabled, g.commit_pages == 0)
        };
        let prev_busy_ms: i64 = self
            .conn
            .query_row("PRAGMA busy_timeout;", [], |r| r.get(0))
            .unwrap_or(if write_lease_enabled { 15_000 } else { 0 });
        let flags = if is_ro {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        } else {
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
        };
        let conn = Connection::open_with_flags_and_vfs(&self.reg_key, flags, VFS_NAME)?;
        if !is_ro {
            if is_empty_db {
                conn.execute_batch(&format!(
                    "PRAGMA busy_timeout = {prev_busy_ms}; PRAGMA page_size = 4096; PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL; PRAGMA cache_size = 1000;"
                ))?;
            } else {
                conn.execute_batch(&format!(
                    "PRAGMA busy_timeout = {prev_busy_ms}; PRAGMA synchronous = FULL; PRAGMA cache_size = 1000;"
                ))?;
            }
        }
        // To the caller it is still the same connection.
        if let (Ok((old, _)), Ok((new, _))) = (main_file(&self.conn), main_file(&conn)) {
            let mut g = self.state.inner.lock();
            if let Some(own) = g.connection_commits.remove(&(old as usize)) {
                g.connection_commits.insert(new as usize, own);
            }
        }
        self.conn = conn;
        Ok(())
    }

    /// Execute a write closure with automatic catch-up & retry if fenced (412 Precondition Failed)
    /// by a concurrent writer on another container!
    pub fn write_with_retry<T, F>(&mut self, max_retries: usize, mut f: F) -> Result<T, VfsError>
    where
        F: FnMut(&Connection) -> Result<T, rusqlite::Error>,
    {
        // Always catch up before starting a write transaction so conditional mutations
        // (e.g. `UPDATE jobs ... WHERE status='pending'` or balance checks) never evaluate
        // against stale local state and exit cleanly with 0 dirty pages!
        self.catch_up()?;
        for attempt in 0..=max_retries {
            if let Err(e) = self.conn.execute_batch("BEGIN IMMEDIATE") {
                if attempt < max_retries {
                    let _ = self.catch_up();
                    let _ = self.reopen_conn();
                    continue;
                }
                return Err(VfsError::Sqlite(e));
            }
            match f(&self.conn) {
                Ok(val) => match self.conn.execute_batch("COMMIT") {
                    Ok(()) => return Ok(val),
                    Err(e) => {
                        let _ = self.conn.execute_batch("ROLLBACK");
                        let fenced = self.was_fenced();
                        if fenced && attempt < max_retries {
                            self.catch_up()?;
                            self.reopen_conn()?;
                            continue;
                        }
                        // Recover from SQLITE_IOERR_FSYNC / PAGER_ERROR after transient S3 503
                        let _ = self.reopen_conn();
                        if fenced {
                            return Err(VfsError::Fenced);
                        }
                        return Err(VfsError::Sqlite(e));
                    }
                },
                Err(e) => {
                    let _ = self.conn.execute_batch("ROLLBACK");
                    if self.was_fenced() && attempt < max_retries {
                        self.catch_up()?;
                        self.reopen_conn()?;
                        continue;
                    }
                    return Err(VfsError::Sqlite(e));
                }
            }
        }
        Err(VfsError::Fenced)
    }

    /// Compact LTX history into a single snapshot file + manifest.json in S3.
    pub fn compact(&self) -> Result<SnapshotManifest, VfsError> {
        let _ = flush_db_and_confirm(&self.state.inner)?;
        self.state.inner.lock().compact(&mut None)
    }

    /// Compact LTX history into a snapshot AND delete superseded LTX/snapshot files outside `retain_txids`.
    ///
    /// Runs chunk building, S3 uploads, manifest CAS, and LTX GC **outside `DbInner`'s Mutex**
    /// (holding the lock only for microsecond metadata snapshot & PageIndex pointer swap) so
    /// concurrent SQLite readers and writers NEVER stall during compaction!
    pub fn compact_and_gc(&self) -> Result<CompactGcReport, VfsError> {
        let _ = flush_db_and_confirm(&self.state.inner)?;
        Self::compact_without_lock(&self.state.inner)
    }

    /// What [`Self::compact_and_gc`] does once everything staged is uploaded.
    fn compact_without_lock(inner: &Arc<Mutex<DbInner>>) -> Result<CompactGcReport, VfsError> {
        let snap = {
            let g = inner.lock();
            let has_gc_mutant = g.mutant_hooks.gc_deletes_uncompacted_ltx
                || g.mutant_hooks.gc_deletes_live_unchanged_chunk
                || g.mutant_hooks.disable_branch_pin_protection
                || g.mutant_hooks.disable_manifest_cas;
            if has_gc_mutant || g.current_txid == 0 || g.commit_pages == 0 {
                None
            } else {
                Some((
                    Arc::clone(&g.s3),
                    g.s3_bucket.clone(),
                    g.prefix_slash(),
                    g.page_size,
                    g.commit_pages,
                    g.current_txid,
                    g.retain_txids,
                    g.retain_duration_secs,
                    g.snapshot_chunk_pages,
                    g.encryption_key.clone(),
                    g.page_index.clone(),
                    g.object_tags.clone(),
                    g.disk_cache.clone(),
                    Arc::downgrade(inner),
                    g.hotlist_enabled,
                    g.manifest_hot_ranges.clone(),
                    g.structural_pages.clone(),
                    if g.hotlist_enabled {
                        g.cache.hottest_pages(DEFAULT_HOTLIST_MAX_PAGES)
                    } else {
                        Vec::new()
                    },
                    g.from_env.rollup,
                ))
            }
        };
        if let Some((
            s3,
            s3_bucket,
            prefix_slash,
            page_size,
            commit_pages,
            txid,
            retain_txids,
            retain_duration_secs,
            chunk_pages,
            encryption_key,
            index_snap,
            object_tags_snap,
            disk_cache,
            db_weak,
            hotlist_enabled,
            prev_hot_ranges,
            prev_structural_pages,
            live_hot_pages,
            rollup,
        )) = snap
        {
            compact_and_gc_detached(
                s3,
                &s3_bucket,
                &prefix_slash,
                page_size,
                commit_pages,
                txid,
                retain_txids,
                retain_duration_secs,
                chunk_pages,
                encryption_key.as_ref(),
                &index_snap,
                &object_tags_snap,
                disk_cache.as_ref(),
                Some(&db_weak),
                &AtomicBool::new(false),
                hotlist_enabled,
                &prev_hot_ranges,
                &prev_structural_pages,
                &live_hot_pages,
                rollup,
            )
        } else {
            inner.lock().compact_and_gc()
        }
    }

    /// Enable or disable persisting `hot_page_ranges` metadata into `manifest.json` (default `true`,
    /// or controlled via `LITEBUCKET_HOTLIST=0` / `?hotlist=0`).
    pub fn set_hotlist_enabled(&self, enabled: bool) {
        self.state.inner.lock().hotlist_enabled = enabled;
    }

    /// Persist the database's current structural B-tree + live hot L1 working set into
    /// `manifest.json` (`hot_page_ranges`) via monotonic CAS without rewriting snapshot chunks.
    pub fn update_hotlist(&self) -> Result<usize, VfsError> {
        update_manifest_hotlist_unlocked(&self.state.inner)
    }
}

impl Drop for S3SqliteDb {
    fn drop(&mut self) {
        if !self.state.made_in.is_this_process() {
            return;
        }
        let says = SaysWhatWaits::of(std::slice::from_ref(&self.state.inner));
        let _ = drain_all_staged_unlocked(&self.state.inner, false);
        drop(says);
        release_write_lease_unlocked(&self.state.inner);
        registry().write().remove(&self.reg_key);
    }
}

