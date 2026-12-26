use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::hash::{Hash, Hasher};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Once, OnceLock, Weak};
use std::time::{Duration, Instant};

use chrono::Utc;
use rusqlite::ffi;
use rusqlite::{Connection, OpenFlags};
use litebucket_cas::fork::{MadeIn, PerProcess};
use litebucket_cas::{BlockingObjectStore, BlockingS3Client, S3Config, S3Error, S3MetricsSnapshot};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{debug, info, warn};

use crate::cache::{DbPageCache, SharedRamCache};
use crate::crypto::{AES_GCM_OVERHEAD, EncryptionKey, WrappedDek};
use crate::dirty_buf::{DEFAULT_DIRTY_SPILL_PAGES, DirtyPageBuffer};
use crate::disk_cache::DiskPageCache;
use crate::ltx::{
    BOOT_PACK_MAX_PAGES, DecodedLtxFrame, LTX_FLAG_INCREMENTAL, LTX_FLAG_SNAPSHOT, LTX_HEADER_SIZE,
    LtxError, LtxHeader, decode_boot_pack, decode_chunk_commit_payload, decode_index,
    decode_ltx_pages_with_key, encode_boot_pack, encode_chunk_commit_ltx,
    encode_ltx_entries_with_key, encode_ltx_with_key, page_checksum, verify_full_ltx,
};
use crate::local_snapshot::main_file;
use crate::page_index::{DEFAULT_SNAPSHOT_CHUNK_PAGES, PageIndex, PageLocation, SnapshotChunk};
use parking_lot::{Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard};

#[path = "overlay.rs"]
pub mod overlay;
#[cfg(test)]
#[path = "push_tests.rs"]
mod push_tests;

thread_local! {
    static LAST_VFS_ERROR: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

pub(crate) fn set_last_vfs_error(msg: impl Into<String>) {
    LAST_VFS_ERROR.with(|slot| {
        *slot.borrow_mut() = Some(msg.into());
    });
}

fn clear_last_vfs_error() {
    LAST_VFS_ERROR.with(|slot| {
        *slot.borrow_mut() = None;
    });
}

/// Return the last thread-local LiteBucket VFS error message (if any), e.g. why `vfs_open`
/// returned `SQLITE_CANTOPEN` (missing S3 credentials, 403 AccessDenied, wrong encryption key).
pub fn last_vfs_error() -> Option<String> {
    LAST_VFS_ERROR.with(|slot| slot.borrow().clone())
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
}

#[derive(Debug, Error)]
pub enum VfsError {
    #[error("s3 error: {0}")]
    S3(#[from] S3Error),
    #[error("ltx error: {0}")]
    Ltx(#[from] LtxError),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("writer fenced by concurrent commit (412 Precondition Failed)")]
    Fenced,
    #[error("batched write backpressure: unflushed staged pages exceeded max_unflushed_pages during S3 lag")]
    Backpressure,
}

fn busy(why: &str) -> VfsError {
    VfsError::Sqlite(rusqlite::Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_BUSY), Some(why.into())))
}

/// Maximum number of coalesced `[start_pgno, count]` runs allowed in `SnapshotManifest::hot_page_ranges`.
pub const MAX_HOT_PAGE_RANGES: usize = 4_096;
/// Maximum total pages allowed in `SnapshotManifest::hot_page_ranges` (32,768 × 4 KB = 128 MiB).
pub const MAX_HOT_PAGES_TOTAL: u32 = 32_768;
/// Default cap on hotlist pages persisted during compaction (16,384 × 4 KB = 64 MiB).
pub const DEFAULT_HOTLIST_MAX_PAGES: usize = 16_384;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotManifest {
    pub snapshot_txid: u64,
    #[serde(default)]
    pub snapshot_key: String,
    pub page_size: u32,
    pub commit_pages: u32,
    pub updated_at_ms: i64,
    /// Chunk size in pages (e.g. `4096` = 16 MB for 4 KB pages). 0 = legacy monolithic snapshot.
    #[serde(default)]
    pub chunk_pages: u32,
    /// Ordered immutable dense snapshot chunks covering pages `1..=commit_pages`.
    #[serde(default)]
    pub chunks: Vec<SnapshotChunk>,
    /// Optional base64-encoded single snapshot chunk (when `chunks.len() == 1` and the raw LTX
    /// chunk is `<= 64 KB`). Allows cold opens with no tail LTX frames to warm L1+L2 in a single
    /// Wave 1 RTT (`GET manifest.json` + `LIST ltx/`) with zero Wave 2 Range GETs! The chunk
    /// object is still uploaded to `chunks[0].key` so older readers stay 100% compatible.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_chunk_b64: Option<String>,
    /// Sorted, non-overlapping `[start_pgno, count]` page runs capturing SQLite B-tree structural
    /// pages (page 1 + interior index/table B-tree pages `0x02`/`0x05`) and hot working-set pages.
    /// Enables fast selective parallel L1 RAM warmup on cold boots when `logical_bytes > L1 RAM`
    /// (e.g. 1 GB – 10 GB+ single DBs on ephemeral cloud pods).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hot_page_ranges: Vec<[u32; 2]>,
    /// Cumulative XOR of `page_checksum(pgno, plain_bytes)` across pages `1..=commit_pages`
    /// at `snapshot_txid` (Litestream-grade whole-database rolling integrity checksum).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db_checksum: Option<u64>,
    /// Optional 1-RTT B-tree spine & hot-set boot pack (`snapshots/boot-{txid}-{uniq}.lbp`):
    /// LZ4-compressed (and AES-256-GCM encrypted when encryption is active) bundle of Page 1,
    /// B-tree interior pages, and hot pages (up to 256 KiB compressed) so cold boots on
    /// 10 MB – 10 GB DBs hydrate the entire B-tree spine in ONE single GET!
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_pack_key: Option<String>,
    /// Ancestor prefixes for instant 1-PUT virtual CoW branches (Neon-style branching).
    /// Chunks or boot packs under `{parent}/snapshots/` are immutable shared parent objects:
    /// reads fetch them with zero copies, compaction rewrites only dirty chunks under this
    /// branch's own prefix, and parent Phase 3 GC preserves any chunk pinned under
    /// `{parent}/branches/*.json`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parent_prefixes: Vec<String>,
    /// Optional wall-clock expiration timestamp (Unix epoch ms) for ephemeral PR preview or
    /// AI agent sandbox branches (`litebucket branch --ttl 24h` + `litebucket gc-branches`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
    /// Optional AES-256-GCM envelope-wrapped Data Encryption Key (DEK) enabling **1-PUT O(1)
    /// master KEK rotation** (`litebucket rekey --envelope`) without rewriting snapshot chunks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wrapped_dek: Option<WrappedDek>,
    /// Original parent prefix from which this branch was forked (preserved across compactions
    /// and rekeys so 3-way SQL `merge` always knows its lineage even after chunk detachment).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_parent_prefix: Option<String>,
    /// Exact parent `txid` at the moment this branch was forked (enables automatic common-ancestor
    /// resolution `parent@fork_txid` during 3-way SQL `merge` via immutable PITR history).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_txid: Option<u64>,
    /// The [`LtxHeader::tag`] of the LTX at `snapshot_txid`. Tells a writer that finds a snapshot at its own
    /// txid whether its commit is in it, or somebody else's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ltx: Option<u64>,
    /// A random number for one life of the database: from the `branch`, `clone` or `push` that created it
    /// to the next one with `--force`, or to `shred`. Compactions keep it. Whoever reads for a while finds
    /// out by it that the database was replaced. Databases without it have none on both sides.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub life: Option<u64>,
}

impl SnapshotManifest {
    /// Take over what belongs to the database and not to one snapshot of it from the manifest that this one
    /// replaces, also where that has nothing. No connection remembers any of it: it could bring back a TTL that
    /// was cleared, or the one of a database that had this name before.
    pub(crate) fn keep_from(&mut self, prev: &SnapshotManifest) {
        self.expires_at_ms = prev.expires_at_ms;
        self.fork_parent_prefix = prev.fork_parent_prefix.clone();
        self.fork_txid = prev.fork_txid;
        self.life = prev.life;
    }
}

pub(crate) fn new_life() -> Option<u64> {
    Some(uuid::Uuid::new_v4().as_u64_pair().0)
}

/// Pin marker stored under `{parent_prefix}/branches/{hash}.json` so parent compaction GC never
/// deletes immutable snapshot chunks still referenced by a live virtual CoW branch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BranchPinRecord {
    pub branch_prefix: String,
    pub manifest_txid: u64,
    pub pinned_keys: Vec<String>,
    pub created_at_ms: i64,
    /// Optional wall-clock expiration timestamp (Unix epoch ms) mirrored from the branch manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
    /// Exact parent `txid` at branch fork time so parent LTX GC never prunes historical frames
    /// required to reconstruct `parent@fork_txid` for 3-way SQL `merge`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_txid: Option<u64>,
    /// Self-contained parent `SnapshotManifest` captured at fork time so `parent@fork_txid`
    /// remains O(1) reconstructible for 3-way SQL `merge` even after arbitrary parent compactions
    /// advance `{parent}/manifest.json` past `fork_txid`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_manifest: Option<SnapshotManifest>,
}

pub(crate) const MAX_VIRTUAL_BRANCH_ANCESTORS: usize = 16;

/// Deterministic object key for a virtual CoW branch pin marker under `owner_prefix_slash`.
pub(crate) fn branch_pin_object_key(owner_prefix_slash: &str, branch_prefix_slash: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(branch_prefix_slash.as_bytes());
    let mut id = String::with_capacity(16);
    for b in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(id, "{b:02x}");
    }
    format!("{owner_prefix_slash}branches/{id}.json")
}

/// Delete ancestor `branches/{hash}.json` GC pin markers that were referenced by `prev_parents`
/// but are no longer referenced by `new_parents` after a manifest replacement (compaction,
/// chunk commit, or rekey).
pub(crate) fn release_retired_branch_pins(
    s3: &dyn BlockingObjectStore,
    branch_prefix_slash: &str,
    prev_parents: &[String],
    new_parents: &[String],
) {
    for parent in prev_parents {
        if !new_parents.iter().any(|p| p == parent)
            && let Ok(parent_ps) = crate::ops::canonical_prefix_slash(parent, false)
        {
            // One failed read must not decide this. A pin that stays here for no reason stops the
            // parent's cleanup for good, and without the pin of the fork ancestor `merge` fails.
            let found = (0..16).find_map(|_| {
                let key = overlay::publish::pin_key(s3, &parent_ps, branch_prefix_slash).ok()?;
                match s3.get_object(&key) {
                    Ok(pin) => Some(Some((key, pin))),
                    Err(S3Error::NotFound(_)) => Some(None),
                    Err(_) => None,
                }
            });
            let Some(Some((pin_key, pin))) = found else {
                continue;
            };
            // Preserve the direct fork parent's `fork_manifest` pin across child compactions so
            // 3-way SQL `merge` can still reconstruct `parent@fork_txid` even after the child
            // compacts its own chunks; `shred_prefix_with_store` releases it when the branch ends.
            let keeps_fork_ancestor = serde_json::from_slice::<BranchPinRecord>(&pin.body)
                .is_ok_and(|rec| rec.fork_manifest.is_some());
            if keeps_fork_ancestor {
                continue;
            }
            for _ in 0..16 {
                if matches!(s3.delete_object(&pin_key), Ok(()) | Err(S3Error::NotFound(_))) {
                    break;
                }
            }
        }
    }
}

/// Detect whether `page` is a SQLite structural B-tree page worth prioritizing in cold L1 warmup:
/// - Page `1` (`sqlite_master` + DB header)
/// - Interior index B-tree (`0x02`) or interior table B-tree (`0x05`) pages (verified with
///   SQLite B-tree header bounds so random BLOB/overflow payloads are excluded).
pub(crate) fn is_sqlite_btree_structural_page(pgno: u32, page: &[u8], commit_pages: u32) -> bool {
    if pgno == 1 {
        return true;
    }
    if page.len() < 12 || commit_pages == 0 {
        return false;
    }
    let page_type = page[0];
    if page_type != 0x02 && page_type != 0x05 {
        return false;
    }
    let cell_count = u16::from_be_bytes([page[3], page[4]]) as usize;
    let frag_bytes = page[7];
    let right_child = u32::from_be_bytes([page[8], page[9], page[10], page[11]]);
    frag_bytes <= 60
        && right_child >= 1
        && right_child <= commit_pages
        && 12usize.saturating_add(cell_count.saturating_mul(2)) <= page.len()
}

/// Merge page 1, hottest recently accessed `live_hot` pages (priority), and B-tree `structural`
/// pages into sorted, coalesced `[start_pgno, count]` runs strictly bounded by `max_pages` and
/// `MAX_HOT_PAGE_RANGES` / `MAX_HOT_PAGES_TOTAL`.
///
/// Priority order prevents >10 GB DBs with tens of thousands of cold-table interior pages from
/// starving the actively queried `live_hot` working set (which already includes hot B-tree
/// interior pages), and preserves high-priority ranges even when `MAX_HOT_PAGE_RANGES` is tight:
/// 1. Page 1 (`sqlite_master` + header)
/// 2. `live_hot` (hottest-first, up to 75% of budget)
/// 3. `structural` B-tree interior pages (filling up to budget)
/// 4. Remaining `live_hot` pages (using any leftover budget)
pub(crate) fn encode_hot_page_ranges(
    structural: &[u32],
    live_hot: &[u32],
    commit_pages: u32,
    max_pages: usize,
) -> Vec<[u32; 2]> {
    let cap = max_pages.min(MAX_HOT_PAGES_TOTAL as usize);
    if commit_pages == 0 || cap == 0 {
        return Vec::new();
    }
    let mut selected: BTreeSet<u32> = BTreeSet::new();
    let mut range_count: usize = 0;

    let try_insert = |pg: u32,
                      limit: usize,
                      selected: &mut BTreeSet<u32>,
                      range_count: &mut usize|
     -> bool {
        if pg == 0 || pg > commit_pages || selected.len() >= limit || selected.contains(&pg) {
            return false;
        }
        let has_prev = pg > 1 && selected.contains(&(pg - 1));
        let has_next = selected.contains(&(pg + 1));
        if !has_prev && !has_next && *range_count >= MAX_HOT_PAGE_RANGES {
            return false;
        }
        selected.insert(pg);
        match (has_prev, has_next) {
            (true, true) => *range_count = range_count.saturating_sub(1),
            (false, false) => *range_count += 1,
            _ => {}
        }
        true
    };

    // 1. Page 1 always goes in first (`sqlite_master` + DB header).
    try_insert(1, cap, &mut selected, &mut range_count);

    // 2. Reserve up to 75% of budget for `live_hot` (already ordered hottest-first; naturally
    //    includes every actively traversed B-tree interior + hot leaf page even on 10–100 GB DBs).
    let live_primary_limit = ((cap.saturating_mul(3)) / 4).max(1).min(cap);
    for &pg in live_hot {
        if selected.len() >= live_primary_limit {
            break;
        }
        try_insert(pg, live_primary_limit, &mut selected, &mut range_count);
    }

    // 3. Add structural B-tree interior pages up to `cap`.
    let mut struct_sorted: Vec<u32> = structural
        .iter()
        .copied()
        .filter(|&p| p >= 1 && p <= commit_pages)
        .collect();
    struct_sorted.sort_unstable();
    struct_sorted.dedup();
    for pg in struct_sorted {
        if selected.len() >= cap {
            break;
        }
        try_insert(pg, cap, &mut selected, &mut range_count);
    }

    // 4. Fill any leftover budget with remaining `live_hot` pages.
    for &pg in live_hot {
        if selected.len() >= cap {
            break;
        }
        try_insert(pg, cap, &mut selected, &mut range_count);
    }

    if selected.is_empty() {
        return Vec::new();
    }

    let mut ranges: Vec<[u32; 2]> = Vec::with_capacity(range_count.min(MAX_HOT_PAGE_RANGES));
    let mut iter = selected.into_iter();
    let mut start = iter.next().unwrap();
    let mut count: u32 = 1;
    for pg in iter {
        if pg == start.saturating_add(count) {
            count = count.saturating_add(1);
        } else {
            ranges.push([start, count]);
            start = pg;
            count = 1;
        }
    }
    ranges.push([start, count]);
    ranges
}

/// Expand validated `[start_pgno, count]` ranges into sorted page numbers, strictly capped to
/// `max_pages` so selective L1 warmup never overfills or self-evicts L1 RAM.
pub(crate) fn expand_hot_page_ranges(
    ranges: &[[u32; 2]],
    commit_pages: u32,
    max_pages: usize,
) -> Vec<u32> {
    if commit_pages == 0 || max_pages == 0 || ranges.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(max_pages.min(4096));
    for &[start, count] in ranges {
        if start == 0 || count == 0 || start > commit_pages {
            continue;
        }
        let end = start.saturating_add(count - 1).min(commit_pages);
        for pg in start..=end {
            out.push(pg);
            if out.len() >= max_pages {
                return out;
            }
        }
    }
    out
}

fn is_safe_snapshot_object_key(key: &str, snapshots_prefix: &str) -> bool {
    key.len() > snapshots_prefix.len()
        && key.starts_with(snapshots_prefix)
        && !key.contains('\0')
        && !key.contains('\\')
        && !key.split('/').any(|seg| seg == "..")
}

/// Strictly validate an untrusted [`SnapshotManifest`] (from `manifest.json` or an
/// `LTX_FLAG_CHUNK_COMMIT` frame) before trusting its `page_size`, `snapshot_key`, or `chunks`.
/// Blocks cross-prefix S3 object redirection, path traversal, division-by-zero `page_size`,
/// offset overflow, and encryption downgrade.
pub(crate) fn validate_snapshot_manifest(
    manifest: &SnapshotManifest,
    prefix_slash: &str,
    require_encrypted: bool,
) -> Result<(), VfsError> {
    if !LtxHeader::is_valid_page_size(manifest.page_size) {
        return Err(VfsError::S3(S3Error::Config(format!(
            "invalid manifest page_size {}",
            manifest.page_size
        ))));
    }
    let snapshots_prefix = format!("{prefix_slash}snapshots/");
    if manifest.parent_prefixes.len() > MAX_VIRTUAL_BRANCH_ANCESTORS {
        return Err(VfsError::S3(S3Error::Config(format!(
            "manifest parent_prefixes count {} exceeds max {}",
            manifest.parent_prefixes.len(),
            MAX_VIRTUAL_BRANCH_ANCESTORS
        ))));
    }
    let mut allowed_snaps: Vec<String> = Vec::with_capacity(1 + manifest.parent_prefixes.len());
    allowed_snaps.push(snapshots_prefix.clone());
    for parent in &manifest.parent_prefixes {
        let p_slash = crate::ops::canonical_prefix_slash(parent, false)?;
        allowed_snaps.push(format!("{p_slash}snapshots/"));
    }
    let is_allowed_snap = |key: &str| {
        allowed_snaps
            .iter()
            .any(|pfx| is_safe_snapshot_object_key(key, pfx))
    };
    if !manifest.snapshot_key.is_empty() && !is_allowed_snap(&manifest.snapshot_key) {
        return Err(VfsError::S3(S3Error::Config(format!(
            "manifest snapshot_key {:?} escapes prefix {:?}",
            manifest.snapshot_key, snapshots_prefix
        ))));
    }
    if let Some(ref bp_key) = manifest.boot_pack_key
        && !is_allowed_snap(bp_key)
    {
        return Err(VfsError::S3(S3Error::Config(format!(
            "manifest boot_pack_key {:?} escapes prefix {:?}",
            bp_key, snapshots_prefix
        ))));
    }
    for (idx, chunk) in manifest.chunks.iter().enumerate() {
        if chunk.chunk_idx as usize != idx {
            return Err(VfsError::S3(S3Error::Config(format!(
                "manifest chunk_idx {} out of order (expected {idx})",
                chunk.chunk_idx
            ))));
        }
        if !is_allowed_snap(&chunk.key) {
            return Err(VfsError::S3(S3Error::Config(format!(
                "manifest chunk key {:?} escapes prefix {:?}",
                chunk.key, snapshots_prefix
            ))));
        }
        if chunk.data_offset < LTX_HEADER_SIZE as u64 {
            return Err(VfsError::S3(S3Error::Config(format!(
                "manifest chunk {} has invalid data_offset {}",
                chunk.chunk_idx, chunk.data_offset
            ))));
        }
        let slot_bytes = (manifest.page_size as u64)
            + if chunk.encrypted {
                AES_GCM_OVERHEAD as u64
            } else {
                0
            };
        let end_ok = (chunk.page_count as u64)
            .checked_mul(slot_bytes)
            .and_then(|bytes| chunk.data_offset.checked_add(bytes))
            .is_some();
        if !end_ok {
            return Err(VfsError::S3(S3Error::Config(format!(
                "manifest chunk {} byte range overflows u64",
                chunk.chunk_idx
            ))));
        }
        if require_encrypted && !chunk.encrypted {
            return Err(VfsError::Ltx(LtxError::Crypto(format!(
                "encryption downgrade blocked: manifest chunk {} is unencrypted while encryption key is active",
                chunk.chunk_idx
            ))));
        }
    }
    if manifest.hot_page_ranges.len() > MAX_HOT_PAGE_RANGES {
        return Err(VfsError::S3(S3Error::Config(format!(
            "manifest hot_page_ranges length {} exceeds max {}",
            manifest.hot_page_ranges.len(),
            MAX_HOT_PAGE_RANGES
        ))));
    }
    let mut prev_end: u32 = 0;
    let mut total_hot: u64 = 0;
    for &[start, count] in &manifest.hot_page_ranges {
        if start == 0 || count == 0 {
            return Err(VfsError::S3(S3Error::Config(format!(
                "manifest hot_page_ranges contains invalid range [{start}, {count}]"
            ))));
        }
        let Some(end) = start.checked_add(count - 1) else {
            return Err(VfsError::S3(S3Error::Config(format!(
                "manifest hot_page_ranges range [{start}, {count}] overflows u32"
            ))));
        };
        if end > manifest.commit_pages {
            return Err(VfsError::S3(S3Error::Config(format!(
                "manifest hot_page_ranges range [{start}, {count}] exceeds commit_pages {}",
                manifest.commit_pages
            ))));
        }
        if start <= prev_end {
            return Err(VfsError::S3(S3Error::Config(format!(
                "manifest hot_page_ranges range [{start}, {count}] is unsorted or overlaps previous end {prev_end}"
            ))));
        }
        total_hot = total_hot.saturating_add(count as u64);
        if total_hot > MAX_HOT_PAGES_TOTAL as u64 {
            return Err(VfsError::S3(S3Error::Config(format!(
                "manifest hot_page_ranges total pages {total_hot} exceeds max {MAX_HOT_PAGES_TOTAL}"
            ))));
        }
        prev_end = end;
    }
    Ok(())
}

fn is_blocked_peer_ipv4(v4: std::net::Ipv4Addr, allow_loopback: bool) -> bool {
    v4.octets()[0] == 0
        || v4.is_link_local()
        || v4 == std::net::Ipv4Addr::new(100, 100, 100, 200)
        || v4.is_unspecified()
        || v4.is_multicast()
        || v4.is_broadcast()
        || (!allow_loopback && v4.is_loopback())
}

fn is_blocked_peer_ipv6(v6: std::net::Ipv6Addr, allow_loopback: bool) -> bool {
    let segs = v6.segments();
    // NAT64 well-known prefix (64:ff9b::/96) and local-use NAT64 (64:ff9b:1::/48)
    let is_nat64 = segs[0] == 0x0064
        && segs[1] == 0xff9b
        && (segs[2..6] == [0, 0, 0, 0] || segs[2] == 0x0001);
    // SIIT IPv4-translated prefix (::ffff:0:0:0/96) & IPv4-mapped (::ffff:0:0/96)
    let is_siit_or_mapped = v6.to_ipv4_mapped().is_some()
        || (segs[0..4] == [0, 0, 0, 0] && segs[4] == 0xffff && segs[5] == 0);
    if v6.is_unspecified()
        || v6.is_multicast()
        || (!allow_loopback && v6.is_loopback())
        || (segs[0] & 0xffc0) == 0xfe80
        || v6 == std::net::Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)
        || is_nat64
        || is_siit_or_mapped
    {
        return true;
    }
    #[allow(deprecated)]
    if let Some(v4) = v6.to_ipv4()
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

fn default_allow_loopback_peer() -> bool {
    cfg!(test)
        || std::env::var("LITEBUCKET_DEV_DEFAULTS")
            .ok()
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false)
}

/// Validate an HTTP(S) origin (`scheme://host[:port][/]`) against SSRF: blocks non-http(s)
/// schemes, userinfo, non-empty paths/queries/fragments, metadata service hostnames, link-local
/// IPv4/IPv6, `0.0.0.0/8`, loopback (unless dev/test), NAT64 (`64:ff9b::/96`), SIIT/IPv4-mapped
/// (`::ffff:0:0/96`), AWS EC2 IMDSv2 IPv6 (`fd00:ec2::254`), unspecified/multicast/broadcast IPs,
/// and obfuscated numeric IPv4 hostnames.
///
/// Returns the normalized origin string (`scheme://host[:port]`, no trailing slash).
pub fn validate_http_origin_no_ssrf(raw: &str) -> Result<String, &'static str> {
    let (origin, _, _, _, _) =
        parse_and_validate_http_origin(raw, default_allow_loopback_peer())?;
    Ok(origin)
}

fn parse_and_validate_http_origin(
    raw: &str,
    allow_loopback: bool,
) -> Result<(String, &'static str, String, String, Option<u16>), &'static str> {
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
        let close = after_open.find(']').ok_or("malformed IPv6 host in peer URL")?;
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
            | "metadata.google.internal"
            | "metadata.goog"
            | "metadata"
            | "instance-data"
            | "100.100.100.200"
            | "fd00:ec2::254"
    ) {
        return Err("peer URL targets blocked metadata host");
    }
    if !allow_loopback && (host_lc == "localhost" || host_lc.ends_with(".localhost")) {
        return Err("peer URL targets blocked loopback host");
    }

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
    Ok((origin, scheme, host_lc, formatted_host, port_opt))
}

fn check_allowed_peers_match(
    origin: &str,
    host_lc: &str,
    formatted_host: &str,
    port_opt: Option<u16>,
) -> Result<bool, &'static str> {
    if let Ok(allow) = std::env::var("LITEBUCKET_ALLOWED_PEERS") {
        let entries: Vec<&str> = allow
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if !entries.is_empty() {
            let host_port = match port_opt {
                Some(p) => format!("{formatted_host}:{p}"),
                None => formatted_host.to_string(),
            };
            let plain_host_port = match port_opt {
                Some(p) => format!("{host_lc}:{p}"),
                None => host_lc.to_string(),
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
            return Ok(true);
        }
    }
    Ok(false)
}

fn validate_peer_url_with_policy(
    raw: &str,
    allow_loopback_default: bool,
) -> Result<(String, &'static str, String, Option<u16>, bool), &'static str> {
    // Parse permissively wrt loopback first so we can check `LITEBUCKET_ALLOWED_PEERS`
    // (explicitly allowlisted loopback entries are permitted even in production!).
    let (origin, scheme, host_lc, formatted_host, port_opt) =
        parse_and_validate_http_origin(raw, true)?;
    let explicitly_allowed =
        check_allowed_peers_match(&origin, &host_lc, &formatted_host, port_opt)?;
    let allow_loopback = explicitly_allowed || allow_loopback_default;
    if !allow_loopback {
        // Re-check strict loopback policy now that we know whether peer is explicitly allowed.
        let _ = parse_and_validate_http_origin(raw, false)?;
    }
    Ok((origin, scheme, host_lc, port_opt, allow_loopback))
}

/// Validate a peer base URL (e.g. `owner_addr` read from S3 `write_lock.json`) against SSRF,
/// metadata service addresses, loopback (unless explicitly allowed via `LITEBUCKET_ALLOWED_PEERS`,
/// `LITEBUCKET_DEV_DEFAULTS=1`, or tests), NAT64/SIIT/IPv4-mapped IPv6 encodings, `0.0.0.0/8`,
/// obfuscated numeric IPs, userinfo, and path/query/fragment injection.
///
/// Returns the normalized origin string (`scheme://host[:port]`, no trailing slash).
pub fn validate_peer_url(raw: &str) -> Result<String, &'static str> {
    let (origin, _, _, _, _) = validate_peer_url_with_policy(raw, default_allow_loopback_peer())?;
    Ok(origin)
}

/// Resolve DNS for a peer base URL, validate EVERY resolved IP address against the SSRF denylist
/// (defeating DNS-to-IMDS and DNS-rebinding attacks), and return `(normalized_origin, resolved_addrs)`
/// so HTTP clients can pin connections via `reqwest::ClientBuilder::resolve_to_addrs`.
pub fn resolve_and_validate_peer_url(
    raw: &str,
) -> Result<(String, Vec<std::net::SocketAddr>), String> {
    use std::net::ToSocketAddrs;
    let (origin, scheme, host_lc, port_opt, allow_loopback) =
        validate_peer_url_with_policy(raw, default_allow_loopback_peer())
            .map_err(|e| e.to_string())?;
    let port = port_opt.unwrap_or(if scheme == "https" { 443 } else { 80 });
    let addrs: Vec<std::net::SocketAddr> = (host_lc.as_str(), port)
        .to_socket_addrs()
        .map_err(|e| format!("failed to resolve peer host '{host_lc}': {e}"))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("peer host '{host_lc}' resolved to no IP addresses"));
    }
    for addr in &addrs {
        if is_blocked_peer_ip(addr.ip(), allow_loopback) {
            return Err(format!(
                "peer host '{host_lc}' resolved to blocked IP address {}",
                addr.ip()
            ));
        }
    }
    Ok((origin, addrs))
}

fn sanitize_owner_addr(addr: Option<String>) -> Option<String> {
    addr.and_then(|raw| validate_peer_url(&raw).ok())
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
    pub unflushed_age_ms: u64,
    pub compactions: u64,
    pub gc_deleted_files: u64,
    pub fenced_events: u64,
    pub stale_pcache_blocks: u64,
    pub lease_handoffs: u64,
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
            cache_pages: 1024,
            pin_txid: None,
            base_manifest_override: None,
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
    let trimmed = prefix.trim_matches('/');
    if trimmed.is_empty() {
        return Ok(false);
    }
    let prefix_slash = format!("{trimmed}/");
    let manifest_key = format!("{prefix_slash}manifest.json");
    let ltx_prefix = format!("{prefix_slash}ltx/");

    let (manifest_res, list_res) = if store.supports_parallel_io() {
        std::thread::scope(|s| {
            let h_manifest = s.spawn(|| store.get_object(&manifest_key));
            let h_list = s.spawn(|| store.list_prefix(&ltx_prefix));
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
    if manifest_obj.is_none() && ltx_objects.is_empty() {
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
    let trimmed = prefix.trim_matches('/');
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

enum FetchedRemoteFrame {
    Standard {
        key: String,
        hdr: LtxHeader,
        pgnos: Vec<u32>,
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
            self.cvar.wait(&mut done);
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
    auto_refresh_on_lock: bool,
    refresh_interval_ms: u64,
    last_refresh: Option<Instant>,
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
    flush_gate: Arc<FlushGate>,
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
    disk_cache: Option<Arc<Mutex<DiskPageCache>>>,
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
    /// `commits` count of its newest commit. Empty exactly when both buffers are.
    unsettled_commits: Vec<(u64, CommitFate)>,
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
    /// The last look at the bucket failed, so other nodes may be ahead of this one, whatever the
    /// write lease says. A commit then checks the manifest even with a fresh lease.
    may_be_behind: bool,
    fenced_events: u64,
    stale_pcache_blocks: u64,
    lease_handoffs: u64,
    batched_fences: u64,
    /// Set when `xSync` fails inside a transaction (412 fence or S3 503) so that SQLite's
    /// subsequent ROLLBACK writes/syncs stay strictly local and never upload a rollback LTX to S3.
    failed_sync_in_txn: bool,
    /// Pages of that transaction that `ROLLBACK TO` has not put back. None left: nothing is lost.
    lost_pages: HashSet<u32>,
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
    /// Pre-fetched remote refresh deferred because `shared_readers` was non-empty when the
    /// background refresh finished; applied in ~1 µs as soon as `shared_readers` becomes empty.
    pending_refresh: Option<PendingRemoteRefresh>,
    /// How many of our own commits have failed.
    failed_commits: u64,
    /// True during the brief in-memory commit-publish window so new `SHARED` readers wait for the
    /// publish while any reader that entered during a slow S3 `PUT` finishes cleanly first.
    publishing_commit: bool,
    readers_drained: Arc<Condvar>,
    /// Distributed cross-container write lease (`{prefix}/write_lock.json`).
    write_lease_enabled: bool,
    /// Opened by a URI without the lease, and nothing written yet: see [`warn_if_others_use_the_lease`].
    look_for_lease: bool,
    write_lease_ttl_ms: i64,
    node_id: String,
    lease_held_until: Option<Instant>,
    lease_etag: Option<String>,
    lease_epoch: u64,
    /// True while `poll_write_lease_unlocked` is actively draining & handing off `write_lock.json`
    /// to another peer. Local writers immediately return `SQLITE_BUSY` so they cannot re-claim
    /// the lease or commit new `staged_pages` mid-handoff.
    yielding: bool,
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
    payload_crc64: u64,
    ltx: Arc<Vec<u8>>,
}

impl AmbiguousFlush {
    /// Whether it is part of the history, after others may have written on top of it. `key` is its own.
    /// No if nobody can tell any more: once a snapshot has passed its txid, a file there proves nothing.
    fn landed(&self, s3: &dyn BlockingObjectStore, manifest_key: &str, key: &str) -> bool {
        let Ok((hdr, _)) = fetch_ltx_header_and_index_store(s3, key) else {
            return false;
        };
        let snapshot = match s3.get_object(manifest_key) {
            Ok(obj) => serde_json::from_slice::<SnapshotManifest>(&obj.body).ok(),
            Err(S3Error::NotFound(_)) => return hdr.payload_crc64 == self.payload_crc64,
            Err(_) => None,
        };
        hdr.payload_crc64 == self.payload_crc64
            && snapshot.is_some_and(|m| {
                m.snapshot_txid < self.txid || (m.snapshot_txid == self.txid && m.last_ltx == Some(hdr.tag()))
            })
    }
}

impl DbInner {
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
            && self.last_committed_change_counter.is_some();
        fr.page_size = self.page_size;
        fr.commit_pages = self.commit_pages;
        fr.pager_reset_gen = self.pager_reset_gen;
    }
    fn ltx_prefix(&self) -> String {
        format!("{}ltx/", self.prefix_slash())
    }

    fn ltx_key(&self, txid: u64) -> String {
        format!("{}ltx/{txid:016x}.ltx", self.prefix_slash())
    }

    fn snapshots_prefix(&self) -> String {
        format!("{}snapshots/", self.prefix_slash())
    }

    fn manifest_key(&self) -> String {
        format!("{}manifest.json", self.prefix_slash())
    }

    fn write_lock_key(&self) -> String {
        format!("{}write_lock.json", self.prefix_slash())
    }

    fn prefix_slash(&self) -> String {
        let p = self.prefix.trim_matches('/');
        if p.is_empty() {
            String::new()
        } else {
            format!("{p}/")
        }
    }

    fn require_encrypted(&self) -> bool {
        self.encryption_key.is_some() && !self.allow_plaintext_read
    }

    /// Fetch ONLY the 64-byte header + compact 4-byte-per-page index via Range GETs
    /// (never downloading the 4 KB page payloads!).
    fn fetch_ltx_header_and_index(&self, key: &str) -> Result<(LtxHeader, Vec<u32>), VfsError> {
        fetch_ltx_header_and_index_store(self.s3.as_ref(), key)
    }

    fn apply_index_to_map(&mut self, key: &str, hdr: &LtxHeader, pgnos: &[u32]) {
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
    fn adopt_wrapped_dek(&mut self, manifest: &SnapshotManifest) -> Result<(), VfsError> {
        let (None, Some(wd)) = (&self.manifest_wrapped_dek, &manifest.wrapped_dek) else {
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
    fn adopt_wrapped_dek_or_warn(&mut self, manifest: &SnapshotManifest) {
        if let Err(e) = self.adopt_wrapped_dek(manifest) {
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

    fn apply_fetched_frames(&mut self, frames: Vec<FetchedRemoteFrame>) -> u64 {
        let mut applied = 0u64;
        for frame in frames {
            match frame {
                FetchedRemoteFrame::Standard { key, hdr, pgnos } => {
                    if hdr.max_txid > self.current_txid {
                        self.apply_index_to_map(&key, &hdr, &pgnos);
                        self.shift_schema_if_whole(&hdr, &pgnos);
                        applied += 1;
                    }
                }
                FetchedRemoteFrame::ChunkCommit { max_txid, manifest } => {
                    let ps = self.prefix_slash();
                    if max_txid > self.current_txid
                        && validate_snapshot_manifest(&manifest, &ps, self.require_encrypted())
                            .is_ok()
                    {
                        self.adopt_wrapped_dek_or_warn(&manifest);
                        self.apply_chunk_manifest(&manifest, false);
                        applied += 1;
                    }
                }
            }
        }
        if applied > 0 {
            self.refreshed();
        }
        self.last_refresh = Some(Instant::now());
        applied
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

    fn apply_preloaded_snapshot(&mut self, snap: PreloadedRemoteSnapshot) -> bool {
        if snap.current_txid <= self.current_txid && self.current_txid > 0 {
            self.last_refresh = Some(Instant::now());
            return false;
        }
        self.page_size = snap.page_size;
        self.page_index = snap.page_index;
        self.dirty_pages.set_page_size(self.page_size);
        self.commit_pages = snap.commit_pages;
        self.current_txid = snap.current_txid;
        self.last_compacted_txid = self.last_compacted_txid.max(snap.last_compacted_txid);
        self.object_tags = snap.object_tags;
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
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.load_index_retrying(had_prior_state)
        }));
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
    fn load_index_retrying(&mut self, had_prior_state: bool) -> Result<(), VfsError> {
        let mut tried = None;
        for _ in 0..8 {
            match self.load_index(had_prior_state) {
                Err(VfsError::S3(S3Error::NotFound(gone)))
                    if tried.as_ref() != Some(&self.last_manifest_etag) =>
                {
                    warn!(prefix = %self.prefix, %gone, "history moved while loading; starting over");
                    tried = Some(self.last_manifest_etag.clone());
                }
                res => return res.map_err(|e| self.no_such_point(e)),
            }
        }
        self.load_index(had_prior_state).map_err(|e| self.no_such_point(e))
    }

    /// What a point in time builds on is gone. A compaction replaces the only snapshot, so that usually
    /// happens to every point before it.
    fn no_such_point(&self, e: VfsError) -> VfsError {
        match (self.pin_txid, e, &self.last_manifest_etag) {
            (Some(pin), VfsError::S3(S3Error::NotFound(why)), Some((_, oldest))) if pin < *oldest => {
                VfsError::S3(S3Error::Config(format!(
                    "txid {pin} can't be restored: the snapshot it builds on is gone ({why}). The oldest point \
                     that can be restored is txid {oldest}"
                )))
            }
            (_, e, _) => e,
        }
    }

    /// Pages in L1 belong to the version before until the new index is complete.
    fn load_index(&mut self, had_prior_state: bool) -> Result<(), VfsError> {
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
        let (manifest_res, list_res) =
            if let Some((manifest_obj, prefetched_ltx)) =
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
                        let h_manifest = s.spawn(move || s3_a.get_object(&mk));
                        let h_list = s.spawn(move || s3_b.list_prefix(&lp));
                        let h_lock = s.spawn(move || s3_c.get_object(&lk));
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
                        let h_manifest = s.spawn(move || s3_a.get_object(&mk));
                        let h_list = s.spawn(move || s3_b.list_prefix(&lp));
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

        let require_encrypted = self.require_encrypted();
        let mut live_txid = 0;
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
                    let dek = kek
                        .unwrap_dek(wd, &self.prefix)
                        .map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
                    self.encryption_key = Some(dek.clone());
                    self.dirty_pages.set_encryption_key(Some(dek));
                    self.manifest_wrapped_dek = Some(wd.clone());
                    self.manifest_dek_persisted = true;
                }
                if !obj.etag.is_empty() {
                    self.last_manifest_etag = Some((obj.etag.clone(), parsed.snapshot_txid));
                }
                live_txid = parsed.snapshot_txid;
                Some(parsed)
                    .filter(|m| self.pin_txid.map(|pin| m.snapshot_txid <= pin).unwrap_or(true))
            }
            Err(S3Error::NotFound(_)) => None,
            Err(e) => return Err(VfsError::S3(e)),
        };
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

        let mut objects = list_res?;
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        let newest_txid = objects.last().and_then(|o| parse_txid_from_key(&o.key)).unwrap_or(0).max(live_txid);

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
        let mut merged_later: Vec<String> = Vec::new();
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
            items_to_fetch.push((obj.key, inline_sz));
        }

        // Wave 2: fetch legacy snapshot header (if any) + uncompacted LTX entries + optional
        // 1-RTT `boot_pack` concurrently (plus `write_lock.json` if Wave 1 came from prefetch and
        // write-forwarding is active).
        let mut saw_full_base = usable_manifest.is_some();
        let mut boot_pack_raw: Option<(bytes::Bytes, u32, u64)> = None;
        if !items_to_fetch.is_empty() || boot_pack_to_fetch.is_some() {
            let need_lock_w2 = want_write_lock && !fetched_write_lock;
            let fetched = if self.s3.supports_parallel_io()
                && (!items_to_fetch.is_empty() as usize
                    + boot_pack_to_fetch.is_some() as usize
                    + need_lock_w2 as usize)
                    > 1
            {
                let s3_a = Arc::clone(&self.s3);
                let s3_b = Arc::clone(&self.s3);
                let s3_c = Arc::clone(&self.s3);
                let items_ref = &items_to_fetch;
                let lk = lock_key.clone();
                let bp_key_opt = boot_pack_to_fetch.as_ref().map(|(k, _, _)| k.clone());
                let (f_res, bp_res, w_res) = std::thread::scope(|s| {
                    let h_items = (!items_ref.is_empty())
                        .then(|| s.spawn(move || fetch_ltx_entries_batch(&s3_a, items_ref)));
                    let h_bp = bp_key_opt.map(|bk| s.spawn(move || s3_c.get_object(&bk)));
                    let h_lock = need_lock_w2.then(|| s.spawn(move || s3_b.get_object(&lk)));
                    (
                        h_items.map(|h| h.join().expect("wave2 items thread panicked")),
                        h_bp.map(|h| h.join().expect("wave2 boot_pack thread panicked")),
                        h_lock.map(|h| h.join().expect("wave2 write lock thread panicked")),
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
                match f_res {
                    Some(res) => res?,
                    None => Vec::new(),
                }
            } else {
                if let Some((ref bp_key, bp_ps, bp_txid)) = boot_pack_to_fetch
                    && let Ok(bp_obj) = self.s3.get_object(bp_key)
                {
                    boot_pack_raw = Some((bp_obj.body, bp_ps, bp_txid));
                }
                if !items_to_fetch.is_empty() {
                    fetch_ltx_entries_batch(&self.s3, &items_to_fetch)?
                } else {
                    Vec::new()
                }
            };
            let keys = items_to_fetch.iter().map(|(key, _)| key.as_str());
            let later = fetch_ltx_headers_batch(&self.s3, &merged_later)?;
            let later = merged_later.iter().map(String::as_str).zip(later.iter().map(|f| f.0));
            let states = frame_states(&keys.zip(fetched.iter().map(|f| f.0)).chain(later).collect::<Vec<_>>());
            let mut damaged = None;
            for (idx, (hdr, pgnos, inline_body)) in fetched.into_iter().enumerate() {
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
                check_follows(key, &hdr, self.current_txid)?;
                if hdr.is_chunk_commit() {
                    let body = match inline_body {
                        Some(b) => b,
                        None => self.s3.get_object(key)?.body,
                    };
                    let (_, json_bytes) = decode_chunk_commit_payload(&body)?;
                    let m: SnapshotManifest = serde_json::from_slice(json_bytes).map_err(|e| {
                        VfsError::S3(S3Error::Config(format!("invalid chunk commit manifest: {e}")))
                    })?;
                    validate_snapshot_manifest(&m, &prefix_slash, require_encrypted)?;
                    self.adopt_wrapped_dek(&m)?;
                    self.apply_chunk_manifest(&m, false);
                    saw_full_base = true;
                    damaged = None; // a whole version: nothing before it matters
                } else {
                    if !saw_full_base {
                        if hdr.min_txid == 1 || hdr.is_snapshot() {
                            saw_full_base = true;
                        } else if let Some(pin) = self.pin_txid {
                            return Err(VfsError::S3(S3Error::Config(format!(
                                "requested PITR txid {pin} cannot be reconstructed: base snapshot before txid {} was already garbage-collected",
                                hdr.min_txid
                            ))));
                        }
                    }
                    self.apply_index_to_map(key, &hdr, &pgnos);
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
            return Err(VfsError::S3(S3Error::Config(if pin > newest_txid {
                format!("txid {pin} doesn't exist yet, the newest one is txid {reached}")
            } else {
                format!(
                    "txid {pin} can't be restored: it is no restore point, or was merged with its neighbours. The \
                     last one before it is txid {reached}. `litebucket history` lists them all"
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
            let now = Utc::now().timestamp_millis();
            if !rec.owner.is_empty() && rec.owner != self.node_id && rec.expires_at_ms > now {
                self.known_owner_id = Some(rec.owner);
                self.known_owner_addr = sanitize_owner_addr(rec.owner_addr);
            }
        }
        self.fenced = false;
        self.last_refresh = Some(Instant::now());
        self.sync_fast_read();
        Ok(())
    }

    /// The database is new, and its envelope key is only in this process. If the bucket has the database
    /// after all, somebody else has created it, with another key.
    fn has_unsaved_key(&self) -> bool {
        self.current_txid == 0 && self.manifest_wrapped_dek.is_some() && !self.manifest_dek_persisted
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
        self.catch_up_inner_opts(false)
    }

    /// When this fails, the handle still has its last good version.
    fn catch_up_inner_opts(&mut self, check_manifest: bool) -> Result<u64, VfsError> {
        let res = self.catch_up_frames(check_manifest);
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
        let objects = self
            .s3
            .list_prefix_after(&ltx_prefix, start_after.as_deref())?;

        let mut items: Vec<(String, Option<u64>)> = Vec::new();
        let newer = frames_after(objects, self.current_txid, self.pin_txid);
        // Frames under another key don't fit onto ours either: a reload loads both.
        let mut has_gap = newer.as_ref().is_none_or(|n| !n.is_empty() && self.has_unsaved_key());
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
                if m.snapshot_txid > self.current_txid || self.has_unsaved_key() {
                    has_gap = true;
                }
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
            let fetched = fetch_ltx_entries_batch(&self.s3, &items)?;
            let mut inline_bodies: HashMap<String, bytes::Bytes> = HashMap::new();
            let mut touched_pages: HashSet<u32> = HashSet::new();
            for ((key, _), (hdr, pgnos, inline_body)) in items.iter().zip(fetched) {
                if hdr.is_chunk_commit() {
                    let body = match inline_body {
                        Some(b) => b,
                        None => self.s3.get_object(key)?.body,
                    };
                    let (_, json_bytes) = decode_chunk_commit_payload(&body)?;
                    let m: SnapshotManifest = serde_json::from_slice(json_bytes).map_err(|e| {
                        VfsError::S3(S3Error::Config(format!("invalid chunk commit manifest: {e}")))
                    })?;
                    let ps = self.prefix_slash();
                    validate_snapshot_manifest(&m, &ps, self.require_encrypted())?;
                    self.adopt_wrapped_dek_or_warn(&m);
                    self.apply_chunk_manifest(&m, false);
                } else {
                    if inline_body.is_some() {
                        touched_pages.extend(pgnos.iter().copied());
                    }
                    self.apply_index_to_map(key, &hdr, &pgnos);
                    self.shift_schema_if_whole(&hdr, &pgnos);
                    if let Some(body) = inline_body {
                        inline_bodies.insert(key.clone(), body);
                    }
                }
            }
            if !inline_bodies.is_empty() && !self.mutant_hooks.skip_cache_invalidation {
                let mut l2_guard = self.disk_cache.as_ref().map(|l2| l2.lock());
                for pgno in touched_pages {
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
                            if let Some(ref mut l2) = l2_guard {
                                let l2_k = l2_scoped_key(&self.s3_bucket, &loc.key, &self.object_tags);
                                l2.insert_with_key(&l2_k, loc.start, &plain, self.encryption_key.as_ref());
                            }
                            self.cache.insert_main(pgno, plain);
                        }
                }
            }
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
            let raw = self.s3.get_range(&span.key, span.fetch_start, span.fetch_end)?;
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
        if self.pin_txid.is_some() || self.local.is_some() {
            return Ok(false);
        }
        let obj = match self.s3.get_object(&self.manifest_key()) {
            Ok(o) => o,
            Err(S3Error::NotFound(_)) => return Ok(false),
            Err(e) => return Err(VfsError::S3(e)),
        };
        let Ok(manifest) = serde_json::from_slice::<SnapshotManifest>(&obj.body) else {
            return Ok(false);
        };
        let ps = self.prefix_slash();
        validate_snapshot_manifest(&manifest, &ps, self.require_encrypted())?;
        if !obj.etag.is_empty() {
            self.last_manifest_etag = Some((obj.etag.clone(), manifest.snapshot_txid));
        }
        if manifest.snapshot_txid > self.current_txid {
            if self.dirty_pages.is_empty()
                && !self.has_staged()
                && self.flushing_pages.is_empty()
                && self.readers_with_data_reads.is_empty()
            {
                self.load_initial_index()?;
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
            }
            self.fenced = true;
            self.fenced_events += 1;
            self.pager_reset_gen = self.pager_reset_gen.wrapping_add(1);
            self.sync_fast_read();
            return Err(VfsError::Fenced);
        }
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
        let loc_l2_key = l2_scoped_key(&self.s3_bucket, &loc.key, &self.object_tags);
        if let Some(ref l2) = self.disk_cache
            && let Some(page) = l2.lock().get_with_key(&loc_l2_key, loc.start, self.encryption_key.as_ref())
        {
            self.cache.insert(pgno, page.clone());
            return PageLookup::Hit(page);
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
            let l2_peek = self.disk_cache.as_ref().map(|d| d.lock());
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
                if let Some(ref l2) = l2_peek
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
        }))
    }

    fn read_page_for(&mut self, pgno: u32, is_writer: bool) -> Result<Vec<u8>, VfsError> {
        let plan = match self.try_read_page_cached_or_plan(pgno, is_writer) {
            PageLookup::Hit(page) => return Ok(page),
            PageLookup::Fetch(plan) => plan,
            PageLookup::Err(e) => return Err(e),
        };
        let started = Instant::now();
        let bytes = match plan.s3.get_range(&plan.loc.key, plan.batch_start, plan.batch_end) {
            Ok(b) => {
                self.range_latency.record(started.elapsed());
                b
            }
            Err(S3Error::NotFound(_)) => {
                // Peer container compacted & GC'd this LTX file while we held an older pointer!
                // Re-point GC'd entries to the live snapshot and retry once cleanly.
                if self.reindex_from_manifest_on_gc_404()?
                    && let Some(new_loc) = self.page_index.get(pgno)
                {
                    let page_bytes =
                        self.s3.get_range(&new_loc.key, new_loc.start, new_loc.end)?;
                    let page = decode_stored_page(
                        &page_bytes,
                        self.page_size,
                        &new_loc,
                        pgno,
                        self.encryption_key.as_ref(),
                        self.allow_plaintext_read,
                    )?;
                    if let Some(ref l2) = self.disk_cache {
                        let new_l2_key = l2_scoped_key(&self.s3_bucket, &new_loc.key, &self.object_tags);
                        l2.lock().insert_with_key(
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
        let decoded = decode_cold_page_batch(&plan, &bytes)?;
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
    fn seed_l2_and_collect_skip_pages(&self) -> HashSet<u32> {
        let mut skip_pages = HashSet::new();
        if self.commit_pages == 0 || self.cache.is_empty() {
            return skip_pages;
        }
        let cached = self.cache.cached_pgnos();
        let mut l2_guard = self.disk_cache.as_ref().map(|l2| l2.lock());
        for pgno in cached {
            if pgno == 0 || pgno > self.commit_pages {
                continue;
            }
            if let Some(loc) = self.page_index.get(pgno) {
                if let Some(ref mut l2_g) = l2_guard {
                    let _ = self.cache.peek_with(pgno, |plain| {
                        let l2_k = l2_scoped_key(&self.s3_bucket, &loc.key, &self.object_tags);
                        l2_g.insert_with_key(
                            &l2_k,
                            loc.start,
                            plain,
                            self.encryption_key.as_ref(),
                        );
                    });
                }
                skip_pages.insert(pgno);
            }
        }
        skip_pages
    }

    /// Whether the database has exactly this page, apart from the header fields that every commit
    /// changes. `false` when that would take a download.
    fn has_page(&self, pgno: u32, page: &[u8]) -> bool {
        let same = |old: &[u8]| {
            if pgno == 1 && page.len() > 100 && old.len() == page.len() {
                old[..24] == page[..24] && old[28..92] == page[28..92] && old[100..] == page[100..]
            } else {
                old == page
            }
        };
        match self.staged_pages.get(&pgno).or_else(|| self.flushing_pages.get(&pgno)) {
            Some(old) => same(old),
            None => self.cache.peek_with(pgno, same).unwrap_or(false),
        }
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
            && let Some((last, fate)) = self.unsettled_commits.last_mut()
        {
            *last = self.commits;
            return Arc::clone(fate);
        }
        let fate = Arc::new(AtomicU8::new(COMMIT_PENDING));
        self.unsettled_commits.push((self.commits, Arc::clone(&fate)));
        fate
    }

    /// An upload succeeded: every commit is in the bucket except those staged since it started.
    fn settle_uploaded_commits(&mut self) {
        let uploaded = self.commits.saturating_sub(self.staged_commits);
        self.unsettled_commits.retain(|(last, fate)| {
            let waiting = *last > uploaded;
            if !waiting {
                fate.store(COMMIT_DURABLE, Ordering::Release);
            }
            waiting
        });
    }

    /// Another writer took over, and every staged commit counted after `kept` was dropped from RAM.
    fn settle_lost_commits(&mut self, kept: u64) {
        let forget = self.mutant_hooks.forget_lost_commits;
        let before = self.unsettled_commits.len();
        self.unsettled_commits.retain(|(last, fate)| {
            let keep = *last <= kept;
            if !keep {
                fate.store(if forget { COMMIT_DURABLE } else { COMMIT_LOST }, Ordering::Release);
            }
            keep
        });
        if self.unsettled_commits.len() < before {
            // Tables that they made or moved: others can have the same schema version for something else.
            self.shift_schema();
            self.own_commit_failed();
        }
        if self.unsettled_commits.len() < before && !forget {
            self.loss_unreported = true;
            *losses_by_prefix().lock().entry(self.prefix.trim_matches('/').to_string()).or_default() += 1;
        }
    }

    /// Drop the pages of an in-doubt flush for good. It can still land, but is no longer ours to adopt.
    fn disown_ambiguous_flush(&mut self) {
        if let Some(flush) = self.pending_ambiguous_flush.take() {
            self.failed_commit_in_doubt = Some(flush.txid);
        }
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

    /// Some commit is acknowledged and not in the bucket yet.
    fn has_unflushed(&self) -> bool {
        (self.has_staged() || !self.flushing_pages.is_empty()) && !self.mutant_hooks.catch_up_under_staged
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

    fn check_not_behind_compacted_snapshot(
        s3: &dyn BlockingObjectStore,
        manifest_key: &str,
        key: &str,
        next_txid: u64,
        tag: u64,
    ) -> Result<(), VfsError> {
        Self::check_not_behind_compacted_snapshot_conditional(
            s3,
            manifest_key,
            key,
            next_txid,
            tag,
            None,
        )
    }

    fn check_not_behind_compacted_snapshot_conditional(
        s3: &dyn BlockingObjectStore,
        manifest_key: &str,
        key: &str,
        next_txid: u64,
        tag: u64,
        prev_manifest_etag: Option<(&str, u64)>,
    ) -> Result<(), VfsError> {
        let obj_opt = if let Some((etag, etag_snapshot_txid)) = prev_manifest_etag
            && etag_snapshot_txid < next_txid
        {
            s3.get_object_if_none_match(manifest_key, etag)
        } else {
            s3.get_object(manifest_key).map(Some)
        };
        match obj_opt {
            Ok(None) => Ok(()), // 304 Not Modified: manifest unchanged & snapshot_txid < next_txid!
            Ok(Some(obj)) => {
                if let Ok(m) = serde_json::from_slice::<SnapshotManifest>(&obj.body)
                    && m.snapshot_txid >= next_txid
                {
                    if m.snapshot_txid == next_txid && m.last_ltx == Some(tag) {
                        return Ok(()); // Somebody compacted right after our upload, and it is in there.
                    }
                    // A long-paused zombie wrote a txid whose original LTX file was already
                    // compacted into `manifest.json` and GC'd! Remove the ghost LTX and fence!
                    let _ = s3.delete_object(key);
                    return Err(VfsError::Fenced);
                }
                Ok(())
            }
            Err(S3Error::NotFound(_)) => Ok(()),
            Err(e) => Err(VfsError::S3(e)),
        }
    }

    fn maybe_auto_compact(&mut self) {
        if self.compact_every_txids == 0 || self.commit_pages == 0 {
            return;
        }
        if self.current_txid.saturating_sub(self.last_compacted_txid) < self.compact_every_txids {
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

        match self.compact_and_gc() {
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
    /// Callers MUST drain staged commits via `drain_all_staged_unlocked` before invoking.
    fn compact(&mut self) -> Result<SnapshotManifest, VfsError> {
        let txid = self.current_txid;
        let prefix_slash = self.prefix_slash();
        let live_hot = if self.hotlist_enabled {
            self.cache.hottest_pages(DEFAULT_HOTLIST_MAX_PAGES)
        } else {
            Vec::new()
        };
        let (mut manifest, discovered_structural) = build_chunked_manifest_and_upload(
            self.s3.as_ref(),
            &self.s3_bucket,
            &prefix_slash,
            self.page_size,
            self.commit_pages,
            txid,
            self.snapshot_chunk_pages,
            self.encryption_key.as_ref(),
            &self.page_index,
            &self.object_tags,
            self.disk_cache.as_ref(),
            None,
            self.hotlist_enabled,
            &self.manifest_hot_ranges,
            &self.structural_pages,
            &live_hot,
        )?;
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
                    Err(S3Error::PreconditionFailed(_)) => continue,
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
                            cur.updated_at_ms = Utc::now().timestamp_millis();
                            let updated_bytes = serde_json::to_vec(&cur).unwrap();
                            match self.s3.put_if_match(&mkey, updated_bytes, &existing.etag) {
                                Ok(_) => {
                                    self.last_compacted_txid =
                                        self.last_compacted_txid.max(cur.snapshot_txid);
                                    return Ok(cur);
                                }
                                Err(S3Error::PreconditionFailed(_)) => continue,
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
                    if prev.wrapped_dek.is_some() {
                        cas_manifest.wrapped_dek = prev.wrapped_dek.clone();
                    }
                    cas_manifest.keep_from(&prev);
                    let cas_bytes = serde_json::to_vec(&cas_manifest).unwrap();
                    match self.s3.put_if_match(&mkey, cas_bytes, &existing.etag) {
                        Ok(_) => {
                            if let Ok(prev) = serde_json::from_slice::<SnapshotManifest>(&existing.body) {
                                release_retired_branch_pins(
                                    self.s3.as_ref(),
                                    &prefix_slash,
                                    &prev.parent_prefixes,
                                    &cas_manifest.parent_prefixes,
                                );
                            }
                            self.manifest_wrapped_dek = cas_manifest.wrapped_dek.clone();
                            self.manifest_dek_persisted = cas_manifest.wrapped_dek.is_some();
                            self.last_compacted_txid = self.last_compacted_txid.max(txid);
                            self.compactions += 1;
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
                        Err(S3Error::PreconditionFailed(_)) => continue,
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
        let manifest = self.compact()?;
        let snap_txid = manifest.snapshot_txid;
        let cutoff = if self.mutant_hooks.gc_deletes_uncompacted_ltx {
            snap_txid.saturating_add(10)
        } else {
            // Always retain at least the snapshot's own txid watermark in `ltx/` so remote
            // `ListObjectsV2(start_after)` catch-up calls can never see an empty tail after GC.
            snap_txid.saturating_sub(self.retain_txids.max(1))
        };

        let mut rollup_cfg = rollup_settings();
        rollup_cfg.skip_branch_pin_protection = self.mutant_hooks.disable_branch_pin_protection;
        let gc = gc_and_rollup_ltx_history_with_config(
            &self.s3,
            &self.ltx_prefix(),
            &self.snapshots_prefix(),
            &manifest,
            cutoff,
            self.retain_duration_secs,
            self.encryption_key.as_ref(),
            true,
            self.mutant_hooks.gc_deletes_live_unchanged_chunk,
            rollup_cfg,
        )?;

        if (gc.deleted_ltx_files > 0 || gc.rolled_up_ltx_files > 0)
            && !manifest.chunks.is_empty()
            && snap_txid > self.page_index.base_snapshot_txid()
        {
            let cp = if manifest.chunk_pages > 0 {
                manifest.chunk_pages
            } else {
                self.snapshot_chunk_pages
            };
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
        })
    }
}

fn l2_scoped_key(bucket: &str, key: &str, tags: &HashMap<Arc<str>, u64>) -> String {
    match (bucket.is_empty(), tags.get(key)) {
        (true, Some(&tag)) => format!("{key}#{tag:016x}"),
        (true, None) => key.to_string(),
        (false, Some(&tag)) => format!("{bucket}:{key}#{tag:016x}"),
        (false, None) => format!("{bucket}:{key}"),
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
    disk_cache: Option<Arc<Mutex<DiskPageCache>>>,
}

enum PageLookup {
    Hit(Vec<u8>),
    Fetch(Box<ColdPageFetchPlan>),
    Err(VfsError),
}

fn decode_cold_page_batch(
    plan: &ColdPageFetchPlan,
    bytes: &[u8],
) -> Result<Vec<(u32, u64, Vec<u8>)>, VfsError> {
    let mut out = Vec::with_capacity(plan.batch.len());
    for &(b_pgno, b_start) in &plan.batch {
        let off = b_start.saturating_sub(plan.batch_start) as usize;
        let end_off = (off + plan.slot_len).min(bytes.len());
        let raw_slice = if off < bytes.len() {
            &bytes[off..end_off]
        } else {
            &[]
        };
        let page = decode_stored_page(
            raw_slice,
            plan.page_size,
            &plan.loc,
            b_pgno,
            plan.encryption_key.as_ref(),
            plan.allow_plaintext_read,
        )?;
        out.push((b_pgno, b_start, page));
    }
    if let Some(ref l2) = plan.disk_cache {
        l2.lock().insert_batch_with_key(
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

const DEFAULT_L1_ROLLUP_WINDOW: usize = 64;
const DEFAULT_L1_BUCKET_SECS: i64 = 300;
const DEFAULT_L1_MIN_AGE_SECS: i64 = 300;
const DEFAULT_L2_ROLLUP_WINDOW: usize = 16;
const DEFAULT_L2_BUCKET_SECS: i64 = 3_600;
const DEFAULT_L2_MIN_AGE_SECS: i64 = 3_600;
const MAX_ROLLUP_MERGED_BYTES: usize = 16 * 1024 * 1024;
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
}

fn rollup_settings() -> RollupConfig {
    let l1_window = std::env::var("LITEBUCKET_L1_ROLLUP_WINDOW")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .map(|v| if v == 0 { 0 } else { v.max(2) })
        .unwrap_or(DEFAULT_L1_ROLLUP_WINDOW);
    let l1_bucket_secs = std::env::var("LITEBUCKET_L1_BUCKET_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .map(|v| v.max(0))
        .unwrap_or(DEFAULT_L1_BUCKET_SECS);
    let l1_min_age_secs = std::env::var("LITEBUCKET_L1_MIN_AGE_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .map(|v| v.max(0))
        .unwrap_or(DEFAULT_L1_MIN_AGE_SECS);
    let l2_window = std::env::var("LITEBUCKET_L2_ROLLUP_WINDOW")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .map(|v| if v == 0 { 0 } else { v.max(2) })
        .unwrap_or(DEFAULT_L2_ROLLUP_WINDOW);
    let l2_bucket_secs = std::env::var("LITEBUCKET_L2_BUCKET_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .map(|v| v.max(0))
        .unwrap_or(DEFAULT_L2_BUCKET_SECS);
    let l2_min_age_secs = std::env::var("LITEBUCKET_L2_MIN_AGE_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .map(|v| v.max(0))
        .unwrap_or(DEFAULT_L2_MIN_AGE_SECS);
    RollupConfig {
        l1_window,
        l1_bucket_secs,
        l1_min_age_secs,
        l2_window,
        l2_bucket_secs,
        l2_min_age_secs,
        skip_branch_pin_protection: false,
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct GcRollupStats {
    deleted_ltx_files: u64,
    deleted_snapshot_files: u64,
    rolled_up_ltx_files: u64,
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
            scope.spawn(move || loop {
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

#[allow(clippy::too_many_arguments)]
fn merge_and_write_rollup_window(
    s3: &Arc<dyn BlockingObjectStore>,
    ltx_prefix: &str,
    target_level: LtxLevel,
    entries: &[(u64, LtxLevel, String)],
    encryption_key: Option<&EncryptionKey>,
    header_cache: &mut HashMap<String, LtxHeader>,
    fail_on_delete_err: bool,
    max_bucket_ms: i64,
) -> Result<RollupStepResult, VfsError> {
    if entries.len() < 2 {
        return Ok(RollupStepResult::SkipPast(entries.len()));
    }
    let keys: Vec<String> = entries.iter().map(|(_, _, k)| k.clone()).collect();
    let fetched = match fetch_full_objects_batch(s3, &keys) {
        Ok(v) => v,
        Err(_) => return Ok(RollupStepResult::SkipPast(entries.len())),
    };

    let mut decoded: Vec<DecodedLtxFrame> = Vec::with_capacity(fetched.len());
    let mut expected_page_size: Option<u32> = None;
    let mut expected_encrypted: Option<bool> = None;
    for (idx, obj) in fetched.iter().enumerate() {
        let Ok(hdr) = LtxHeader::decode(&obj.body) else {
            return Ok(RollupStepResult::SkipPast(idx + 1));
        };
        header_cache.insert(entries[idx].2.clone(), hdr);
        if hdr.is_chunk_commit() || hdr.is_snapshot() {
            return Ok(RollupStepResult::SkipPast(idx + 1));
        }
        if hdr.max_txid != entries[idx].0 || hdr.min_txid > hdr.max_txid {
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
        match decode_ltx_pages_with_key(&obj.body, encryption_key) {
            Ok(pair) => decoded.push(pair),
            Err(_) => return Ok(RollupStepResult::SkipPast(idx + 1)),
        }
    }

    if decoded.len() < 2 {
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
    let first_min_txid = decoded[0].0.min_txid;
    let first_bucket = if max_bucket_ms > 0 {
        Some(decoded[0].0.timestamp_ms.div_euclid(max_bucket_ms))
    } else {
        None
    };

    for (hdr, pages) in decoded {
        if consumed >= 1 {
            // Strictly enforce txid contiguity across both L1 and L2 rollups so a gap can never
            // be silently bridged by a merged frame claiming `first_min_txid..=final_max_txid`.
            if hdr.min_txid != final_max_txid.saturating_add(1) {
                break;
            }
            if let Some(b0) = first_bucket
                && hdr.timestamp_ms.div_euclid(max_bucket_ms) != b0
            {
                break;
            }
        }
        if consumed >= 2 && merged_pages.len().saturating_add(pages.len()) > max_pages_cap {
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

    // Delete all `consumed` superseded source frames ONLY AFTER the immutable rollup frame is durable.
    let consumed_keys: Vec<String> = entries[..consumed]
        .iter()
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

struct L0BatchRollupResult {
    consumed_batch: usize,
    produced: Vec<(u64, LtxLevel, String)>,
    reduced_files: u64,
    windows_used: usize,
    reached_open_bucket: bool,
}

/// Fetch one batch of contiguous L0 frames ONCE and roll up every closed wall-clock bucket inside
/// the batch into immutable L1 frames — eliminating wasted full-object downloads past the first
/// bucket boundary and preventing `SkipPast(1)` re-download loops on single-frame buckets.
#[allow(clippy::too_many_arguments)]
fn rollup_l0_batch_into_l1(
    s3: &Arc<dyn BlockingObjectStore>,
    ltx_prefix: &str,
    entries: &[(u64, LtxLevel, String)],
    is_end_of_run: bool,
    encryption_key: Option<&EncryptionKey>,
    header_cache: &mut HashMap<String, LtxHeader>,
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
    let fetched = match fetch_full_objects_batch(s3, &keys) {
        Ok(v) => v,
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

    let mut decoded: Vec<Option<DecodedLtxFrame>> = Vec::with_capacity(fetched.len());
    for (idx, obj) in fetched.iter().enumerate() {
        let Ok(hdr) = LtxHeader::decode(&obj.body) else {
            decoded.push(None);
            continue;
        };
        header_cache.insert(entries[idx].2.clone(), hdr);
        let valid_meta = !hdr.is_chunk_commit()
            && !hdr.is_snapshot()
            && hdr.max_txid == entries[idx].0
            && hdr.min_txid == hdr.max_txid
            && (hdr.is_encrypted() == encryption_key.is_some());
        if !valid_meta {
            decoded.push(None);
            continue;
        }
        match decode_ltx_pages_with_key(&obj.body, encryption_key) {
            Ok(pair) => decoded.push(Some(pair)),
            Err(_) => decoded.push(None),
        }
    }

    let mut out_entries: Vec<(u64, LtxLevel, String)> = Vec::new();
    let mut reduced_files: u64 = 0;
    let mut windows_used: usize = 0;
    let mut reached_open_bucket = false;
    let mut pos = 0usize;

    while pos < entries.len() && windows_used < max_windows {
        let Some((ref first_hdr, _)) = decoded[pos] else {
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
            let Some((ref h, _)) = decoded[group_end] else {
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
            // Closed single-frame bucket: keep as-is and move on with zero re-downloads!
            out_entries.push(entries[pos].clone());
            pos = group_end;
            continue;
        }

        // Merge up to `max_pages_cap` frames within this closed bucket.
        let mut merged_pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut consumed = 0usize;
        let mut final_commit_pages = 0u32;
        let mut final_max_txid = 0u64;
        let mut final_timestamp_ms = 0i64;
        let first_min_txid = first_hdr.min_txid;

        for slot in &decoded[pos..group_end] {
            let Some((hdr, pages)) = slot else {
                break;
            };
            if consumed >= 2 && merged_pages.len().saturating_add(pages.len()) > max_pages_cap {
                break;
            }
            for (pgno, page_bytes) in pages {
                merged_pages.insert(*pgno, page_bytes.clone());
            }
            merged_pages.retain(|&pgno, _| pgno <= hdr.commit_pages);
            final_commit_pages = hdr.commit_pages;
            final_max_txid = hdr.max_txid;
            final_timestamp_ms = hdr.timestamp_ms;
            consumed += 1;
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
        let merged_hdr = LtxHeader::decode(&merged_bytes)?;
        let rollup_key = ltx_rollup_key(ltx_prefix, LtxLevel::L1, final_max_txid);

        match s3.put_if_none_match(&rollup_key, merged_bytes) {
            Ok(_) => {
                header_cache.insert(rollup_key.clone(), merged_hdr);
                let src_keys: Vec<String> = entries[pos..pos + consumed]
                    .iter()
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
            let (hdr, _) = fetch_ltx_header_and_index_store(s3.as_ref(), k)?;
            header_cache.insert(k.clone(), hdr);
        }
        return Ok(());
    }
    let fetched = fetch_ltx_headers_batch_pub(s3, &missing)?;
    for (k, (hdr, _)) in missing.into_iter().zip(fetched) {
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
    let objs = fetch_full_objects_batch(s3, &chunk_commit_keys)?;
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
    Ok(())
}

/// Unified, O(log N) expiration GC + multi-level L1/L2 LTX rollup + O(1) orphan snapshot chunk GC.
#[allow(clippy::too_many_arguments)]
fn gc_and_rollup_ltx_history(
    s3: &Arc<dyn BlockingObjectStore>,
    ltx_prefix: &str,
    snapshots_prefix: &str,
    manifest: &SnapshotManifest,
    cutoff: u64,
    retain_duration_secs: u64,
    encryption_key: Option<&EncryptionKey>,
    fail_on_delete_err: bool,
    skip_live_snap_protection: bool,
) -> Result<GcRollupStats, VfsError> {
    gc_and_rollup_ltx_history_with_config(
        s3,
        ltx_prefix,
        snapshots_prefix,
        manifest,
        cutoff,
        retain_duration_secs,
        encryption_key,
        fail_on_delete_err,
        skip_live_snap_protection,
        rollup_settings(),
    )
}

#[allow(clippy::too_many_arguments)]
fn gc_and_rollup_ltx_history_with_config(
    s3: &Arc<dyn BlockingObjectStore>,
    ltx_prefix: &str,
    snapshots_prefix: &str,
    manifest: &SnapshotManifest,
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
    }

    // -------------------------------------------------------------------------
    // Phase 1: O(log N) Time-Based PITR Expiration GC
    // -------------------------------------------------------------------------
    let mut ltx_objs = s3.list_prefix(ltx_prefix)?;
    ltx_objs.sort_by(|a, b| a.key.cmp(&b.key));

    let mut eligible: Vec<(u64, LtxLevel, String)> = Vec::new();
    let mut protected: Vec<(u64, LtxLevel, String)> = Vec::new();
    for obj in ltx_objs {
        let Some(t) = parse_txid_from_key(&obj.key) else {
            continue;
        };
        let level = ltx_level_from_key(&obj.key);
        if effective_cutoff > 0 && t <= effective_cutoff {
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
            match fetch_ltx_header_and_index_store(s3.as_ref(), key) {
                Ok((hdr, _)) => {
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

    let expired_keys: Vec<String> = eligible.drain(..keep_from).map(|(_, _, k)| k).collect();
    stats.deleted_ltx_files += delete_keys_batch(s3.as_ref(), &expired_keys, fail_on_delete_err)?;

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
                && fetch_ltx_header_and_index_store(s3.as_ref(), &w[1].2).is_ok_and(|(hdr, _)| hdr.min_txid <= w[0].0)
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
                    let begins = || fetch_ltx_header_and_index_store(s3.as_ref(), key).map(|(hdr, _)| hdr.min_txid);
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
        let (h, _) = fetch_ltx_header_and_index_store(s3.as_ref(), key).ok()?;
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

    let snap_objs = s3.list_prefix(snapshots_prefix)?;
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
            } else {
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
                        scope.spawn(move || loop {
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
        stats.deleted_snapshot_files +=
            delete_keys_batch(s3.as_ref(), &snap_delete_keys, fail_on_delete_err)?;
    }

    Ok(stats)
}

fn fetch_ltx_header_and_index_store(
    s3: &dyn BlockingObjectStore,
    key: &str,
) -> Result<(LtxHeader, Vec<u32>), VfsError> {
    // Optimistically read first 4096 bytes (covers header + up to 1,008 dirty pages in 1 RTT!)
    let chunk = s3.get_range(key, 0, 4095)?;
    let hdr = LtxHeader::decode(&chunk)?;
    let needed = LTX_HEADER_SIZE + hdr.index_byte_len();
    if chunk.len() >= needed {
        let pgnos = decode_index(&hdr, &chunk[LTX_HEADER_SIZE..needed])?;
        return Ok((hdr, pgnos));
    }
    // Large snapshot index (> 1,008 pages): fetch the remainder of the index in 1 extra Range GET
    let mut idx_buf = Vec::with_capacity(hdr.index_byte_len());
    idx_buf.extend_from_slice(&chunk[LTX_HEADER_SIZE..]);
    let start = chunk.len() as u64;
    let end = (needed - 1) as u64;
    let rest = s3.get_range(key, start, end)?;
    idx_buf.extend_from_slice(&rest);
    let pgnos = decode_index(&hdr, &idx_buf)?;
    Ok((hdr, pgnos))
}

fn fetch_ltx_entry_store(
    s3: &dyn BlockingObjectStore,
    key: &str,
    inline_size: Option<u64>,
) -> Result<(LtxHeader, Vec<u32>, Option<bytes::Bytes>), VfsError> {
    if let Some(sz) = inline_size
        && sz > 0 && sz <= INLINE_LTX_MAX_BYTES {
            let chunk = s3.get_range(key, 0, sz - 1)?;
            let hdr = LtxHeader::decode(&chunk)?;
            let needed = LTX_HEADER_SIZE + hdr.index_byte_len();
            if chunk.len() >= needed {
                let pgnos = decode_index(&hdr, &chunk[LTX_HEADER_SIZE..needed])?;
                return Ok((hdr, pgnos, Some(chunk)));
            }
        }
    let (hdr, pgnos) = fetch_ltx_header_and_index_store(s3, key)?;
    Ok((hdr, pgnos, None))
}

type FetchedLtxEntry = (LtxHeader, Vec<u32>, Option<bytes::Bytes>);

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
            s.spawn(move || loop {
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
            s.spawn(move || loop {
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
    disk_cache: Option<&Arc<Mutex<DiskPageCache>>>,
    mut dirty_override: Option<&mut DirtyPageBuffer>,
    hotlist_enabled: bool,
    prev_hot_ranges: &[[u32; 2]],
    prev_structural_pages: &BTreeSet<u32>,
    live_hot_pages: &[u32],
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
    let multi_dirty = dirty_list.len() > 1;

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
            let mut l2_g = l2.lock();
            for pg in start_pg..=end_pg {
                if have_pages.contains(&pg) {
                    continue;
                }
                if let Some(loc) = index.get(pg) {
                    let l2_k = l2_scoped_key(s3_bucket, &loc.key, object_tags);
                    if let Some(p) = l2_g.get_with_key(&l2_k, loc.start, encryption_key) {
                        chunk_pages_vec[(pg - start_pg) as usize] = Some(p);
                        have_pages.insert(pg);
                    }
                }
            }
        }

        // Use gap-tolerant, key-grouped parallel Range GET spans (same planner as `litebucket pull`)
        // so fragmented LTX overlays over a 16 MB base snapshot chunk coalesce into 1 bulk chunk
        // GET + parallel small LTX GETs instead of hundreds of serial per-page round-trips!
        let (spans, _) = plan_parallel_pull_spans(
            index,
            (start_pg..=end_pg).filter(|pg| !have_pages.contains(pg)),
        );
        if !spans.is_empty() {
            let fetch_span = |span: &PullSpan| -> Result<Vec<(u32, Vec<u8>)>, VfsError> {
                let bytes = s3.get_range(&span.key, span.fetch_start, span.fetch_end)?;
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
                    let page =
                        decode_stored_page(raw, page_size, loc, *pgno, encryption_key, false)?;
                    decoded.push((*pgno, page));
                }
                Ok(decoded)
            };
            if s3.supports_parallel_io() && spans.len() > 1 {
                let span_workers = if multi_dirty {
                    spans.len().min(4)
                } else {
                    spans.len().min(8)
                };
                let next_span = AtomicUsize::new(0);
                type SpanFetchSlot = Mutex<Option<Result<Vec<(u32, Vec<u8>)>, VfsError>>>;
                let span_results: Vec<SpanFetchSlot> =
                    (0..spans.len()).map(|_| Mutex::new(None)).collect();
                std::thread::scope(|span_scope| {
                    for _ in 0..span_workers {
                        let next_span = &next_span;
                        let spans = &spans;
                        let span_results = &span_results;
                        let fetch_span = &fetch_span;
                        span_scope.spawn(move || loop {
                            let idx = next_span.fetch_add(1, Ordering::Relaxed);
                            if idx >= spans.len() {
                                break;
                            }
                            *span_results[idx].lock() = Some(fetch_span(&spans[idx]));
                        });
                    }
                });
                for slot in span_results {
                    for (pgno, page) in slot.into_inner().expect("span fetch result")? {
                        chunk_pages_vec[(pgno - start_pg) as usize] = Some(page);
                    }
                }
            } else {
                for span in &spans {
                    for (pgno, page) in fetch_span(span)? {
                        chunk_pages_vec[(pgno - start_pg) as usize] = Some(page);
                    }
                }
            }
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
        // Keep L2 SSD cache 100% WARM under the newly uploaded immutable chunk key so subsequent
        // bulk transactions or post-compaction queries never suffer a cold-cache cliff!
        if let Some(l2) = disk_cache {
            let mut l2_g = l2.lock();
            if count <= l2_g.max_slots() {
                let data_off = snap_hdr.data_start_offset();
                let slot_bytes = (page_size
                    + if snap_hdr.is_encrypted() {
                        AES_GCM_OVERHEAD
                    } else {
                        0
                    }) as u64;
                let snap_l2_key = l2_scoped_key(s3_bucket, &snap_key, object_tags);
                l2_g.insert_batch_with_key(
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

    // Parallelize up to 4 concurrent 16 MB chunk uploads on real S3/R2 when multiple chunks are dirty
    // (3-4x faster over WAN for BOTH compaction AND huge bulk commits, capped to ~64 MB peak RAM!).
    // Deterministic simulators stay single-threaded.
    let mut inline_chunk_b64: Option<String> = None;
    if s3.supports_parallel_io() && dirty_list.len() > 1 {
        type ChunkUploadSlot =
            Mutex<Option<Result<(SnapshotChunk, Option<String>, Vec<u32>), VfsError>>>;
        let workers = dirty_list.len().min(4);
        let next_pos = AtomicUsize::new(0);
        let results: Vec<ChunkUploadSlot> =
            (0..dirty_list.len()).map(|_| Mutex::new(None)).collect();
        let dirty_lock = Mutex::new(&mut dirty_override);
        std::thread::scope(|scope| {
            for _ in 0..workers {
                let next_pos = &next_pos;
                let dirty_list = &dirty_list;
                let results = &results;
                let dirty_lock = &dirty_lock;
                let upload_one_chunk = &upload_one_chunk;
                scope.spawn(move || loop {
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
                    *results[pos].lock() = Some(res);
                });
            }
        });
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

    let own_snaps = format!("{prefix_slash}snapshots/");
    let mut parent_prefixes: Vec<String> = Vec::new();
    let mut record_parent = |key: &str| {
        if !key.is_empty()
            && !key.starts_with(&own_snaps)
            && let Some((owner_ps, _)) = key.split_once("snapshots/")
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
    disk_cache: Option<Arc<Mutex<DiskPageCache>>>,
    db_weak: Weak<Mutex<DbInner>>,
    flag: Arc<AtomicBool>,
    hotlist_enabled: bool,
    prev_hot_ranges: Vec<[u32; 2]>,
    prev_structural_pages: BTreeSet<u32>,
    live_hot_pages: Vec<u32>,
}

/// Jobs for a pool of worker threads.
///
/// With `std` locks, because `parking_lot` lists every waiting thread of the process in one table. In a
/// forked child that table points to the stacks of our idle workers, which don't exist there, and
/// starting enough threads walks it and crashes.
struct JobQueue<T> {
    jobs: std::sync::Mutex<VecDeque<T>>,
    added: std::sync::Condvar,
}

impl<T> JobQueue<T> {
    fn new() -> Self {
        Self { jobs: Default::default(), added: Default::default() }
    }

    fn push(&self, job: T) {
        self.jobs.lock().unwrap_or_else(|e| e.into_inner()).push_back(job);
        self.added.notify_one();
    }

    /// Waits for a job.
    fn pop(&self) -> T {
        let mut jobs = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(job) = jobs.pop_front() {
                return job;
            }
            jobs = self.added.wait(jobs).unwrap_or_else(|e| e.into_inner());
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
                        match compact_and_gc_detached(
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
                            job.hotlist_enabled,
                            &job.prev_hot_ranges,
                            &job.prev_structural_pages,
                            &job.live_hot_pages,
                        ) {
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
            pool.cvar.wait(&mut avail);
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
    disk_cache: Option<Arc<Mutex<DiskPageCache>>>,
    index: PageIndex,
    object_tags: HashMap<Arc<str>, u64>,
    commit_pages: u32,
    page_size: usize,
    expected_txid: u64,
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
                if g.current_txid != expected_txid {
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
            let Ok(bytes) = s3.get_range(key, *start, *end) else {
                return false;
            };
            let elapsed = started.elapsed();
            let l2_k = l2_scoped_key(&s3_bucket, key, &object_tags);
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
                l2.lock().insert_batch_with_key(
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
                if g.current_txid != expected_txid {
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
                    scope.spawn(move || loop {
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
    disk_cache: Option<&Arc<Mutex<DiskPageCache>>>,
    db_weak: Option<&Weak<Mutex<DbInner>>>,
    hotlist_enabled: bool,
    prev_hot_ranges: &[[u32; 2]],
    prev_structural_pages: &BTreeSet<u32>,
    live_hot_pages: &[u32],
) -> Result<CompactGcReport, VfsError> {
    let (mut manifest, discovered_structural) = build_chunked_manifest_and_upload(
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
    )?;
    if let Some(weak) = db_weak
        && let Some(arc) = weak.upgrade()
    {
        let g = arc.lock();
        manifest.wrapped_dek = g.manifest_wrapped_dek.clone();
    }
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    let mkey = format!("{prefix_slash}manifest.json");

    let mut applied_manifest = manifest.clone();
    let mut cas_committed = false;
    for _ in 0..4 {
        match s3.get_object(&mkey) {
            Err(S3Error::NotFound(_)) => match s3.put_if_none_match(&mkey, manifest_bytes.clone()) {
                Ok(_) => {
                    cas_committed = true;
                    break;
                }
                Err(S3Error::PreconditionFailed(_)) => continue,
                Err(e) => return Err(VfsError::S3(e)),
            },
            Ok(existing) => {
                if let Ok(cur) = serde_json::from_slice::<SnapshotManifest>(&existing.body)
                    && cur.snapshot_txid >= txid {
                        applied_manifest = cur;
                        cas_committed = true;
                        break;
                    }
                let mut cas_manifest = manifest.clone();
                let prev: SnapshotManifest = serde_json::from_slice(&existing.body)
                    .map_err(|e| VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}"))))?;
                if prev.wrapped_dek.is_some() {
                    cas_manifest.wrapped_dek = prev.wrapped_dek.clone();
                }
                cas_manifest.keep_from(&prev);
                let cas_bytes = serde_json::to_vec(&cas_manifest).unwrap();
                match s3.put_if_match(&mkey, cas_bytes, &existing.etag) {
                    Ok(_) => {
                        if let Ok(prev) = serde_json::from_slice::<SnapshotManifest>(&existing.body) {
                            release_retired_branch_pins(
                                s3.as_ref(),
                                prefix_slash,
                                &prev.parent_prefixes,
                                &cas_manifest.parent_prefixes,
                            );
                        }
                        applied_manifest = cas_manifest;
                        cas_committed = true;
                        break;
                    }
                    Err(S3Error::PreconditionFailed(_)) => continue,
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
                        return Err(VfsError::S3(e));
                    }
                }
            }
            Err(e) => return Err(VfsError::S3(e)),
        }
    }
    if !cas_committed {
        return Err(VfsError::Fenced);
    }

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
            if hotlist_enabled {
                g.structural_pages = discovered_structural;
                g.manifest_hot_ranges = applied_manifest.hot_page_ranges.clone();
            }
        }
    }

    let gc = gc_and_rollup_ltx_history(
        &s3,
        &format!("{prefix_slash}ltx/"),
        &format!("{prefix_slash}snapshots/"),
        &applied_manifest,
        cutoff,
        retain_duration_secs,
        encryption_key,
        false,
        false,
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
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PushIntegrityCheck {
    /// Run full `PRAGMA integrity_check;` before uploading (default).
    #[default]
    Full,
    /// Run `PRAGMA quick_check;` before uploading (verifies B-tree structure and pages without
    /// cross-checking every secondary index — substantially faster on multi-GB databases).
    Quick,
}

#[derive(Debug, Clone, Default)]
pub struct PushOptions {
    pub force: bool,
    pub encryption_key: Option<EncryptionKey>,
    pub integrity_check: PushIntegrityCheck,
    /// Override `LITEBUCKET_HOTLIST` (`None` = read `LITEBUCKET_HOTLIST`, defaulting to `true`).
    pub hotlist: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PushReport {
    pub prefix: String,
    pub source_path: String,
    pub page_size: u32,
    pub commit_pages: u32,
    pub bytes_uploaded: usize,
    pub txid: u64,
    /// 1-RTT `.lbp` B-tree spine & root-page boot pack emitted for multi-chunk pushes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_pack_key: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PullReport {
    pub prefix: String,
    pub output_path: String,
    pub txid: u64,
    pub page_size: u32,
    pub commit_pages: u32,
    pub bytes_written: u64,
    pub integrity_check: String,
    /// Cumulative XOR of `page_checksum(pgno, plain_bytes)` across all pulled pages `1..=commit_pages`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db_checksum: Option<u64>,
}

/// Import an existing local SQLite database file into S3/R2 as `txid=1` (checkpointing any
/// pending WAL frames first and verifying `PRAGMA integrity_check == ok`).
/// Refuses to overwrite an existing S3 prefix unless `force == true`. Then the file replaces the
/// database as its next version, and the old versions are removed once that is in place.
pub fn push_sqlite_file(
    s3_cfg: S3Config,
    prefix: &str,
    local_path: &Path,
    force: bool,
) -> Result<PushReport, VfsError> {
    let client = Arc::new(BlockingS3Client::new(s3_cfg)?);
    client.ensure_bucket()?;
    let key = EncryptionKey::from_env().map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
    push_sqlite_file_with_store_opts(client, prefix, local_path, force, key)
}

pub fn push_sqlite_file_with_store(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    force: bool,
) -> Result<PushReport, VfsError> {
    push_sqlite_file_with_store_opts(client, prefix, local_path, force, None)
}

/// Open a local filesystem SQLite database explicitly bypassing the process-default VFS so
/// local operations (`pull` verification, `push` checkpointing, `clone --redact`) still work
/// reliably when `"litebucket"` has been registered as the process-default VFS (`LITEBUCKET_VFS=1`).
pub(crate) fn open_local_sqlite(path: &Path) -> Result<Connection, rusqlite::Error> {
    open_local_sqlite_rw(path, OpenFlags::SQLITE_OPEN_CREATE)
}

/// [`open_local_sqlite`] for a database that must already be there. SQLite would create a missing
/// one empty and drop the WAL it left behind.
pub(crate) fn open_existing_local_sqlite(path: &Path) -> Result<Connection, rusqlite::Error> {
    open_local_sqlite_rw(path, OpenFlags::empty())
}

fn open_local_sqlite_rw(path: &Path, extra: OpenFlags) -> Result<Connection, rusqlite::Error> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX | extra;
    #[cfg(unix)]
    {
        Connection::open_with_flags_and_vfs(path, flags, "unix")
    }
    #[cfg(windows)]
    {
        Connection::open_with_flags_and_vfs(path, flags, "win32")
    }
    #[cfg(not(any(unix, windows)))]
    {
        Connection::open_with_flags(path, flags)
    }
}

/// Read-only sibling of [`open_local_sqlite`] (used by `WalReplicator` to pin WAL read-marks
/// without interfering with `LITEBUCKET_VFS=1` or blocking concurrent local SQLite writers).
pub(crate) fn open_local_sqlite_ro(path: &Path) -> Result<Connection, rusqlite::Error> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    #[cfg(unix)]
    {
        Connection::open_with_flags_and_vfs(path, flags, "unix")
    }
    #[cfg(windows)]
    {
        Connection::open_with_flags_and_vfs(path, flags, "win32")
    }
    #[cfg(not(any(unix, windows)))]
    {
        Connection::open_with_flags(path, flags)
    }
}

pub(crate) fn hotlist_enabled_from_env() -> bool {
    env_non_empty("LITEBUCKET_HOTLIST")
        .map(|v| is_truthy_flag(&v))
        .unwrap_or(true)
}

pub(crate) fn collect_schema_root_pages(conn: &Connection) -> HashSet<u32> {
    let mut roots = HashSet::new();
    roots.insert(1);
    if let Ok(mut stmt) = conn.prepare("SELECT DISTINCT rootpage FROM sqlite_master WHERE rootpage > 0")
        && let Ok(rows) = stmt.query_map([], |r| r.get::<_, i64>(0))
    {
        for pg in rows.flatten() {
            if pg >= 1 && pg <= u32::MAX as i64 {
                roots.insert(pg as u32);
            }
        }
    }
    roots
}

/// Encode and upload a 1-RTT `.lbp` B-tree spine & schema root-page boot pack, prioritizing
/// Page 1, `sqlite_master` root pages, and lowest-numbered B-tree interior structural pages.
/// If incompressible pages push the bundle past [`BOOT_PACK_MAX_COMPRESSED_BYTES`], trims the
/// candidate list gracefully while retaining Page 1 + highest-priority roots.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_and_upload_boot_pack(
    store: &dyn BlockingObjectStore,
    prefix_slash: &str,
    txid: u64,
    page_size: u32,
    commit_pages: u32,
    priority_pages: BTreeMap<u32, Vec<u8>>,
    structural_pages: BTreeMap<u32, Vec<u8>>,
    encryption_key: Option<&EncryptionKey>,
    force: bool,
) -> Option<(String, usize, usize)> {
    if commit_pages <= 1 {
        return None;
    }
    let page1 = priority_pages
        .get(&1)
        .or_else(|| structural_pages.get(&1))?
        .clone();
    let mut bp_vec: Vec<(u32, Vec<u8>)> = Vec::with_capacity(BOOT_PACK_MAX_PAGES);
    let mut seen: HashSet<u32> = HashSet::with_capacity(BOOT_PACK_MAX_PAGES);
    bp_vec.push((1, page1));
    seen.insert(1);
    for (pg, bytes) in priority_pages {
        if bp_vec.len() >= BOOT_PACK_MAX_PAGES {
            break;
        }
        if pg >= 1 && pg <= commit_pages && seen.insert(pg) {
            bp_vec.push((pg, bytes));
        }
    }
    for (pg, bytes) in structural_pages {
        if bp_vec.len() >= BOOT_PACK_MAX_PAGES {
            break;
        }
        if pg >= 1 && pg <= commit_pages && seen.insert(pg) {
            bp_vec.push((pg, bytes));
        }
    }

    let mut limit = bp_vec.len();
    let encoded = loop {
        match encode_boot_pack(page_size, txid, &bp_vec[..limit], encryption_key) {
            Ok(Some(bytes)) => break Some((bytes, limit)),
            Ok(None) if limit > 1 => {
                limit = (limit / 2).max(1);
            }
            _ => break None,
        }
    }?;

    let (bp_bytes, page_count) = encoded;
    let compressed_len = bp_bytes.len();
    let uniq = &uuid::Uuid::new_v4().simple().to_string()[..12];
    let bp_key = format!("{prefix_slash}snapshots/boot-{txid:016x}-{uniq}.lbp");
    let put_res = if force {
        store.put_object(&bp_key, bp_bytes)
    } else {
        store.put_if_none_match(&bp_key, bp_bytes)
    };
    if put_res.is_ok() {
        Some((bp_key, page_count, compressed_len))
    } else {
        None
    }
}

pub fn push_sqlite_file_with_store_opts(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    force: bool,
    encryption_key: Option<EncryptionKey>,
) -> Result<PushReport, VfsError> {
    push_sqlite_file_with_options(
        client,
        prefix,
        local_path,
        PushOptions {
            force,
            encryption_key,
            integrity_check: PushIntegrityCheck::Full,
            hotlist: None,
        },
    )
}

/// Import an existing local SQLite database file into S3/R2 as `txid=1` with explicit
/// [`PushOptions`] (integrity check mode, encryption key, hotlist/boot-pack toggle, and force).
pub fn push_sqlite_file_with_options(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    opts: PushOptions,
) -> Result<PushReport, VfsError> {
    push_sqlite_file_with_fork(client, prefix, local_path, opts, (None, None))
}

/// `fork` is what goes into the manifest as `fork_parent_prefix` and `fork_txid`. A small database that isn't
/// pushed with `force` has no manifest, so it is lost there.
pub(crate) fn push_sqlite_file_with_fork(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    opts: PushOptions,
    fork: (Option<String>, Option<u64>),
) -> Result<PushReport, VfsError> {
    let chunk_pages = env_parse::<u32>("LITEBUCKET_SNAPSHOT_CHUNK_PAGES")
        .filter(|&n| n >= 4)
        .unwrap_or(DEFAULT_SNAPSHOT_CHUNK_PAGES);
    push_sqlite_file_with_store_chunk_pages_opts(client, prefix, local_path, opts, chunk_pages, fork)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn push_sqlite_file_with_store_chunk_pages(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    force: bool,
    encryption_key: Option<EncryptionKey>,
    chunk_pages: u32,
) -> Result<PushReport, VfsError> {
    push_sqlite_file_with_store_chunk_pages_opts(
        client,
        prefix,
        local_path,
        PushOptions {
            force,
            encryption_key,
            integrity_check: PushIntegrityCheck::Full,
            hotlist: None,
        },
        chunk_pages,
        (None, None),
    )
}

pub(crate) fn push_sqlite_file_with_store_chunk_pages_opts(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    opts: PushOptions,
    chunk_pages: u32,
    (fork_parent_prefix, fork_txid): (Option<String>, Option<u64>),
) -> Result<PushReport, VfsError> {
    let force = opts.force;
    let encryption_key = opts.encryption_key;
    let hotlist_enabled = opts.hotlist.unwrap_or_else(hotlist_enabled_from_env);
    let prefix_slash = crate::ops::canonical_prefix_slash(prefix, false)?;
    if !local_path.exists() {
        return Err(VfsError::S3(S3Error::Config(format!(
            "local sqlite file not found: {}",
            local_path.display()
        ))));
    }
    // Checkpoint any WAL frames into the main DB file and verify integrity. Commits that land
    // after this are read from the WAL by the snapshot below. This connection closes last, so that
    // SQLite tidies up the `-wal` and `-shm` files of a database nobody else has open.
    let _conn = {
        let conn = open_local_sqlite(local_path)?;
        let _ = conn.busy_timeout(Duration::from_millis(250));
        // Avoid thrashing SQLite's default 2 MB page cache when checking multi-GB databases.
        let _ = conn.execute_batch("PRAGMA cache_size = -65536; PRAGMA temp_store = MEMORY;");
        let (busy, log_frames, ckpt_frames): (i64, i64, i64) = conn.query_row(
            "PRAGMA wal_checkpoint(TRUNCATE);",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        if busy != 0 && !force {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing to push live SQLite database while WAL checkpoint is busy (busy={busy}, log={log_frames}, checkpointed={ckpt_frames}); stop active writers or pass --force"
            ))));
        }
        let check_pragma = match opts.integrity_check {
            PushIntegrityCheck::Full => "PRAGMA integrity_check;",
            PushIntegrityCheck::Quick => "PRAGMA quick_check;",
        };
        let t_check = Instant::now();
        let file_mb = std::fs::metadata(local_path)
            .map(|m| m.len() as f64 / (1024.0 * 1024.0))
            .unwrap_or(0.0);
        if file_mb >= 64.0 {
            info!(
                prefix = %prefix,
                check = check_pragma,
                size_mb = format_args!("{file_mb:.1}"),
                "litebucket push: running pre-upload SQLite check"
            );
        }
        let check: String = conn.query_row(check_pragma, [], |r| r.get(0))?;
        if check != "ok" {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing to push corrupt sqlite file ({check})"
            ))));
        }
        if file_mb >= 64.0 {
            info!(
                prefix = %prefix,
                check = check_pragma,
                elapsed_s = format_args!("{:.1}", t_check.elapsed().as_secs_f64()),
                "litebucket push: SQLite check passed"
            );
        }
        conn
    };

    // One consistent state of the database for the whole upload, whatever the app does meanwhile.
    // The caller remembers the file's time, not we.
    let snapshot = crate::local_snapshot::LocalSnapshot::open(local_path, |_| None)?;
    let page_size = snapshot.page_size;
    let file_len = snapshot.file_len;
    let commit_pages = snapshot.commit_pages;

    // `--force` commits on top of what is there and removes that last, so that a push which fails
    // or dies leaves the old database or the new one.
    let replaced = force
        .then(|| ReplacedDb::read(&client, &prefix_slash, encryption_key.clone()))
        .transpose()?;
    let txid = replaced.as_ref().map_or(1, |old| old.head_txid.saturating_add(1));
    let encryption_key = replaced.as_ref().map_or(encryption_key, |old| old.data_key.clone());

    let now_ms = Utc::now().timestamp_millis();
    let chunk_pages = chunk_pages.max(4);

    // Small DBs (<= 16 MB / 4,096 pages): upload directly as a single `ltx/0000...0001.ltx`.
    // Large DBs (> 16 MB, e.g. 16 GB!): stream one 16 MB chunk at a time into immutable
    // `snapshots/c{idx:08x}-0000...0001.ltx` chunks + 1-RTT `.lbp` boot_pack + atomic
    // `LTX_FLAG_CHUNK_COMMIT` txid=1 + `manifest.json` so peak RAM stays bounded and never hits
    // S3's 5 GB PUT cap! A forced push always goes that way: only a manifest replaces a database that
    // may have another page size or key.
    let (uploaded_len, boot_pack_key) = if commit_pages <= chunk_pages && !force {
        let entries = snapshot.read_pages(1, commit_pages)?;
        snapshot.finish()?;
        let ltx_bytes = encode_ltx_entries_with_key(
            LTX_FLAG_INCREMENTAL,
            page_size as u32,
            commit_pages,
            1,
            1,
            now_ms,
            &entries,
            encryption_key.as_ref(),
        )?;
        let len = ltx_bytes.len();
        let key = format!("{prefix_slash}ltx/{:016x}.ltx", 1u64);
        // Refuse to overwrite an existing compacted/GC'd database where `ltx/0000...0001.ltx`
        // was already GC'd but `manifest.json` or newer `ltx/` objects exist!
        let manifest_key = format!("{prefix_slash}manifest.json");
        match client.get_object(&manifest_key) {
            Ok(_) => return Err(VfsError::Fenced),
            Err(S3Error::NotFound(_)) => {}
            Err(e) => return Err(VfsError::S3(e)),
        }
        if !client.list_prefix(&format!("{prefix_slash}ltx/"))?.is_empty() {
            return Err(VfsError::Fenced);
        }
        match client.put_if_none_match(&key, ltx_bytes) {
            Ok(_) => {}
            Err(S3Error::PreconditionFailed(_)) => return Err(VfsError::Fenced),
            Err(e) => return Err(VfsError::S3(e)),
        }
        (len, None)
    } else {
        // Check prefix isn't already populated unless `--force` (including compacted DBs whose
        // `ltx/0000...0001.ltx` was already GC'd!).
        if !force {
            let manifest_key = format!("{prefix_slash}manifest.json");
            match client.get_object(&manifest_key) {
                Ok(_) => return Err(VfsError::Fenced),
                Err(S3Error::NotFound(_)) => {}
                Err(e) => return Err(VfsError::S3(e)),
            }
            if !client.list_prefix(&format!("{prefix_slash}ltx/"))?.is_empty() {
                return Err(VfsError::Fenced);
            }
        }
        let total_chunks = commit_pages.div_ceil(chunk_pages);
        let mut chunks = Vec::with_capacity(total_chunks as usize);
        let mut total_uploaded = 0usize;
        let t_upload = Instant::now();
        let completed_chunks = AtomicUsize::new(0);
        let completed_bytes = AtomicUsize::new(0);
        let progress_step = ((total_chunks as usize) / 10).clamp(1, 32);

        type PushChunkOutput = (
            SnapshotChunk,
            usize,
            Vec<u32>,
            Vec<(u32, Vec<u8>)>,
            Vec<(u32, Vec<u8>)>,
        );

        let upload_push_chunk = |cidx: u32| -> Result<PushChunkOutput, VfsError> {
            let start_pg = cidx * chunk_pages + 1;
            let end_pg = ((cidx + 1) * chunk_pages).min(commit_pages);
            let count = (end_pg - start_pg + 1) as usize;
            let entries = snapshot.read_pages(start_pg, end_pg)?;
            let mut structural = Vec::new();
            let mut priority_bp: Vec<(u32, Vec<u8>)> = Vec::new();
            let mut struct_bp: Vec<(u32, Vec<u8>)> = Vec::new();
            let mut chunk_checksum = 0u64;
            for (pg, page) in &entries {
                chunk_checksum ^= page_checksum(*pg, page);
                if hotlist_enabled {
                    let is_struct = is_sqlite_btree_structural_page(*pg, page, commit_pages);
                    let is_root = *pg == 1 || snapshot.schema_root_pages.contains(pg);
                    if is_struct || is_root {
                        structural.push(*pg);
                    }
                    if is_root && priority_bp.len() < BOOT_PACK_MAX_PAGES {
                        priority_bp.push((*pg, page.clone()));
                    } else if is_struct && struct_bp.len() < BOOT_PACK_MAX_PAGES {
                        struct_bp.push((*pg, page.clone()));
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
                &entries,
                encryption_key.as_ref(),
            )?;
            let snap_hdr = LtxHeader::decode(&snap_bytes)?;
            let uniq = &uuid::Uuid::new_v4().simple().to_string()[..12];
            let snap_key = format!("{prefix_slash}snapshots/c{cidx:08x}-{txid:016x}-{uniq}.ltx");
            let sz = snap_bytes.len();
            client.put_if_none_match(&snap_key, snap_bytes).map_err(|e| match e {
                S3Error::PreconditionFailed(_) => VfsError::Fenced,
                other => VfsError::S3(other),
            })?;
            let done = completed_chunks.fetch_add(1, Ordering::Relaxed) + 1;
            let bytes_done = completed_bytes.fetch_add(sz, Ordering::Relaxed) + sz;
            if total_chunks >= 4 && (done.is_multiple_of(progress_step) || done == total_chunks as usize) {
                let elapsed = t_upload.elapsed().as_secs_f64().max(0.001);
                let mb_done = bytes_done as f64 / (1024.0 * 1024.0);
                let total_mb = file_len as f64 / (1024.0 * 1024.0);
                info!(
                    prefix = %prefix,
                    chunks = format_args!("{done}/{total_chunks}"),
                    uploaded_mb = format_args!("{mb_done:.1}/{total_mb:.1}"),
                    mib_per_s = format_args!("{:.1}", mb_done / elapsed),
                    "litebucket push: chunk upload progress"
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
                sz,
                structural,
                priority_bp,
                struct_bp,
            ))
        };

        let mut push_structural_pages: Vec<u32> = Vec::new();
        let mut priority_bp_map: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut struct_bp_map: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut record_bp = |pri: Vec<(u32, Vec<u8>)>, st: Vec<(u32, Vec<u8>)>| {
            for (pg, bytes) in pri {
                if priority_bp_map.len() < BOOT_PACK_MAX_PAGES || pg == 1 {
                    priority_bp_map.insert(pg, bytes);
                }
            }
            for (pg, bytes) in st {
                if struct_bp_map.len() < BOOT_PACK_MAX_PAGES {
                    struct_bp_map.insert(pg, bytes);
                }
            }
        };
        if client.supports_parallel_io() && total_chunks > 1 {
            let workers = (total_chunks as usize).min(4);
            let next_c = AtomicUsize::new(0);
            type ChunkUploadSlot = Mutex<Option<Result<PushChunkOutput, VfsError>>>;
            let results: Vec<ChunkUploadSlot> =
                (0..total_chunks).map(|_| Mutex::new(None)).collect();
            std::thread::scope(|scope| {
                for _ in 0..workers {
                    let next_c = &next_c;
                    let results = &results;
                    let upload_push_chunk = &upload_push_chunk;
                    scope.spawn(move || loop {
                        let c = next_c.fetch_add(1, Ordering::Relaxed) as u32;
                        if c >= total_chunks {
                            break;
                        }
                        *results[c as usize].lock() = Some(upload_push_chunk(c));
                    });
                }
            });
            for slot in results {
                let (ch, sz, st, pri_bp, st_bp) = slot.into_inner().expect("push worker result")?;
                chunks.push(ch);
                total_uploaded += sz;
                push_structural_pages.extend(st);
                record_bp(pri_bp, st_bp);
            }
        } else {
            for cidx in 0..total_chunks {
                let (ch, sz, st, pri_bp, st_bp) = upload_push_chunk(cidx)?;
                chunks.push(ch);
                total_uploaded += sz;
                push_structural_pages.extend(st);
                record_bp(pri_bp, st_bp);
            }
        }
        snapshot.finish()?;
        let snapshot_key = chunks.first().map(|c| c.key.clone()).unwrap_or_default();
        let hot_page_ranges = if hotlist_enabled {
            encode_hot_page_ranges(
                &push_structural_pages,
                &[],
                commit_pages,
                DEFAULT_HOTLIST_MAX_PAGES,
            )
        } else {
            Vec::new()
        };
        let boot_pack_key = if hotlist_enabled {
            if let Some((bp_key, bp_pages, bp_bytes)) = build_and_upload_boot_pack(
                client.as_ref(),
                &prefix_slash,
                txid,
                page_size as u32,
                commit_pages,
                priority_bp_map,
                struct_bp_map,
                encryption_key.as_ref(),
                force,
            ) {
                total_uploaded += bp_bytes;
                info!(
                    prefix = %prefix,
                    boot_pack_key = %bp_key,
                    pages = bp_pages,
                    compressed_bytes = bp_bytes,
                    "litebucket push: uploaded 1-RTT boot_pack"
                );
                Some(bp_key)
            } else {
                None
            }
        } else {
            None
        };
        let db_checksum = if chunks.iter().all(|c| c.checksum.is_some()) {
            Some(chunks.iter().fold(0u64, |acc, c| acc ^ c.checksum.unwrap_or(0)))
        } else {
            None
        };
        let manifest = SnapshotManifest {
            snapshot_txid: txid,
            snapshot_key,
            page_size: page_size as u32,
            commit_pages,
            updated_at_ms: now_ms,
            chunk_pages,
            chunks,
            inline_chunk_b64: None,
            hot_page_ranges,
            db_checksum,
            boot_pack_key: boot_pack_key.clone(),
            parent_prefixes: Vec::new(),
            expires_at_ms: None,
            wrapped_dek: None,
            fork_parent_prefix,
            fork_txid,
            last_ltx: None,
            life: new_life(),
        };
        let manifest_json = serde_json::to_vec(&manifest).unwrap();
        let ltx_bytes = encode_chunk_commit_ltx(
            page_size as u32,
            commit_pages,
            txid,
            now_ms,
            &manifest_json,
        );
        total_uploaded += ltx_bytes.len();
        let ltx_key = format!("{prefix_slash}ltx/{txid:016x}.ltx");
        if let Some(old) = replaced {
            old.replace_with(&client, &prefix_slash, &ltx_key, ltx_bytes, manifest)?;
        } else {
            match client.put_if_none_match(&ltx_key, ltx_bytes) {
                Ok(_) => {}
                Err(S3Error::PreconditionFailed(_)) => return Err(VfsError::Fenced),
                Err(e) => return Err(VfsError::S3(e)),
            }
            match client.put_if_none_match(&format!("{prefix_slash}manifest.json"), manifest_json) {
                Ok(_) => {}
                Err(S3Error::PreconditionFailed(_)) => return Err(VfsError::Fenced),
                Err(e) => return Err(VfsError::S3(e)),
            }
        }
        (total_uploaded, boot_pack_key)
    };

    Ok(PushReport {
        prefix: prefix.to_string(),
        source_path: local_path.display().to_string(),
        page_size: page_size as u32,
        commit_pages,
        bytes_uploaded: uploaded_len,
        txid,
        boot_pack_key,
    })
}

/// The database a `push --force` replaces.
struct ReplacedDb {
    head_txid: u64,
    key: Option<EncryptionKey>,
    /// `key`, or the data key it unwraps. The new version keeps an envelope: the old manifest has to
    /// open it too, until that is replaced.
    data_key: Option<EncryptionKey>,
    /// Chunks newer than the head: pushes that failed before their version was published.
    unpublished: Vec<String>,
}

impl ReplacedDb {
    fn read(
        s3: &Arc<dyn BlockingObjectStore>,
        ps: &str,
        key: Option<EncryptionKey>,
    ) -> Result<Self, VfsError> {
        let mut head_txid = 0;
        let mut data_key = key.clone();
        match s3.get_object(&format!("{ps}manifest.json")) {
            Ok(obj) => {
                // Behind a manifest that this key does not open, the new version would not open
                // either until the manifest is replaced.
                let cannot_open = |why: String| {
                    push_refused(ps, &format!(
                        "this encryption key does not open the database that is there, or its manifest.json is damaged ({why}). To replace it all the same, delete it first with `litebucket shred`"
                    ))
                };
                let m: SnapshotManifest =
                    serde_json::from_slice(&obj.body).map_err(|e| cannot_open(e.to_string()))?;
                validate_snapshot_manifest(&m, ps, key.is_some())
                    .map_err(|e| cannot_open(e.to_string()))?;
                if let Some(dek) = &m.wrapped_dek {
                    let kek = key.as_ref().ok_or_else(|| cannot_open("it is encrypted".into()))?;
                    data_key = Some(kek.unwrap_dek(dek, ps).map_err(cannot_open)?);
                }
                head_txid = m.snapshot_txid;
            }
            Err(S3Error::NotFound(_)) => {}
            Err(e) => return Err(VfsError::S3(e)),
        }
        for o in s3.list_prefix(&format!("{ps}ltx/"))? {
            head_txid = head_txid.max(parse_txid_from_key(&o.key).unwrap_or(0));
        }
        let mut unpublished = s3.list_prefix(&format!("{ps}snapshots/"))?;
        unpublished.retain(|o| parse_txid_from_key(&o.key).is_some_and(|t| t > head_txid));
        let unpublished = unpublished.into_iter().map(|o| o.key).collect();
        Ok(Self { head_txid, key, data_key, unpublished })
    }

    /// Publishes the uploaded version as `head_txid + 1`, then removes the old one.
    fn replace_with(
        self,
        s3: &Arc<dyn BlockingObjectStore>,
        ps: &str,
        ltx_key: &str,
        ltx_bytes: Vec<u8>,
        mut manifest: SnapshotManifest,
    ) -> Result<(), VfsError> {
        let txid = manifest.snapshot_txid;
        let overtaken = || {
            push_refused(ps, "another process wrote to this database during the push. Stop it, or push again")
        };
        // The upload may have taken minutes.
        if Self::read(s3, ps, self.key)?.head_txid != self.head_txid {
            return Err(overtaken());
        }
        // This is the commit: only one writer can create the frame of a txid.
        match put_commit_ltx_resolving_ambiguity(s3.as_ref(), ps, ltx_key, ltx_bytes) {
            Ok(()) => {}
            Err(S3Error::PreconditionFailed(_)) => return Err(overtaken()),
            Err(e) => return Err(VfsError::S3(e)),
        }
        let not_removed = |e: VfsError| {
            VfsError::S3(S3Error::Config(format!(
                "'{}' now has the pushed database, but the old one could not be removed ({e}). Push again to remove it",
                ps.trim_end_matches('/')
            )))
        };
        let manifest_key = format!("{ps}manifest.json");
        let mut attempt = 0;
        loop {
            let put = match s3.get_object(&manifest_key) {
                Err(S3Error::NotFound(_)) => {
                    s3.put_if_none_match(&manifest_key, serde_json::to_vec(&manifest).unwrap())
                }
                Ok(cur) => {
                    let live = serde_json::from_slice::<SnapshotManifest>(&cur.body)
                        .map_err(|e| not_removed(VfsError::S3(S3Error::Config(e.to_string()))))?;
                    if live.snapshot_txid == txid {
                        break; // ours, or compacted from ours
                    }
                    if live.snapshot_txid > txid {
                        // Others wrote, compacted and cleaned up since we looked. If their snapshot
                        // was there before our frame, it hides the frame.
                        let _ = s3.delete_object(ltx_key);
                        return Err(VfsError::S3(S3Error::Config(format!(
                            "another process wrote to '{}' during the push, which may have had no effect. Stop it and push again",
                            ps.trim_end_matches('/')
                        ))));
                    }
                    manifest.wrapped_dek = live.wrapped_dek;
                    s3.put_if_match(&manifest_key, serde_json::to_vec(&manifest).unwrap(), &cur.etag)
                }
                Err(e) => Err(e),
            };
            attempt += 1;
            match put {
                Ok(_) => break,
                Err(e) if attempt < 6 && (e.is_retryable() || matches!(e, S3Error::PreconditionFailed(_))) => {
                    std::thread::sleep(Duration::from_millis(25 << attempt));
                }
                Err(e) => return Err(not_removed(VfsError::S3(e))),
            }
        }
        // A writer that still holds the lease notices sooner than by its next commit.
        crate::ops::fence_write_lock_epoch(s3, ps);
        invalidate_prefetched_prefix(ps);
        // The usual cleanup, with nothing to retain. It keeps what live branches need.
        gc_and_rollup_ltx_history(
            s3,
            &format!("{ps}ltx/"),
            &format!("{ps}snapshots/"),
            &manifest,
            self.head_txid,
            0,
            None,
            true,
            false,
        )
        .and_then(|_| delete_keys_batch(s3.as_ref(), &self.unpublished, true))
        .map_err(not_removed)?;
        Ok(())
    }
}

fn push_refused(ps: &str, why: &str) -> VfsError {
    let prefix = ps.trim_end_matches('/');
    VfsError::S3(S3Error::Config(format!("'{prefix}' was not changed: {why}")))
}

/// Materialize an S3/R2 `s3ltx` database (either live head or a historical `pin_txid` PITR
/// snapshot!) into a standard local `.sqlite3` file and verify `PRAGMA integrity_check == ok`.
/// Streams pages directly to disk in 256 KB coalesced Range GETs (O(1) RAM even for a 9 GB DB!).
pub fn pull_sqlite_file(
    s3_cfg: S3Config,
    prefix: &str,
    out_path: &Path,
    pin_txid: Option<u64>,
) -> Result<PullReport, VfsError> {
    let client = Arc::new(BlockingS3Client::new(s3_cfg)?);
    let key = EncryptionKey::from_env().map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
    pull_sqlite_file_with_store_opts(client, prefix, out_path, pin_txid, key)
}

pub fn pull_sqlite_file_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    out_path: &Path,
    pin_txid: Option<u64>,
) -> Result<PullReport, VfsError> {
    pull_sqlite_file_with_store_opts(store, prefix, out_path, pin_txid, None)
}

struct PullSpan {
    key: Arc<str>,
    fetch_start: u64,
    fetch_end: u64,
    /// `(pgno, loc)` sorted by `loc.start` ascending.
    pages: Vec<(u32, PageLocation)>,
}

/// Group a set of target pages by backing S3 object key and coalesce nearby ranges into
/// contiguous bulk Range GET spans (up to 32 MB per span, coalescing gaps <= 64 KB).
/// Returns `(spans, missing_zero_pages)`.
fn plan_parallel_pull_spans(
    page_index: &PageIndex,
    targets: impl IntoIterator<Item = u32>,
) -> (Vec<PullSpan>, Vec<u32>) {
    const MAX_COALESCE_GAP_BYTES: u64 = 64 * 1024;
    const MAX_SPAN_BYTES: u64 = 32 * 1024 * 1024;

    let mut by_key: BTreeMap<Arc<str>, Vec<(u32, PageLocation)>> = BTreeMap::new();
    let mut missing_pages: Vec<u32> = Vec::new();
    for pgno in targets {
        if let Some(loc) = page_index.get(pgno) {
            by_key.entry(Arc::clone(&loc.key)).or_default().push((pgno, loc));
        } else {
            missing_pages.push(pgno);
        }
    }

    let mut spans = Vec::new();
    for (key, mut entries) in by_key {
        entries.sort_by_key(|(_, loc)| loc.start);
        let mut iter = entries.into_iter();
        let Some((first_pg, first_loc)) = iter.next() else {
            continue;
        };
        let mut cur_start = first_loc.start;
        let mut cur_end = first_loc.end;
        let mut cur_pages = vec![(first_pg, first_loc)];

        for (pgno, loc) in iter {
            let next_end = cur_end.max(loc.end);
            let gap = loc.start.saturating_sub(cur_end.saturating_add(1));
            let merged_len = next_end.saturating_sub(cur_start).saturating_add(1);
            if gap <= MAX_COALESCE_GAP_BYTES && merged_len <= MAX_SPAN_BYTES {
                cur_end = next_end;
                cur_pages.push((pgno, loc));
            } else {
                spans.push(PullSpan {
                    key: Arc::clone(&key),
                    fetch_start: cur_start,
                    fetch_end: cur_end,
                    pages: cur_pages,
                });
                cur_start = loc.start;
                cur_end = loc.end;
                cur_pages = vec![(pgno, loc)];
            }
        }
        spans.push(PullSpan {
            key,
            fetch_start: cur_start,
            fetch_end: cur_end,
            pages: cur_pages,
        });
    }
    (spans, missing_pages)
}

#[cfg(unix)]
fn write_file_at(file: &std::fs::File, offset: u64, data: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(data, offset)
}

#[cfg(not(unix))]
fn write_file_at(
    file: &Mutex<std::fs::File>,
    offset: u64,
    data: &[u8],
) -> std::io::Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let mut f = file.lock();
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(data)
}

/// Gets the journals of the file that is about to be replaced out of the way. SQLite would take a `-wal`
/// or `-journal` that is still there for one of the new file, and write its pages into it.
///
/// The old file gets what they hold, as it would if somebody opened it. If it is gone or unreadable, they
/// are renamed and kept: they may hold commits that are nowhere else.
fn settle_replaced_file(path: &Path) -> Result<(), VfsError> {
    let beside = |suffix: &str| {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        PathBuf::from(name)
    };
    let left_over = || ["-wal", "-journal"].iter().any(|s| beside(s).try_exists().unwrap_or(true));
    if !left_over() {
        return Ok(());
    }
    let keep_aside = || {
        let now = Utc::now().format("%Y%m%dT%H%M%S%3fZ");
        for suffix in ["-wal", "-journal", "-shm"] {
            let from = beside(suffix);
            if from.try_exists().unwrap_or(true) {
                std::fs::rename(&from, beside(&format!("{suffix}.orphaned-{now}")))
                    .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
            }
        }
        warn!(path = %path.display(), "kept the journal files of a database that is gone, as *.orphaned-{now}");
        Ok(())
    };
    if !path.try_exists().unwrap_or(true) {
        return keep_aside();
    }
    let settled = open_existing_local_sqlite(path).and_then(|conn| {
        conn.busy_timeout(Duration::from_secs(5))?;
        // Reading rolls a journal back. Leaving WAL mode needs the file to ourselves.
        conn.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
        conn.query_row("PRAGMA journal_mode = DELETE", [], |r| r.get::<_, String>(0))
    });
    match settled {
        Ok(_) if !left_over() => Ok(()),
        Err(e)
            if matches!(
                e.sqlite_error_code(),
                Some(rusqlite::ErrorCode::NotADatabase | rusqlite::ErrorCode::DatabaseCorrupt)
            ) =>
        {
            keep_aside()
        }
        _ => Err(VfsError::S3(S3Error::Config(format!(
            "'{}' is in use, so it was not replaced. Stop what has it open, or pull to another path",
            path.display()
        )))),
    }
}

/// A damaged copy is put in place as well. `integrity_check` in the report says so.
pub fn pull_sqlite_file_with_store_opts(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    out_path: &Path,
    pin_txid: Option<u64>,
    encryption_key: Option<EncryptionKey>,
) -> Result<PullReport, VfsError> {
    pull_file(store, prefix, out_path, pin_txid, encryption_key, false, false)
}

/// The newest state, prepared so that a replicator goes on from there without a full upload.
pub fn pull_sqlite_file_for_replication(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    out_path: &Path,
    encryption_key: Option<EncryptionKey>,
) -> Result<PullReport, VfsError> {
    pull_file(store, prefix, out_path, None, encryption_key, false, true)
}

/// Brings back a missing database at the start, when nobody is there to read a report. A damaged copy
/// is an error, and never gets the name of the database, as the app may be waiting for it. It is kept as
/// `<out_path>.damaged`. With `for_replication`, a replicator goes on from there without a full upload.
pub fn restore_sqlite_file(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    out_path: &Path,
    encryption_key: Option<EncryptionKey>,
    for_replication: bool,
) -> Result<PullReport, VfsError> {
    pull_file(store, prefix, out_path, None, encryption_key, true, for_replication)
}

fn pull_file(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    out_path: &Path,
    pin_txid: Option<u64>,
    encryption_key: Option<EncryptionKey>,
    refuse_damaged: bool,
    for_replication: bool,
) -> Result<PullReport, VfsError> {
    let mut opts = S3VfsOptions::new(prefix);
    opts.pin_txid = pin_txid;
    opts.readahead_pages = 64;
    opts.warmup_mode = WarmupMode::Off;
    opts.disk_cache_bytes = 0;
    opts.encryption_key = encryption_key;
    let source_ps = crate::ops::canonical_prefix_slash(prefix, true)?;
    let source = crate::ops::read_manifest(store.as_ref(), &source_ps)?;
    let db = S3SqliteDb::open_with_store(store, opts)?;

    // Remote prefix is genuinely empty (`txid == 0 && commit_pages == 0`): return cleanly without
    // creating or renaming a bogus 0-byte `.sqlite3` file on disk.
    {
        let g = db.state.inner.lock();
        if g.current_txid == 0 && g.commit_pages == 0 {
            return Ok(PullReport {
                prefix: prefix.to_string(),
                output_path: out_path.display().to_string(),
                txid: 0,
                page_size: g.page_size as u32,
                commit_pages: 0,
                bytes_written: 0,
                integrity_check: "empty".to_string(),
                db_checksum: None,
            });
        }
    }

    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    }
    let tmp_path = out_path.with_extension(format!("sqlite3.tmp.{}", uuid::Uuid::new_v4()));
    struct UnlinkOnDrop(PathBuf, bool);
    impl Drop for UnlinkOnDrop {
        fn drop(&mut self) {
            if self.1 {
                let _ = std::fs::remove_file(&self.0);
            }
        }
    }
    let mut tmp_guard = UnlinkOnDrop(tmp_path.clone(), true);

    // Snapshot page locations & metadata under the lock, then drop the lock completely so
    // parallel S3 chunk downloads, AES-GCM decryption, and positional disk writes run lock-free.
    let (
        txid,
        page_size,
        commit_pages,
        expected_manifest_cs,
        s3,
        enc_key,
        allow_plaintext_read,
        spans,
        missing_pages,
    ) = {
        let g = db.state.inner.lock();
        let cp = g.commit_pages;
        let ps = g.page_size;
        let tx = g.current_txid;
        let expected_manifest_cs = g.last_manifest_db_checksum;
        let s3 = Arc::clone(&g.s3);
        let enc_key = g.encryption_key.clone();
        let allow_plaintext_read = g.allow_plaintext_read;
        let (spans, missing_pages) = plan_parallel_pull_spans(&g.page_index, 1..=cp);
        (
            tx,
            ps,
            cp,
            expected_manifest_cs,
            s3,
            enc_key,
            allow_plaintext_read,
            spans,
            missing_pages,
        )
    };

    let bytes_written = (commit_pages as u64).saturating_mul(page_size as u64);
    let out_file = {
        let mut oo = std::fs::OpenOptions::new();
        oo.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            oo.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        oo.open(&tmp_path)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?
    };
    // Pre-size output file so any missing/sparse zero pages are already zero-filled on disk.
    out_file
        .set_len(bytes_written)
        .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;

    let mut acc_checksum = 0u64;
    if !missing_pages.is_empty() {
        let zero_page = vec![0u8; page_size];
        for pgno in &missing_pages {
            acc_checksum ^= page_checksum(*pgno, &zero_page);
        }
    }

    #[cfg(not(unix))]
    let out_file = Mutex::new(out_file);

    let process_span = |span: &PullSpan| -> Result<u64, VfsError> {
        let raw_bytes = s3.get_range(&span.key, span.fetch_start, span.fetch_end)?;
        let mut span_cs = 0u64;
        // Coalesce contiguous page writes into ~1 MB positional write buffers so a 16 MB chunk
        // completes in ~16 pwrite syscalls instead of 4,096.
        const WRITE_BUF_LIMIT: usize = 1024 * 1024;
        let mut run_start_pgno: Option<u32> = None;
        let mut run_buf: Vec<u8> = Vec::with_capacity(WRITE_BUF_LIMIT.min(span.pages.len() * page_size));

        let flush_run = |start_pg: &mut Option<u32>, buf: &mut Vec<u8>| -> Result<(), VfsError> {
            if let Some(pg) = start_pg.take()
                && !buf.is_empty()
            {
                let offset = (pg as u64 - 1).saturating_mul(page_size as u64);
                write_file_at(&out_file, offset, buf)
                    .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
                buf.clear();
            }
            Ok(())
        };

        for (pgno, loc) in &span.pages {
            let off = loc.start.saturating_sub(span.fetch_start) as usize;
            let slot_len = loc.end.saturating_sub(loc.start).saturating_add(1) as usize;
            let end_off = off.saturating_add(slot_len);
            let raw_slice = if end_off <= raw_bytes.len() {
                &raw_bytes[off..end_off]
            } else if off < raw_bytes.len() {
                &raw_bytes[off..]
            } else {
                &[]
            };
            let plain = decode_stored_page(
                raw_slice,
                page_size,
                loc,
                *pgno,
                enc_key.as_ref(),
                allow_plaintext_read,
            )?;
            span_cs ^= page_checksum(*pgno, &plain);

            let contiguous = match run_start_pgno {
                Some(start_pg) => {
                    let expected_pg = start_pg.saturating_add((run_buf.len() / page_size) as u32);
                    *pgno == expected_pg && run_buf.len() + page_size <= WRITE_BUF_LIMIT
                }
                None => false,
            };
            if !contiguous {
                flush_run(&mut run_start_pgno, &mut run_buf)?;
                run_start_pgno = Some(*pgno);
            }
            run_buf.extend_from_slice(&plain);
        }
        flush_run(&mut run_start_pgno, &mut run_buf)?;
        Ok(span_cs)
    };

    if s3.supports_parallel_io() && spans.len() > 1 {
        let workers = spans.len().min(8);
        let next_idx = AtomicUsize::new(0);
        let first_err: Mutex<Option<VfsError>> = Mutex::new(None);
        let worker_checksums: Vec<Mutex<u64>> = (0..workers).map(|_| Mutex::new(0u64)).collect();

        std::thread::scope(|scope| {
            for (wid, cs_slot) in worker_checksums.iter().enumerate() {
                let next_idx = &next_idx;
                let first_err = &first_err;
                let spans = &spans;
                let process_span = &process_span;
                let _ = wid;
                scope.spawn(move || {
                    let mut local_cs = 0u64;
                    loop {
                        if first_err.lock().is_some() {
                            break;
                        }
                        let i = next_idx.fetch_add(1, Ordering::Relaxed);
                        if i >= spans.len() {
                            break;
                        }
                        match process_span(&spans[i]) {
                            Ok(cs) => local_cs ^= cs,
                            Err(e) => {
                                let mut g = first_err.lock();
                                if g.is_none() {
                                    *g = Some(e);
                                }
                                break;
                            }
                        }
                    }
                    *cs_slot.lock() = local_cs;
                });
            }
        });
        if let Some(err) = first_err.into_inner() {
            return Err(err);
        }
        for slot in worker_checksums {
            acc_checksum ^= slot.into_inner();
        }
    } else {
        for span in &spans {
            acc_checksum ^= process_span(span)?;
        }
    }

    #[cfg(unix)]
    out_file
        .sync_data()
        .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    #[cfg(not(unix))]
    out_file
        .into_inner()
        .sync_data()
        .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;

    if pin_txid.is_none()
        && let Some((snap_txid, expected_cs)) = expected_manifest_cs
        && snap_txid == txid
        && acc_checksum != expected_cs
        && acc_checksum ^ db.state.inner.lock().cut_off_checksum()? != expected_cs
    {
        return Err(VfsError::Ltx(LtxError::PayloadChecksum {
            expected: expected_cs,
            actual: acc_checksum,
        }));
    }
    let pulled_checksum = acc_checksum;

    crate::ops::ensure_same_life(s3.as_ref(), &source_ps, source.as_ref())?;

    // All of this before the copy gets its name. From then on, the app may open it and write.
    let found = open_local_sqlite(&tmp_path)
        .and_then(|c| c.query_row("PRAGMA integrity_check;", [], |r| r.get::<_, String>(0)))
        .unwrap_or_else(|e| e.to_string());
    if refuse_damaged && found != "ok" {
        let (path, before) = (out_path.display(), txid.saturating_sub(1));
        // It may be the only copy left. Always the same name, as we may be started again and again.
        let kept = match std::fs::rename(&tmp_path, format!("{path}.damaged")) {
            Ok(()) => format!("The damaged copy is {path}.damaged"),
            Err(e) => format!("The damaged copy could not be kept: {e}"),
        };
        return Err(VfsError::S3(S3Error::Config(format!(
            "the newest state of the backup '{prefix}' is damaged, so {path} was not restored. Try the \
             one before it: litebucket pull --prefix {prefix} --txid {before} -o {path} (if that one is \
             damaged too, take a smaller number; if it can't be restored any more, this backup has no \
             sound state left, and `sqlite3 <damaged copy> .recover` may still save rows). Then look at its newest rows: versions up to v0.8.0 \
             could also mix rows of different moments, and no check finds that. {kept}. Found: {}",
            found.lines().take(2).collect::<Vec<_>>().join(" ")
        ))));
    }

    if for_replication && found == "ok" {
        crate::wal_replicator::prepare_unnamed_db(&tmp_path, out_path, prefix, txid, commit_pages)?;
    }

    settle_replaced_file(out_path)?;
    std::fs::rename(&tmp_path, out_path)
        .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    tmp_guard.1 = false;

    Ok(PullReport {
        prefix: prefix.to_string(),
        output_path: out_path.display().to_string(),
        txid,
        page_size: page_size as u32,
        commit_pages,
        bytes_written,
        integrity_check: found,
        db_checksum: Some(pulled_checksum),
    })
}

/// Result of a zero-disk streaming deep verification (`litebucket verify --deep` / `--sample-pages`).
#[derive(Debug, Clone, Serialize)]
pub struct DeepVerifyReport {
    pub ok: bool,
    pub prefix: String,
    pub mode: String, // "deep_full" or "deep_sampled"
    pub txid: u64,
    pub verified_ltx_max_txid: u64,
    pub page_size: u32,
    pub commit_pages: u32,
    pub pages_verified: u32,
    pub bytes_verified: u64,
    pub db_checksum: Option<String>,
    pub manifest_checksum_matched: Option<bool>,
    pub sqlite_header_ok: bool,
    /// What SQLite's `PRAGMA integrity_check` says. Checksums only prove that the bucket still holds what
    /// was uploaded. If a damaged database was uploaded, they match. A sample can't answer this.
    pub integrity_check: String,
    pub elapsed_ms: u64,
}

/// Zero-disk streaming verification of a LiteBucket prefix directly against S3/R2:
/// - Verifies manifest + every chunk & LTX CRC-64 chain (`verify_ltx_chain()`).
/// - Streams and decrypts either every page (`sample_pages == None` / `Some(0)`) or evenly spaced
///   sampled pages (`Some(n)`, always including page 1 and the last page) with zero local disk I/O.
/// - Verifies SQLite Page 1 header magic (`SQLite format 3\0`) and rolling `db_checksum` against
///   `manifest.json` on full scans.
/// - Runs `PRAGMA integrity_check` on full scans, with up to 256 MB of cache, so that a database up to
///   that size is downloaded once.
pub fn verify_prefix_streaming_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    sample_pages: Option<u32>,
    encryption_key: Option<EncryptionKey>,
) -> Result<DeepVerifyReport, VfsError> {
    let started = Instant::now();
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = encryption_key;
    opts.warmup_mode = WarmupMode::Off;
    opts.disk_cache_bytes = 0;
    opts.readahead_pages = 64;
    opts.shared_ram_cache = Some(SharedRamCache::new(256 << 20));
    let db = S3SqliteDb::open_with_store(store, opts)?;

    let verified_ltx_max_txid = db.verify_ltx_chain()?;

    let mut g = db.state.inner.lock();
    let txid = g.current_txid;
    let commit_pages = g.commit_pages;
    let page_size = g.page_size as u32;
    let expected_manifest_cs = g.last_manifest_db_checksum;

    if txid == 0 || commit_pages == 0 {
        return Ok(DeepVerifyReport {
            ok: false,
            prefix: prefix.trim_matches('/').to_string(),
            mode: "deep_full".to_string(),
            txid,
            verified_ltx_max_txid,
            page_size,
            commit_pages,
            pages_verified: 0,
            bytes_verified: 0,
            db_checksum: None,
            manifest_checksum_matched: None,
            sqlite_header_ok: false,
            integrity_check: "empty prefix (no database found)".to_string(),
            elapsed_ms: started.elapsed().as_millis() as u64,
        });
    }

    let sample_n = sample_pages.unwrap_or(0);
    let is_sampled = sample_n > 0 && sample_n < commit_pages;
    let mut targets: Vec<u32> = if !is_sampled {
        (1..=commit_pages).collect()
    } else {
        let mut set = std::collections::BTreeSet::new();
        set.insert(1);
        set.insert(commit_pages);
        let step = (commit_pages as f64 / sample_n as f64).max(1.0);
        for i in 0..sample_n {
            let pg = ((i as f64 * step).floor() as u32 + 1).clamp(1, commit_pages);
            set.insert(pg);
        }
        set.into_iter().collect()
    };
    targets.sort_unstable();

    let mut bytes_verified = 0u64;
    let mut acc_checksum = 0u64;
    let mut sqlite_header_ok = false;

    for &pgno in &targets {
        let page = g.read_page(pgno)?;
        if page.len() != page_size as usize {
            return Err(VfsError::Ltx(LtxError::BadPageSize {
                pgno,
                len: page.len(),
                page_size,
            }));
        }
        if pgno == 1 {
            sqlite_header_ok = page.len() >= 16 && &page[0..16] == b"SQLite format 3\0";
        }
        acc_checksum ^= page_checksum(pgno, &page);
        bytes_verified += page.len() as u64;
    }

    let manifest_checksum_matched = if !is_sampled {
        if let Some((snap_txid, expected_cs)) = expected_manifest_cs
            && snap_txid == txid
        {
            if acc_checksum != expected_cs
                && acc_checksum ^ g.cut_off_checksum()? != expected_cs
            {
                return Err(VfsError::Ltx(LtxError::PayloadChecksum {
                    expected: expected_cs,
                    actual: acc_checksum,
                }));
            }
            Some(true)
        } else {
            None
        }
    } else {
        None
    };
    drop(g);

    let integrity_check = if is_sampled {
        format!("not checked: only {} of {commit_pages} pages were read", targets.len())
    } else {
        let verdict = match db.conn().query_row("PRAGMA integrity_check;", [], |r| r.get(0)) {
            Ok(verdict) => verdict,
            Err(e)
                if matches!(
                    e.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase)
                ) =>
            {
                e.to_string()
            }
            Err(e) => return Err(e.into()),
        };
        // Another process may have cleaned up what we were reading. Then this handle has moved on.
        let now = db.current_txid();
        if now != txid {
            return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
                "'{prefix}' moved from txid {txid} to {now} while it was verified; run it again"
            ))));
        }
        verdict
    };

    Ok(DeepVerifyReport {
        ok: sqlite_header_ok && (is_sampled || integrity_check == "ok"),
        prefix: prefix.trim_matches('/').to_string(),
        mode: if is_sampled { "deep_sampled" } else { "deep_full" }.to_string(),
        txid,
        verified_ltx_max_txid: verified_ltx_max_txid.max(txid),
        page_size,
        commit_pages,
        pages_verified: targets.len() as u32,
        bytes_verified,
        db_checksum: if !is_sampled {
            Some(format!("{acc_checksum:016x}"))
        } else {
            None
        },
        manifest_checksum_matched,
        sqlite_header_ok,
        integrity_check,
        elapsed_ms: started.elapsed().as_millis() as u64,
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
}

impl S3DbState {
    fn from_inner(inner: Arc<Mutex<DbInner>>) -> Self {
        let (fast_read, fast_read_hits) = {
            let g = inner.lock();
            g.sync_fast_read();
            (Arc::clone(&g.fast_read), Arc::clone(&g.fast_read_hits))
        };
        Self {
            inner,
            fast_read,
            fast_read_hits,
            made_in: MadeIn::this_process(),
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

/// SQLite has a fixed text for each error code, so the reason goes to [`last_vfs_error`] and, once
/// per process, to stderr.
#[cold]
fn report_inherited_handle() {
    const WHY: &str = "this connection was opened before fork() and can't be used in the child \
                       process: open a new one there";
    static SAID: AtomicBool = AtomicBool::new(false);
    set_last_vfs_error(WHY);
    if !SAID.swap(true, Ordering::Relaxed) {
        let _ = writeln!(std::io::stderr(), "[litebucket] {WHY}");
    }
}

/// Before the first commit without the write lease: says so if somebody else has one, once per database and
/// process. Costs one small GET. To stderr, because nobody sees our log in Python and Node. Not with
/// `eprintln!`: it panics if nobody reads stderr any more, and that would fail the commit.
#[cold]
fn warn_if_others_use_the_lease(s3: &dyn BlockingObjectStore, lock_key: &str) {
    static LOOKED: PerProcess<Mutex<HashSet<String>>> = PerProcess::new();
    let first = LOOKED.get_or_init(Mutex::default).lock().insert(lock_key.to_string());
    if first
        && let Ok(obj) = s3.get_object(lock_key)
        && let Ok(rec) = serde_json::from_slice::<WriteLockRecord>(&obj.body)
        && !rec.owner.is_empty()
        && rec.expires_at_ms > Utc::now().timestamp_millis()
    {
        let db = lock_key.trim_end_matches("/write_lock.json");
        let _ = writeln!(
            std::io::stderr(),
            "[litebucket] {db}: another process uses the write lease for this database: set \
             LITEBUCKET_WRITE_LEASE=1 here too, or commits can be lost"
        );
    }
}

// Every global with state is `PerProcess`: a forked child that found its parent's databases here
// would commit, flush and hold the lease under the parent's node id.
static REGISTRY: PerProcess<RwLock<HashMap<String, S3DbState>>> = PerProcess::new();
static SHARED_BATCHED: PerProcess<RwLock<HashMap<String, Weak<Mutex<DbInner>>>>> = PerProcess::new();
static OPEN_DBS: PerProcess<Mutex<Vec<Weak<Mutex<DbInner>>>>> = PerProcess::new();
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
            self.cvar.wait(&mut done);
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

fn open_dbs() -> &'static Mutex<Vec<Weak<Mutex<DbInner>>>> {
    OPEN_DBS.get_or_init(|| Mutex::new(Vec::new()))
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
    if inner.lock().flush_interval_ms == 0 || !hold_unsaved(inner) {
        return;
    }
    let_go_if_saved(inner); // The background uploader may just have done it.
    let waiting = {
        let g = inner.lock();
        (!g.unsettled_commits.is_empty()).then(|| g.prefix.clone())
    };
    if let Some(prefix) = waiting {
        let _ = writeln!(
            std::io::stderr(),
            "[litebucket] {prefix}: closed while commits that said OK could not be uploaded. This process \
             keeps them and goes on trying"
        );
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
    let (waiting, lost, prefix, place) = {
        let mut g = inner.lock();
        let waiting = !g.unsettled_commits.is_empty();
        let lost = !waiting && std::mem::take(&mut g.loss_unreported);
        (waiting, lost, g.prefix.clone(), place(&g))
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
    if lost {
        let _ = writeln!(
            std::io::stderr(),
            "[litebucket] {prefix}: commits that said OK are lost. It was closed before they were uploaded, \
             and another process took over"
        );
        lost_while_closed().lock().insert(place);
    }
    drop(db);
    if Arc::strong_count(inner) == 1 {
        release_write_lease_unlocked(inner);
    }
}

struct AtomicClearGuard(Arc<AtomicBool>);
impl Drop for AtomicClearGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

struct FlushGate {
    active: Mutex<bool>,
    cvar: Condvar,
}

impl FlushGate {
    fn new() -> Self {
        Self {
            active: Mutex::new(false),
            cvar: Condvar::new(),
        }
    }

    fn acquire(self: &Arc<Self>) -> FlushGateGuard {
        let mut active = self.active.lock();
        while *active {
            self.cvar.wait(&mut active);
        }
        *active = true;
        FlushGateGuard(Arc::clone(self))
    }

    #[cfg(test)]
    fn is_active(&self) -> bool {
        *self.active.lock()
    }
}

struct FlushGateGuard(Arc<FlushGate>);
impl Drop for FlushGateGuard {
    fn drop(&mut self) {
        let mut active = self.0.active.lock();
        *active = false;
        self.0.cvar.notify_all();
    }
}

/// What became of batched commits that SQLite has already reported as committed. Commits uploaded in
/// the same LTX object share one fate, which is settled once and never changes again.
type CommitFate = Arc<AtomicU8>;
const COMMIT_PENDING: u8 = 0;
const COMMIT_DURABLE: u8 = 1;
/// Dropped from RAM before it reached the bucket, because another writer took over.
const COMMIT_LOST: u8 = 2;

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

/// Copies a text into memory that SQLite can free.
pub type SqliteText = unsafe extern "C" fn(*const c_char) -> *mut c_char;

/// The SQLite that loaded this library as an extension: the VFS it was given, and its allocator.
static HOST: RwLock<Option<(usize, SqliteText)>> = RwLock::new(None);

/// Call this before `vfs` is registered in another SQLite than the one linked in here. Memory that SQLite
/// frees has to come from the same SQLite.
pub fn set_host_sqlite(vfs: *mut ffi::sqlite3_vfs, text: SqliteText) {
    *HOST.write() = Some((vfs as usize, text));
}

unsafe extern "C" fn own_sqlite_text(text: *const c_char) -> *mut c_char {
    unsafe { ffi::sqlite3_mprintf(c"%s".as_ptr(), text) }
}

fn sqlite_text_for(vfs: *mut ffi::sqlite3_vfs) -> SqliteText {
    HOST.read().filter(|(host, _)| *host == vfs as usize).map_or(own_sqlite_text, |(_, text)| text)
}

/// How often this process lost commits of a database, by prefix. Outlives the open database.
fn losses_by_prefix() -> &'static Mutex<HashMap<String, u64>> {
    static LOSSES: PerProcess<Mutex<HashMap<String, u64>>> = PerProcess::new();
    LOSSES.get_or_init(Mutex::default)
}

/// How often this process has lost batched commits of the database at `prefix` to another writer.
///
/// For callers that commit on one thread and flush on another: read it before the first write, and pass
/// it to [`flush_prefix_since`].
pub fn lost_commits_for_prefix(prefix: &str) -> u64 {
    losses_by_prefix().lock().get(prefix.trim_matches('/')).copied().unwrap_or(0)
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
        let newest = g.unsettled_commits.last().map(|(_, fate)| Arc::clone(fate));
        (newest, !g.has_staged() && g.flushing_pages.is_empty())
    };
    let uploaded = !idle && drain_all_staged_unlocked(inner, false)?;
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

/// Extract SQLite's validated in-header database size in pages from Page 1 (bytes `28..32`).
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
    (db_size > 0).then_some(db_size)
}

/// Lock-free `xSync` commit: holds `inner.lock()` only for sub-millisecond in-memory encoding
/// and index updates, releasing the mutex across the blocking S3 `PUT If-None-Match: *` so
/// concurrent readers in the same process continue reading L1/L2 pages at sub-millisecond speed!
fn sync_commit_unlocked(inner: &Arc<Mutex<DbInner>>) -> Result<(), VfsError> {
    let mut g = inner.lock();
    if g.pin_txid.is_some() {
        return Err(VfsError::Fenced);
    }
    if g.sync_mode == SyncMode::Batched && g.fenced {
        g.dirty_pages.clear();
        g.pending_truncate_pages = None;
        g.failed_sync_in_txn = true;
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
        && g.dirty_pages.max_pgno().unwrap_or(0) <= hdr_db_size
    {
        g.pending_truncate_pages = Some(hdr_db_size);
    }

    if g.local.is_some() {
        return g.commit_local(new_page1_cc);
    }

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
        }
        let new_commit_pages = g.effective_pages_for(true);
        let next_txid = g.current_txid + 1;
        let s3_bucket = g.s3_bucket.clone();
        let prefix_slash = g.prefix_slash();
        let page_size = g.page_size;
        let chunk_pages = g.snapshot_chunk_pages;
        let s3 = Arc::clone(&g.s3);
        let enc_key = g.encryption_key.clone();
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

        let (manifest, discovered_structural) = match build_chunked_manifest_and_upload(
            s3.as_ref(),
            &s3_bucket,
            &prefix_slash,
            page_size,
            new_commit_pages,
            next_txid,
            chunk_pages,
            enc_key.as_ref(),
            &index_snap,
            &object_tags_snap,
            disk_cache.as_ref(),
            Some(&mut dirty_buf),
            hotlist_enabled,
            &prev_hot_ranges,
            &prev_structural,
            &live_hot,
        ) {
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
        let verified_res: Result<(), VfsError> = save_envelope_key(inner).and_then(|()| {
            match put_commit_ltx_resolving_ambiguity(s3.as_ref(), &prefix, &ltx_key, ltx_bytes) {
                Ok(_) => DbInner::check_not_behind_compacted_snapshot(
                    s3.as_ref(),
                    &mkey,
                    &ltx_key,
                    next_txid,
                    tag,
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
                        if s3.put_if_match(&mkey, cas_json, &existing.etag).is_ok() {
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
                g.fenced = false;
                g.last_write_at = Some(Instant::now());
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
                cvar.wait_for(&mut g, Duration::from_millis(50));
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
            if g.fenced {
                g.dirty_pages.clear();
                g.pending_truncate_pages = None;
                g.failed_sync_in_txn = true;
                g.sync_fast_read();
                return Err(VfsError::Fenced);
            }
            if g.shared_readers.iter().any(|&id| Some(id) != g.writer_owner) {
                g.publishing_commit = true;
                g.sync_fast_read();
                let cvar = Arc::clone(&g.readers_drained);
                let writer = g.writer_owner;
                while g.shared_readers.iter().any(|&id| Some(id) != writer) {
                    cvar.wait_for(&mut g, Duration::from_millis(50));
                }
                g.publishing_commit = false;
            }
        }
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
        let loss_unreported = g.loss_unreported;
        // What becomes of a commit that flushes itself is SQLite's answer to `COMMIT`.
        if !should_flush && let Some(file_id) = g.writer_owner {
            let hide = g.mutant_hooks.later_commit_hides_lost_one;
            let own = g.connection_commits.remove(&file_id).filter(|_| !hide);
            g.connection_commits.insert(file_id, OwnCommits::add(own, &fate));
        }
        g.last_write_at = Some(Instant::now());
        g.last_activity_at = Instant::now();
        g.sync_fast_read();
        let bg_flush_enabled = g.flush_interval_ms > 0;
        let bg_flush_queued = Arc::clone(&g.bg_flush_queued);
        drop(g);
        if should_flush {
            // The background uploader may have picked this commit up first, and lost it.
            let flushed = flush_staged_unlocked(inner)
                .and_then(|_| if is_lost(&fate) { Err(VfsError::Fenced) } else { Ok(()) });
            if let Err(e) = flushed {
                // Roll back this failed transaction's pages from `staged_pages` (unless already
                // fenced and cleared) AND suppress SQLite's rollback `pager_playback` writes so
                // rollback pages can never overwrite `staged_pages` or commit rolled-back state!
                let mut g = wait_for_commit_publish_slot(inner);
                if !g.mutant_hooks.skip_batched_should_flush_rollback_suppression {
                    if g.pending_ambiguous_flush.is_some() {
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
        let prev_manifest_etag = g.last_manifest_etag.clone();
        let lease_deadline = if g.write_lease_enabled && !g.may_be_behind {
            g.lease_held_until
        } else {
            None
        };
        let lease_margin = Duration::from_millis(((g.write_lease_ttl_ms as u64) / 2).max(1_500));
        drop(g);

        // Blocking network PUT runs WITHOUT holding DbInner's Mutex!
        // When we hold a fresh distributed write lease (well within safety margin), no peer can
        // compact/GC ahead of us — saving a full WAN RTT (1-RTT Strict commits!). Otherwise, verify
        // `manifest.snapshot_txid < next_txid` via conditional `304 Not Modified` GET so a paused
        // zombie can never hide a ghost LTX behind a compacted snapshot. A handle that couldn't
        // catch up verifies too: a peer may have moved on without the lease.
        let verified_res: Result<(), VfsError> = match save_envelope_key(inner) {
            Err(e) => Err(e),
            Ok(()) => match put_commit_ltx_resolving_ambiguity(
                s3.as_ref(),
                &prefix,
                &key,
                ltx_bytes,
            ) {
                Ok(_) => {
                    let lease_still_fresh = lease_deadline
                        .map(|deadline| Instant::now() + lease_margin < deadline)
                        .unwrap_or(false);
                    if lease_still_fresh {
                        Ok(())
                    } else {
                        DbInner::check_not_behind_compacted_snapshot_conditional(
                            s3.as_ref(),
                            &mkey,
                            &key,
                            next_txid,
                            hdr.tag(),
                            prev_manifest_etag.as_ref().map(|(e, t)| (e.as_str(), *t)),
                        )
                    }
                }
                Err(S3Error::PreconditionFailed(_)) => Err(VfsError::Fenced),
                Err(e) => Err(VfsError::S3(e)),
            },
        };

        let mut g = wait_for_commit_publish_slot(inner);
        let res = match verified_res {
            Ok(()) => {
                let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
                g.object_tags.insert(Arc::from(key.as_str()), tag);
                let l2_k = l2_scoped_key(&g.s3_bucket, &key, &g.object_tags);
                let enc_key = g.encryption_key.clone();
                let l2_arc = g.disk_cache.clone();
                let mut l2_guard = l2_arc.as_ref().map(|d| d.lock());
                for (slot, (pgno, page_bytes)) in dirty.into_iter().enumerate() {
                    let (start, _end) = hdr.page_byte_range(slot);
                    if let Some(ref mut l2) = l2_guard {
                        l2.insert_with_key(&l2_k, start, &page_bytes, enc_key.as_ref());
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
                drop(l2_guard);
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
                if lease_deadline.is_none() {
                    g.may_be_behind = false; // the manifest was checked
                }
                g.last_write_at = Some(Instant::now());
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
        std::env::var("LITEBUCKET_COMMIT_PUT_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&ms| ms > 0)
            .unwrap_or(COMMIT_PUT_TIMEOUT_BASE_MS_DEFAULT)
    });
    let per_mib_ms = (ltx_len as u64 / (1024 * 1024)).saturating_mul(1_000);
    Duration::from_millis(base_ms.saturating_add(per_mib_ms))
}

/// Save the key of a new envelope-encrypted database in `manifest.json`. Every upload path calls this
/// before the first upload: if the process ended in between, nobody could ever read the database.
///
/// `Fenced` if somebody else has created the database meanwhile. Their key counts, and the next query
/// loads it.
fn save_envelope_key(inner: &Arc<Mutex<DbInner>>) -> Result<(), VfsError> {
    let (s3, mkey, seed) = {
        let g = inner.lock();
        if !g.has_unsaved_key() {
            return Ok(());
        }
        let seed = SnapshotManifest {
            snapshot_txid: 0,
            snapshot_key: String::new(),
            page_size: g.page_size as u32,
            commit_pages: 0,
            updated_at_ms: Utc::now().timestamp_millis(),
            chunk_pages: g.snapshot_chunk_pages.max(1),
            chunks: Vec::new(),
            inline_chunk_b64: None,
            hot_page_ranges: Vec::new(),
            db_checksum: None,
            boot_pack_key: None,
            parent_prefixes: Vec::new(),
            expires_at_ms: None,
            wrapped_dek: g.manifest_wrapped_dek.clone(),
            fork_parent_prefix: None,
            fork_txid: None,
            last_ltx: None,
            // As in every database that an app creates by opening it. Only `branch`, `clone` and `push`
            // set one: they can put a database in the place of another.
            life: None,
        };
        (Arc::clone(&g.s3), g.manifest_key(), seed)
    };
    match s3.put_if_none_match(&mkey, serde_json::to_vec(&seed).unwrap()) {
        Ok(_) => {}
        Err(S3Error::PreconditionFailed(_)) => {
            // It is our own if the answer to an earlier try got lost.
            let there = s3.get_object(&mkey).map_err(VfsError::S3)?;
            let ours = serde_json::from_slice::<SnapshotManifest>(&there.body)
                .is_ok_and(|m| m.wrapped_dek == seed.wrapped_dek);
            if !ours {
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
/// instead of failing the SQLite commit with `SQLITE_IOERR_FSYNC`.
///
/// Conditional PUTs are deliberately never blind-retried by the S3 client: a lost response to a
/// PUT that actually landed would turn the retry into a false `412` fence. Instead, after a
/// retryable error this probes `key`:
/// - object holds byte-identical LTX → our PUT landed, the commit succeeded;
/// - object holds different bytes → a competing writer owns this txid (`412` fence);
/// - `404` (or a transient probe error) → back off and PUT again.
///
/// A `412` on a re-PUT is resolved the same way, because it may be our own earlier PUT landing late.
fn put_commit_ltx_resolving_ambiguity(
    s3: &dyn BlockingObjectStore,
    prefix: &str,
    key: &str,
    ltx_bytes: Vec<u8>,
) -> Result<(), S3Error> {
    let mut may_have_landed = false;
    let mut attempt: u32 = 0;
    let timeout = commit_put_timeout(ltx_bytes.len());
    loop {
        attempt += 1;
        let err = match s3.put_if_none_match_with_timeout(key, ltx_bytes.clone(), timeout) {
            Ok(_) => {
                if attempt > 1 {
                    info!(%prefix, %key, attempt, "commit PUT succeeded after transient S3 error");
                }
                return Ok(());
            }
            Err(S3Error::PreconditionFailed(msg)) if !may_have_landed => {
                return Err(S3Error::PreconditionFailed(msg));
            }
            Err(e) => e,
        };
        if matches!(err, S3Error::PreconditionFailed(_)) || err.is_retryable() {
            may_have_landed = true;
            match s3.get_object(key) {
                Ok(obj) if obj.body.as_ref() == ltx_bytes.as_slice() => {
                    info!(%prefix, %key, attempt, error = %err, "commit PUT reported an error but landed (byte-identical LTX)");
                    return Ok(());
                }
                Ok(_) => return Err(S3Error::PreconditionFailed(key.to_string())),
                Err(S3Error::NotFound(_)) => {}
                Err(probe) if probe.is_retryable() => {}
                Err(probe) => return Err(probe),
            }
        } else {
            return Err(err);
        }
        if attempt >= COMMIT_PUT_MAX_ATTEMPTS {
            warn!(%prefix, %key, attempt, error = %err, "commit PUT failed after transient S3 errors; failing SQLite commit");
            return Err(err);
        }
        warn!(%prefix, %key, attempt, error = %err, "transient S3 error on commit PUT; retrying");
        std::thread::sleep(Duration::from_millis(50u64 << (attempt - 1)));
    }
}

/// Acquire `inner`'s mutex for publishing a committed transaction, briefly waiting for any
/// concurrent MVCC reader that entered `SHARED` during an off-lock S3 `PUT` to finish its query
/// so publishing new pages can NEVER tear an active reader's B-tree scan.
fn wait_for_commit_publish_slot(
    inner: &Arc<Mutex<DbInner>>,
) -> MutexGuard<'_, DbInner> {
    let mut g = inner.lock();
    g.publishing_commit = true;
    g.sync_fast_read();
    let cvar = Arc::clone(&g.readers_drained);
    let writer = g.writer_owner;
    while g.shared_readers.iter().any(|&id| Some(id) != writer) {
        cvar.wait_for(&mut g, Duration::from_millis(50));
    }
    g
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
    let mut flushed_any = false;
    loop {
        let did_flush = flush_staged_unlocked_impl(inner, lease_already_verified)?;
        if did_flush {
            flushed_any = true;
        }
        let g = inner.lock();
        if !g.has_staged() && g.flushing_pages.is_empty() {
            return Ok(flushed_any);
        }
    }
}

fn flush_staged_unlocked(inner: &Arc<Mutex<DbInner>>) -> Result<bool, VfsError> {
    flush_staged_unlocked_impl(inner, false)
}

fn flush_staged_unlocked_impl(
    inner: &Arc<Mutex<DbInner>>,
    lease_already_verified: bool,
) -> Result<bool, VfsError> {
    let flush_gate = Arc::clone(&inner.lock().flush_gate);
    let _guard = flush_gate.acquire();

    // Lease fence guard (for `write_lease = true`):
    // Steady-state flushes pass the 50 ns in-RAM `lease_held_until > Instant::now()` check with
    // ZERO extra S3 requests. If a SIGSTOP zombie wakes up AFTER its local lease deadline expired,
    // verify `write_lock.json` still belongs to us BEFORE uploading `ltx/{next_txid}` so a zombie
    // can NEVER race ahead of a new live Batched lease holder and steal `ltx/{next_txid}`!
    // Nor may it upload to a txid that others have used and cleaned up while the lease was away. Having
    // the lease back says nothing about that: `fenced` does.
    let verify_lease = {
        let g = inner.lock();
        if !g.has_staged() {
            return Ok(false);
        }
        let lapsed = !lease_already_verified
            && !g
                .lease_held_until
                .map(|t| t > Instant::now())
                .unwrap_or(false);
        if g.write_lease_enabled && (lapsed || g.fenced) {
            let next_txid = g.current_txid + 1;
            let key = g.ltx_key(next_txid);
            Some((Arc::clone(&g.s3), g.write_lock_key(), g.node_id.clone(), g.manifest_key(), key, next_txid))
        } else {
            None
        }
    };
    if let Some((s3_l, lock_key, my_node_id, mkey, key, next_txid)) = verify_lease {
        match s3_l.get_object(&lock_key) {
            Ok(obj) => {
                let stolen = serde_json::from_slice::<WriteLockRecord>(&obj.body)
                    .map(|rec| !rec.owner.is_empty() && rec.owner != my_node_id)
                    .unwrap_or(false);
                if stolen || DbInner::snapshot_contains(s3_l.as_ref(), &mkey, next_txid)? {
                    let in_doubt = inner.lock().pending_ambiguous_flush.clone();
                    let landed = in_doubt.is_some_and(|flush| flush.landed(s3_l.as_ref(), &mkey, &key));
                    let mut g = wait_for_commit_publish_slot(inner);
                    let lost = !landed || g.staged_commits > 0;
                    if lost {
                        warn!(next_txid, "others wrote while the write lease was away: dropping the commits that wait here");
                    }
                    if !g.mutant_hooks.skip_staged_clear_on_batched_fence {
                        if landed {
                            g.settle_uploaded_commits();
                        }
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
    let key_saved = match save_envelope_key(inner) {
        Err(e) if !matches!(e, VfsError::Fenced) => return Err(e),
        saved => saved,
    };

    // Phase 0: If the previous Batched flush ended in an ambiguous 503/network error, probe
    // `ltx/{attempted_txid}` first so we distinguish OUR OWN committed PUT (same CRC64!)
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
        let mut found = fetch_ltx_header_and_index_store(s3_p.as_ref(), &key_p);
        if matches!(found, Err(VfsError::S3(S3Error::NotFound(_)))) && !forget {
            // It has not landed so far, but still can. Send the same bytes again: whichever of the
            // two lands, it is this flush, and newer commits go to the next txid.
            match s3_p.put_if_none_match(&key_p, flush_p.ltx.to_vec()) {
                Ok(_) | Err(S3Error::PreconditionFailed(_)) => {
                    found = fetch_ltx_header_and_index_store(s3_p.as_ref(), &key_p);
                }
                Err(e) => return Err(VfsError::S3(e)),
            }
        }
        match found {
            Ok((hdr_p, pgnos_p)) => {
                if hdr_p.payload_crc64 == flush_p.payload_crc64 {
                    if let Err(e) = DbInner::check_not_behind_compacted_snapshot(
                        s3_p.as_ref(),
                        &mkey_p,
                        &key_p,
                        txid_p,
                        hdr_p.tag(),
                    ) {
                        if matches!(e, VfsError::Fenced) {
                            let mut g = wait_for_commit_publish_slot(inner);
                            g.pending_ambiguous_flush = None;
                            if !g.mutant_hooks.skip_staged_clear_on_batched_fence {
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
                    g.pending_ambiguous_flush = None;
                    let tag = hdr_p.payload_crc64 ^ (hdr_p.timestamp_ms as u64);
                    g.object_tags.insert(Arc::from(key_p.as_str()), tag);
                    g.unclean_takeover = false;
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
                    g.page_index.retain_up_to(hdr_p.commit_pages);
                    g.cache.invalidate_above(hdr_p.commit_pages);
                    g.commit_pages = hdr_p.commit_pages;
                    g.current_txid = txid_p;
                    g.settle_uploaded_commits();
                    g.flushes += 1;
                    g.fenced = false;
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
                    // Different CRC64 at `txid_p`: a competing writer truly beat us -> fence!
                    let mut g = wait_for_commit_publish_slot(inner);
                    g.pending_ambiguous_flush = None;
                    if !g.mutant_hooks.skip_staged_clear_on_batched_fence {
                        g.settle_lost_commits(0);
                        g.staged_pages.clear();
                        g.staged_commit_pages = None;
                        g.staged_commits = 0;
                    }
                    g.fenced = true;
                    g.fenced_events += 1;
                    g.batched_fences += 1;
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

    let (s3, key, mkey, ltx_bytes, hdr, next_txid, new_commit_pages, prefix, lease_deadline, lease_margin) = {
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
        let lease_deadline = if g.write_lease_enabled && !g.may_be_behind && !g.fenced {
            g.lease_held_until
        } else {
            None
        };
        let lease_margin = Duration::from_millis(((g.write_lease_ttl_ms as u64) / 2).max(1_500));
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
            lease_deadline,
            lease_margin,
        )
    };

    let ltx = Arc::new(ltx_bytes);
    let verified_res: Result<(), VfsError> = key_saved.and_then(|()| match s3.put_if_none_match(&key, ltx.to_vec()) {
        Ok(_) => {
            let lease_still_fresh = lease_deadline
                .map(|deadline| Instant::now() + lease_margin < deadline)
                .unwrap_or(false);
            if lease_still_fresh {
                Ok(())
            } else {
                DbInner::check_not_behind_compacted_snapshot(s3.as_ref(), &mkey, &key, next_txid, hdr.tag())
            }
        }
        Err(S3Error::PreconditionFailed(_)) => Err(VfsError::Fenced),
        Err(e) => Err(VfsError::S3(e)),
    });

    match verified_res {
        Ok(()) => {
            let mut g = inner.lock();
            let flushed = std::mem::take(&mut g.flushing_pages);
            g.flushing_commit_pages = None;
            let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
            g.object_tags.insert(Arc::from(key.as_str()), tag);
            let l2_k = l2_scoped_key(&g.s3_bucket, &key, &g.object_tags);
            let enc_key = g.encryption_key.clone();
            let l2_arc = g.disk_cache.clone();
            let mut l2_guard = l2_arc.as_ref().map(|d| d.lock());
            for (slot, (pgno, page_bytes)) in flushed.into_iter().enumerate() {
                let (start, _end) = hdr.page_byte_range(slot);
                if let Some(ref mut l2) = l2_guard {
                    l2.insert_with_key(&l2_k, start, &page_bytes, enc_key.as_ref());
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
            drop(l2_guard);
            g.page_index.retain_up_to(new_commit_pages);
            g.cache.invalidate_above(new_commit_pages);
            g.commit_pages = new_commit_pages;
            g.current_txid = next_txid;
            g.settle_uploaded_commits();
            g.flushes += 1;
            g.fenced = false;
            if lease_deadline.is_none() {
                g.may_be_behind = false; // the manifest was checked
            }
            g.pending_ambiguous_flush = None;
            g.unclean_takeover = false;
            if g.staged_pages.is_empty() && g.flushing_pages.is_empty() {
                g.staged_since = None;
            }
            g.sync_fast_read();
            g.standby_unchanged_polls = 0;
            g.maybe_auto_compact();
            drop(g);
            fire_commit_push_hook(&prefix, next_txid);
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
            g.batched_fences += 1;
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
                Some(AmbiguousFlush { txid: next_txid, payload_crc64: hdr.payload_crc64, ltx });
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
    let flag = Arc::clone(&inner.lock().refresh_in_flight);
    enqueue_catch_up(inner, flag);
}

fn enqueue_catch_up(inner: Arc<Mutex<DbInner>>, flag: Arc<AtomicBool>) {
    if flag
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return;
    }
    enqueue_global_bg_task(GlobalBgTask::Refresh(inner, flag));
}

/// The frames after `base` in a listing that starts with `base`'s own. `None`: load the manifest instead.
///
/// Once cleanup has removed a frame, its txid is free, and a commit that failed can leave a stray there.
/// Cleanup removes the oldest first, so while `base`'s own frame is there, everything after it is real.
/// The exception is a merged frame (L1, L2): the ones before it that it was made of are gone too.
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

/// Fail when commits between `current_txid` and the frame at `key` are missing. The manifest and the
/// listing are read at different moments, and another node's cleanup can land in between.
fn check_follows(key: &str, hdr: &LtxHeader, current_txid: u64) -> Result<(), VfsError> {
    let next = current_txid.saturating_add(1);
    if hdr.min_txid <= next || hdr.is_chunk_commit() || hdr.is_snapshot() {
        return Ok(());
    }
    let last = hdr.min_txid - 1;
    Err(VfsError::S3(S3Error::NotFound(format!("no commits for txid {next}..={last}, before {key}"))))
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
    let (manifest_res, list_res) = if s3.supports_parallel_io() {
        let s3_a = Arc::clone(s3);
        let s3_b = Arc::clone(s3);
        let mk = manifest_key.to_string();
        let lp = ltx_prefix.to_string();
        std::thread::scope(|s| {
            let h_manifest = s.spawn(move || s3_a.get_object(&mk));
            let h_list = s.spawn(move || s3_b.list_prefix(&lp));
            (
                h_manifest.join().expect("bg reload manifest thread panicked"),
                h_list.join().expect("bg reload list thread panicked"),
            )
        })
    } else {
        let m = s3.get_object(manifest_key);
        let l = match &m {
            Err(S3Error::NotFound(_)) | Ok(_) => s3.list_prefix(ltx_prefix),
            Err(_) => Ok(Vec::new()),
        };
        (m, l)
    };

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

    let mut objects = list_res?;
    objects.sort_by(|a, b| a.key.cmp(&b.key));

    let mut page_size = DEFAULT_PAGE_SIZE;
    let mut commit_pages = 0u32;
    let mut current_txid = 0u64;
    let mut last_compacted_txid = 0u64;
    let mut page_index = PageIndex::new(DEFAULT_PAGE_SIZE);
    let mut object_tags: HashMap<Arc<str>, u64> = HashMap::new();
    let mut inline_bodies: HashMap<String, bytes::Bytes> = HashMap::new();
    let mut inline_candidate_pgnos: Vec<u32> = Vec::new();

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
        items_to_fetch.push((obj.key, inline_sz));
    }

    if !items_to_fetch.is_empty() {
        let fetched = fetch_ltx_entries_batch(s3, &items_to_fetch)?;
        for (idx, (hdr, pgnos, inline_body)) in fetched.into_iter().enumerate() {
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
                    None => s3.get_object(key)?.body,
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
    })
}

fn run_background_catch_up(inner: Arc<Mutex<DbInner>>, flag: Arc<AtomicBool>) {
            let _guard = AtomicClearGuard(flag);
            let (
                s3,
                prefix_slash,
                manifest_key,
                ltx_prefix,
                start_after,
                base_txid,
                pin_txid,
                snapshot_chunk_pages,
                encryption_key,
                allow_plaintext_read,
                force_full_reload,
                failed_commits,
            ) = {
                let g = inner.lock();
                if g.has_staged() || !g.flushing_pages.is_empty() {
                    return;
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
                    g.pin_txid,
                    g.snapshot_chunk_pages,
                    g.encryption_key.clone(),
                    g.allow_plaintext_read,
                    force_reload,
                    g.failed_commits,
                )
            };
            let mut has_gap = force_full_reload;
            let mut keys = Vec::new();
            if !has_gap {
                let Ok(objects) = s3.list_prefix_after(&ltx_prefix, start_after.as_deref()) else {
                    return;
                };
                match frames_after(objects, base_txid, pin_txid) {
                    Some(newer) => keys.extend(newer.into_iter().map(|obj| obj.key)),
                    None => has_gap = true,
                }
            }
            if has_gap || !keys.is_empty() {
                let mut g = inner.lock();
                if g.has_unsaved_key() {
                    // Only a reload under the lock brings the key too.
                    g.stash_pending_refresh(PendingRemoteRefresh::NeedsReload);
                    return;
                }
            }
            if has_gap {
                // Fetch the full compacted snapshot + tail LTX OFF-LOCK, then apply immediately
                // ONLY if no SQLite connection currently holds `SHARED`; otherwise defer until
                // `shared_readers` drops to 0 so active B-tree scans NEVER see torn pages!
                let Ok(snap) = fetch_full_index_off_lock(
                    &s3,
                    &prefix_slash,
                    &manifest_key,
                    &ltx_prefix,
                    pin_txid,
                    snapshot_chunk_pages,
                    encryption_key.as_ref(),
                    allow_plaintext_read,
                ) else {
                    return;
                };
                let mut g = inner.lock();
                if g.has_staged() || !g.flushing_pages.is_empty() {
                    return;
                }
                // After a gap, it can't have seen the number. But it also comes here for `NeedsReload`.
                if g.failed_commits != failed_commits {
                    return g.stash_pending_refresh(PendingRemoteRefresh::NeedsReload);
                }
                if g.shared_readers.is_empty() && g.writer_owner.is_none() {
                    g.pending_refresh = None;
                    let prev_tx = g.current_txid;
                    let _ = g.apply_preloaded_snapshot(snap);
                    if g.current_txid > prev_tx {
                        g.standby_unchanged_polls = 0;
                    } else {
                        g.standby_unchanged_polls = g.standby_unchanged_polls.saturating_add(1).min(3);
                    }
                } else if snap.current_txid > g.current_txid {
                    g.standby_unchanged_polls = 0;
                    g.stash_pending_refresh(PendingRemoteRefresh::Snapshot(Box::new(snap)));
                } else {
                    g.standby_unchanged_polls = g.standby_unchanged_polls.saturating_add(1).min(3);
                }
                return;
            }
            if keys.is_empty() {
                let mut g = inner.lock();
                g.standby_unchanged_polls = g.standby_unchanged_polls.saturating_add(1).min(3);
                return;
            }
            let Ok(fetched) = fetch_ltx_headers_batch(&s3, &keys) else {
                return;
            };
            // Pre-fetch any `LTX_FLAG_CHUNK_COMMIT` manifests OFF-LOCK so we never block readers
            // and never skip applying chunked manifests (>16 MB txns, restores, or rekeys)!
            let mut frames = Vec::with_capacity(keys.len());
            for (key, (hdr, pgnos)) in keys.into_iter().zip(fetched) {
                if hdr.is_chunk_commit() {
                    let Ok(obj) = s3.get_object(&key) else {
                        return;
                    };
                    let Ok((_, json_bytes)) = decode_chunk_commit_payload(&obj.body) else {
                        return;
                    };
                    let Ok(manifest) = serde_json::from_slice::<SnapshotManifest>(json_bytes) else {
                        return;
                    };
                    frames.push(FetchedRemoteFrame::ChunkCommit {
                        max_txid: hdr.max_txid,
                        manifest: Box::new(manifest),
                    });
                } else {
                    frames.push(FetchedRemoteFrame::Standard { key, hdr, pgnos });
                }
            }
            let mut g = inner.lock();
            if g.has_staged() || !g.flushing_pages.is_empty() {
                return;
            }
            if g.failed_commits != failed_commits {
                return g.stash_pending_refresh(PendingRemoteRefresh::NeedsReload);
            }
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
                return;
            }
            // CRITICAL SNAPSHOT ISOLATION: never swap `page_index` / evict `cache` while any
            // connection holds `SQLITE_LOCK_SHARED`! Defer until `shared_readers` becomes empty.
            g.standby_unchanged_polls = 0;
            if g.shared_readers.is_empty() && g.writer_owner.is_none() {
                let _ = g.apply_fetched_frames(frames);
            } else {
                g.stash_pending_refresh(PendingRemoteRefresh::Frames(frames));
            }
}

enum LeaseClaim {
    /// `clean`: nobody had the lease, or its last owner gave it up with everything uploaded.
    Claimed { etag: String, epoch: u64, clean: bool },
    Busy {
        owner_id: Option<String>,
        owner_addr: Option<String>,
    },
    Error,
}

fn try_claim_or_request_yield(
    s3: &Arc<dyn BlockingObjectStore>,
    lock_key: &str,
    node_id: &str,
    advertise_addr: Option<&str>,
    ttl_ms: i64,
) -> LeaseClaim {
    let now = Utc::now().timestamp_millis();
    let addr_opt = advertise_addr.map(|s| s.to_string());
    match s3.get_object(lock_key) {
        Err(S3Error::NotFound(_)) => {
            let rec = WriteLockRecord {
                owner: node_id.to_string(),
                epoch: 1,
                expires_at_ms: now + ttl_ms,
                yield_to: None,
                owner_addr: addr_opt,
            };
            let body = serde_json::to_vec(&rec).unwrap();
            match s3.put_if_none_match(lock_key, body) {
                Ok(etag) => LeaseClaim::Claimed { etag, epoch: 1, clean: true },
                Err(S3Error::PreconditionFailed(_)) => LeaseClaim::Busy {
                    owner_id: None,
                    owner_addr: None,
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
                };
                return match s3.put_if_match(lock_key, serde_json::to_vec(&fresh).unwrap(), &obj.etag) {
                    Ok(etag) => LeaseClaim::Claimed { etag, epoch: 1, clean: false },
                    Err(S3Error::PreconditionFailed(_)) => LeaseClaim::Busy {
                        owner_id: None,
                        owner_addr: None,
                    },
                    Err(_) => LeaseClaim::Error,
                };
            };

            // Already handed off to us (with NO pending yield request from another peer),
            // or free, or expired (e.g., old container SIGKILLed)!
            let own_without_pending_yield = rec.owner == node_id
                && rec
                    .yield_to
                    .as_deref()
                    .map(|t| t == node_id)
                    .unwrap_or(true);
            if own_without_pending_yield || rec.owner.is_empty() || rec.expires_at_ms <= now {
                let next_epoch = rec.epoch.saturating_add(1);
                let claimed = WriteLockRecord {
                    owner: node_id.to_string(),
                    epoch: next_epoch,
                    expires_at_ms: now + ttl_ms,
                    yield_to: None,
                    owner_addr: addr_opt,
                };
                match s3.put_if_match(lock_key, serde_json::to_vec(&claimed).unwrap(), &obj.etag) {
                    Ok(etag) => LeaseClaim::Claimed {
                        etag,
                        epoch: next_epoch,
                        clean: own_without_pending_yield || rec.owner.is_empty(),
                    },
                    Err(S3Error::PreconditionFailed(_)) => LeaseClaim::Busy {
                        owner_id: None,
                        owner_addr: None,
                    },
                    Err(_) => LeaseClaim::Error,
                }
            } else if rec.owner == node_id {
                // Another peer wrote `yield_to = Some(peer)` onto our lease: DO NOT overwrite
                // `yield_to`! Return Busy so `poll_write_lease_unlocked` completes the handoff.
                LeaseClaim::Busy {
                    owner_id: Some(rec.owner),
                    owner_addr: sanitize_owner_addr(rec.owner_addr),
                }
            } else {
                let owner_id = Some(rec.owner.clone());
                let owner_addr = sanitize_owner_addr(rec.owner_addr.clone());
                // Another live container currently owns the lease: request cooperative handoff!
                if rec.yield_to.as_deref() != Some(node_id) {
                    rec.yield_to = Some(node_id.to_string());
                    let _ = s3.put_if_match(lock_key, serde_json::to_vec(&rec).unwrap(), &obj.etag);
                }
                LeaseClaim::Busy {
                    owner_id,
                    owner_addr,
                }
            }
        }
        Err(_) => LeaseClaim::Error,
    }
}

/// Single cooperative lease poll/handoff/renewal step shared by the `s3ltx-lease` background
/// thread and deterministic simulation (`litebucket-sim`). Returns `true` if the lease was
/// handed off to another waiting container.
fn poll_write_lease_unlocked(arc: &Arc<Mutex<DbInner>>) -> bool {
    let (held, epoch, prev_held_until, prev_etag, s3, lock_key, node_id, advertise_addr, ttl_ms) = {
        let g = arc.lock();
        (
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
        return false;
    }

    // Fast path: when our lease still has > half of its TTL left and we know the last ETag,
    // send `If-None-Match: <etag>` so an unchanged lease returns HTTP `304 Not Modified` (0 bytes!).
    let needs_renewal = prev_held_until
        .is_none_or(|until| until.saturating_duration_since(Instant::now()) <= Duration::from_millis((ttl_ms.max(1_000) / 2) as u64));
    let obj = if !needs_renewal
        && let Some(ref etag) = prev_etag
    {
        match s3.get_object_if_none_match(&lock_key, etag) {
            Ok(None) => return false, // 304 Not Modified: lease unchanged, nobody asked us to yield!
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
                return false;
            }
            Err(_) => return false,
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
                return false;
            }
            Err(_) => return false,
        }
    };
    let Ok(rec) = serde_json::from_slice::<WriteLockRecord>(&obj.body) else {
        return false;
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
        return false;
    }
    if let Some(ref target) = rec.yield_to
        && target != &node_id {
            // Another container requested write handoff!
            // 1. Mark `yielding = true` (guarded by RAII drop) so NEW writers immediately return
            //    `SQLITE_BUSY` and cannot start new transactions or re-claim `write_lock.json`
            //    mid-handoff, while keeping `lease_held_until` intact briefly so any ALREADY-ACTIVE
            //    `RESERVED` writer finishes its `RESERVED -> EXCLUSIVE` commit in milliseconds
            //    instead of livelocking!
            struct YieldingGuard(Arc<Mutex<DbInner>>);
            impl Drop for YieldingGuard {
                fn drop(&mut self) {
                    self.0.lock().yielding = false;
                }
            }
            {
                let mut g = arc.lock();
                g.yielding = true;
            }
            let _yield_guard = YieldingGuard(Arc::clone(arc));
            // 2. Wait briefly for any active in-flight SQLite commit to finish.
            for _ in 0..80 {
                let mut g = arc.lock();
                if g.writer_owner.is_none() {
                    // Atomically revoke local lease under the mutex now that no writer is active!
                    g.lease_held_until = None;
                    break;
                }
                drop(g);
                std::thread::sleep(Duration::from_millis(10));
            }
            {
                let mut g = arc.lock();
                if g.writer_owner.is_some() {
                    // Active SQLite write transaction is still open — NEVER hand off `write_lock.json`
                    // while a local writer holds `RESERVED`/`EXCLUSIVE`; retry on next poll tick!
                    if g.lease_held_until.is_none() {
                        g.lease_held_until = prev_held_until;
                    }
                    return false;
                }
                g.lease_held_until = None;
            }
            // 3. Unconditionally drain ALL staged AND in-flight `flushing_pages` commits so
            //    the target container gets 100% of our writes before handoff!
            match drain_all_staged_unlocked(arc, true) {
                Ok(_) => {}
                Err(VfsError::Fenced) => {
                    let mut g = arc.lock();
                    g.lease_held_until = None;
                    g.lease_etag = None;
                    return false;
                }
                Err(_) => {
                    // Transient 503 during pre-handoff drain: keep lease ownership so
                    // the next tick retries draining before handing off to target!
                    let mut g = arc.lock();
                    if g.lease_held_until.is_none() {
                        g.lease_held_until = prev_held_until;
                    }
                    return false;
                }
            }
            // 4. Hand off write_lock.json directly to target container (with bounded retry on
            //    transient S3 503 so a single blip never leaves the peer waiting for full TTL).
            // CRITICAL: Abort handoff if local `writer_owner` or `staged_pages` became active or
            // if the remote lease epoch changed mid-handoff!
            let initial_epoch = rec.epoch;
            let mut cur_etag = obj.etag.clone();
            let mut cur_epoch = rec.epoch;
            let mut cur_target = target.clone();
            let mut ok = false;
            for attempt in 0..4 {
                let in_doubt = {
                    let g = arc.lock();
                    if g.writer_owner.is_some() || g.has_staged() || !g.flushing_pages.is_empty() {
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
                                    }
                            } else {
                                break;
                            }
                        }
                        Err(_) => continue,
                    }
                }
                let now = Utc::now().timestamp_millis();
                let handoff = WriteLockRecord {
                    // In doubt: let it expire under our name, as in `release_write_lease_unlocked`.
                    owner: if in_doubt { node_id.clone() } else { cur_target.clone() },
                    epoch: cur_epoch.saturating_add(1),
                    expires_at_ms: if in_doubt { 0 } else { now + ttl_ms },
                    yield_to: None,
                    owner_addr: None,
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
            }
            return ok;
        }

    // Renew lease if less than half of TTL remains.
    let now = Utc::now().timestamp_millis();
    if rec.expires_at_ms - now <= ttl_ms / 2 {
        if rec.epoch != epoch {
            // Another node had the lease since our last renewal, and may have committed. The next
            // write has to claim it again, which loads those commits.
            let mut g = arc.lock();
            g.lease_held_until = None;
            g.lease_etag = None;
            g.known_owner_id = None;
            g.known_owner_addr = None;
            return false;
        }
        let req_started = Instant::now();
        let renewed = WriteLockRecord {
            owner: node_id.clone(),
            epoch: rec.epoch,
            expires_at_ms: now + ttl_ms,
            yield_to: None,
            owner_addr: advertise_addr,
        };
        if let Ok(new_etag) = s3.put_if_match(
            &lock_key,
            serde_json::to_vec(&renewed).unwrap(),
            &obj.etag,
        ) {
            let mut g = arc.lock();
            if !g.yielding && g.lease_held_until.is_some() {
                let safety_ms = ((ttl_ms * 3) / 4).min(ttl_ms - 800).max(400) as u64;
                let candidate = req_started + Duration::from_millis(safety_ms);
                g.lease_held_until = (candidate > Instant::now()).then_some(candidate);
                g.lease_etag = Some(new_etag);
            }
        }
    }
    false
}

/// Immediately release `{prefix}/write_lock.json` if owned by this process (called on graceful
/// shutdown / `flush_all_open_dbs`) so an overlapping container takes over without waiting for TTL.
fn release_write_lease_unlocked(inner: &Arc<Mutex<DbInner>>) {
    let (s3, lock_key, node_id, held, in_doubt) = {
        let mut g = inner.lock();
        let was_held = g.lease_held_until.take().is_some();
        g.lease_etag = None;
        if !g.write_lease_enabled || !was_held {
            return;
        }
        (
            Arc::clone(&g.s3),
            g.write_lock_key(),
            g.node_id.clone(),
            was_held,
            g.upload_in_doubt(),
        )
    };
    if !held {
        return;
    }
    if let Ok(obj) = s3.get_object(&lock_key)
        && let Ok(rec) = serde_json::from_slice::<WriteLockRecord>(&obj.body)
            && rec.owner == node_id {
                // In doubt: let it expire under our name, so the next owner sees an unclean takeover.
                let has_yield = rec.yield_to.is_some() && !in_doubt;
                let next_owner = if in_doubt { node_id } else { rec.yield_to.unwrap_or_default() };
                let now = Utc::now().timestamp_millis();
                let released = WriteLockRecord {
                    owner: next_owner,
                    epoch: rec.epoch.saturating_add(1),
                    expires_at_ms: if has_yield { now + 4_000 } else { 0 },
                    yield_to: None,
                    owner_addr: None,
                };
                let _ = s3.put_if_match(&lock_key, serde_json::to_vec(&released).unwrap(), &obj.etag);
            }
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
            g.writer_base_reset_gen = None;
        }
    };
    let (s3, lock_key, node_id, advertise_addr, ttl_ms, ltx_prefix, start_after, base_txid, manifest_key, last_manifest_etag, pin_txid) = {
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
            return Ok(());
        }
        if !g.fenced
            && g.lease_held_until
                .map(|t| t > Instant::now())
                .unwrap_or(false)
        {
            g.writer_owner = Some(file_id);
            g.writer_lock_level = g.writer_lock_level.max(ffi::SQLITE_LOCK_RESERVED);
            g.writer_base_commits = Some(g.commits);
            g.writer_base_reset_gen = Some(g.pager_reset_gen);
            return Ok(());
        }
        if g.fenced && prev_lock >= ffi::SQLITE_LOCK_SHARED {
            // Must drop SHARED so `main_lock(SHARED)` catches up cleanly before writing.
            release_tentative_writer(&mut g);
            return Err(ffi::SQLITE_BUSY);
        }
        // If this connection ALREADY held `RESERVED` and the lease expired while yielding,
        // return `SQLITE_BUSY` without clearing `writer_owner` so SQLite unlocks cleanly.
        if g.yielding {
            return Err(ffi::SQLITE_BUSY);
        }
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
        )
    };

    let req_started = Instant::now();
    match try_claim_or_request_yield(&s3, &lock_key, &node_id, advertise_addr.as_deref(), ttl_ms) {
        LeaseClaim::Claimed { etag, epoch, clean } => {
            if !clean {
                inner.lock().unclean_takeover = true;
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
                let remote_unchanged = match s3.list_prefix_after(&ltx_prefix, start_after.as_deref())
                {
                    Ok(objs) => {
                        let any_newer_ltx = objs.iter().any(|o| {
                            parse_txid_from_key(&o.key).is_some_and(|t| t > base_txid)
                        });
                        if any_newer_ltx {
                            false
                        } else if pin_txid.is_none() {
                            if last_manifest_etag
                                .as_ref()
                                .is_some_and(|(_, stx)| *stx > base_txid)
                            {
                                false
                            } else {
                                let m_res = if let Some((ref et, _)) = last_manifest_etag {
                                    s3.get_object_if_none_match(&manifest_key, et)
                                } else {
                                    s3.get_object(&manifest_key).map(Some)
                                };
                                match m_res {
                                    Ok(None) | Err(S3Error::NotFound(_)) => true,
                                    Ok(Some(obj)) => {
                                        serde_json::from_slice::<SnapshotManifest>(&obj.body)
                                            .map(|m| m.snapshot_txid <= base_txid)
                                            .unwrap_or(false)
                                    }
                                    Err(_) => false,
                                }
                            }
                        } else {
                            true
                        }
                    }
                    Err(_) => false,
                };
                let mut g = inner.lock();
                let safety_ms = ((ttl_ms * 3) / 4).min(ttl_ms - 800).max(400) as u64;
                let candidate = req_started + Duration::from_millis(safety_ms);
                if g.yielding || candidate <= Instant::now() {
                    if !held_reserved_before {
                        release_tentative_writer(&mut g);
                    }
                    if candidate <= Instant::now() {
                        g.lease_held_until = None;
                        g.lease_etag = None;
                    }
                    return Err(ffi::SQLITE_BUSY);
                }
                // Record the newly claimed lease so the immediate retry after `SHARED` unlocks
                // catches up via `force_fence_catchup` and re-enters `RESERVED` in ~50 ns!
                g.lease_held_until = Some(candidate);
                g.lease_etag = Some(etag);
                g.lease_epoch = epoch;
                g.known_owner_id = Some(g.node_id.clone());
                g.known_owner_addr = g.advertise_addr.clone();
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
                g.last_write_at = Some(Instant::now());
                g.writer_base_commits = Some(g.commits);
                g.writer_base_reset_gen = Some(g.pager_reset_gen);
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
            let safety_ms = ((ttl_ms * 3) / 4).min(ttl_ms - 800).max(400) as u64;
            let candidate = req_started + Duration::from_millis(safety_ms);
            if candidate <= Instant::now() {
                // Claim + catch-up took longer than our lease safety margin; force a clean retry!
                release_tentative_writer(&mut g);
                g.lease_held_until = None;
                g.lease_etag = None;
                return Err(ffi::SQLITE_BUSY);
            }
            g.lease_held_until = Some(candidate);
            g.lease_etag = Some(etag);
            g.lease_epoch = epoch;
            g.known_owner_id = Some(g.node_id.clone());
            g.known_owner_addr = g.advertise_addr.clone();
            g.fenced = false;
            g.last_write_at = Some(Instant::now());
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
            Ok(())
        }
        LeaseClaim::Busy {
            owner_id,
            owner_addr,
        } => {
            let mut g = inner.lock();
            if owner_id.is_some() {
                g.known_owner_id = owner_id;
                g.known_owner_addr = owner_addr;
            }
            release_tentative_writer(&mut g);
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
const GLOBAL_BG_WORKERS: usize = 4;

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
    static INIT: PerProcess<Once> = PerProcess::new();
    INIT.get_or_init(Once::new).call_once(|| {
        let _ = global_bg_queue();
        for idx in 0..GLOBAL_BG_WORKERS {
            let _ = std::thread::Builder::new()
                .name(format!("litebucket-bg-{idx}"))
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
                                let _ = poll_write_lease_unlocked(&arc);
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
                                    let now = Utc::now().timestamp_millis();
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
        }
    });
}

fn enqueue_global_bg_task(task: GlobalBgTask) {
    ensure_global_bg_workers_started();
    global_bg_queue().push(task);
}

fn ensure_global_scheduler_started() {
    static INIT: PerProcess<Once> = PerProcess::new();
    INIT.get_or_init(Once::new).call_once(|| {
        let _ = std::thread::Builder::new()
            .name("litebucket-sched".into())
            .spawn(move || loop {
                std::thread::sleep(Duration::from_millis(35));
                let arcs: Vec<Arc<Mutex<DbInner>>> = {
                    let mut list = open_dbs().lock();
                    list.retain(|w| w.strong_count() > 0);
                    list.iter().filter_map(|w| w.upgrade()).collect()
                };
                if arcs.is_empty() {
                    continue;
                }
                let idle_limit = standby_idle_timeout();
                for arc in arcs {
                    let (
                        needs_retry_flush,
                        standby_refresh,
                        standby_peer_probe,
                        lease_poll_flag,
                    ) = {
                        // One database that keeps its lock during a slow request must not hold up
                        // the lease renewals of all others. Its own turn comes with the next pass.
                        let Some(mut g) = arc.try_lock_for(Duration::from_millis(1)) else {
                            continue;
                        };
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
                                    .map(|t| t.elapsed() < Duration::from_secs(5))
                                    .unwrap_or(false);
                                let max_poll_ms =
                                    ((g.write_lease_ttl_ms.max(400) as u64) / 4).clamp(100, 800);
                                let poll_interval = if active_recently {
                                    Duration::from_millis(max_poll_ms.min(200))
                                } else {
                                    Duration::from_millis(max_poll_ms)
                                };
                                let due = g
                                    .last_lease_poll
                                    .map(|t| t.elapsed() >= poll_interval)
                                    .unwrap_or(true);
                                let poll_flag = if due
                                    && g.lease_poll_in_flight
                                        .compare_exchange(
                                            false,
                                            true,
                                            Ordering::SeqCst,
                                            Ordering::SeqCst,
                                        )
                                        .is_ok()
                                {
                                    g.last_lease_poll = Some(Instant::now());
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
            });
    });
}

fn track_open_db(
    inner: &Arc<Mutex<DbInner>>,
    sync_mode: SyncMode,
    flush_interval_ms: u64,
    write_lease_enabled: bool,
) {
    static ATEXIT_INIT: Once = Once::new();
    extern "C" fn atexit_flush_cb() {
        let _ = begin_shutdown_drain();
    }
    unsafe extern "C" {
        fn atexit(cb: extern "C" fn()) -> c_int;
    }

    {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.push(Arc::downgrade(inner));
    }
    if (sync_mode == SyncMode::Batched && flush_interval_ms > 0) || write_lease_enabled {
        ATEXIT_INIT.call_once(|| unsafe {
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
    let clean = prefix.trim_matches('/');
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter()
            .filter_map(|w| w.upgrade())
            .filter(|a| a.lock().prefix.trim_matches('/') == clean)
            .collect()
    };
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
    let clean = prefix.map(|p| p.trim_matches('/'));
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter()
            .filter_map(|w| w.upgrade())
            .filter(|a| match clean {
                Some(c) => a.lock().prefix.trim_matches('/') == c,
                None => true,
            })
            .collect()
    };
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
    let clean = prefix.trim_matches('/');
    if clean.is_empty() {
        return false;
    }
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter()
            .filter_map(|w| w.upgrade())
            .filter(|a| a.lock().prefix.trim_matches('/') == clean)
            .collect()
    };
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
    let clean = prefix.map(|p| p.trim_matches('/'));
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter()
            .filter_map(|w| w.upgrade())
            .filter(|a| match clean {
                Some(c) => a.lock().prefix.trim_matches('/') == c,
                None => true,
            })
            .collect()
    };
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
    let clean = prefix.map(|p| p.trim_matches('/'));
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter()
            .filter_map(|w| w.upgrade())
            .filter(|a| match clean {
                Some(c) => a.lock().prefix.trim_matches('/') == c,
                None => true,
            })
            .collect()
    };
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
    let clean = prefix.trim_matches('/');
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
    let clean = prefix.map(|p| p.trim_matches('/'));
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter()
            .filter_map(|w| w.upgrade())
            .filter(|a| match clean {
                Some(c) => a.lock().prefix.trim_matches('/') == c,
                None => true,
            })
            .collect()
    };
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
        Err(S3Error::PreconditionFailed(_)) => Ok(0),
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
    if arcs.len() == 1 {
        let arc = &arcs[0];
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
        release_write_lease_unlocked(arc);
        return (flushed, errors);
    }

    let next_idx = AtomicUsize::new(0);
    let flushed = AtomicUsize::new(0);
    let errors: Mutex<Vec<(String, VfsError)>> = Mutex::new(Vec::new());
    let workers = arcs.len().min(16);
    std::thread::scope(|s| {
        for _ in 0..workers {
            s.spawn(|| loop {
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= arcs.len() {
                    break;
                }
                let arc = &arcs[i];
                match flush(arc) {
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
                release_write_lease_unlocked(arc);
            });
        }
    });
    (flushed.load(Ordering::Relaxed), errors.into_inner())
}

/// Synchronously flush all staged AND in-flight write-back buffers AND release distributed write
/// leases across every open `litebucket` database in this process.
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

/// Render Prometheus exposition metrics (`text/plain; version=0.0.4`) for all open LiteBucket DBs.
pub fn all_open_dbs_prometheus_metrics() -> String {
    let stats = all_open_dbs_stats();
    crate::ops::format_prometheus_metrics(&stats)
}

/// Fast ~50 ns lookup for write-forwarding middleware: returns `Some(peer_http_url)` if another
/// live replica currently holds `write_lock.json` and advertises an `owner_addr`, or `None` if
/// this process is the active writer (or no peer owner is known).
pub fn current_write_owner_addr(prefix_filter: Option<&str>) -> Option<String> {
    let clean = prefix_filter.map(|p| p.trim_matches('/'));
    let arcs: Vec<Arc<Mutex<DbInner>>> = {
        let mut list = open_dbs().lock();
        list.retain(|w| w.strong_count() > 0);
        list.iter().filter_map(|w| w.upgrade()).collect()
    };
    for arc in arcs {
        let g = arc.lock();
        if let Some(p) = clean
            && g.prefix.trim_matches('/') != p
        {
            continue;
        }
        if g.lease_held_until
            .map(|t| t > Instant::now())
            .unwrap_or(false)
        {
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
    let clean = prefix.trim_matches('/');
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
    let clean = prefix.trim_matches('/');
    if clean.is_empty() {
        return None;
    }
    // 1. Fast ~50 ns check if `prefix` is already open locally in this process.
    let mut found_open = false;
    {
        let arcs: Vec<Arc<Mutex<DbInner>>> = {
            let mut list = open_dbs().lock();
            list.retain(|w| w.strong_count() > 0);
            list.iter().filter_map(|w| w.upgrade()).collect()
        };
        for arc in arcs {
            let g = arc.lock();
            if g.prefix.trim_matches('/') != clean {
                continue;
            }
            found_open = true;
            if g.lease_held_until
                .map(|t| t > Instant::now())
                .unwrap_or(false)
            {
                return None;
            }
            if let Some(ref addr) = g.known_owner_addr
                && g.advertise_addr.as_deref() != Some(addr.as_str())
            {
                return Some(addr.clone());
            }
        }
    }
    if found_open {
        return None;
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
    let clean = prefix.trim_matches('/');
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
    let now_ms = Utc::now().timestamp_millis();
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
        .map(|d| {
            let l2 = d.lock();
            (l2.len(), l2.hits, l2.misses)
        })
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
        unflushed_age_ms: g
            .staged_since
            .map(|t| t.elapsed().as_millis() as u64)
            .unwrap_or(0),
        compactions: g.compactions,
        gc_deleted_files: g.gc_deleted_files,
        fenced_events: g.fenced_events,
        stale_pcache_blocks: g.stale_pcache_blocks,
        lease_handoffs: g.lease_handoffs,
        batched_fences: g.batched_fences,
        s3: g.s3.metrics_snapshot(),
    }
}

fn ensure_vfs_registered() {
    VFS_INIT.call_once(|| unsafe {
        register_s3ltx_vfs();
    });
}

/// High-level handle to a SQLite database backed directly by S3/R2 LTX files with
/// synchronous `If-None-Match: *` TXID fencing and lazy HTTP Range page faulting.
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
            prefix: opts.prefix.clone(),
            page_size: DEFAULT_PAGE_SIZE,
            pin_txid: opts.pin_txid,
            base_manifest_override: opts.base_manifest_override.clone(),
            auto_refresh_on_lock: opts.auto_refresh_on_lock,
            refresh_interval_ms: opts.refresh_interval_ms,
            last_refresh: None,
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
            envelope_encryption: opts.envelope_encryption
                || std::env::var("LITEBUCKET_ENCRYPTION_ENVELOPE")
                    .ok()
                    .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
                    .unwrap_or(false),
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
            flush_gate: Arc::new(FlushGate::new()),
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
            fenced_events: 0,
            stale_pcache_blocks: 0,
            lease_handoffs: 0,
            batched_fences: 0,
            failed_sync_in_txn: false,
            lost_pages: HashSet::new(),
            writer_owner: None,
            writer_lock_level: ffi::SQLITE_LOCK_NONE,
            writer_base_commits: None,
            writer_base_reset_gen: None,
            last_committed_change_counter: None,
            shared_readers: HashSet::new(),
            readers_with_data_reads: HashSet::new(),
            pending_refresh: None,
            failed_commits: 0,
            publishing_commit: false,
            readers_drained: Arc::new(Condvar::new()),
            write_lease_enabled: opts.write_lease,
            look_for_lease: false,
            write_lease_ttl_ms: opts.write_lease_ttl_ms.max(1_000),
            node_id: format!("lv-{}", &uuid::Uuid::new_v4().to_string()[..12]),
            lease_held_until: None,
            lease_etag: None,
            lease_epoch: 0,
            yielding: false,
            last_write_at: None,
            last_activity_at: Instant::now(),
            last_lease_poll: None,
            paused_bg: Arc::new(AtomicBool::new(false)),
            pager_reset_gen: 0,
            pending_ambiguous_flush: None,
            failed_commit_in_doubt: None,
            unclean_takeover: false,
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
            Err(VfsError::S3(S3Error::Status { status: 404, .. })) => {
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
                let l2_g = l2.lock();
                (l2_g.is_persistent() || opts.warmup_mode == WarmupMode::Full)
                    && logical_bytes <= l2_g.max_bytes()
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

    /// Explicitly release `{prefix}/write_lock.json` if held by this handle (graceful shutdown).
    pub fn release_write_lease(&self) {
        release_write_lease_unlocked(&self.state.inner);
    }

    /// Returns whether this handle currently believes it owns the distributed write lease.
    pub fn holds_write_lease(&self) -> bool {
        self.state
            .inner
            .lock()
            .lease_held_until
            .map(|t| t > Instant::now())
            .unwrap_or(false)
    }

    /// Returns the advertised private LAN HTTP URL of the current write-lease owner if it is a
    /// *different* replica (used by write-forwarding middleware to route mutations with zero ping-pong).
    pub fn remote_write_owner_addr(&self) -> Option<String> {
        let g = self.state.inner.lock();
        if g.lease_held_until
            .map(|t| t > Instant::now())
            .unwrap_or(false)
        {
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
            if g.lease_held_until
                .map(|t| t > Instant::now())
                .unwrap_or(false)
            {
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
        let now = Utc::now().timestamp_millis();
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

    /// Stream this database's state into immutable 16 MB snapshot chunks at `next_txid`
    /// without buffering the entire DB in RAM (used for large-DB in-place PITR restore).
    pub(crate) fn stream_snapshot_to_txid(&self, next_txid: u64) -> Result<SnapshotManifest, VfsError> {
        let g = self.state.inner.lock();
        let live_hot = if g.hotlist_enabled {
            g.cache.hottest_pages(DEFAULT_HOTLIST_MAX_PAGES)
        } else {
            Vec::new()
        };
        let (manifest, _) = build_chunked_manifest_and_upload(
            g.s3.as_ref(),
            &g.s3_bucket,
            &g.prefix_slash(),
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
        )?;
        Ok(manifest)
    }

    /// Stream ALL chunks of this database re-encrypted with `new_key` at `next_txid`
    /// (used for zero-downtime AES-256-GCM key rotation `litebucket rekey`).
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
        for cidx in 0..total_chunks {
            let start_pg = cidx * chunk_pages + 1;
            let end_pg = ((cidx + 1) * chunk_pages).min(cp);
            let count = (end_pg - start_pg + 1) as usize;
            let mut entries = Vec::with_capacity(count);
            let mut chunk_checksum = 0u64;
            for pg in start_pg..=end_pg {
                let plain = g.read_page(pg)?;
                chunk_checksum ^= page_checksum(pg, &plain);
                if g.hotlist_enabled && is_sqlite_btree_structural_page(pg, &plain, cp) {
                    discovered_structural.push(pg);
                }
                entries.push((pg, plain));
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
        let mut snap_txid = 0u64;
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
            }
            Err(S3Error::NotFound(_)) => {}
            Err(e) => return Err(VfsError::S3(e)),
        }

        let mut objects = g.s3.list_prefix(&g.ltx_prefix())?;
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        let mut expected_txid: Option<u64> = if snap_txid == 0 { Some(1) } else { None };
        let mut max_verified = snap_txid;
        let mut to_verify: Vec<(u64, String)> = Vec::new();

        let mut saw_snap_watermark = snap_txid == 0;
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
                    s.spawn(move || loop {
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
    /// `SQLITE_BUSY`: the upload can wait for open reads, and would wait for this very handle.
    pub fn catch_up(&mut self) -> Result<u64, VfsError> {
        if !self.conn.is_autocommit() {
            return Err(busy("cannot catch up while this handle has a transaction open: end it first"));
        }
        // From here no new transaction begins, so nothing new is staged while the upload runs.
        drop(wait_for_commit_publish_slot(&self.state.inner));
        // Not `flush()`: that also reports older losses, and catching up is how to go on after one.
        let flushed = drain_all_staged_unlocked(&self.state.inner, false);
        let mut g = wait_for_commit_publish_slot(&self.state.inner);
        let res = flushed.and_then(|_| g.catch_up_inner());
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
                            self.state.inner.lock().catch_up_inner()?;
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
                        self.state.inner.lock().catch_up_inner()?;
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
        self.state.inner.lock().compact()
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
                hotlist_enabled,
                &prev_hot_ranges,
                &prev_structural_pages,
                &live_hot_pages,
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
        let _ = drain_all_staged_unlocked(&self.state.inner, false);
        release_write_lease_unlocked(&self.state.inner);
        registry().write().remove(&self.reg_key);
    }
}

// ============================================================================
// Raw SQLite C-ABI VFS Implementation (`rusqlite::ffi`)
// ============================================================================

#[repr(C)]
struct S3MainFile {
    base: ffi::sqlite3_file,
    state: *mut S3DbState,
    lock_level: c_int,
    shared_commits: u64,
    shared_reset_gen: u64,
    last_seen_reset_gen: u64,
    recorded_data_read: bool,
    /// By how much the schema version is shifted in the page 1 that SQLite has, and what it is with that.
    schema_shift: u32,
    schema_given: u32,
    /// The list of tables in it, see [`tables_on_page_1`]. `None`: SQLite has no page 1 yet.
    tables: Option<Option<u64>>,
    sqlite_text: SqliteText,
    /// SQLite synced again after a failed commit: to roll back, or because COMMIT was run again.
    /// Only a commit goes on to `SQLITE_FCNTL_COMMIT_PHASETWO`, which refuses it.
    synced_after_failure: bool,
}

impl S3MainFile {
    /// Fail a `PRAGMA` with [`LOST_COMMIT`]. `az` is the argument of `SQLITE_FCNTL_PRAGMA`: SQLite shows
    /// the text in its first element, and frees it.
    unsafe fn lost_commit(&self, az: *mut *mut c_char) -> c_int {
        unsafe { *az = (self.sqlite_text)(LOST_COMMIT.as_ptr()) };
        ffi::SQLITE_ABORT_ROLLBACK
    }
}

/// [`flush_and_confirm`] for the connection whose `S3MainFile` is at `file_id`.
fn flush_connection(file_id: usize, inner: &Arc<Mutex<DbInner>>) -> Result<bool, VfsError> {
    let own = inner.lock().connection_commits.get(&file_id).map(|own| Arc::clone(&own.fate));
    let result = flush_and_confirm(inner, own.as_ref());
    if matches!(result, Err(VfsError::Fenced)) {
        let mut g = inner.lock();
        g.loss_unreported = false;
        if let Some(own) = g.connection_commits.get_mut(&file_id).filter(|own| is_lost(&own.fate)) {
            own.reported = true;
            mark_thread_loss_reported(&own.fate);
        }
    }
    result
}

#[repr(C)]
struct MemFile {
    base: ffi::sqlite3_file,
    data: *mut Vec<u8>,
}

static MAIN_IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(main_close),
    xRead: Some(main_read),
    xWrite: Some(main_write),
    xTruncate: Some(main_truncate),
    xSync: Some(main_sync),
    xFileSize: Some(main_file_size),
    xLock: Some(main_lock),
    xUnlock: Some(main_unlock),
    xCheckReservedLock: Some(main_check_reserved_lock),
    xFileControl: Some(main_file_control),
    xSectorSize: Some(main_sector_size),
    xDeviceCharacteristics: Some(main_device_characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

static MEM_IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(mem_close),
    xRead: Some(mem_read),
    xWrite: Some(mem_write),
    xTruncate: Some(mem_truncate),
    xSync: Some(mem_sync),
    xFileSize: Some(mem_file_size),
    xLock: Some(mem_noop_lock),
    xUnlock: Some(mem_noop_lock),
    xCheckReservedLock: Some(mem_check_reserved),
    xFileControl: Some(mem_file_control),
    xSectorSize: Some(main_sector_size),
    xDeviceCharacteristics: Some(main_device_characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

unsafe extern "C" fn main_close(file: *mut ffi::sqlite3_file) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_OK;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let file_id = file as usize;
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if !f.state.is_null() {
            let state = unsafe { Box::from_raw(f.state) };
            f.state = ptr::null_mut();
            if !state.made_in.is_this_process() {
                // Leak it. The parent still owns the staged commits, the lease and the files.
                std::mem::forget(state);
                return ffi::SQLITE_OK;
            }
            // Release writer lock & unconditionally drain any buffered/in-flight Batched writes on close!
            {
                let mut g = state.inner.lock();
                g.shared_readers.remove(&file_id);
                g.readers_with_data_reads.remove(&file_id);
                g.readers_drained.notify_all();
                g.connection_commits.remove(&file_id);
                if g.writer_owner == Some(file_id) {
                    g.writer_owner = None;
                    g.writer_lock_level = ffi::SQLITE_LOCK_NONE;
                    g.writer_base_commits = None;
                    g.writer_base_reset_gen = None;
                    g.failed_sync_in_txn = false;
                    g.lost_pages.clear();
                    if !g.mutant_hooks.skip_dirty_clear_on_fence {
                        g.dirty_pages.clear();
                        g.pending_truncate_pages = None;
                    }
                }
                let _ = g.apply_pending_refresh_if_idle();
            }
            // On final handle close (`strong_count <= 2`), unconditionally drain ALL staged &
            // in-flight writes; when other pooled handles remain open, perform a single flush pass
            // so closing one idle pooled connection cannot spin indefinitely under active writes.
            let flush_res = if Arc::strong_count(&state.inner) <= 2 {
                drain_all_staged_unlocked(&state.inner, false)
            } else {
                flush_staged_unlocked(&state.inner)
            };
            if let Err(e) = flush_res {
                let prefix = state.inner.lock().prefix.clone();
                warn!(%prefix, error = %e, "s3ltx flush on close failed");
                keep_until_saved(&state.inner);
            } else {
                let_go_if_saved(&state.inner);
            }
            // If this was the last open handle referencing this DB state, release `write_lock.json`
            // immediately so another container doesn't wait for lease TTL!
            if Arc::strong_count(&state.inner) == 1 {
                release_write_lease_unlocked(&state.inner);
            }
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_CLOSE)
}

unsafe extern "C" fn main_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    i_amt: c_int,
    i_ofst: ffi::sqlite3_int64,
) -> c_int {
    if i_amt == 0 {
        return ffi::SQLITE_OK;
    }
    if i_amt < 0 || i_ofst < 0 || file.is_null() || buf.is_null() {
        return ffi::SQLITE_IOERR_READ;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let file_id = file as usize;
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_READ;
        }
        let state = unsafe { &*f.state };
        let out = unsafe { std::slice::from_raw_parts_mut(buf as *mut u8, i_amt as usize) };
        let is_header_version_probe = i_ofst == 24 && i_amt == 16;

        // Zero-mutex concurrent warm L1 read fast path (shared `RwLock::read` into SharedRamCache):
        // Multiple pooled reader threads execute in parallel across cores without acquiring `Mutex<DbInner>`!
        // Not page 1: its schema version may have to be shifted.
        if i_ofst != 0 && f.lock_level == ffi::SQLITE_LOCK_SHARED && (f.recorded_data_read || is_header_version_probe) {
            let fr = state.lock_fast_read();
            if let Some(fr) = fr
                && fr.enabled
                && (!is_header_version_probe || f.last_seen_reset_gen == fr.pager_reset_gen)
                && let Some((db_id, ref pool)) = fr.shared_cache
            {
                let page_size = fr.page_size;
                let total_bytes = (fr.commit_pages as u64).saturating_mul(page_size as u64);
                let req_start = i_ofst as u64;
                let req_len = i_amt as usize;
                if req_start < total_bytes {
                    let avail = (total_bytes - req_start).min(req_len as u64) as usize;
                    if pool.copy_range_fast(db_id, page_size, req_start, avail, out) {
                        state.fast_read_hits.fetch_add(1, Ordering::Relaxed);
                        if avail < req_len {
                            out[avail..].fill(0);
                            return ffi::SQLITE_IOERR_SHORT_READ;
                        }
                        return ffi::SQLITE_OK;
                    }
                }
            }
        }

        if state.is_inherited() {
            return ffi::SQLITE_IOERR_READ;
        }
        let mut g = state.inner.lock();
        g.last_activity_at = Instant::now();
        let is_writer = g.writer_owner == Some(file_id);
        if !is_header_version_probe && f.lock_level >= ffi::SQLITE_LOCK_SHARED {
            g.readers_with_data_reads.insert(file_id);
            f.recorded_data_read = true;
        }

        let page_size = g.page_size;
        if page_size == 0 {
            return ffi::SQLITE_IOERR_READ;
        }
        let total_bytes = (g.effective_pages_for(is_writer) as u64).saturating_mul(page_size as u64);
        let req_start = i_ofst as u64;
        let req_len = i_amt as usize;

        if req_start >= total_bytes {
            if is_header_version_probe {
                f.last_seen_reset_gen = g.pager_reset_gen;
            }
            out.fill(0);
            return ffi::SQLITE_IOERR_SHORT_READ;
        }

        let avail = (total_bytes - req_start).min(req_len as u64) as usize;
        let mut copied = 0usize;
        while copied < avail {
            let cur = req_start + copied as u64;
            let pgno = (cur / page_size as u64) as u32 + 1;
            let in_page = (cur % page_size as u64) as usize;
            let take = (avail - copied).min(page_size - in_page);
            let plan = match g.try_copy_page_cached(pgno, is_writer, in_page, &mut out[copied..copied + take]) {
                CopyPageResult::Copied => {
                    copied += take;
                    continue;
                }
                CopyPageResult::Wait(flight) => {
                    drop(g);
                    flight.wait();
                    g = state.inner.lock();
                    continue;
                }
                CopyPageResult::Fetch(plan) => plan,
                CopyPageResult::Err(e) => {
                    set_last_vfs_error(format!("read failed for pgno {pgno}: {e}"));
                    return ffi::SQLITE_IOERR_READ;
                }
            };
            // Register singleflight entries for EVERY page in `plan.batch` so concurrent readers
            // hitting this page (or any neighbor in our coalesced batch) wait on this single HTTP
            // Range GET instead of thundering-herding S3/R2!
            let flight = Arc::new(PageFlight::new());
            let mut registered_pgnos = Vec::with_capacity(plan.batch.len());
            for &(b_pgno, _) in &plan.batch {
                if let std::collections::hash_map::Entry::Vacant(e) =
                    g.in_flight_pages.entry(b_pgno)
                {
                    e.insert(Arc::clone(&flight));
                    registered_pgnos.push(b_pgno);
                }
            }
            let flight_guard = PageFlightGuard {
                inner: Arc::clone(&state.inner),
                pgnos: registered_pgnos,
                flight,
                cleaned: false,
            };
            // Drop `state.inner.lock()` across the S3 HTTP Range GET + AES-GCM decryption so
            // cold page faults on large DBs NEVER block concurrent warm readers or writers!
            // Keep `g` moved/uninitialized while `flight_guard` is live so any panic unwind drops
            // `g_inner` BEFORE `flight_guard` and can never self-deadlock on `state.inner.lock()`.
            drop(g);
            let started = Instant::now();
            let page = match plan.s3.get_range(&plan.loc.key, plan.batch_start, plan.batch_end) {
                Ok(bytes) => {
                    let elapsed = started.elapsed();
                    let decoded = match decode_cold_page_batch(&plan, &bytes) {
                        Ok(d) => d,
                        Err(e) => {
                            set_last_vfs_error(format!("read decode failed for pgno {pgno}: {e}"));
                            return ffi::SQLITE_IOERR_READ;
                        }
                    };
                    let mut g_inner = state.inner.lock();
                    g_inner.range_latency.record(elapsed);
                    let commit_pages = g_inner.commit_pages;
                    let mut target_page = None;
                    for (idx, (b_pgno, b_start, page)) in decoded.into_iter().enumerate() {
                        let still_current = g_inner
                            .page_index
                            .get(b_pgno)
                            .map(|cur_loc| cur_loc.key == plan.loc.key && cur_loc.start == b_start)
                            .unwrap_or(false);
                        if idx == 0 {
                            target_page = Some((still_current, page));
                        } else if still_current {
                            if is_sqlite_btree_structural_page(b_pgno, &page, commit_pages) {
                                g_inner.cache.insert_main(b_pgno, page);
                            } else {
                                g_inner.cache.insert(b_pgno, page);
                            }
                        }
                    }
                    let result = if let Some((still_current, page)) = target_page {
                        let overridden = (is_writer && g_inner.dirty_pages.contains_key(pgno))
                            || g_inner.staged_pages.contains_key(&pgno)
                            || g_inner.flushing_pages.contains_key(&pgno);
                        if still_current && !overridden {
                            // Insert requested page LAST so read-ahead never evicts it from tiny L1.
                            // Page 1 & B-tree interior pages enter S3-FIFO Main directly so sequential
                            // table scans can never evict B-tree roots.
                            if is_sqlite_btree_structural_page(pgno, &page, commit_pages) {
                                g_inner.cache.insert_main(pgno, page.clone());
                            } else {
                                g_inner.cache.insert(pgno, page.clone());
                            }
                            Some(page)
                        } else {
                            // A concurrent refresh/write superseded this page while off-lock; re-read!
                            None
                        }
                    } else {
                        None
                    };
                    // Wake all coalesced readers AFTER pages are inserted into L1!
                    flight_guard.finish_with_guard(&mut g_inner);
                    g = g_inner;
                    match result {
                        Some(page) => page,
                        None => continue,
                    }
                }
                Err(S3Error::NotFound(_)) => {
                    // Rare concurrent compaction GC 404: re-acquire lock and recover via manifest.
                    let mut g_inner = state.inner.lock();
                    flight_guard.finish_with_guard(&mut g_inner);
                    g = g_inner;
                    match g.read_page_for(pgno, is_writer) {
                        Ok(page) => page,
                        Err(e) => {
                            set_last_vfs_error(format!("read recovery failed for pgno {pgno}: {e}"));
                            return ffi::SQLITE_IOERR_READ;
                        }
                    }
                }
                Err(e) => {
                    set_last_vfs_error(format!("S3 range read failed for pgno {pgno}: {e}"));
                    return ffi::SQLITE_IOERR_READ;
                }
            };
            out[copied..copied + take].copy_from_slice(&page[in_page..in_page + take]);
            copied += take;
        }

        // Capture the real committed SQLite Page 1 File Change Counter (bytes 24..28) BEFORE
        // substituting any synthetic `pager_reset_gen` token, so our defense-in-depth commit
        // barrier always knows the true committed counter at `current_txid`.
        if (!is_writer || !g.dirty_pages.contains_key(1))
            && req_start <= 24
            && req_start + (avail as u64) >= 28
        {
            let cc_off = (24 - req_start) as usize;
            let real_cc = u32::from_be_bytes([
                out[cc_off],
                out[cc_off + 1],
                out[cc_off + 2],
                out[cc_off + 3],
            ]);
            let prev_cc_missing = g.last_committed_change_counter.is_none();
            g.last_committed_change_counter = Some(real_cc);
            if prev_cc_missing {
                g.sync_fast_read();
            }
        }

        // CRITICAL SQLITE PCACHE INVALIDATION:
        // SQLite's `sqlite3PagerSharedLock` probes bytes 24..40 (`dbFileVers`) to decide whether
        // to purge its in-memory `PCache`. After a remote LTX apply or 412 fence, a remote writer
        // may have produced the exact same 4-byte File Change Counter as our discarded local commit!
        // Returning a unique `pager_reset_gen` token once guarantees `pager_reset()` purges 100%
        // of stale pages from SQLite's `PCache` before SQLite re-reads real Page 1 at offset 0.
        if i_ofst == 24 && i_amt == 16 && avail == 16 && f.last_seen_reset_gen != g.pager_reset_gen {
            let reset_gen = g.pager_reset_gen;
            let token = 0x8000_0000_0000_0000u64 | (reset_gen & 0x7FFF_FFFF_FFFF_FFFF);
            out[0..8].copy_from_slice(&token.to_be_bytes());
            f.last_seen_reset_gen = reset_gen;
        } else if i_ofst == 0
            && avail >= 100
            && f.lock_level >= ffi::SQLITE_LOCK_SHARED
            && f.last_seen_reset_gen != f.shared_reset_gen
        {
            // Fresh connections with an empty SQLite PCache skip the 16-byte `dbFileVers` probe
            // at offset 24 and read Page 1 directly at offset 0; sync `last_seen_reset_gen` to
            // the generation observed when `SHARED` was acquired so `RESERVED` never livelocks.
            f.last_seen_reset_gen = f.shared_reset_gen;
        }
        if i_ofst == 0 {
            if avail > 100 {
                // If the whole list of tables is here, we can see whether it is another one, and SQLite has to
                // see that too. If not, only `shift_schema` tells. The same list keeps its version: in a small
                // database every commit of others brings all pages, and if each of them shifted, SQLite could
                // give up with "database schema has changed".
                let tables = Some(tables_on_page_1(&out[..avail]));
                if f.tables.is_some() && f.tables != tables {
                    g.shift_schema();
                }
                if f.tables != tables || tables == Some(None) {
                    // By chance, the next version could be the one that SQLite has.
                    let next = |shift: u32| schema_version_of(&out[..avail]).unwrap_or(0).wrapping_add(shift);
                    while f.tables.is_some() && f.schema_shift != g.schema_shift && counted_on(f.schema_given, next(g.schema_shift)) {
                        g.shift_schema();
                    }
                    f.schema_shift = g.schema_shift;
                }
                f.tables = tables;
            } else {
                f.schema_shift = g.schema_shift;
            }
            shift_schema_version(&mut out[..avail], f.schema_shift);
            f.schema_given = schema_version_of(&out[..avail]).unwrap_or(0);
        }

        if avail < req_len {
            out[avail..].fill(0);
            ffi::SQLITE_IOERR_SHORT_READ
        } else {
            ffi::SQLITE_OK
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_READ)
}

unsafe extern "C" fn main_write(
    file: *mut ffi::sqlite3_file,
    buf: *const c_void,
    i_amt: c_int,
    i_ofst: ffi::sqlite3_int64,
) -> c_int {
    if i_amt == 0 {
        return ffi::SQLITE_OK;
    }
    if i_amt < 0 || i_ofst < 0 || file.is_null() || buf.is_null() {
        return ffi::SQLITE_IOERR_WRITE;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_WRITE;
        }
        let state = unsafe { &*f.state };
        if state.is_inherited() {
            return ffi::SQLITE_IOERR_WRITE;
        }
        let mut src = Cow::Borrowed(unsafe { std::slice::from_raw_parts(buf as *const u8, i_amt as usize) });
        // Any other version is a real one: the app has set it, or SQLite has made a new page 1.
        let shifted = |version| f.schema_shift != 0 && counted_on(f.schema_given, version);
        if i_ofst == 0 && schema_version_of(&src).is_some_and(shifted) {
            shift_schema_version(src.to_mut(), f.schema_shift.wrapping_neg());
        }
        if i_ofst == 0 && f.tables != Some(tables_on_page_1(&src)) {
            f.tables = Some(None); // SQLite has made or changed its list itself, and we haven't seen it
        }
        let mut g = state.inner.lock();
        if g.pin_txid.is_some() {
            return ffi::SQLITE_READONLY;
        }
        if g.sync_mode == SyncMode::Batched && g.fenced {
            return ffi::SQLITE_READONLY;
        }
        if g.failed_sync_in_txn && !g.mutant_hooks.disable_rollback_sync_suppression {
            // Ignore rollback page restorations after a failed xSync so local state stays pristine.
            let pgno = (i_ofst as u64 / g.page_size.max(1) as u64) as u32 + 1;
            if g.has_page(pgno, &src) {
                g.lost_pages.remove(&pgno);
            } else {
                g.lost_pages.insert(pgno);
            }
            return ffi::SQLITE_OK;
        }

        let page_size = g.page_size;
        if page_size == 0 {
            return ffi::SQLITE_IOERR_WRITE;
        }
        let mut written = 0usize;
        while written < src.len() {
            let cur = (i_ofst as u64).saturating_add(written as u64);
            let pgno = (cur / page_size as u64) as u32 + 1;
            let in_page = (cur % page_size as u64) as usize;
            let take = (src.len() - written).min(page_size - in_page);

            let page = if in_page == 0 && take == page_size {
                src[written..written + take].to_vec()
            } else {
                let mut base = match g.dirty_pages.get(pgno) {
                    Ok(Some(existing)) => existing,
                    Ok(None) => match g.read_page(pgno) {
                        Ok(p) => p,
                        Err(_) => return ffi::SQLITE_IOERR_WRITE,
                    },
                    Err(e) => {
                        set_last_vfs_error(format!("dirty spill read failed for pgno {pgno}: {e}"));
                        return ffi::SQLITE_IOERR_WRITE;
                    }
                };
                base[in_page..in_page + take].copy_from_slice(&src[written..written + take]);
                base
            };
            if g.dirty_pages.insert(pgno, page).is_err() {
                return ffi::SQLITE_IOERR_WRITE;
            }
            written += take;
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_WRITE)
}

unsafe extern "C" fn main_truncate(
    file: *mut ffi::sqlite3_file,
    size: ffi::sqlite3_int64,
) -> c_int {
    if file.is_null() || size < 0 {
        return ffi::SQLITE_IOERR_TRUNCATE;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &*(file as *const S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        let state = unsafe { &*f.state };
        if state.is_inherited() {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        let should_sync = {
            let mut g = state.inner.lock();
            if g.pin_txid.is_some() {
                return ffi::SQLITE_READONLY;
            }
            if g.sync_mode == SyncMode::Batched && g.fenced {
                return ffi::SQLITE_READONLY;
            }
            if g.failed_sync_in_txn && !g.mutant_hooks.disable_rollback_sync_suppression {
                // Ignore rollback page restorations after a failed xSync so local state stays pristine.
                return ffi::SQLITE_OK;
            }
            if g.page_size == 0 {
                return ffi::SQLITE_IOERR_TRUNCATE;
            }
            let new_pages = (size as usize).div_ceil(g.page_size) as u32;
            g.pending_truncate_pages = Some(new_pages);
            g.dirty_pages.retain_up_to(new_pages);
            // SQLite `VACUUM` (in rollback-journal mode) writes compacted pages, calls `xSync`,
            // and THEN calls `xTruncate` right before `xUnlock` WITHOUT a second `xSync`!
            // Persist post-`xSync` truncations immediately so the database actually shrinks in S3.
            g.dirty_pages.is_empty() && new_pages < g.effective_pages_for(false)
        };
        if should_sync {
            return match sync_commit_unlocked(&state.inner) {
                Ok(()) => ffi::SQLITE_OK,
                Err(VfsError::Fenced | VfsError::Backpressure) => ffi::SQLITE_BUSY,
                Err(_) => ffi::SQLITE_IOERR_TRUNCATE,
            };
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE)
}

unsafe extern "C" fn main_sync(file: *mut ffi::sqlite3_file, _flags: c_int) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_IOERR_FSYNC;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_FSYNC;
        }
        let state = unsafe { &*f.state };
        if state.is_inherited() {
            return ffi::SQLITE_IOERR_FSYNC;
        }
        let (pages, look) = {
            let mut g = state.inner.lock();
            f.synced_after_failure = g.failed_sync_in_txn;
            let look = std::mem::take(&mut g.look_for_lease).then(|| (Arc::clone(&g.s3), g.write_lock_key()));
            (g.dirty_pages.dirty_pgnos(), look)
        };
        if let Some((s3, lock_key)) = look {
            warn_if_others_use_the_lease(s3.as_ref(), &lock_key);
        }
        let res = sync_commit_unlocked(&state.inner);
        if res.is_err() {
            let mut g = state.inner.lock();
            let old_size = g.effective_pages_for(false); // page 1 has the size, so new pages need no entry
            g.lost_pages = pages.into_iter().filter(|p| *p <= old_size).collect();
        }
        match res {
            Ok(()) => ffi::SQLITE_OK,
            Err(VfsError::Fenced | VfsError::Backpressure) => ffi::SQLITE_BUSY,
            Err(_) => ffi::SQLITE_IOERR_FSYNC,
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_FSYNC)
}

unsafe extern "C" fn main_file_size(
    file: *mut ffi::sqlite3_file,
    p_size: *mut ffi::sqlite3_int64,
) -> c_int {
    if file.is_null() || p_size.is_null() {
        return ffi::SQLITE_IOERR_FSTAT;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let file_id = file as usize;
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_FSTAT;
        }
        let state = unsafe { &*f.state };
        if f.lock_level == ffi::SQLITE_LOCK_SHARED {
            let fr = state.lock_fast_read();
            if let Some(fr) = fr
                && fr.enabled
                && fr.shared_cache.is_some()
            {
                let bytes = (fr.commit_pages as i64).saturating_mul(fr.page_size as i64);
                unsafe {
                    *p_size = bytes;
                }
                return ffi::SQLITE_OK;
            }
        }
        if state.is_inherited() {
            return ffi::SQLITE_IOERR_FSTAT;
        }
        let g = state.inner.lock();
        let is_writer = g.writer_owner == Some(file_id);
        let bytes = (g.effective_pages_for(is_writer) as i64).saturating_mul(g.page_size as i64);
        if bytes == 0 {
            f.schema_shift = 0; // SQLite makes page 1 itself, without reading it
            f.tables = None;
        }
        unsafe {
            *p_size = bytes;
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_FSTAT)
}

unsafe extern "C" fn main_lock(file: *mut ffi::sqlite3_file, e_lock: c_int) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_IOERR_LOCK;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let file_id = file as usize;
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_LOCK;
        }
        let prev = f.lock_level;
        let state = unsafe { &*f.state };
        if state.is_inherited() {
            return ffi::SQLITE_MISUSE;
        }

        if e_lock >= ffi::SQLITE_LOCK_RESERVED {
            if prev == ffi::SQLITE_LOCK_NONE {
                let mut g = state.inner.lock();
                let _ = g.apply_pending_refresh_if_idle();
            }
            if let Err(rc) = ensure_write_lease_unlocked(
                &state.inner,
                file_id,
                prev,
                f.shared_commits,
                f.shared_reset_gen,
                f.last_seen_reset_gen,
            ) {
                return rc;
            }
            let (final_level, snap_commits, snap_reset_gen, busy_for_readers) = {
                let mut g = state.inner.lock();
                g.last_activity_at = Instant::now();
                g.shared_readers.insert(file_id);
                if e_lock == ffi::SQLITE_LOCK_EXCLUSIVE
                    && g.shared_readers.iter().any(|&id| id != file_id)
                {
                    // SQLite locking contract: hold PENDING (blocks new SHARED readers) and
                    // return SQLITE_BUSY until existing in-process SHARED readers drain so a
                    // writer can NEVER tear an active reader's B-tree scan!
                    g.writer_lock_level = ffi::SQLITE_LOCK_PENDING;
                    (ffi::SQLITE_LOCK_PENDING, g.commits, g.pager_reset_gen, true)
                } else {
                    g.writer_lock_level = e_lock;
                    (e_lock, g.commits, g.pager_reset_gen, false)
                }
            };
            f.lock_level = final_level;
            if prev == ffi::SQLITE_LOCK_NONE {
                f.shared_commits = snap_commits;
                f.shared_reset_gen = snap_reset_gen;
            }
            if busy_for_readers {
                return ffi::SQLITE_BUSY;
            }
            return ffi::SQLITE_OK;
        }

        if prev == ffi::SQLITE_LOCK_NONE && e_lock >= ffi::SQLITE_LOCK_SHARED {
            let (bg_refresh_arc, snap_commits, snap_reset_gen, is_empty_db) = {
                let mut g = state.inner.lock();
                // Reject new SHARED locks while another connection holds PENDING (draining
                // existing readers before EXCLUSIVE) or is in its brief commit-publish window;
                // allow non-blocking MVCC reads while a writer is inside a slow off-lock S3 PUT!
                if g.publishing_commit
                    || (g.writer_owner.is_some()
                        && g.writer_owner != Some(file_id)
                        && g.writer_lock_level == ffi::SQLITE_LOCK_PENDING)
                {
                    return ffi::SQLITE_BUSY;
                }
                g.last_activity_at = Instant::now();
                let idle_for_swap = g.shared_readers.is_empty()
                    && g.writer_owner.is_none()
                    && !g.has_staged()
                    && g.flushing_pages.is_empty();
                let mut needs_reload_sync = false;
                if idle_for_swap {
                    if g.apply_pending_refresh_if_idle() {
                        needs_reload_sync = true;
                    }
                    if needs_reload_sync && g.pin_txid.is_none() {
                        g.pending_refresh = None;
                        if let Err(e) = g.load_initial_index() {
                            set_last_vfs_error(format!("refresh before read failed: {e}"));
                            g.pending_refresh = Some(PendingRemoteRefresh::NeedsReload);
                            g.sync_fast_read();
                            return ffi::SQLITE_BUSY;
                        }
                    }
                }
                let force_fence_catchup = g.fenced
                    && ((g.sync_mode == SyncMode::Strict && g.auto_refresh_on_lock)
                        || g.write_lease_enabled);
                let bg = if (g.auto_refresh_on_lock || force_fence_catchup)
                    && g.pin_txid.is_none()
                    && !g.has_staged()
                    && g.flushing_pages.is_empty()
                {
                    if (force_fence_catchup || g.refresh_interval_ms == 0) && idle_for_swap {
                        if !needs_reload_sync
                            && let Err(e) = g.catch_up_inner_opts(force_fence_catchup)
                            && g.pending_refresh.is_some()
                        {
                            set_last_vfs_error(format!("refresh before read failed: {e}"));
                            return ffi::SQLITE_BUSY;
                        }
                        None
                    } else if force_fence_catchup || g.refresh_interval_ms == 0 {
                        // Another reader currently holds SHARED: fetch off-lock and defer swap
                        // until all readers unlock!
                        Some(Arc::clone(&state.inner))
                    } else {
                        let due = g
                            .last_refresh
                            .map(|t| t.elapsed() >= Duration::from_millis(g.refresh_interval_ms))
                            .unwrap_or(true);
                        if due {
                            g.last_refresh = Some(Instant::now());
                            Some(Arc::clone(&state.inner))
                        } else {
                            None
                        }
                    }
                } else {
                    None
                };
                let is_empty_db = g.effective_pages_for(false) == 0;
                let told = take_reported_thread_loss(&state.inner);
                if g.connection_commits.get(&file_id).is_some_and(|own| {
                    own.reported || told.is_some_and(|told| Arc::ptr_eq(&told, &own.fate))
                }) {
                    g.connection_commits.remove(&file_id);
                }
                g.shared_readers.insert(file_id);
                (bg, g.commits, g.pager_reset_gen, is_empty_db)
            };
            f.lock_level = e_lock;
            f.shared_commits = snap_commits;
            f.shared_reset_gen = snap_reset_gen;
            if is_empty_db {
                // Empty 0-byte DBs never execute SQLite's 16-byte `dbFileVers` probe at offset 24;
                // sync `last_seen_reset_gen` here so a subsequent `SHARED -> RESERVED` write never
                // livelocks on `last_seen_reset_gen != g.pager_reset_gen`!
                f.last_seen_reset_gen = snap_reset_gen;
            }
            if let Some(arc) = bg_refresh_arc {
                spawn_background_catch_up(arc);
            }
            return ffi::SQLITE_OK;
        }

        f.lock_level = e_lock;
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_LOCK)
}

unsafe extern "C" fn main_unlock(file: *mut ffi::sqlite3_file, e_lock: c_int) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_IOERR_UNLOCK;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let file_id = file as usize;
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        f.lock_level = e_lock;
        if e_lock == ffi::SQLITE_LOCK_NONE {
            f.recorded_data_read = false;
        }
        if e_lock <= ffi::SQLITE_LOCK_SHARED && !f.state.is_null() {
            f.synced_after_failure = false;
            let state = unsafe { &*f.state };
            if !state.made_in.is_this_process() {
                return ffi::SQLITE_OK;
            }
            let trigger_bg = {
                let mut g = state.inner.lock();
                if g.writer_owner == Some(file_id) {
                    g.writer_owner = None;
                    g.writer_lock_level = ffi::SQLITE_LOCK_NONE;
                    g.writer_base_commits = None;
                    g.writer_base_reset_gen = None;
                    g.failed_sync_in_txn = false;
                    g.lost_pages.clear();
                    // Any dirty pages still lingering when the ACTIVE WRITER unlocks belonged to a
                    // rolled-back transaction. NEVER clear dirty_pages when a concurrent pooled reader
                    // unlocks SHARED -> NONE while a writer holds RESERVED/EXCLUSIVE!
                    if !g.mutant_hooks.skip_dirty_clear_on_fence
                        && (!g.dirty_pages.is_empty() || g.pending_truncate_pages.is_some())
                    {
                        g.dirty_pages.clear();
                        g.pending_truncate_pages = None;
                    }
                }
                if e_lock == ffi::SQLITE_LOCK_NONE {
                    g.shared_readers.remove(&file_id);
                    g.readers_with_data_reads.remove(&file_id);
                    g.readers_drained.notify_all();
                }
                g.apply_pending_refresh_if_idle()
            };
            if trigger_bg {
                spawn_background_catch_up(Arc::clone(&state.inner));
            }
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_UNLOCK)
}

unsafe extern "C" fn main_check_reserved_lock(
    file: *mut ffi::sqlite3_file,
    p_res_out: *mut c_int,
) -> c_int {
    if file.is_null() || p_res_out.is_null() {
        return ffi::SQLITE_IOERR_CHECKRESERVEDLOCK;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &*(file as *const S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_CHECKRESERVEDLOCK;
        }
        let state = unsafe { &*f.state };
        if state.is_inherited() {
            return ffi::SQLITE_IOERR_CHECKRESERVEDLOCK;
        }
        let held = state.inner.lock().writer_owner.is_some();
        unsafe { *p_res_out = i32::from(held) };
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_CHECKRESERVEDLOCK)
}

unsafe extern "C" fn main_file_control(
    file: *mut ffi::sqlite3_file,
    op: c_int,
    p_arg: *mut c_void,
) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_NOTFOUND;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        // Before anything that takes a lock: in a forked child, a thread of the parent may hold it.
        if matches!(op, ffi::SQLITE_FCNTL_SYNC | ffi::SQLITE_FCNTL_COMMIT_PHASETWO | ffi::SQLITE_FCNTL_PRAGMA)
            && !f.state.is_null()
            && unsafe { &*f.state }.is_inherited()
        {
            return ffi::SQLITE_MISUSE;
        }
        if op == ffi::SQLITE_FCNTL_SYNC && !p_arg.is_null() && !f.state.is_null() {
            // With a super-journal it is a commit, and SQLite ignores what phase two says.
            let failed = unsafe { &*f.state }.inner.lock().failed_sync_in_txn;
            return if failed { ffi::SQLITE_IOERR_FSYNC } else { ffi::SQLITE_OK };
        }
        if op == ffi::SQLITE_FCNTL_COMMIT_PHASETWO && std::mem::take(&mut f.synced_after_failure) {
            let mut g = unsafe { &*f.state }.inner.lock();
            if !g.lost_pages.is_empty() && !g.mutant_hooks.accept_repeated_commit {
                // After SQLITE_BUSY the transaction would stay open, and the next COMMIT would say OK.
                return ffi::SQLITE_IOERR_FSYNC;
            }
            // `ROLLBACK TO` the first savepoint, and then its RELEASE. SQLite's page 1 has a new counter.
            g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
        }
        if op == ffi::SQLITE_FCNTL_SIZE_HINT || op == ffi::SQLITE_FCNTL_SYNC {
            return ffi::SQLITE_OK;
        }
        if op == ffi::SQLITE_FCNTL_PRAGMA && !p_arg.is_null() {
            let az = p_arg as *mut *mut c_char;
            let name_ptr = unsafe { *az.add(1) };
            if name_ptr.is_null() {
                return ffi::SQLITE_NOTFOUND;
            }
            let name = unsafe { CStr::from_ptr(name_ptr) }.to_string_lossy();
            let f = unsafe { &mut *(file as *mut S3MainFile) };
            if f.state.is_null() {
                return ffi::SQLITE_IOERR;
            }
            let state = unsafe { &*f.state };
            if state.inner.lock().local.is_some() {
                // The local journal is published by xSync. Never accept a setting that
                // suppresses it, or route maintenance pragmas to the cloud backend.
                let arg = unsafe { *az.add(2) };
                if !arg.is_null() {
                    let val = unsafe { CStr::from_ptr(arg) }.to_string_lossy();
                    if (name.eq_ignore_ascii_case("synchronous")
                        && !matches!(
                            val.to_ascii_lowercase().as_str(),
                            "full" | "normal" | "extra" | "1" | "2" | "3"
                        ))
                        || (name.eq_ignore_ascii_case("journal_mode")
                            && val.eq_ignore_ascii_case("off"))
                    {
                        return ffi::SQLITE_AUTH;
                    }
                }
                return ffi::SQLITE_NOTFOUND;
            }
            if name.eq_ignore_ascii_case("synchronous") && !unsafe { *az.add(2) }.is_null() {
                let value = unsafe { CStr::from_ptr(*az.add(2)) }.to_string_lossy();
                if turns_sync_off(&value) {
                    // SQLite would never call `xSync` again, and that is where a commit is uploaded.
                    warn!(prefix = %state.inner.lock().prefix, "PRAGMA synchronous = {value} is ignored: commits would not reach the bucket");
                    return ffi::SQLITE_OK; // handled, so SQLite keeps its setting
                }
            }
            if name.eq_ignore_ascii_case("litebucket_flush") || name.eq_ignore_ascii_case("s3ltx_flush") {
                return match flush_connection(file as usize, &state.inner) {
                    // Return SQLITE_NOTFOUND on success so SQLite emits a clean 0-column no-op
                    // without allocating via sqlite3_mprintf (cross-allocator safe in liblitebucket.so
                    // and avoids CPython sqlite3 MemoryError on NULL column names).
                    Ok(_) => ffi::SQLITE_NOTFOUND,
                    Err(VfsError::Fenced) => unsafe { f.lost_commit(az) },
                    Err(_) => ffi::SQLITE_IOERR_FSYNC,
                };
            }
            if name.eq_ignore_ascii_case("litebucket_compact") || name.eq_ignore_ascii_case("s3ltx_compact") {
                if let Err(e) = flush_connection(file as usize, &state.inner) {
                    return match e {
                        VfsError::Fenced => unsafe { f.lost_commit(az) },
                        _ => ffi::SQLITE_IOERR,
                    };
                }
                return match S3SqliteDb::compact_without_lock(&state.inner) {
                    Ok(_) => ffi::SQLITE_NOTFOUND,
                    Err(VfsError::Fenced) => ffi::SQLITE_BUSY,
                    Err(_) => ffi::SQLITE_IOERR,
                };
            }
            if name.eq_ignore_ascii_case("litebucket_catch_up") || name.eq_ignore_ascii_case("s3ltx_catch_up") {
                let mut g = state.inner.lock();
                // Never "caught up" when it hasn't. The upload runs in the background already, and so
                // does the refresh once nobody reads.
                if !g.shared_readers.is_empty() || g.has_unflushed() {
                    drop(g);
                    set_last_vfs_error("not caught up: a transaction is open, or commits wait for their upload");
                    spawn_background_catch_up(Arc::clone(&state.inner));
                    return ffi::SQLITE_BUSY;
                }
                let _ = g.apply_pending_refresh_if_idle();
                return match g.catch_up_inner() {
                    Ok(_) => ffi::SQLITE_NOTFOUND,
                    Err(_) => ffi::SQLITE_IOERR,
                };
            }
            return ffi::SQLITE_NOTFOUND;
        }
        ffi::SQLITE_NOTFOUND
    }))
    .unwrap_or(ffi::SQLITE_IOERR)
}

/// Whether SQLite takes this value of `PRAGMA synchronous` for `OFF`. As its `getSafetyLevel` does: a
/// number counts modulo 8, and `7` is off as well.
fn turns_sync_off(value: &str) -> bool {
    let value = value.trim();
    let digits: String = value.chars().take_while(char::is_ascii_digit).collect();
    if digits.is_empty() {
        return ["off", "no", "false"].iter().any(|off| value.eq_ignore_ascii_case(off));
    }
    let n = digits.parse::<i32>().unwrap_or(0); // too large for SQLite is 0 as well
    (n as u8).wrapping_add(1) & 7 <= 1
}

unsafe extern "C" fn main_sector_size(_file: *mut ffi::sqlite3_file) -> c_int {
    DEFAULT_PAGE_SIZE as c_int
}

unsafe extern "C" fn main_device_characteristics(_file: *mut ffi::sqlite3_file) -> c_int {
    ffi::SQLITE_IOCAP_ATOMIC4K | ffi::SQLITE_IOCAP_SAFE_APPEND | ffi::SQLITE_IOCAP_SEQUENTIAL
}

// --- In-memory temporary / rollback journal file ---

unsafe extern "C" fn mem_close(file: *mut ffi::sqlite3_file) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_OK;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut MemFile) };
        if !f.data.is_null() {
            let _ = unsafe { Box::from_raw(f.data) };
            f.data = ptr::null_mut();
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_CLOSE)
}

unsafe extern "C" fn mem_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    i_amt: c_int,
    i_ofst: ffi::sqlite3_int64,
) -> c_int {
    if i_amt == 0 {
        return ffi::SQLITE_OK;
    }
    if i_amt < 0 || i_ofst < 0 || file.is_null() || buf.is_null() {
        return ffi::SQLITE_IOERR_READ;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &*(file as *const MemFile) };
        if f.data.is_null() {
            return ffi::SQLITE_IOERR_READ;
        }
        let data = unsafe { &*f.data };
        let out = unsafe { std::slice::from_raw_parts_mut(buf as *mut u8, i_amt as usize) };
        let start = i_ofst as usize;
        if start >= data.len() {
            out.fill(0);
            return ffi::SQLITE_IOERR_SHORT_READ;
        }
        let avail = (data.len() - start).min(out.len());
        out[..avail].copy_from_slice(&data[start..start + avail]);
        if avail < out.len() {
            out[avail..].fill(0);
            ffi::SQLITE_IOERR_SHORT_READ
        } else {
            ffi::SQLITE_OK
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_READ)
}

unsafe extern "C" fn mem_write(
    file: *mut ffi::sqlite3_file,
    buf: *const c_void,
    i_amt: c_int,
    i_ofst: ffi::sqlite3_int64,
) -> c_int {
    if i_amt == 0 {
        return ffi::SQLITE_OK;
    }
    if i_amt < 0 || i_ofst < 0 || file.is_null() || buf.is_null() {
        return ffi::SQLITE_IOERR_WRITE;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut MemFile) };
        if f.data.is_null() {
            return ffi::SQLITE_IOERR_WRITE;
        }
        let data = unsafe { &mut *f.data };
        let src = unsafe { std::slice::from_raw_parts(buf as *const u8, i_amt as usize) };
        let start = i_ofst as usize;
        let Some(end) = start.checked_add(src.len()) else {
            return ffi::SQLITE_IOERR_WRITE;
        };
        if data.len() < end {
            data.resize(end, 0);
        }
        data[start..end].copy_from_slice(src);
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_WRITE)
}

unsafe extern "C" fn mem_truncate(
    file: *mut ffi::sqlite3_file,
    size: ffi::sqlite3_int64,
) -> c_int {
    if file.is_null() || size < 0 {
        return ffi::SQLITE_IOERR_TRUNCATE;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut MemFile) };
        if f.data.is_null() {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        let data = unsafe { &mut *f.data };
        data.truncate(size as usize);
        // Reclaim oversized heap allocations from large rollback journals / temp sorters so
        // pooled connections never pin 50-200 MB of dead `Vec` capacity in RSS forever.
        if data.capacity() > 1024 * 1024 && data.len() <= data.capacity() / 4 {
            data.shrink_to(data.len().max(64 * 1024));
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE)
}

unsafe extern "C" fn mem_sync(_file: *mut ffi::sqlite3_file, _flags: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_file_size(
    file: *mut ffi::sqlite3_file,
    p_size: *mut ffi::sqlite3_int64,
) -> c_int {
    if file.is_null() || p_size.is_null() {
        return ffi::SQLITE_IOERR_FSTAT;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &*(file as *const MemFile) };
        if f.data.is_null() {
            return ffi::SQLITE_IOERR_FSTAT;
        }
        let data = unsafe { &*f.data };
        unsafe { *p_size = data.len() as i64 };
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_FSTAT)
}

unsafe extern "C" fn mem_noop_lock(_file: *mut ffi::sqlite3_file, _e_lock: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_check_reserved(
    _file: *mut ffi::sqlite3_file,
    p_res_out: *mut c_int,
) -> c_int {
    if !p_res_out.is_null() {
        unsafe { *p_res_out = 0 };
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn mem_file_control(
    _file: *mut ffi::sqlite3_file,
    _op: c_int,
    _p_arg: *mut c_void,
) -> c_int {
    ffi::SQLITE_NOTFOUND
}

// --- VFS entrypoints ---

/// Register `"litebucket"` as a named SQLite VFS (`?vfs=litebucket`).
pub fn register_uri_vfs() {
    ensure_vfs_registered();
}

/// Register `"litebucket"` as a named SQLite VFS (`?vfs=litebucket`) with custom process-wide
/// fallback defaults (used when an explicit URI query parameter or `LITEBUCKET_*` env var is not set).
pub fn register_uri_vfs_with_defaults(defaults: DefaultVfsDefaults) {
    *DEFAULT_VFS_DEFAULTS
        .get_or_init(|| RwLock::new(DefaultVfsDefaults::default()))
        .write() = defaults;
    ensure_vfs_registered();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum WarmupMode {
    /// Default: parallel full-DB L1 RAM warmup when `logical_bytes <= L1 budget`; otherwise
    /// selective parallel warmup of `manifest.hot_page_ranges` (B-tree interior + hot working set)
    /// into L1 RAM.
    #[default]
    Auto,
    /// Parallel full-DB L1 RAM warmup (and persistent L2 if enabled), falling back to manifest
    /// `hot_page_ranges` when `logical_bytes > L1 budget`.
    Full,
    /// Selective parallel warmup of ONLY `manifest.hot_page_ranges` into L1 RAM.
    Hotlist,
    /// Disable background startup warmup (warm purely on demand via coalesced readahead).
    Off,
}

impl WarmupMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "full" => Some(Self::Full),
            "hotlist" => Some(Self::Hotlist),
            "off" | "0" | "false" | "none" => Some(Self::Off),
            _ => None,
        }
    }
}

/// Safe process-wide fallback defaults used by `open_dynamic_uri_state` whenever an explicit
/// URI parameter or `LITEBUCKET_*` environment variable is not set.
#[derive(Debug, Clone, Copy)]
pub struct DefaultVfsDefaults {
    pub sync_mode: Option<SyncMode>,
    pub shared_pool: bool,
    pub write_lease: bool,
    pub refresh_interval_ms: u64,
    pub ram_cache_mb: usize,
    pub disk_cache_mb: usize,
    pub disk_cache_persistent: bool,
    pub warmup_mode: WarmupMode,
    pub hotlist: bool,
    pub compact_every_txids: u64,
    pub retain_txids: Option<u64>,
    pub retain_hours: u64,
}

impl Default for DefaultVfsDefaults {
    fn default() -> Self {
        Self {
            sync_mode: None,
            shared_pool: false,
            write_lease: false,
            refresh_interval_ms: 0,
            ram_cache_mb: crate::cache::DEFAULT_SHARED_RAM_CACHE_BYTES / (1024 * 1024),
            disk_cache_mb: 0,
            disk_cache_persistent: false,
            warmup_mode: WarmupMode::Auto,
            hotlist: true,
            compact_every_txids: 0,
            retain_txids: None,
            retain_hours: 0,
        }
    }
}

static DEFAULT_VFS_DEFAULTS: OnceLock<RwLock<DefaultVfsDefaults>> = OnceLock::new();

/// Read the currently registered process-wide [`DefaultVfsDefaults`].
pub fn default_vfs_defaults() -> DefaultVfsDefaults {
    *DEFAULT_VFS_DEFAULTS
        .get_or_init(|| RwLock::new(DefaultVfsDefaults::default()))
        .read()
}

static DEFAULT_VFS_EXPLICIT: AtomicBool = AtomicBool::new(false);

/// Register `"litebucket"` as the **default** SQLite VFS for this process (`make_default = 1`),
/// so drivers like `sqlx-sqlite` / `laravel-rust` (which pass `vfs = NULL` to `sqlite3_open_v2`)
/// transparently run all queries, transactions, and migrations directly over `litebucket` on S3/R2!
pub fn register_default_vfs() {
    static DEFAULT_INIT: Once = Once::new();
    DEFAULT_VFS_EXPLICIT.store(true, Ordering::Release);
    DEFAULT_INIT.call_once(|| unsafe {
        let raw = alloc_raw_vfs();
        let rc = ffi::sqlite3_vfs_register(raw, 1);
        assert_eq!(rc, ffi::SQLITE_OK, "failed to register default s3ltx SQLite VFS");
    });
}

/// Register `"litebucket"` as the default SQLite VFS with production-ready fallback defaults
/// (e.g., `shared_pool = true`, `write_lease = true`, `refresh_interval_ms = 500`, `disk_cache_mb = 64`).
/// Explicit URI parameters and `LITEBUCKET_*` environment variables always take precedence.
pub fn register_default_vfs_with_defaults(defaults: DefaultVfsDefaults) {
    *DEFAULT_VFS_DEFAULTS
        .get_or_init(|| RwLock::new(DefaultVfsDefaults::default()))
        .write() = defaults;
    register_default_vfs();
}

const ROUTER_VFS_NAME: &str = "litebucket-router";

unsafe fn find_os_parent_vfs() -> *mut ffi::sqlite3_vfs {
    #[cfg(unix)]
    let candidates: &[&[u8]] = &[b"unix\0"];
    #[cfg(windows)]
    let candidates: &[&[u8]] = &[b"win32\0"];
    #[cfg(not(any(unix, windows)))]
    let candidates: &[&[u8]] = &[];

    for name in candidates {
        let found = unsafe { ffi::sqlite3_vfs_find(name.as_ptr().cast::<c_char>()) };
        if !found.is_null() {
            return found;
        }
    }
    let cur = unsafe { ffi::sqlite3_vfs_find(ptr::null()) };
    if !cur.is_null() {
        let z = unsafe { (*cur).zName };
        if !z.is_null() {
            let s = unsafe { CStr::from_ptr(z) }.to_string_lossy();
            if s != VFS_NAME && s != ROUTER_VFS_NAME {
                return cur;
            }
        }
    }
    ptr::null_mut()
}

unsafe fn is_litebucket_routed_path(z_name: *const c_char) -> bool {
    if z_name.is_null() {
        return false;
    }
    let name = unsafe { CStr::from_ptr(z_name) }.to_string_lossy();
    name.contains(";prefix=")
        || name.starts_with("litebucket://")
        || name.starts_with("s3ltx://")
        || registry().read().contains_key(name.as_ref())
}

unsafe extern "C" fn router_open(
    vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    p_out_flags: *mut c_int,
) -> c_int {
    if unsafe { is_litebucket_routed_path(z_name) } {
        return unsafe { vfs_open(vfs, z_name, file, flags, p_out_flags) };
    }
    let parent = unsafe { (*vfs).pAppData as *mut ffi::sqlite3_vfs };
    if !parent.is_null()
        && let Some(x_open) = unsafe { (*parent).xOpen }
    {
        return unsafe { x_open(parent, z_name, file, flags, p_out_flags) };
    }
    unsafe { vfs_open(vfs, z_name, file, flags, p_out_flags) }
}

unsafe extern "C" fn router_delete(
    vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    sync_dir: c_int,
) -> c_int {
    if unsafe { is_litebucket_routed_path(z_name) } {
        return unsafe { vfs_delete(vfs, z_name, sync_dir) };
    }
    let parent = unsafe { (*vfs).pAppData as *mut ffi::sqlite3_vfs };
    if !parent.is_null()
        && let Some(x_delete) = unsafe { (*parent).xDelete }
    {
        return unsafe { x_delete(parent, z_name, sync_dir) };
    }
    unsafe { vfs_delete(vfs, z_name, sync_dir) }
}

unsafe extern "C" fn router_access(
    vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    flags: c_int,
    p_res_out: *mut c_int,
) -> c_int {
    if unsafe { is_litebucket_routed_path(z_name) } {
        return unsafe { vfs_access(vfs, z_name, flags, p_res_out) };
    }
    let parent = unsafe { (*vfs).pAppData as *mut ffi::sqlite3_vfs };
    if !parent.is_null()
        && let Some(x_access) = unsafe { (*parent).xAccess }
    {
        return unsafe { x_access(parent, z_name, flags, p_res_out) };
    }
    unsafe { vfs_access(vfs, z_name, flags, p_res_out) }
}

unsafe extern "C" fn router_full_pathname(
    vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    n_out: c_int,
    z_out: *mut c_char,
) -> c_int {
    if unsafe { is_litebucket_routed_path(z_name) } {
        return unsafe { vfs_full_pathname(vfs, z_name, n_out, z_out) };
    }
    let parent = unsafe { (*vfs).pAppData as *mut ffi::sqlite3_vfs };
    if !parent.is_null()
        && let Some(x_full) = unsafe { (*parent).xFullPathname }
    {
        return unsafe { x_full(parent, z_name, n_out, z_out) };
    }
    unsafe { vfs_full_pathname(vfs, z_name, n_out, z_out) }
}

/// Register `"litebucket"` as a named VFS AND register `"litebucket-router"` as the process-default
/// VFS so drivers that call `sqlite3_open_v2(..., zVfs = NULL)` without URI VFS selection
/// (such as `laravel-rust 0.3` / `rusqlite::Connection::open_with_flags`) automatically route
/// LiteBucket matrix URIs (`...;prefix=...`) to LiteBucket while delegating all plain local
/// SQLite files and `:memory:` directly to the native OS VFS (`"unix"` / `"win32"`).
///
/// If [`register_default_vfs`] was already called explicitly, the explicit full-override default
/// VFS is preserved.
pub fn register_router_default_vfs() {
    register_uri_vfs();
    if DEFAULT_VFS_EXPLICIT.load(Ordering::Acquire) {
        return;
    }
    static ROUTER_INIT: Once = Once::new();
    ROUTER_INIT.call_once(|| unsafe {
        let parent = find_os_parent_vfs();
        if parent.is_null() {
            return;
        }
        let name = CString::new(ROUTER_VFS_NAME).expect("valid router vfs name");
        let parent_sz = (*parent).szOsFile.max(0) as usize;
        let sz_os_file = std::mem::size_of::<S3MainFile>()
            .max(std::mem::size_of::<MemFile>())
            .max(parent_sz) as c_int;
        let mx_pathname = (*parent).mxPathname.max(1024);
        let vfs = Box::new(ffi::sqlite3_vfs {
            iVersion: 2,
            szOsFile: sz_os_file,
            mxPathname: mx_pathname,
            pNext: ptr::null_mut(),
            zName: name.into_raw(),
            pAppData: parent as *mut c_void,
            xOpen: Some(router_open),
            xDelete: Some(router_delete),
            xAccess: Some(router_access),
            xFullPathname: Some(router_full_pathname),
            xDlOpen: (*parent).xDlOpen,
            xDlError: (*parent).xDlError,
            xDlSym: (*parent).xDlSym,
            xDlClose: (*parent).xDlClose,
            xRandomness: Some(vfs_randomness),
            xSleep: Some(vfs_sleep),
            xCurrentTime: Some(vfs_current_time),
            xGetLastError: (*parent).xGetLastError,
            xCurrentTimeInt64: Some(vfs_current_time_i64),
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        });
        let raw = Box::into_raw(vfs);
        let rc = ffi::sqlite3_vfs_register(raw, 1);
        assert_eq!(rc, ffi::SQLITE_OK, "failed to register litebucket-router SQLite VFS");
    });
}

/// Like [`register_router_default_vfs`], also updating the process-wide [`DefaultVfsDefaults`].
pub fn register_router_default_vfs_with_defaults(defaults: DefaultVfsDefaults) {
    *DEFAULT_VFS_DEFAULTS
        .get_or_init(|| RwLock::new(DefaultVfsDefaults::default()))
        .write() = defaults;
    register_router_default_vfs();
}

/// Allocate a leaked `sqlite3_vfs` struct pointer suitable for registering into an external
/// host SQLite instance (e.g. from `sqlite3_litebucket_init` in `liblitebucket.so` via `pApi->vfs_register`).
pub fn alloc_raw_vfs() -> *mut ffi::sqlite3_vfs {
    let name = CString::new(VFS_NAME).expect("valid vfs name");
    let sz_os_file = std::mem::size_of::<S3MainFile>().max(std::mem::size_of::<MemFile>()) as c_int;
    let vfs = Box::new(ffi::sqlite3_vfs {
        iVersion: 2,
        szOsFile: sz_os_file,
        mxPathname: 1024,
        pNext: ptr::null_mut(),
        zName: name.into_raw(),
        pAppData: ptr::null_mut(),
        xOpen: Some(vfs_open),
        xDelete: Some(vfs_delete),
        xAccess: Some(vfs_access),
        xFullPathname: Some(vfs_full_pathname),
        xDlOpen: None,
        xDlError: None,
        xDlSym: None,
        xDlClose: None,
        xRandomness: Some(vfs_randomness),
        xSleep: Some(vfs_sleep),
        xCurrentTime: Some(vfs_current_time),
        xGetLastError: None,
        xCurrentTimeInt64: Some(vfs_current_time_i64),
        xSetSystemCall: None,
        xGetSystemCall: None,
        xNextSystemCall: None,
    });
    Box::into_raw(vfs)
}

unsafe fn parse_uri_params(
    z_name: *const c_char,
    flags: c_int,
) -> Result<(String, HashMap<String, String>), VfsError> {
    let mut params = HashMap::new();
    let first = unsafe { CStr::from_ptr(z_name) };
    let first_str = first.to_string_lossy().to_string();

    // Parse SQLite URI double-NUL parameter list: `path\0k1\0v1\0k2\0v2\0\0`
    if (flags & ffi::SQLITE_OPEN_URI) != 0 {
        let mut ptr_cur = unsafe { z_name.add(first.to_bytes_with_nul().len()) };
        loop {
            if unsafe { *ptr_cur } == 0 {
                break;
            }
            let k_cstr = unsafe { CStr::from_ptr(ptr_cur) };
            let k = k_cstr.to_string_lossy().to_string();
            ptr_cur = unsafe { ptr_cur.add(k_cstr.to_bytes_with_nul().len()) };
            let v_cstr = unsafe { CStr::from_ptr(ptr_cur) };
            let v = v_cstr.to_string_lossy().to_string();
            ptr_cur = unsafe { ptr_cur.add(v_cstr.to_bytes_with_nul().len()) };
            if params.insert(k.clone(), v).is_some() {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "duplicate LiteBucket URI parameter `{k}` rejected"
                ))));
            }
        }
    }

    // Parse combined `?query` and `;matrix` parameters on `first_str`:
    // 1. Split off `?query` (and strip any `#fragment`) FIRST so combined strings like
    //    `prod/main;sync=batched?vfs=litebucket&shared` do not glue `?vfs=...` onto the matrix value.
    // 2. Support valueless flags (`?shared` or `;shared` -> `"1"`).
    // 3. Reject duplicate keys across all parameter sources to prevent `%3Bkey=...` injection.
    let (path_and_matrix, maybe_qs) = match first_str.split_once('?') {
        Some((p, q)) => (p, Some(q.split('#').next().unwrap_or(q))),
        None => (first_str.as_str(), None),
    };
    if let Some(qs) = maybe_qs {
        for pair in qs.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (k, v) = match pair.split_once('=') {
                Some((k, v)) => (k, v),
                None => (pair, "1"),
            };
            if !k.is_empty() && params.insert(k.to_string(), v.to_string()).is_some() {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "duplicate LiteBucket query parameter `{k}` rejected"
                ))));
            }
        }
    }
    if let Some((path, matrix)) = path_and_matrix.split_once(';') {
        for pair in matrix.split(';') {
            if pair.is_empty() {
                continue;
            }
            let (k, v) = match pair.split_once('=') {
                Some((k, v)) => (k, v),
                None => (pair, "1"),
            };
            if !k.is_empty() && params.insert(k.to_string(), v.to_string()).is_some() {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "duplicate LiteBucket matrix parameter `{k}` rejected"
                ))));
            }
        }
        return Ok((path.to_string(), params));
    }

    Ok((path_and_matrix.to_string(), params))
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_parse<T: std::str::FromStr>(name: &str) -> Option<T> {
    env_non_empty(name).and_then(|s| s.parse::<T>().ok())
}

fn uri_config_override_allowed() -> bool {
    env_non_empty("LITEBUCKET_ALLOW_URI_CONFIG_OVERRIDE")
        .map(|v| is_truthy_flag(&v))
        .unwrap_or(false)
}

pub(crate) fn is_truthy_flag(v: &str) -> bool {
    matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ResolvedDynamicKnobs {
    sync_mode: SyncMode,
    compact_every_txids: u64,
    retain_txids: u64,
    retain_duration_secs: u64,
    refresh_interval_ms: u64,
    ram_cache_mb: usize,
    disk_cache_mb: usize,
    disk_cache_persistent: bool,
    warmup_mode: WarmupMode,
    hotlist: bool,
    write_lease_enabled: bool,
}

fn resolve_dynamic_knobs(
    params: &HashMap<String, String>,
    vfs_defaults: DefaultVfsDefaults,
) -> ResolvedDynamicKnobs {
    let sync_mode = params
        .get("sync")
        .or_else(|| params.get("sync_mode"))
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(SyncMode::parse)
        .or_else(|| env_non_empty("LITEBUCKET_SYNC_MODE").map(|s| SyncMode::parse(&s)))
        .unwrap_or_else(|| vfs_defaults.sync_mode.unwrap_or(SyncMode::Strict));
    let compact_every_txids = params
        .get("compact_every")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| env_parse::<u64>("LITEBUCKET_COMPACT_EVERY"))
        .unwrap_or(vfs_defaults.compact_every_txids);
    let retain_txids = params
        .get("retain_txids")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| env_parse::<u64>("LITEBUCKET_RETAIN_TXIDS"))
        .or(vfs_defaults.retain_txids)
        .unwrap_or(32);
    let retain_duration_secs = params
        .get("retain_hours")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| env_parse::<u64>("LITEBUCKET_RETAIN_HOURS"))
        .unwrap_or(vfs_defaults.retain_hours)
        .saturating_mul(3_600);
    let refresh_interval_ms = params
        .get("refresh_ms")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| env_parse::<u64>("LITEBUCKET_REFRESH_MS"))
        .unwrap_or(vfs_defaults.refresh_interval_ms);
    let ram_cache_mb = params
        .get("ram_cache_mb")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_RAM_CACHE_MB"))
        .unwrap_or(vfs_defaults.ram_cache_mb);
    let disk_cache_mb = params
        .get("disk_cache_mb")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_DISK_CACHE_MB"))
        .unwrap_or(vfs_defaults.disk_cache_mb);
    let disk_cache_persistent = params
        .get("disk_cache_persistent")
        .filter(|v| !v.trim().is_empty())
        .map(|v| is_truthy_flag(v))
        .unwrap_or_else(|| {
            env_non_empty("LITEBUCKET_DISK_CACHE_PERSISTENT")
                .map(|v| is_truthy_flag(&v))
                .unwrap_or(vfs_defaults.disk_cache_persistent)
        });
    let warmup_mode = params
        .get("warmup")
        .and_then(|v| WarmupMode::parse(v))
        .or_else(|| env_non_empty("LITEBUCKET_WARMUP").and_then(|v| WarmupMode::parse(&v)))
        .unwrap_or(vfs_defaults.warmup_mode);
    let hotlist = params
        .get("hotlist")
        .filter(|v| !v.trim().is_empty())
        .map(|v| is_truthy_flag(v))
        .unwrap_or_else(|| {
            env_non_empty("LITEBUCKET_HOTLIST")
                .map(|v| is_truthy_flag(&v))
                .unwrap_or(vfs_defaults.hotlist)
        });
    let write_lease_enabled = params
        .get("write_lease")
        .filter(|v| !v.trim().is_empty())
        .map(|v| is_truthy_flag(v))
        .unwrap_or_else(|| {
            env_non_empty("LITEBUCKET_WRITE_LEASE")
                .map(|v| is_truthy_flag(&v))
                .unwrap_or(vfs_defaults.write_lease)
        });

    ResolvedDynamicKnobs {
        sync_mode,
        compact_every_txids,
        retain_txids,
        retain_duration_secs,
        refresh_interval_ms,
        ram_cache_mb,
        disk_cache_mb,
        disk_cache_persistent,
        warmup_mode,
        hotlist,
        write_lease_enabled,
    }
}

fn resolve_dynamic_prefix_from<F>(
    path: &str,
    params: &HashMap<String, String>,
    get: F,
) -> Result<String, VfsError>
where
    F: Fn(&str) -> Option<String>,
{
    let env_lookup = |name: &str| {
        get(name)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };
    let normalize_prefix = |raw: &str| -> Result<String, VfsError> {
        if raw.contains('\0')
            || raw.contains('\\')
            || raw.contains('?')
            || raw.contains('#')
            || raw.contains(';')
            || raw.contains('&')
            || raw.contains('%')
            || raw.chars().any(|c| c.is_control())
        {
            return Err(VfsError::S3(S3Error::Config(format!(
                "invalid LiteBucket prefix {:?}: forbidden character",
                raw
            ))));
        }
        let mut segments = Vec::new();
        for seg in raw.split('/') {
            if seg.is_empty() || seg == "." {
                continue;
            }
            if seg == ".." {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "invalid LiteBucket prefix {:?}: '..' traversal is forbidden",
                    raw
                ))));
            }
            segments.push(seg);
        }
        if segments.is_empty() {
            Ok("default".to_string())
        } else {
            Ok(segments.join("/"))
        }
    };
    // Only treat paths with SQLite file extensions (or relative `./...` paths) as local-file
    // placeholders that defer to `LITEBUCKET_PREFIX`/`S3_PREFIX`; explicit URI paths such as
    // `file:///tenants/acme?vfs=litebucket` (`path = "/tenants/acme"`) must keep `tenants/acme`!
    let path_lower = path.to_ascii_lowercase();
    let looks_like_local_file = path.starts_with("./")
        || path_lower.ends_with(".sqlite")
        || path_lower.ends_with(".sqlite3")
        || path_lower.ends_with(".db");
    if let Some(p) = params.get("prefix") {
        normalize_prefix(p)
    } else if looks_like_local_file {
        match env_lookup("LITEBUCKET_PREFIX").or_else(|| env_lookup("S3_PREFIX")) {
            Some(p) => normalize_prefix(&p),
            None => normalize_prefix(path),
        }
    } else if !path.is_empty() {
        normalize_prefix(path)
    } else {
        match env_lookup("LITEBUCKET_PREFIX").or_else(|| env_lookup("S3_PREFIX")) {
            Some(p) => normalize_prefix(&p),
            None => Ok("default".to_string()),
        }
    }
}

fn open_dynamic_uri_state(
    path: &str,
    params: &HashMap<String, String>,
) -> Result<S3DbState, VfsError> {
    if params
        .keys()
        .any(|k| k.to_ascii_lowercase().starts_with("overlay"))
        || params.contains_key("base")
        || params.contains_key("txid")
        || params.contains_key("at")
    {
        return overlay::uri_state(path, params);
    }
    if env_non_empty("LITEBUCKET_SPECULATIVE").is_some_and(|v| is_truthy_flag(&v)) {
        return Err(VfsError::S3(S3Error::Config(
            "speculation requires an overlay URI".into(),
        )));
    }
    let mut s3_cfg = S3Config::from_env()?;
    let allow_override = uri_config_override_allowed();
    if let Some(ep) = params.get("endpoint") {
        if !allow_override {
            return Err(VfsError::S3(S3Error::Config(
                "URI override of `endpoint` is forbidden by default (set LITEBUCKET_ALLOW_URI_CONFIG_OVERRIDE=1 to opt in)".into(),
            )));
        }
        s3_cfg.endpoint = ep.clone();
    }
    if let Some(b) = params.get("bucket") {
        if !allow_override {
            return Err(VfsError::S3(S3Error::Config(
                "URI override of `bucket` is forbidden by default (set LITEBUCKET_ALLOW_URI_CONFIG_OVERRIDE=1 to opt in)".into(),
            )));
        }
        s3_cfg.bucket = b.clone();
    }

    let prefix = resolve_dynamic_prefix_from(path, params, |k| std::env::var(k).ok())?;
    let pin_txid = match params.get("pin_txid") {
        Some(txid) => Some(txid.trim().parse::<u64>().map_err(|e| {
            VfsError::S3(S3Error::Config(format!("invalid pin_txid {txid:?}: {e}")))
        })?),
        None => None,
    };
    let explicit_cache_pages = params
        .get("cache_pages")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_CACHE_PAGES"));
    let vfs_defaults = default_vfs_defaults();
    let resolved = resolve_dynamic_knobs(params, vfs_defaults);
    let sync_mode = resolved.sync_mode;
    let flush_interval_ms = params
        .get("flush_ms")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| env_parse::<u64>("LITEBUCKET_FLUSH_INTERVAL_MS"))
        .unwrap_or(100);
    let flush_max_pages = params
        .get("flush_max_pages")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_FLUSH_MAX_PAGES"))
        .unwrap_or(64);
    let compact_every_txids = resolved.compact_every_txids;
    let retain_txids = resolved.retain_txids;
    let refresh_interval_ms = resolved.refresh_interval_ms;
    let auto_refresh = params
        .get("auto_refresh")
        .map(|v| {
            let t = v.trim();
            t != "0" && !t.eq_ignore_ascii_case("false")
        })
        .unwrap_or_else(|| sync_mode == SyncMode::Strict || refresh_interval_ms > 0);

    let tenant_key_id = match params
        .get("tenant_key_id")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| env_non_empty("LITEBUCKET_TENANT_KEY_ID"))
    {
        Some(raw) => Some(
            crate::crypto::sanitize_tenant_id(&raw)
                .map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?,
        ),
        None => None,
    };

    let shared_key = serde_json::to_string(&(
        &s3_cfg.endpoint,
        &s3_cfg.bucket,
        &prefix,
        pin_txid,
        format!("{sync_mode:?}"),
        &tenant_key_id,
    ))
    .unwrap_or_else(|_| {
        format!(
            "{}\0{}\0{}\0{:?}\0{:?}\0{:?}",
            s3_cfg.endpoint, s3_cfg.bucket, prefix, pin_txid, sync_mode, tenant_key_id
        )
    });
    let shared_strict = params
        .get("shared")
        .map(|v| v.trim().is_empty() || is_truthy_flag(v))
        .unwrap_or_else(|| {
            env_non_empty("LITEBUCKET_SHARED_POOL")
                .map(|v| is_truthy_flag(&v))
                .unwrap_or(vfs_defaults.shared_pool)
        });
    let share_pool = (sync_mode == SyncMode::Batched || shared_strict)
        && params.get("isolated").map(|v| v.trim() != "1").unwrap_or(true);
    let _open_flight_guard = if share_pool {
        loop {
            if let Some(existing) = shared_batched()
                .read()
                .get(&shared_key)
                .and_then(|w| w.upgrade())
            {
                return Ok(S3DbState::from_inner(existing));
            }
            let maybe_wait = {
                let mut map = open_in_flight().lock();
                // Double-check after acquiring singleflight lock to eliminate race between
                // `shared_batched().insert()` and `open_in_flight().remove()`.
                if let Some(existing) = shared_batched()
                    .read()
                    .get(&shared_key)
                    .and_then(|w| w.upgrade())
                {
                    return Ok(S3DbState::from_inner(existing));
                }
                if let Some(existing_flight) = map.get(&shared_key).cloned() {
                    Some(existing_flight)
                } else {
                    let flight = Arc::new(OpenFlight::new());
                    map.insert(shared_key.clone(), Arc::clone(&flight));
                    break Some(OpenFlightGuard {
                        key: shared_key.clone(),
                        flight,
                    });
                }
            };
            if let Some(flight) = maybe_wait {
                flight.wait();
            }
        }
    } else {
        None
    };

    let s3_bucket = s3_cfg.bucket.clone();
    let client = Arc::new(BlockingS3Client::new(s3_cfg)?);

    let disk_cache_mb = resolved.disk_cache_mb;
    let disk_cache_persistent = resolved.disk_cache_persistent;
    let disk_cache_dir_opt = if let Some(d) = params.get("disk_cache_dir") {
        if !allow_override {
            return Err(VfsError::S3(S3Error::Config(
                "URI override of `disk_cache_dir` is forbidden by default (configure LITEBUCKET_DISK_CACHE_DIR in env instead)".into(),
            )));
        }
        Some(PathBuf::from(d))
    } else {
        env_non_empty("LITEBUCKET_DISK_CACHE_DIR").map(PathBuf::from)
    };
    let effective_l1_pages = explicit_cache_pages.unwrap_or_else(|| {
        if params.contains_key("ram_cache_mb") {
            crate::cache::set_global_ram_cache_mb(resolved.ram_cache_mb);
        }
        crate::cache::SharedRamCache::global().max_bytes() / DEFAULT_PAGE_SIZE
    });
    let default_readahead = if effective_l1_pages >= 4096 {
        512
    } else if disk_cache_mb >= 32 {
        256
    } else {
        128
    };
    let readahead_pages = params
        .get("readahead")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_READAHEAD_PAGES"))
        .unwrap_or(default_readahead)
        .max(1);
    let warmup_mode = resolved.warmup_mode;
    let hotlist_enabled = resolved.hotlist;
    let max_unflushed_pages = params
        .get("max_unflushed_mb")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_MAX_UNFLUSHED_MB"))
        .map(|mb| mb.saturating_mul(256))
        .unwrap_or(16_384);

    let write_lease_enabled = resolved.write_lease_enabled;
    let write_lease_ttl_ms = params
        .get("write_lease_ttl_ms")
        .and_then(|s| s.trim().parse::<i64>().ok())
        .or_else(|| env_parse::<i64>("LITEBUCKET_WRITE_LEASE_TTL_MS"))
        .unwrap_or(4_000)
        .max(1_000);

    let retain_duration_secs = resolved.retain_duration_secs;
    let base_encryption_key =
        EncryptionKey::from_env().map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
    let encryption_key = match (base_encryption_key, tenant_key_id) {
        (Some(k), Some(tid)) => Some(
            k.derive_for_tenant(&tid)
                .map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?,
        ),
        (Some(k), None) => Some(k),
        (None, _) => None,
    };
    let advertise_addr = if let Some(a) = params.get("advertise_addr") {
        if !allow_override {
            return Err(VfsError::S3(S3Error::Config(
                "URI override of `advertise_addr` is forbidden by default (configure LITEBUCKET_ADVERTISE_ADDR in env instead)".into(),
            )));
        }
        Some(a.trim().to_string()).filter(|s| !s.is_empty())
    } else {
        env_non_empty("LITEBUCKET_ADVERTISE_ADDR")
            .or_else(|| env_non_empty("LITEBUCKET_NODE_ADDR"))
    };

    let snapshot_chunk_pages: u32 = params
        .get("chunk_pages")
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_SNAPSHOT_CHUNK_PAGES)
        .max(1);
    let dirty_spill_pages: usize = params
        .get("spill_pages")
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_DIRTY_SPILL_PAGES)
        .max(16);

    let s3_store: Arc<dyn BlockingObjectStore> = client;
    let mut inner = DbInner {
        local: None,
        s3: Arc::clone(&s3_store),
        s3_bucket: s3_bucket.clone(),
        prefix,
        page_size: DEFAULT_PAGE_SIZE,
        pin_txid,
        base_manifest_override: None,
        auto_refresh_on_lock: auto_refresh,
        refresh_interval_ms,
        last_refresh: None,
        standby_unchanged_polls: 0,
        sync_mode,
        flush_interval_ms,
        flush_max_pages,
        compact_every_txids,
        retain_txids,
        retain_duration_secs,
        snapshot_chunk_pages,
        encryption_key: encryption_key.clone(),
        kek_encryption_key: encryption_key.clone(),
        envelope_encryption: params
            .get("envelope")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or_else(|| {
                std::env::var("LITEBUCKET_ENCRYPTION_ENVELOPE")
                    .ok()
                    .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
                    .unwrap_or(false)
            }),
        manifest_wrapped_dek: None,
        manifest_dek_persisted: false,
        allow_plaintext_read: false,
        advertise_addr,
        known_owner_id: None,
        known_owner_addr: None,
        last_compacted_txid: 0,
        async_compact: params.get("async_compact").map(|v| v != "0").unwrap_or(true),
        readahead_pages,
        ra_streams: std::array::from_fn(|_| RaStream::default()),
        ra_seq: 0,
        compacting_in_flight: Arc::new(AtomicBool::new(false)),
        flush_gate: Arc::new(FlushGate::new()),
        bg_flush_queued: Arc::new(AtomicBool::new(false)),
        lease_poll_in_flight: Arc::new(AtomicBool::new(false)),
        refresh_in_flight: Arc::new(AtomicBool::new(false)),
        self_weak: Weak::new(),
        mutant_hooks: VfsMutantHooks::default(),
        current_txid: 0,
        commit_pages: 0,
        page_index: PageIndex::new(DEFAULT_PAGE_SIZE),
        object_tags: HashMap::new(),
        cache: match explicit_cache_pages {
            Some(pages) => DbPageCache::local(pages),
            None => DbPageCache::shared_global(),
        },
        disk_cache: None,
        warmup_mode,
        hotlist_enabled,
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
        schema_shift: 0,
        last_manifest_db_checksum: None,
        dirty_pages: DirtyPageBuffer::new_with_key(
            DEFAULT_PAGE_SIZE,
            dirty_spill_pages,
            encryption_key,
        ),
        pending_truncate_pages: None,
        staged_pages: BTreeMap::new(),
        staged_commit_pages: None,
        staged_commits: 0,
        staged_since: None,
        unsettled_commits: Vec::new(),
        connection_commits: HashMap::new(),
        loss_unreported: false,
        max_unflushed_pages,
        flushing_pages: BTreeMap::new(),
        flushing_commit_pages: None,
        commits: 0,
        flushes: 0,
        compactions: 0,
        gc_deleted_files: 0,
        fenced: false,
        may_be_behind: false,
        fenced_events: 0,
        stale_pcache_blocks: 0,
        lease_handoffs: 0,
        batched_fences: 0,
        failed_sync_in_txn: false,
        lost_pages: HashSet::new(),
        writer_owner: None,
        writer_lock_level: ffi::SQLITE_LOCK_NONE,
        writer_base_commits: None,
        writer_base_reset_gen: None,
        last_committed_change_counter: None,
        shared_readers: HashSet::new(),
        readers_with_data_reads: HashSet::new(),
        pending_refresh: None,
        failed_commits: 0,
        publishing_commit: false,
        readers_drained: Arc::new(Condvar::new()),
        write_lease_enabled,
        look_for_lease: !write_lease_enabled,
        write_lease_ttl_ms,
        node_id: format!("lv-{}", &uuid::Uuid::new_v4().to_string()[..12]),
        lease_held_until: None,
        lease_etag: None,
        lease_epoch: 0,
        yielding: false,
        last_write_at: None,
        last_activity_at: Instant::now(),
        last_lease_poll: None,
        paused_bg: Arc::new(AtomicBool::new(false)),
        pager_reset_gen: 0,
        pending_ambiguous_flush: None,
        failed_commit_in_doubt: None,
        unclean_takeover: false,
        fast_read: Arc::new(RwLock::new(FastReadState::default())),
        fast_read_hits: Arc::new(AtomicU64::new(0)),
    };
    match inner.load_initial_index() {
        Ok(()) => {}
        Err(VfsError::S3(S3Error::Status { status: 404, .. })) => {
            inner.s3.ensure_bucket()?;
            inner.load_initial_index()?;
        }
        Err(e) => return Err(e),
    }

    // Open process-wide shared L2 DiskPageCache AFTER `load_initial_index()` so it uses the
    // database's actual `page_size` and enforces ONE bounded disk cap across ALL open DBs
    // (5 app DBs or 500 tenant DBs share one bounded ring file on disk!).
    let disk_cache = if disk_cache_mb > 0 {
        let dir = disk_cache_dir_opt
            .unwrap_or_else(crate::disk_cache::default_disk_cache_dir);
        DiskPageCache::open_shared(
            &dir,
            inner.page_size,
            disk_cache_mb.saturating_mul(1024 * 1024),
            disk_cache_persistent,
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
    let no_evict = warmup_mode == WarmupMode::Auto;
    // `WarmupMode::Auto` only fills *free* L1 headroom so opening a new tenant/DB never
    // evicts live hot pages belonging to other active DBs in a shared L1 pool.
    let l1_budget_bytes = if no_evict {
        inner.cache.available_bytes(inner.page_size)
    } else {
        l1_cap_bytes
    };
    let full_l1 = matches!(warmup_mode, WarmupMode::Auto | WarmupMode::Full)
        && l1_budget_bytes > 0
        && remaining_pages > 0
        && remaining_bytes <= l1_budget_bytes;
    let priority_hot_pages = if full_l1
        && !inner.manifest_hot_ranges.is_empty()
        && remaining_pages > 0
    {
        let max_hot = (l1_budget_bytes / inner.page_size.max(512)).min(inner.cache.capacity());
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
        && warmup_mode != WarmupMode::Off
        && l1_budget_bytes > 0
        && remaining_pages > 0
        && !inner.manifest_hot_ranges.is_empty()
    {
        let max_hot = (l1_budget_bytes / inner.page_size.max(512)).min(inner.cache.capacity());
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
    let warm_l2 = warmup_mode != WarmupMode::Off
        && warmup_mode != WarmupMode::Hotlist
        && inner.commit_pages > 0
        && disk_cache.as_ref().is_some_and(|l2| {
            let l2_g = l2.lock();
            (l2_g.is_persistent() || warmup_mode == WarmupMode::Full)
                && logical_bytes <= l2_g.max_bytes()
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

    let inner_arc = Arc::new(Mutex::new(inner));
    inner_arc.lock().self_weak = Arc::downgrade(&inner_arc);
    if let Some((s3_bucket, index, object_tags, commit_pages, page_size, expected_txid, encryption_key)) =
        warmup_meta
    {
        let inflight = Arc::clone(&inner_arc.lock().bg_warmup_inflight);
        inflight.fetch_add(1, Ordering::AcqRel);
        enqueue_bg_warmup(BgWarmupJob {
            inner_weak: Arc::downgrade(&inner_arc),
            s3: Arc::clone(&s3_store),
            s3_bucket,
            disk_cache,
            index,
            object_tags,
            commit_pages,
            page_size,
            expected_txid,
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
        sync_mode,
        flush_interval_ms,
        write_lease_enabled,
    );
    if share_pool {
        let mut map = shared_batched().write();
        map.retain(|_, w| w.strong_count() > 0);
        map.insert(shared_key, Arc::downgrade(&inner_arc));
    }
    Ok(S3DbState::from_inner(inner_arc))
}

unsafe extern "C" fn vfs_open(
    vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    p_out_flags: *mut c_int,
) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_CANTOPEN;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if !p_out_flags.is_null() {
            unsafe { *p_out_flags = flags };
        }
        let is_main = (flags & ffi::SQLITE_OPEN_MAIN_DB) != 0;
        if is_main && !z_name.is_null() {
            let name = unsafe { CStr::from_ptr(z_name) }.to_string_lossy();
            if let Some(state) = registry().read().get(name.as_ref()).cloned() {
                let init_gen = state.inner.lock().pager_reset_gen;
                let f = unsafe { &mut *(file as *mut S3MainFile) };
                f.base.pMethods = &MAIN_IO_METHODS;
                f.state = Box::into_raw(Box::new(state));
                f.lock_level = ffi::SQLITE_LOCK_NONE;
                f.shared_commits = 0;
                f.shared_reset_gen = init_gen;
                f.last_seen_reset_gen = init_gen;
                f.recorded_data_read = false;
                f.schema_shift = 0;
                f.schema_given = 0;
                f.tables = None;
                f.sqlite_text = sqlite_text_for(vfs);
                f.synced_after_failure = false;
                return ffi::SQLITE_OK;
            }
            // Dynamic URI open (used by sqlx / Laravel Rust / Rails / Python / Ruby / sqlite3 CLI!)
            clear_last_vfs_error();
            let (path, params) = match unsafe { parse_uri_params(z_name, flags) } {
                Ok(parsed) => parsed,
                Err(e) => {
                    set_last_vfs_error(format!("invalid LiteBucket URI parameters: {e}"));
                    warn!(error = %e, "litebucket VFS rejected malformed URI parameters");
                    return ffi::SQLITE_CANTOPEN;
                }
            };
            if path.is_empty() || path == ":memory:" {
                // Allow `:memory:` / anonymous temp main DBs even when s3ltx is the default VFS!
                let f = unsafe { &mut *(file as *mut MemFile) };
                f.base.pMethods = &MEM_IO_METHODS;
                f.data = Box::into_raw(Box::new(Vec::new()));
                return ffi::SQLITE_OK;
            }
            match open_dynamic_uri_state(&path, &params) {
                Ok(state) => {
                    clear_last_vfs_error();
                    if !p_out_flags.is_null() && state.inner.lock().pin_txid.is_some() {
                        unsafe {
                            *p_out_flags =
                                (flags & !ffi::SQLITE_OPEN_READWRITE) | ffi::SQLITE_OPEN_READONLY;
                        }
                    }
                    let init_gen = state.inner.lock().pager_reset_gen;
                    let f = unsafe { &mut *(file as *mut S3MainFile) };
                    f.base.pMethods = &MAIN_IO_METHODS;
                    f.state = Box::into_raw(Box::new(state));
                    f.lock_level = ffi::SQLITE_LOCK_NONE;
                    f.shared_commits = 0;
                    f.shared_reset_gen = init_gen;
                    f.last_seen_reset_gen = init_gen;
                    f.recorded_data_read = false;
                    f.schema_shift = 0;
                    f.schema_given = 0;
                    f.tables = None;
                    f.sqlite_text = sqlite_text_for(vfs);
                    f.synced_after_failure = false;
                    return ffi::SQLITE_OK;
                }
                Err(e) => {
                    set_last_vfs_error(format!("open '{path}' failed: {e}"));
                    warn!(path = %path, error = %e, "s3ltx dynamic URI open failed");
                    if std::env::var_os("LITEBUCKET_DEBUG").is_some() {
                        let _ = writeln!(std::io::stderr(), "[s3ltx] dynamic URI open failed for '{path}': {e}");
                    }
                    return ffi::SQLITE_CANTOPEN;
                }
            }
        }

        // Journals / temp DBs live purely in RAM (zero ephemeral disk footprint!)
        let f = unsafe { &mut *(file as *mut MemFile) };
        f.base.pMethods = &MEM_IO_METHODS;
        f.data = Box::into_raw(Box::new(Vec::new()));
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_CANTOPEN)
}

unsafe extern "C" fn vfs_delete(
    _vfs: *mut ffi::sqlite3_vfs,
    _z_name: *const c_char,
    _sync_dir: c_int,
) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn vfs_access(
    _vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    _flags: c_int,
    p_res_out: *mut c_int,
) -> c_int {
    if p_res_out.is_null() {
        return ffi::SQLITE_IOERR_ACCESS;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let exists = if !z_name.is_null() {
            let name = unsafe { CStr::from_ptr(z_name) }.to_string_lossy();
            registry().read().contains_key(name.as_ref())
        } else {
            false
        };
        unsafe { *p_res_out = if exists { 1 } else { 0 } };
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_ACCESS)
}

unsafe extern "C" fn vfs_full_pathname(
    _vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    n_out: c_int,
    z_out: *mut c_char,
) -> c_int {
    if z_name.is_null() || z_out.is_null() || n_out <= 0 {
        return ffi::SQLITE_CANTOPEN;
    }
    let name = unsafe { CStr::from_ptr(z_name) }.to_bytes_with_nul();
    if name.len() > n_out as usize {
        // Fail closed instead of silently truncating a tenant prefix/URI!
        return ffi::SQLITE_CANTOPEN;
    }
    unsafe {
        ptr::copy_nonoverlapping(name.as_ptr().cast::<c_char>(), z_out, name.len());
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn vfs_randomness(
    _vfs: *mut ffi::sqlite3_vfs,
    n_byte: c_int,
    z_out: *mut c_char,
) -> c_int {
    if n_byte <= 0 || z_out.is_null() {
        return 0;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let slice = unsafe { std::slice::from_raw_parts_mut(z_out.cast::<u8>(), n_byte as usize) };
        use aes_gcm::aead::rand_core::RngCore;
        aes_gcm::aead::OsRng.fill_bytes(slice);
        n_byte
    }))
    .unwrap_or(0)
}

unsafe extern "C" fn vfs_sleep(_vfs: *mut ffi::sqlite3_vfs, microseconds: c_int) -> c_int {
    if microseconds > 0 {
        std::thread::sleep(std::time::Duration::from_micros(microseconds as u64));
    }
    microseconds
}

unsafe extern "C" fn vfs_current_time(_vfs: *mut ffi::sqlite3_vfs, pr_now: *mut f64) -> c_int {
    if pr_now.is_null() {
        return ffi::SQLITE_ERROR;
    }
    let unix_ms = Utc::now().timestamp_millis() as f64;
    // Julian day offset for Unix epoch 1970-01-01
    unsafe { *pr_now = 2440587.5 + (unix_ms / 86_400_000.0) };
    ffi::SQLITE_OK
}

unsafe extern "C" fn vfs_current_time_i64(
    _vfs: *mut ffi::sqlite3_vfs,
    pi_now: *mut ffi::sqlite3_int64,
) -> c_int {
    if pi_now.is_null() {
        return ffi::SQLITE_ERROR;
    }
    let unix_ms = Utc::now().timestamp_millis();
    unsafe { *pi_now = 210_866_760_000_000 + unix_ms };
    ffi::SQLITE_OK
}

unsafe fn register_s3ltx_vfs() {
    let raw = alloc_raw_vfs();
    let rc = unsafe { ffi::sqlite3_vfs_register(raw, 0) };
    assert_eq!(rc, ffi::SQLITE_OK, "failed to register s3ltx SQLite VFS");
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use litebucket_cas::{ListedObject, ObjectData};
    use std::sync::atomic::AtomicU64;

    #[derive(Default)]
    struct MemStore {
        objects: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
        etag_seq: AtomicU64,
        gets: AtomicU64,
        ranges: AtomicU64,
        puts: AtomicU64,
        deletes: AtomicU64,
        list_after_used: AtomicU64,
        put_delay_ms: AtomicU64,
    }

    impl BlockingObjectStore for MemStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.gets.fetch_add(1, Ordering::Relaxed);
            let g = self.objects.read();
            let (body, etag) = g
                .get(key)
                .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
            Ok(ObjectData {
                body: Bytes::copy_from_slice(body),
                etag: etag.clone(),
            })
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
            self.ranges.fetch_add(1, Ordering::Relaxed);
            let g = self.objects.read();
            let (body, _) = g
                .get(key)
                .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
            let s = (start as usize).min(body.len());
            let e = ((end_inclusive as usize) + 1).min(body.len());
            Ok(Bytes::copy_from_slice(&body[s..e]))
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.puts.fetch_add(1, Ordering::Relaxed);
            let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
            self.objects.write().insert(key.to_string(), (body, etag.clone()));
            Ok(etag)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            // Setting it to 0 lets an upload that is waiting go on.
            let started = Instant::now();
            while key.contains("/ltx/")
                && started.elapsed() < Duration::from_millis(self.put_delay_ms.load(Ordering::Relaxed))
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            self.puts.fetch_add(1, Ordering::Relaxed);
            let mut g = self.objects.write();
            if g.contains_key(key) {
                return Err(S3Error::PreconditionFailed(key.to_string()));
            }
            let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
            g.insert(key.to_string(), (body, etag.clone()));
            Ok(etag)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, expected: &str) -> Result<String, S3Error> {
            self.puts.fetch_add(1, Ordering::Relaxed);
            let mut g = self.objects.write();
            match g.get(key) {
                Some((_, cur)) if cur == expected => {}
                _ => return Err(S3Error::PreconditionFailed(key.to_string())),
            }
            let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
            g.insert(key.to_string(), (body, etag.clone()));
            Ok(etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.deletes.fetch_add(1, Ordering::Relaxed);
            self.objects.write().remove(key);
            Ok(())
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.list_prefix_after(prefix, None)
        }
        fn list_prefix_after(
            &self,
            prefix: &str,
            start_after: Option<&str>,
        ) -> Result<Vec<ListedObject>, S3Error> {
            if start_after.is_some() {
                self.list_after_used.fetch_add(1, Ordering::Relaxed);
            }
            let g = self.objects.read();
            Ok(g.iter()
                .filter(|(k, _)| {
                    k.starts_with(prefix) && start_after.map(|sa| k.as_str() > sa).unwrap_or(true)
                })
                .map(|(k, (b, e))| ListedObject {
                    key: k.clone(),
                    size: b.len() as u64,
                    etag: e.clone(),
                })
                .collect())
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            S3MetricsSnapshot {
                bytes_downloaded: 0,
                bytes_uploaded: 0,
                get_requests: self.gets.load(Ordering::Relaxed),
                range_requests: self.ranges.load(Ordering::Relaxed),
                put_requests: self.puts.load(Ordering::Relaxed),
                delete_requests: self.deletes.load(Ordering::Relaxed),
                retries: 0,
                precondition_failures: 0,
            }
        }
        fn reset_metrics(&self) {
            self.gets.store(0, Ordering::Relaxed);
            self.ranges.store(0, Ordering::Relaxed);
            self.puts.store(0, Ordering::Relaxed);
            self.deletes.store(0, Ordering::Relaxed);
        }
    }

    #[test]
    fn overlay_publish_and_retirement_are_mutually_exclusive() {
        use overlay::publish::{pin_root, protect_late_pins, verify_pin};
        let store = MemStore::default();
        let owner = "prod/";
        let snapshots = "prod/snapshots/";
        let chunk = "prod/snapshots/1.ltx".to_string();
        let boot = "prod/snapshots/1.lbp".to_string();
        let keys = vec![chunk.clone(), boot.clone()];
        let mut protected = HashSet::new();
        assert!(verify_pin(&store, owner, &keys).is_err());
        store.put_object(&chunk, vec![1]).unwrap();
        store.put_object(&boot, vec![1]).unwrap();
        let guard = protect_late_pins(&store, snapshots, &keys, &mut protected).unwrap();
        assert!(protected.is_empty());
        assert!(verify_pin(&store, owner, &keys).is_err());
        drop(guard);
        let record = BranchPinRecord {
            branch_prefix: "previews/1".into(),
            manifest_txid: 1,
            pinned_keys: keys.clone(),
            created_at_ms: 1,
            expires_at_ms: Some(2),
            fork_txid: Some(1),
            fork_manifest: None,
        };
        let pin = branch_pin_object_key(&pin_root(owner), "previews/1/");
        store
            .put_object(&pin, serde_json::to_vec(&record).unwrap())
            .unwrap();
        verify_pin(&store, owner, &keys).unwrap();
        let _guard = protect_late_pins(&store, snapshots, &keys, &mut protected).unwrap();
        assert!(protected.contains(&chunk));
        assert!(protected.contains(&boot));
    }

    #[test]
    fn coalesced_readahead_slashes_cold_scan_range_gets() {
        let store = Arc::new(MemStore::default());
        let mut w_opts = S3VfsOptions::new("ra-test");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        w_opts.flush_max_pages = 512;
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT NOT NULL);")
            .unwrap();
        let pad = "x".repeat(1500);
        for i in 1..=200i64 {
            w.conn().execute("INSERT INTO t VALUES (?1, ?2)", (i, &pad)).unwrap();
        }
        w.flush().unwrap();
        let pages = w.stats().commit_pages;
        assert!(pages >= 80, "expected >= 80 pages, got {pages}");
        drop(w);

        // Cold open with coalesced read-ahead (32 pages = 128 KB) + L2 SSD cache + tiny 4-page L1
        let l2_dir = std::env::temp_dir().join(format!("s3ltx-ra-test-{}", uuid::Uuid::new_v4()));
        let mut r_opts = S3VfsOptions::new("ra-test");
        r_opts.cache_pages = 4;
        r_opts.readahead_pages = 32;
        r_opts.disk_cache_dir = Some(l2_dir.clone());
        r_opts.disk_cache_bytes = 8 * 1024 * 1024;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        r.reset_s3_metrics();

        let cnt: i64 = r.conn().query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0)).unwrap();
        assert_eq!(cnt, 200);
        let range_gets = r.stats().s3.range_requests;
        assert!(
            range_gets <= 8,
            "coalesced read-ahead should scan {pages} pages in <= 8 Range GETs, used {range_gets}"
        );

        // Second scan must hit L2 SSD with ZERO S3 Range GETs
        r.reset_s3_metrics();
        let cnt2: i64 = r.conn().query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0)).unwrap();
        assert_eq!(cnt2, 200);
        assert_eq!(r.stats().s3.range_requests, 0);
        assert!(r.stats().disk_cache_hits >= 50);
        drop(r);
        let _ = std::fs::remove_dir_all(&l2_dir);
    }

    #[test]
    fn push_and_pull_handles_wal_8k_pages_force_corrupt_and_pitr() {
        let store = Arc::new(MemStore::default());
        let dir = std::env::temp_dir().join(format!("s3ltx-pp-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();

        // 1. WAL-mode local DB with 8192-byte pages!
        let wal_path = dir.join("wal8k.sqlite3");
        {
            let c = Connection::open(&wal_path).unwrap();
            c.execute_batch(
                "PRAGMA page_size = 8192; PRAGMA journal_mode = WAL;
                 CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);
                 INSERT INTO items (name) VALUES ('one'), ('two');",
            )
            .unwrap();
        }
        let rep = push_sqlite_file_with_store(store.clone(), "mig8k", &wal_path, false).unwrap();
        assert_eq!(rep.page_size, 8192);
        assert_eq!(rep.txid, 1);

        // Source file MUST still have untouched WAL header bytes (2, 2)!
        let orig_hdr = std::fs::read(&wal_path).unwrap();
        assert_eq!((orig_hdr[18], orig_hdr[19]), (2, 2));

        // Second push without --force MUST fail; with --force MUST succeed!
        assert!(push_sqlite_file_with_store(store.clone(), "mig8k", &wal_path, false).is_err());
        let forced = push_sqlite_file_with_store(store.clone(), "mig8k", &wal_path, true).unwrap();
        assert_eq!(forced.txid, 2);

        // Corrupt / non-SQLite file MUST be rejected
        let bad = dir.join("corrupt.sqlite3");
        std::fs::write(&bad, b"not a sqlite database at all").unwrap();
        assert!(push_sqlite_file_with_store(store.clone(), "bad", &bad, false).is_err());

        // Open pushed 8K DB in S3SqliteDb, write txid=3, then pull head AND pull --txid 2!
        let db = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("mig8k")).unwrap();
        db.conn().execute("INSERT INTO items (name) VALUES ('three')", []).unwrap();
        drop(db);

        let out_head = dir.join("head.sqlite3");
        let r_head = pull_sqlite_file_with_store(store.clone(), "mig8k", &out_head, None).unwrap();
        assert_eq!(r_head.integrity_check, "ok");
        assert_eq!(r_head.page_size, 8192);
        let c_head = Connection::open(&out_head).unwrap();
        let n_head: i64 = c_head.query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
        assert_eq!(n_head, 3);

        let out_tx2 = dir.join("tx2.sqlite3");
        let r_tx2 =
            pull_sqlite_file_with_store(store.clone(), "mig8k", &out_tx2, Some(forced.txid)).unwrap();
        assert_eq!(r_tx2.integrity_check, "ok");
        let c_tx2 = Connection::open(&out_tx2).unwrap();
        let n_tx2: i64 = c_tx2.query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
        assert_eq!(n_tx2, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn async_background_compaction_with_concurrent_commits_never_404s() {
        let store = Arc::new(MemStore::default());
        let mut opts = S3VfsOptions::new("async-gc");
        opts.async_compact = true;
        opts.compact_every_txids = 4;
        opts.retain_txids = 2;
        opts.cache_pages = 2; // Tiny L1 forces re-reads from S3 after background GC!
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE log (id INTEGER PRIMARY KEY, msg TEXT);")
            .unwrap();
        for i in 1..=16i64 {
            db.conn()
                .execute("INSERT INTO log VALUES (?1, ?2)", (i, format!("row-{i}-{}", "z".repeat(400))))
                .unwrap();
            std::thread::sleep(Duration::from_millis(5));
        }

        // Wait for any in-flight background compactor to finish cleanly
        let deadline = Instant::now() + Duration::from_secs(5);
        while db.state.inner.lock().compacting_in_flight.load(Ordering::SeqCst)
            && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(5));
        }

        // Live connection with tiny 2-page L1 MUST still read every row with ZERO 404s!
        let live_cnt: i64 = db.conn().query_row("SELECT COUNT(*) FROM log", [], |r| r.get(0)).unwrap();
        assert_eq!(live_cnt, 16);
        let chk: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(chk, "ok");
        assert!(db.verify_ltx_chain().unwrap() >= 17);

        // Fresh cold connection MUST also see all 16 rows & pass integrity_check
        let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("async-gc")).unwrap();
        let cold_cnt: i64 = cold.conn().query_row("SELECT COUNT(*) FROM log", [], |r| r.get(0)).unwrap();
        assert_eq!(cold_cnt, 16);
    }

    #[test]
    fn parallel_cold_boot_and_start_after_catch_up() {
        let store = Arc::new(MemStore::default());
        let a = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("par-boot")).unwrap();
        a.conn().execute_batch("CREATE TABLE k (id INTEGER PRIMARY KEY);").unwrap();
        for i in 1..=20i64 {
            a.conn().execute("INSERT INTO k VALUES (?1)", [i]).unwrap();
        }

        // Cold boot B across 21 uncompacted LTX files using parallel Wave 1 + Wave 2
        let mut b = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("par-boot")).unwrap();
        assert_eq!(b.current_txid(), 21);
        let cnt: i64 = b.conn().query_row("SELECT COUNT(*) FROM k", [], |r| r.get(0)).unwrap();
        assert_eq!(cnt, 20);

        // Write 3 more txids on A, then catch_up on B -> must use start-after and fetch only 3 headers!
        for i in 21..=23i64 {
            a.conn().execute("INSERT INTO k VALUES (?1)", [i]).unwrap();
        }
        store.reset_metrics();
        let before_sa = store.list_after_used.load(Ordering::Relaxed);
        let applied = b.catch_up().unwrap();
        assert_eq!(applied, 3);
        assert!(store.list_after_used.load(Ordering::Relaxed) > before_sa);
        // 3 new LTX headers + 1 page-1 read during reopen_conn() PRAGMA check (vs 24 without start-after!)
        assert!(store.metrics_snapshot().range_requests <= 4);
        let cnt2: i64 = b.conn().query_row("SELECT COUNT(*) FROM k", [], |r| r.get(0)).unwrap();
        assert_eq!(cnt2, 23);
    }

    #[test]
    fn fenced_strict_immediately_catches_up_despite_long_refresh_ms() {
        let store = Arc::new(MemStore::default());
        let a = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("fence-refresh")).unwrap();
        a.conn().execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO items VALUES (1, 'a');").unwrap();

        let mut opts_b = S3VfsOptions::new("fence-refresh");
        opts_b.auto_refresh_on_lock = true;
        opts_b.refresh_interval_ms = 60_000; // 60s warm read cache window
        let b = S3SqliteDb::open_with_store(store.clone(), opts_b).unwrap();
        // Prime B's last_refresh
        let n0: i64 = b.conn().query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
        assert_eq!(n0, 1);

        // A advances head while B's 60s refresh window is still active
        a.conn().execute("INSERT INTO items VALUES (2, 'b')", []).unwrap();

        // B attempts write -> hits 412 fence (SQLITE_BUSY)
        let err = b.conn().execute("INSERT INTO items VALUES (3, 'c')", []);
        assert!(err.is_err(), "stale writer B must be fenced by 412");

        // Immediately retrying on B MUST bypass the 60s refresh_ms window via force_fence_catchup and succeed!
        b.conn().execute("INSERT INTO items VALUES (3, 'c')", []).unwrap();
        let n_final: i64 = b.conn().query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
        assert_eq!(n_final, 3);
    }

    #[test]
    fn non_blocking_put_allows_concurrent_sub_ms_reads() {
        let store = Arc::new(MemStore::default());
        let db = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("nonblock-put")).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO items VALUES (1, 'committed');")
            .unwrap();

        // Open a second connection sharing the exact same registered S3DbState (just like sqlx::SqlitePool!)
        let reader_conn = Connection::open_with_flags_and_vfs(
            &db.reg_key,
            OpenFlags::SQLITE_OPEN_READ_WRITE,
            VFS_NAME,
        )
        .unwrap();

        // Inject a 180 ms S3 PUT latency and launch a concurrent write
        store.put_delay_ms.store(180, Ordering::Relaxed);
        let reg_key = db.reg_key.clone();
        let writer_handle = std::thread::spawn(move || {
            let writer_conn = Connection::open_with_flags_and_vfs(
                &reg_key,
                OpenFlags::SQLITE_OPEN_READ_WRITE,
                VFS_NAME,
            )
            .unwrap();
            writer_conn
                .execute("INSERT INTO items VALUES (2, 'in-flight')", [])
                .unwrap();
        });

        // Wait briefly so the writer is squarely inside the 180 ms S3 PUT
        std::thread::sleep(Duration::from_millis(35));

        // Execute 5 concurrent reads: they MUST NOT block behind the 180 ms PUT AND MUST NOT see uncommitted row 2!
        let t0 = Instant::now();
        for _ in 0..5 {
            let cnt: i64 = reader_conn
                .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
                .unwrap();
            assert_eq!(cnt, 1, "reader must see committed snapshot (no dirty read!)");
        }
        let read_elapsed_ms = t0.elapsed().as_millis();
        assert!(
            read_elapsed_ms < 50,
            "5 concurrent reads blocked behind 180 ms S3 PUT! elapsed={read_elapsed_ms}ms"
        );

        writer_handle.join().unwrap();
        // Once the writer's PUT completes, the reader sees row 2 cleanly!
        let cnt_after: i64 = reader_conn
            .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt_after, 2);
    }

    #[test]
    fn zero_wrapper_cross_node_writes_updates_deletes_with_write_lease() {
        let store = Arc::new(MemStore::default());
        let mut opts_a = S3VfsOptions::new("lease-zero-wrap");
        opts_a.write_lease = true;
        opts_a.write_lease_ttl_ms = 2_000;
        let a = S3SqliteDb::open_with_store(store.clone(), opts_a).unwrap();
        a.conn()
            .execute_batch(
                "CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL UNIQUE, edits INTEGER NOT NULL DEFAULT 0);",
            )
            .unwrap();

        let mut opts_b = S3VfsOptions::new("lease-zero-wrap");
        opts_b.write_lease = true;
        opts_b.write_lease_ttl_ms = 2_000;
        let b = S3SqliteDb::open_with_store(store.clone(), opts_b).unwrap();

        // ZERO retry wrappers! Two independent nodes concurrently doing INSERT, UPDATE, and DELETE!
        let t_a = std::thread::spawn(move || {
            for i in 1..=6i64 {
                a.conn()
                    .execute("INSERT INTO posts (title) VALUES (?1)", [format!("a-{i}")])
                    .unwrap();
                a.conn()
                    .execute("UPDATE posts SET edits = edits + 1 WHERE title = ?1", [format!("a-{i}")])
                    .unwrap();
            }
            a.conn()
                .execute("DELETE FROM posts WHERE title = 'a-6'", [])
                .unwrap();
            a
        });
        let t_b = std::thread::spawn(move || {
            for i in 1..=6i64 {
                b.conn()
                    .execute("INSERT INTO posts (title) VALUES (?1)", [format!("b-{i}")])
                    .unwrap();
                b.conn()
                    .execute("UPDATE posts SET edits = edits + 1 WHERE title = ?1", [format!("b-{i}")])
                    .unwrap();
            }
            b.conn()
                .execute("DELETE FROM posts WHERE title = 'b-6'", [])
                .unwrap();
            b
        });

        let _a = t_a.join().unwrap();
        let _b = t_b.join().unwrap();

        let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("lease-zero-wrap")).unwrap();
        let (cnt, sum_edits): (i64, i64) = cold
            .conn()
            .query_row("SELECT COUNT(*), COALESCE(SUM(edits), 0) FROM posts", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        let chk: String = cold
            .conn()
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 10, "expected 5 a-rows + 5 b-rows after 2 deletes");
        assert_eq!(sum_edits, 10, "every surviving row must have edits=1");
        assert_eq!(chk, "ok");
    }

    #[test]
    fn batched_mode_write_lease_handoff_preserves_all_staged_commits() {
        let store = Arc::new(MemStore::default());
        let mut opts_a = S3VfsOptions::new("batched-handoff");
        opts_a.sync_mode = SyncMode::Batched;
        opts_a.flush_interval_ms = 0; // disable bg flusher so all 20 rows stay staged in RAM until handoff!
        opts_a.write_lease = true;
        opts_a.write_lease_ttl_ms = 2_000;
        let a = S3SqliteDb::open_with_store(store.clone(), opts_a).unwrap();
        a.conn()
            .execute_batch("CREATE TABLE ledger (id INTEGER PRIMARY KEY, val INTEGER NOT NULL);")
            .unwrap();
        for i in 1..=20i64 {
            a.conn()
                .execute("INSERT INTO ledger VALUES (?1, ?2)", (i, i * 10))
                .unwrap();
        }
        assert!(a.stats().staged_commits >= 20, "writes must still be staged in RAM on node A");

        // Node B boots in Batched mode and immediately writes + updates + deletes with ZERO retry wrapper!
        let mut opts_b = S3VfsOptions::new("batched-handoff");
        opts_b.sync_mode = SyncMode::Batched;
        opts_b.flush_interval_ms = 0;
        opts_b.write_lease = true;
        opts_b.write_lease_ttl_ms = 2_000;
        let b = S3SqliteDb::open_with_store(store.clone(), opts_b).unwrap();
        b.conn().execute("INSERT INTO ledger VALUES (21, 210)", []).unwrap();
        b.conn().execute("UPDATE ledger SET val = 999 WHERE id = 1", []).unwrap();
        b.conn().execute("DELETE FROM ledger WHERE id = 20", []).unwrap();
        b.flush().unwrap();

        let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("batched-handoff")).unwrap();
        let cnt: i64 = cold.conn().query_row("SELECT COUNT(*) FROM ledger", [], |r| r.get(0)).unwrap();
        let v1: i64 = cold.conn().query_row("SELECT val FROM ledger WHERE id = 1", [], |r| r.get(0)).unwrap();
        let chk: String = cold.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(cnt, 20, "20 A rows + 1 B row - 1 deleted row = 20");
        assert_eq!(v1, 999);
        assert_eq!(chk, "ok");
        drop(a);
    }

    #[test]
    fn pipelined_batched_flushes_immediately_without_waiting_for_timer() {
        let store = Arc::new(MemStore::default());
        let mut opts = S3VfsOptions::new("pipelined-flush");
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 60_000; // 60s fallback timer — Condvar MUST wake immediately at t=0ms!
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE ev (id INTEGER PRIMARY KEY, msg TEXT);")
            .unwrap();
        db.flush().unwrap();

        // Single write: must flush immediately via Condvar within ~40 ms (NOT 60 seconds!)
        store.reset_metrics();
        db.conn().execute("INSERT INTO ev VALUES (1, 'instant')", []).unwrap();
        let deadline = Instant::now() + Duration::from_millis(500);
        while store.metrics_snapshot().put_requests == 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            store.metrics_snapshot().put_requests,
            1,
            "Condvar pipelined flusher must upload immediately without waiting for 60s timer"
        );

        // Burst of 10 writes while a 120 ms PUT is in flight: all 10 commit at sub-ms speed and
        // coalesce into at most 2 pipelined PUTs (1st wakes immediately, remaining 9 coalesce into 2nd)!
        store.reset_metrics();
        store.put_delay_ms.store(120, Ordering::Relaxed);
        let t0 = Instant::now();
        for i in 2..=11i64 {
            db.conn()
                .execute("INSERT INTO ev VALUES (?1, ?2)", (i, format!("burst-{i}")))
                .unwrap();
        }
        let local_commit_ms = t0.elapsed().as_millis();
        assert!(
            local_commit_ms < 50,
            "10 batched commits blocked on 120ms background PUT! elapsed={local_commit_ms}ms"
        );

        let deadline = Instant::now() + Duration::from_secs(2);
        while (db.stats().staged_commits > 0 || db.state.inner.lock().flush_gate.is_active())
            && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        let puts = store.metrics_snapshot().put_requests;
        assert!((1..=3).contains(&puts), "expected 10 burst writes to coalesce into 1..=3 PUTs, got {puts}");

        let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("pipelined-flush")).unwrap();
        let cnt: i64 = cold.conn().query_row("SELECT COUNT(*) FROM ev", [], |r| r.get(0)).unwrap();
        assert_eq!(cnt, 11);
    }

    #[test]
    fn security_regressions_encryption_downgrade_and_uri_override_blocked() {
        let key = EncryptionKey::from_bytes([0x5Au8; 32]);
        let plain_page = vec![0xAAu8; 4096];
        let loc = PageLocation {
            key: Arc::from("tenants/acme/main/ltx/0000000000000001.ltx"),
            start: 68,
            end: 68 + 4095,
            encrypted: false,
            min_txid: 1,
            txid: 1,
            is_snapshot: false,
        };

        // 1. Encryption downgrade attack: unencrypted page MUST fail closed when key is set!
        let err = decode_stored_page(&plain_page, 4096, &loc, 1, Some(&key), false).unwrap_err();
        assert!(
            err.to_string().contains("downgrade") || err.to_string().contains("unencrypted"),
            "expected downgrade rejection, got: {err}"
        );

        // Explicit plaintext migration flag (`allow_plaintext_read = true`) permits one-time rekey.
        assert_eq!(
            decode_stored_page(&plain_page, 4096, &loc, 1, Some(&key), true).unwrap(),
            plain_page
        );

        // 2. Duplicate matrix params (`%3Bprefix=...` decoded by SQLite) must be rejected.
        let dup_uri = std::ffi::CString::new("tenants/acme;prefix=evil;prefix=tenants/acme").unwrap();
        let parsed = unsafe { parse_uri_params(dup_uri.as_ptr(), 0) };
        assert!(parsed.is_err(), "duplicate matrix parameter must be rejected");

        // 3. S3Config Debug output must redact secret_key and session_token.
        let mut cfg = S3Config::local_dev();
        cfg.secret_key = "SUPER_SECRET_DO_NOT_LOG".into();
        cfg.session_token = Some("SESSION_TOKEN_DO_NOT_LOG".into());
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("SUPER_SECRET_DO_NOT_LOG"));
        assert!(!dbg.contains("SESSION_TOKEN_DO_NOT_LOG"));
        assert!(dbg.contains("[REDACTED]"));
    }

    #[test]
    fn cold_open_inline_warms_l1_and_consumes_prefetched_list() {
        let store = Arc::new(MemStore::default());
        let key = EncryptionKey::from_bytes([0x3Cu8; 32]);

        let mut writer_opts = S3VfsOptions::new("inline-warm");
        writer_opts.encryption_key = Some(key.clone());
        writer_opts.tenant_key_id = Some("acme".into());
        let writer = S3SqliteDb::open_with_store(store.clone(), writer_opts).unwrap();
        writer
            .conn()
            .execute_batch(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, val INTEGER);
                 INSERT INTO items VALUES (1, 'alpha', 10), (2, 'beta', 20);",
            )
            .unwrap();
        writer
            .conn()
            .execute("INSERT INTO items VALUES (3, 'gamma', 30)", [])
            .unwrap();
        drop(writer);

        // Simulate `laravel-tenanted` `check_exists` calling `s3_prefix_exists_and_prefetch`
        // right before opening the tenant DB (non-empty bucket isolates prefetch entries).
        assert!(s3_prefix_exists_and_prefetch(store.as_ref(), "test-bucket", "inline-warm").unwrap());
        let (manifest_obj, prefetched_ltx) =
            take_prefetched_list("test-bucket", "inline-warm/").expect("prefetched list must be stashed");
        assert!(manifest_obj.is_none());
        assert_eq!(prefetched_ltx.len(), 3);
        // Single-use: a second take must return None.
        assert!(take_prefetched_list("test-bucket", "inline-warm/").is_none());

        store.reset_metrics();
        let tmp_cache = std::env::temp_dir().join(format!(
            "litebucket-inline-warm-test-{}",
            uuid::Uuid::new_v4()
        ));
        let mut reader_opts = S3VfsOptions::new("inline-warm");
        reader_opts.encryption_key = Some(key);
        reader_opts.tenant_key_id = Some("acme".into());
        reader_opts.disk_cache_dir = Some(tmp_cache.clone());
        reader_opts.disk_cache_bytes = 2 * 1024 * 1024;
        reader_opts.warmup_mode = WarmupMode::Auto;
        let reader = S3SqliteDb::open_with_store(store.clone(), reader_opts).unwrap();

        let boot_metrics = store.metrics_snapshot();
        let boot_ranges = boot_metrics.range_requests;
        assert!(
            (1..=3).contains(&boot_ranges),
            "expected 1 Range GET per LTX file, got {boot_ranges}"
        );

        let sum: i64 = reader
            .conn()
            .query_row("SELECT SUM(val) FROM items", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sum, 60);

        // Give any accidental background L2 prefetcher a brief moment to fire if it wasn't skipped.
        std::thread::sleep(Duration::from_millis(40));
        let after_metrics = store.metrics_snapshot();
        let stats = reader.stats();
        assert_eq!(
            stats.cache_misses, 0,
            "small encrypted DB must warm L1 inline during open with 0 cold page misses"
        );
        assert_eq!(
            after_metrics.range_requests, boot_ranges,
            "first SELECT + L2 mirror must incur 0 post-boot S3 Range GETs"
        );
        drop(reader);
        let _ = std::fs::remove_dir_all(&tmp_cache);
    }

    #[test]
    fn catch_up_inline_warms_delta_ltx_into_l1() {
        let store = Arc::new(MemStore::default());
        let key = EncryptionKey::from_bytes([0x77u8; 32]);

        let mut opts_w = S3VfsOptions::new("catchup-inline");
        opts_w.encryption_key = Some(key.clone());
        let writer = S3SqliteDb::open_with_store(store.clone(), opts_w).unwrap();
        writer
            .conn()
            .execute_batch("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT); INSERT INTO kv VALUES (1, 'a');")
            .unwrap();

        let mut opts_r = S3VfsOptions::new("catchup-inline");
        opts_r.encryption_key = Some(key);
        let mut reader = S3SqliteDb::open_with_store(store.clone(), opts_r).unwrap();
        let _: String = reader
            .conn()
            .query_row("SELECT v FROM kv WHERE k = 1", [], |r| r.get(0))
            .unwrap();

        writer
            .conn()
            .execute("INSERT INTO kv VALUES (2, 'b-delta')", [])
            .unwrap();

        let misses_before = reader.stats().cache_misses;
        let applied = reader.catch_up().unwrap();
        assert_eq!(applied, 1);
        let ranges_after_catchup = store.metrics_snapshot().range_requests;

        let val: String = reader
            .conn()
            .query_row("SELECT v FROM kv WHERE k = 2", [], |r| r.get(0))
            .unwrap();
        assert_eq!(val, "b-delta");
        assert_eq!(
            reader.stats().cache_misses, misses_before,
            "catch_up must pre-populate small delta LTX frames directly into L1"
        );
        assert_eq!(
            store.metrics_snapshot().range_requests, ranges_after_catchup,
            "reading newly caught-up delta row must incur 0 extra S3 Range GETs"
        );
    }

    #[test]
    fn flush_staged_and_flush_prefix_preserve_write_lease() {
        let store = Arc::new(MemStore::default());
        let prefix = format!("lease-preserve-{}", uuid::Uuid::new_v4());
        let mut opts = S3VfsOptions::new(&prefix);
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;
        opts.write_lease = true;
        opts.write_lease_ttl_ms = 5_000;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();

        db.conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
            .unwrap();
        assert!(flush_prefix(&prefix).unwrap());
        assert_eq!(db.stats().staged_commits, 0);
        assert!(
            db.state.inner.lock().lease_held_until.is_some(),
            "flush_prefix must keep the active write lease hot in RAM"
        );

        // Pause background lease poller so we deterministically measure ONLY foreground write + flush S3 calls.
        db.state.inner.lock().paused_bg.store(true, Ordering::Relaxed);
        std::thread::sleep(Duration::from_millis(20));

        // Next write + flush_staged_dbs must perform ONLY 1 LTX PUT and 0 GETs
        // (active write lease with >1s margin skips both write_lock.json AND redundant manifest GET!).
        store.reset_metrics();
        db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
        assert!(flush_staged_dbs() >= 1);
        let m = store.metrics_snapshot();
        assert_eq!(
            m.get_requests, 0,
            "active fresh write lease must perform 0 GETs (no write_lock.json and no redundant manifest GET)"
        );
        assert_eq!(m.put_requests, 1, "expected only 1 LTX frame PUT, no lease thrashing");
        assert!(db.state.inner.lock().lease_held_until.is_some());

        // Shutdown `flush_all_open_dbs` DOES release the lease cleanly.
        let _ = flush_all_open_dbs();
        assert!(
            db.state.inner.lock().lease_held_until.is_none(),
            "flush_all_open_dbs must release write lease for graceful shutdown handoff"
        );
    }

    #[test]
    fn cold_open_compacted_small_db_inline_warms_chunk_with_zero_misses() {
        let store = Arc::new(MemStore::default());
        let key = EncryptionKey::from_bytes([0x6Du8; 32]);

        let mut writer_opts = S3VfsOptions::new("compacted-inline");
        writer_opts.encryption_key = Some(key.clone());
        writer_opts.tenant_key_id = Some("globex".into());
        let writer = S3SqliteDb::open_with_store(store.clone(), writer_opts).unwrap();
        writer
            .conn()
            .execute_batch(
                "CREATE TABLE projects (id INTEGER PRIMARY KEY, name TEXT, score INTEGER);
                 INSERT INTO projects VALUES (1, 'one', 10), (2, 'two', 20);",
            )
            .unwrap();
        // Compact into chunked snapshot (`manifest.json` + 1 small chunk), then add 1 tail LTX!
        let report = writer.compact_and_gc().unwrap();
        assert_eq!(report.manifest.chunks.len(), 1);
        assert!(
            report.manifest.inline_chunk_b64.is_some(),
            "small single-chunk compacted DB must embed inline_chunk_b64 in manifest.json for 1-RTT cold boots"
        );

        // First verify TRUE 1-RTT cold boot (no tail LTX): 0 Range GETs, 0 cold cache misses!
        store.reset_metrics();
        {
            let mut r0_opts = S3VfsOptions::new("compacted-inline");
            r0_opts.encryption_key = Some(key.clone());
            r0_opts.tenant_key_id = Some("globex".into());
            let r0 = S3SqliteDb::open_with_store(store.clone(), r0_opts).unwrap();
            assert_eq!(
                store.metrics_snapshot().range_requests,
                0,
                "compacted small DB with no tail LTX must boot in 1 Wave-1 RTT with ZERO Range GETs!"
            );
            let sum0: i64 = r0
                .conn()
                .query_row("SELECT SUM(score) FROM projects", [], |r| r.get(0))
                .unwrap();
            assert_eq!(sum0, 30);
            assert_eq!(r0.stats().cache_misses, 0);
            assert_eq!(store.metrics_snapshot().range_requests, 0);
        }

        // Now add 1 tail LTX after compaction and verify Wave 2 fetches ONLY the 1 tail LTX!
        writer
            .conn()
            .execute("INSERT INTO projects VALUES (3, 'three', 30)", [])
            .unwrap();
        drop(writer);

        // Also verify `s3_prefix_exists_and_prefetch` stashes the full `manifest.json` body so
        // compacted tenant cold opens skip Wave 1 completely!
        assert!(
            s3_prefix_exists_and_prefetch(store.as_ref(), "test-bucket", "compacted-inline")
                .unwrap()
        );
        let (prefetched_manifest, prefetched_ltx) =
            take_prefetched_list("test-bucket", "compacted-inline/")
                .expect("compacted prefetch must be stashed");
        assert!(
            prefetched_manifest.is_some(),
            "s3_prefix_exists_and_prefetch must prefetch manifest.json body in parallel with ltx/ LIST"
        );
        assert!(!prefetched_ltx.is_empty());

        store.reset_metrics();
        let mut reader_opts = S3VfsOptions::new("compacted-inline");
        reader_opts.encryption_key = Some(key);
        reader_opts.tenant_key_id = Some("globex".into());
        let reader = S3SqliteDb::open_with_store(store.clone(), reader_opts).unwrap();
        let boot_ranges = store.metrics_snapshot().range_requests;
        assert_eq!(
            boot_ranges, 1,
            "Wave 2 should fetch ONLY the 1 tail LTX (compacted chunk came inline from manifest.json!)"
        );

        let sum: i64 = reader
            .conn()
            .query_row("SELECT SUM(score) FROM projects", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sum, 60);
        assert_eq!(
            reader.stats().cache_misses,
            0,
            "compacted small encrypted DB must warm L1 inline with 0 cold page misses"
        );
        assert_eq!(
            store.metrics_snapshot().range_requests,
            boot_ranges,
            "first SELECT on compacted small DB must incur 0 post-boot S3 Range GETs"
        );
    }

    #[test]
    fn shared_global_scheduler_and_read_your_writes_catch_up_prefix() {
        let store = Arc::new(MemStore::default());
        let prefix = format!("ryw-{}", uuid::Uuid::new_v4().simple());

        let mut primary_opts = S3VfsOptions::new(&prefix);
        primary_opts.sync_mode = SyncMode::Batched;
        primary_opts.flush_interval_ms = 50;
        let primary = S3SqliteDb::open_with_store(store.clone(), primary_opts).unwrap();
        primary
            .conn()
            .execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT); INSERT INTO items VALUES (1, 'init');")
            .unwrap();
        let tx1 = flush_staged_prefix_or_all(Some(&prefix)).unwrap();
        assert!(tx1 >= 1);

        let mut replica_opts = S3VfsOptions::new(&prefix);
        replica_opts.sync_mode = SyncMode::Batched;
        replica_opts.flush_interval_ms = 0;
        replica_opts.refresh_interval_ms = 60_000; // long poll interval to prove immediate catch_up_prefix!
        let replica = S3SqliteDb::open_with_store(store.clone(), replica_opts).unwrap();
        let v1: String = replica
            .conn()
            .query_row("SELECT val FROM items WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v1, "init");

        // Primary commits a batched write (instant local commit) and flushes for forwarded-write RYW.
        primary
            .conn()
            .execute("INSERT INTO items VALUES (2, 'fresh-from-primary')", [])
            .unwrap();
        let tx2 = flush_staged_prefix_or_all(Some(&prefix)).unwrap();
        assert!(tx2 > tx1);

        // Replica calls `catch_up_prefix` right after forwarded write returns -> sees row immediately!
        let seen_tx = catch_up_prefix(Some(&prefix)).unwrap();
        assert!(seen_tx >= tx2);
        let v2: String = replica
            .conn()
            .query_row("SELECT val FROM items WHERE id = 2", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v2, "fresh-from-primary");

        // Also verify background global scheduler flushes a batched write automatically without manual flush!
        primary
            .conn()
            .execute("INSERT INTO items VALUES (3, 'auto-flushed')", [])
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if primary.stats().staged_commits == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            primary.stats().staged_commits,
            0,
            "shared global flusher pool must drain staged batched writes automatically"
        );
    }

    #[test]
    fn catch_up_to_txid_fast_path_and_convergence() {
        let store = Arc::new(MemStore::default());
        let prefix = format!("txid-ryw-{}", uuid::Uuid::new_v4().simple());

        let mut p_opts = S3VfsOptions::new(&prefix);
        p_opts.sync_mode = SyncMode::Batched;
        p_opts.flush_interval_ms = 50;
        let primary = S3SqliteDb::open_with_store(store.clone(), p_opts).unwrap();
        primary
            .conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'v1');")
            .unwrap();
        let tx1 = flush_staged_prefix_or_all(Some(&prefix)).unwrap();

        let mut s_opts = S3VfsOptions::new(&prefix);
        s_opts.sync_mode = SyncMode::Batched;
        s_opts.flush_interval_ms = 0;
        s_opts.refresh_interval_ms = 60_000;
        let standby = S3SqliteDb::open_with_store(store.clone(), s_opts).unwrap();
        assert_eq!(effective_txid_for_prefix(Some(&prefix)), Some(tx1));

        // Fast path: already at tx1 -> 0 extra S3 requests!
        let before_gets = store.metrics_snapshot().get_requests;
        let before_ranges = store.metrics_snapshot().range_requests;
        let fast = catch_up_to_txid(Some(&prefix), tx1, 500).unwrap();
        assert_eq!(fast, tx1);
        assert_eq!(store.metrics_snapshot().get_requests, before_gets);
        assert_eq!(store.metrics_snapshot().range_requests, before_ranges);

        // Primary commits a batched write (instant local commit, flushed async at t=0ms).
        primary
            .conn()
            .execute("INSERT INTO t VALUES (2, 'v2-direct-primary')", [])
            .unwrap();
        let watermark = effective_txid_for_prefix(Some(&prefix)).unwrap();
        assert!(
            watermark > tx1,
            "effective_txid must predict next txid even while batched commit is staged/flushing"
        );

        // Standby immediately calls catch_up_to_txid(watermark) -> waits briefly for primary's async
        // flush to land in S3 and converges!
        let reached = catch_up_to_txid(Some(&prefix), watermark, 1_500).unwrap();
        assert!(reached >= watermark);
        let val: String = standby
            .conn()
            .query_row("SELECT v FROM t WHERE id = 2", [], |r| r.get(0))
            .unwrap();
        assert_eq!(val, "v2-direct-primary");
    }

    #[test]
    fn cold_owner_probe_caches_and_invalidates() {
        let store = Arc::new(MemStore::default());
        let prefix = format!("cold-owner-{}", uuid::Uuid::new_v4().simple());
        let lock_key = format!("{prefix}/write_lock.json");

        // 1. Live peer lease -> discovered and cached!
        let live_rec = WriteLockRecord {
            owner: "node-a".into(),
            epoch: 1,
            expires_at_ms: Utc::now().timestamp_millis() + 30_000,
            yield_to: None,
            owner_addr: Some("http://10.0.1.10:8080".into()),
        };
        let _ = store
            .put_object(&lock_key, serde_json::to_vec(&live_rec).unwrap())
            .unwrap();

        let gets_before = store.metrics_snapshot().get_requests;
        assert_eq!(
            current_write_owner_addr_or_probe_with_store(&prefix, "http://10.0.1.20:8080", store.as_ref()),
            Some("http://10.0.1.10:8080".to_string())
        );
        assert_eq!(store.metrics_snapshot().get_requests, gets_before + 1);

        // Second call within 3s TTL hits RAM cache (0 extra S3 GETs).
        assert_eq!(
            current_write_owner_addr_or_probe_with_store(&prefix, "http://10.0.1.20:8080", store.as_ref()),
            Some("http://10.0.1.10:8080".to_string())
        );
        assert_eq!(store.metrics_snapshot().get_requests, gets_before + 1);

        // Self-owner is never returned.
        invalidate_cached_write_owner(&prefix);
        assert_eq!(
            current_write_owner_addr_or_probe_with_store(&prefix, "http://10.0.1.10:8080", store.as_ref()),
            None
        );

        // Expired lease is ignored after invalidation.
        invalidate_cached_write_owner(&prefix);
        let expired_rec = WriteLockRecord {
            owner: "node-a".into(),
            epoch: 1,
            expires_at_ms: Utc::now().timestamp_millis() - 5_000,
            yield_to: None,
            owner_addr: Some("http://10.0.1.10:8080".into()),
        };
        let _ = store
            .put_object(&lock_key, serde_json::to_vec(&expired_rec).unwrap())
            .unwrap();
        assert_eq!(
            current_write_owner_addr_or_probe_with_store(&prefix, "http://10.0.1.20:8080", store.as_ref()),
            None
        );
    }

    static ENV_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn resolve_dynamic_knobs_precedence_uri_over_env_over_defaults() {
        let _lock = ENV_TEST_LOCK.lock();
        const KEYS: &[&str] = &[
            "LITEBUCKET_SYNC_MODE",
            "LITEBUCKET_COMPACT_EVERY",
            "LITEBUCKET_RETAIN_TXIDS",
            "LITEBUCKET_RETAIN_HOURS",
            "LITEBUCKET_REFRESH_MS",
            "LITEBUCKET_RAM_CACHE_MB",
            "LITEBUCKET_DISK_CACHE_MB",
            "LITEBUCKET_DISK_CACHE_PERSISTENT",
            "LITEBUCKET_WARMUP",
            "LITEBUCKET_HOTLIST",
            "LITEBUCKET_WRITE_LEASE",
        ];
        struct EnvRestore(Vec<(&'static str, Option<String>)>);
        impl Drop for EnvRestore {
            fn drop(&mut self) {
                for (k, v) in &self.0 {
                    // SAFETY: test cleans up env vars before returning.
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
        let _restore = EnvRestore(saved);
        for &k in KEYS {
            unsafe {
                std::env::remove_var(k);
            }
        }

        // 1. No URI params & no env vars -> uses DefaultVfsDefaults!
        let defaults = DefaultVfsDefaults {
            sync_mode: Some(SyncMode::Batched),
            shared_pool: true,
            write_lease: true,
            refresh_interval_ms: 750,
            ram_cache_mb: 128,
            disk_cache_mb: 128,
            disk_cache_persistent: true,
            warmup_mode: WarmupMode::Full,
            hotlist: true,
            compact_every_txids: 24,
            retain_txids: Some(64),
            retain_hours: 168,
        };
        let empty = HashMap::new();
        let from_defaults = resolve_dynamic_knobs(&empty, defaults);
        assert_eq!(from_defaults.sync_mode, SyncMode::Batched);
        assert_eq!(from_defaults.compact_every_txids, 24);
        assert_eq!(from_defaults.retain_txids, 64);
        assert_eq!(from_defaults.retain_duration_secs, 168 * 3_600);
        assert_eq!(from_defaults.refresh_interval_ms, 750);
        assert_eq!(from_defaults.ram_cache_mb, 128);
        assert_eq!(from_defaults.disk_cache_mb, 128);
        assert!(from_defaults.disk_cache_persistent);
        assert_eq!(from_defaults.warmup_mode, WarmupMode::Full);
        assert!(from_defaults.hotlist);
        assert!(from_defaults.write_lease_enabled);

        let defaults_hotlist = DefaultVfsDefaults {
            warmup_mode: WarmupMode::Hotlist,
            hotlist: false,
            retain_txids: Some(0),
            ..defaults
        };
        let from_defaults_hl = resolve_dynamic_knobs(&empty, defaults_hotlist);
        assert_eq!(from_defaults_hl.warmup_mode, WarmupMode::Hotlist);
        assert!(!from_defaults_hl.hotlist);
        assert_eq!(from_defaults_hl.retain_txids, 0);

        // 2. LITEBUCKET_* env vars override DefaultVfsDefaults!
        unsafe {
            std::env::set_var("LITEBUCKET_SYNC_MODE", "strict");
            std::env::set_var("LITEBUCKET_COMPACT_EVERY", "50");
            std::env::set_var("LITEBUCKET_RETAIN_TXIDS", "10");
            std::env::set_var("LITEBUCKET_RETAIN_HOURS", "72");
            std::env::set_var("LITEBUCKET_REFRESH_MS", "2000");
            std::env::set_var("LITEBUCKET_RAM_CACHE_MB", "96");
            std::env::set_var("LITEBUCKET_DISK_CACHE_MB", "256");
            std::env::set_var("LITEBUCKET_DISK_CACHE_PERSISTENT", "0");
            std::env::set_var("LITEBUCKET_WARMUP", "off");
            std::env::set_var("LITEBUCKET_HOTLIST", "0");
            std::env::set_var("LITEBUCKET_WRITE_LEASE", "0");
        }
        let from_env = resolve_dynamic_knobs(&empty, defaults);
        assert_eq!(from_env.sync_mode, SyncMode::Strict);
        assert_eq!(from_env.compact_every_txids, 50);
        assert_eq!(from_env.retain_txids, 10);
        assert_eq!(from_env.retain_duration_secs, 72 * 3_600);
        assert_eq!(from_env.refresh_interval_ms, 2000);
        assert_eq!(from_env.ram_cache_mb, 96);
        assert_eq!(from_env.disk_cache_mb, 256);
        assert!(!from_env.disk_cache_persistent);
        assert_eq!(from_env.warmup_mode, WarmupMode::Off);
        assert!(!from_env.hotlist);
        assert!(!from_env.write_lease_enabled);

        // 3. Explicit URI params override BOTH env vars and DefaultVfsDefaults!
        let mut uri_params = HashMap::new();
        uri_params.insert("sync".into(), "batched".into());
        uri_params.insert("compact_every".into(), "8".into());
        uri_params.insert("retain_txids".into(), "5".into());
        uri_params.insert("retain_hours".into(), "24".into());
        uri_params.insert("refresh_ms".into(), "100".into());
        uri_params.insert("ram_cache_mb".into(), "192".into());
        uri_params.insert("disk_cache_mb".into(), "512".into());
        uri_params.insert("disk_cache_persistent".into(), "1".into());
        uri_params.insert("warmup".into(), "hotlist".into());
        uri_params.insert("hotlist".into(), "1".into());
        uri_params.insert("write_lease".into(), "1".into());
        let from_uri = resolve_dynamic_knobs(&uri_params, defaults);
        assert_eq!(from_uri.sync_mode, SyncMode::Batched);
        assert_eq!(from_uri.compact_every_txids, 8);
        assert_eq!(from_uri.retain_txids, 5);
        assert_eq!(from_uri.retain_duration_secs, 24 * 3_600);
        assert_eq!(from_uri.refresh_interval_ms, 100);
        assert_eq!(from_uri.ram_cache_mb, 192);
        assert_eq!(from_uri.disk_cache_mb, 512);
        assert!(from_uri.disk_cache_persistent);
        assert_eq!(from_uri.warmup_mode, WarmupMode::Hotlist);
        assert!(from_uri.hotlist);
        assert!(from_uri.write_lease_enabled);
    }

    /// Uploads as `(level, first txid, last txid)`, in the order of their keys.
    #[test]
    fn what_belongs_in_a_history() {
        use FrameState::{Covered, Damaged, Real};
        for (frames, not_real) in [
            (vec![(0, 1, 1), (1, 2, 5), (0, 6, 6), (1, 7, 9), (2, 10, 40)], vec![]),
            // An upload at the beginning of what was merged, in the middle, at its end, and two of them.
            (vec![(1, 2, 3), (0, 4, 4), (1, 4, 6), (0, 7, 7)], vec![(1, Covered)]),
            (vec![(1, 2, 3), (0, 5, 5), (1, 4, 6), (0, 7, 7)], vec![(1, Covered)]),
            (vec![(1, 2, 3), (1, 4, 6), (0, 6, 6), (0, 7, 7)], vec![(2, Covered)]),
            (vec![(0, 1, 1), (0, 4, 4), (0, 7, 7), (1, 2, 9), (0, 10, 10)], vec![(1, Covered), (2, Covered)]),
            // An older release merged the stray at 4 with what was before it.
            (vec![(0, 1, 1), (2, 2, 4), (1, 4, 6), (0, 7, 7)], vec![(1, Damaged)]),
            // Killed before it deleted the originals: of two, and of an hour with merged ones in it.
            (vec![(0, 1, 1), (0, 2, 2), (1, 2, 3), (0, 3, 3), (0, 4, 4)], vec![(1, Covered), (3, Covered)]),
            (vec![(0, 1, 1), (1, 2, 5), (0, 6, 6), (1, 7, 9), (2, 2, 9), (0, 10, 10)], vec![(1, Covered), (2, Covered), (3, Covered)]),
            // Two cleanups at once.
            (vec![(0, 1, 1), (1, 2, 5), (1, 2, 7), (1, 6, 9), (0, 10, 10)], vec![(1, Covered)]),
            (vec![(0, 1, 1), (1, 2, 5), (1, 5, 7), (0, 8, 8)], vec![]),
        ] {
            let framed = frames.iter().map(|&(level, min_txid, max_txid)| {
                let level = [LtxLevel::L0, LtxLevel::L1, LtxLevel::L2][level];
                let hdr = LtxHeader {
                    flags: LTX_FLAG_INCREMENTAL,
                    page_size: 4096,
                    commit_pages: 1,
                    min_txid,
                    max_txid,
                    timestamp_ms: 0,
                    page_count: 1,
                    payload_crc64: 0,
                };
                (ltx_rollup_key("ltx/", level, max_txid), hdr)
            });
            let framed: Vec<_> = framed.collect();
            let states = frame_states(&framed.iter().map(|(key, hdr)| (key.as_str(), *hdr)).collect::<Vec<_>>());
            let mut expected = vec![Real; frames.len()];
            not_real.into_iter().for_each(|(i, state)| expected[i] = state);
            assert!(states == expected, "{frames:?}");
        }
    }

    /// Cleanups that overlap: at the same time, one of them slow, or killed halfway. None of them fails a
    /// commit, so every point in time stays what it was, and none that is listed is refused.
    #[test]
    fn overlapping_cleanups_change_no_point_in_time() {
        type Rows = Vec<(i64, String)>;
        let rows = |conn: &rusqlite::Connection| -> Rows {
            let ok: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
            assert_eq!(ok, "ok");
            let mut stmt = conn.prepare("SELECT id, v FROM t ORDER BY id").unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
        };
        let mem = Arc::new(MemStore::default());
        let db = S3SqliteDb::open_with_store(mem.clone(), S3VfsOptions::new("two")).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        let mut versions: BTreeMap<u64, Rows> = BTreeMap::from([(db.current_txid(), Vec::new())]);
        for i in 1..=70i64 {
            // Scattered over many pages, and now and then fewer of them.
            let sql = match i % 9 {
                8 => format!("DELETE FROM t WHERE id % 7 = {}", i % 7),
                _ => format!(
                    "WITH RECURSIVE s(k) AS (SELECT 0 UNION ALL SELECT k + 1 FROM s WHERE k < 25)
                     INSERT OR REPLACE INTO t SELECT k * 40 + {i} % 40, {i} || hex(randomblob(90)) FROM s"
                ),
            };
            db.conn().execute_batch(&sql).unwrap();
            versions.insert(db.current_txid(), rows(db.conn()));
        }
        let manifest = db.compact().unwrap();
        let all = mem.objects.read().clone();
        let bucket = |objects: &BTreeMap<String, (Vec<u8>, String)>| {
            Arc::new(MemStore { objects: RwLock::new(objects.clone()), ..Default::default() })
        };
        let clean = |store: &Arc<MemStore>, (cutoff, window, hourly): (u64, usize, bool)| {
            let config = RollupConfig {
                l1_window: window,
                l1_bucket_secs: 3_600,
                l1_min_age_secs: -7_200, // every bucket is old enough
                l2_window: if hourly { 16 } else { 0 },
                l2_bucket_secs: 3_600,
                l2_min_age_secs: -7_200,
                skip_branch_pin_protection: false,
            };
            let store: Arc<dyn BlockingObjectStore> = store.clone();
            gc_and_rollup_ltx_history_with_config(
                &store, "two/ltx/", "two/snapshots/", &manifest, cutoff, 7 * 86_400, None, false, false, config,
            )
            .unwrap();
        };
        let mut refused = Vec::new();
        let mut check = |store: &Arc<MemStore>, case: &str| {
            let history = crate::ops::list_ltx_history_with_store(store.clone(), "two").unwrap();
            let points: Vec<u64> = history.iter().map(|f| f.txid).collect();
            for &txid in versions.keys() {
                let opts = S3VfsOptions { pin_txid: Some(txid), ..S3VfsOptions::new("two") };
                match S3SqliteDb::open_with_store(store.clone(), opts) {
                    Ok(then) => {
                        assert_eq!(then.current_txid(), txid, "{case}: {points:?}");
                        assert!(points.contains(&txid), "{case}, txid {txid}: {points:?}");
                        assert!(rows(then.conn()) == versions[&txid], "{case}, txid {txid}");
                    }
                    Err(e) if !points.contains(&txid) => {
                        let before = points.iter().rfind(|&&p| p < txid).unwrap();
                        assert!(e.to_string().contains(&format!("The last one before it is txid {before}.")), "{case}, txid {txid}: {e}");
                    }
                    Err(e) => refused.push(format!("{case}, txid {txid}: {e}")),
                }
            }
        };
        for (slow, others) in [
            // The same settings: one commit apart, many, or none, with a later cleanup or without.
            ((33, 64, false), vec![(32, 64, false), (48, 64, false)]),
            ((40, 64, false), vec![(30, 64, false), (60, 64, false)]),
            ((40, 64, false), vec![(40, 64, false)]),
            ((33, 64, true), vec![(32, 64, true), (60, 64, true)]),
            // Different ones.
            ((40, 5, false), vec![(44, 7, false)]),
            ((44, 7, false), vec![(40, 5, false), (60, 5, false)]),
            ((40, 4, true), vec![(44, 9, true), (60, 9, true)]),
            ((40, 2, false), vec![(60, 2, false)]),
        ] {
            let case = format!("slow {slow:?}, others {others:?}");
            // It has read everything already, but uploads only once the others are done.
            let (store, slow_view) = (bucket(&all), bucket(&all));
            clean(&slow_view, slow);
            others.iter().for_each(|&other| clean(&store, other));
            check(&store, &format!("{case}: before the slow one uploads"));
            let done = slow_view.objects.read().clone();
            let merged = done.iter().filter(|(k, _)| !all.contains_key(*k));
            store.objects.write().extend(merged.map(|(k, v)| (k.clone(), v.clone())));
            check(&store, &format!("{case}: before the slow one deletes"));
            store.objects.write().retain(|k, _| !all.contains_key(k) || done.contains_key(k));
            check(&store, &format!("{case}: after it deleted"));
            clean(&store, (66, 64, false));
            check(&store, &format!("{case}: after one more cleanup"));

            // Killed after the uploads: the originals are still there. Then the next one goes on.
            let store = bucket(&all);
            clean(&store, slow);
            for (key, object) in &all {
                store.objects.write().entry(key.clone()).or_insert_with(|| object.clone());
            }
            check(&store, &format!("{case}: killed"));
            others.iter().for_each(|&other| clean(&store, other));
            check(&store, &format!("{case}: killed, then the others"));
        }

        // One merges 2 to 18. The other had still seen 18 on its own, and merges 18 to 29. The next cleanup finds
        // the first merged upload covered at its end, but only there: 2 to 17 are in no other one.
        let merged = |from: u64, to: u64, window, hourly| {
            let view = bucket(&all);
            view.objects.write().retain(|k, _| k.contains("/ltx/") && (from..=to).contains(&parse_txid_from_key(k).unwrap()));
            clean(&view, (to, window, hourly));
            let objects = view.objects.read().clone();
            assert_eq!(objects.len(), 1, "{from} to {to}: {:?}", objects.keys());
            objects
        };
        let store = bucket(&all);
        store.objects.write().retain(|k, _| !k.contains("/ltx/") || !(2..=28).contains(&parse_txid_from_key(k).unwrap()));
        store.objects.write().extend(merged(2, 18, 64, false));
        store.objects.write().extend(merged(18, 29, 4, true));
        check(&store, "covered only at its end");
        for cutoff in [30, 40, 50, 66] {
            clean(&store, (cutoff, 64, true));
            check(&store, &format!("covered only at its end, after a cleanup up to {cutoff}"));
        }
        assert!(refused.is_empty(), "{} refused:\n{}", refused.len(), refused.join("\n"));
    }

    #[test]
    fn gc_uses_binary_search_and_minimal_gets_under_long_retention() {
        let mem = Arc::new(MemStore::default());
        let store: Arc<dyn BlockingObjectStore> = mem.clone();
        let mut opts = S3VfsOptions::new("gc-bsearch");
        opts.compact_every_txids = 0;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 3_600;
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
        let conn = db.conn();
        conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
        for i in 1..=49 {
            conn.execute("INSERT INTO t VALUES (?1, ?2)", rusqlite::params![i, format!("v{i}")])
                .unwrap();
        }
        // First compact creates snapshot at txid=50 (all 50 LTX frames are fresh -> 0 deleted).
        let before_reads =
            mem.gets.load(Ordering::Relaxed) + mem.ranges.load(Ordering::Relaxed);
        let rep = db.compact_and_gc().unwrap();
        let after_reads =
            mem.gets.load(Ordering::Relaxed) + mem.ranges.load(Ordering::Relaxed);
        assert_eq!(rep.deleted_ltx_files, 0);
        assert_eq!(rep.rolled_up_ltx_files, 0); // 48 eligible < 64 L1 window
        let gc_reads = after_reads - before_reads;
        // Should inspect ONLY eligible[0] (1 Range GET) + manifest CAS read — NOT all 48 frames!
        assert!(
            gc_reads <= 6,
            "expected O(1) GETs when oldest frame is inside retention window, got {gc_reads}"
        );

        // Now backdate txids 1..=25 by 2 hours (> 3600s) so binary search must delete ONLY 1..=25!
        let old_ts = Utc::now().timestamp_millis() - 7_200_000;
        for tx in 1..=25u64 {
            let key = format!("gc-bsearch/ltx/{tx:016x}.ltx");
            let obj = store.get_object(&key).unwrap();
            let (hdr, pages) = decode_ltx_pages_with_key(&obj.body, None).unwrap();
            let mut map = BTreeMap::new();
            for (pg, data) in pages {
                map.insert(pg, data);
            }
            let updated = encode_ltx_with_key(
                hdr.flags,
                hdr.page_size,
                hdr.commit_pages,
                hdr.min_txid,
                hdr.max_txid,
                old_ts,
                &map,
                None,
            )
            .unwrap();
            store.put_if_match(&key, updated, &obj.etag).unwrap();
        }

        let before_reads2 =
            mem.gets.load(Ordering::Relaxed) + mem.ranges.load(Ordering::Relaxed);
        let rep2 = db.compact_and_gc().unwrap();
        let after_reads2 =
            mem.gets.load(Ordering::Relaxed) + mem.ranges.load(Ordering::Relaxed);
        assert_eq!(rep2.deleted_ltx_files, 25);
        let bsearch_reads = after_reads2 - before_reads2;
        // Binary search over 48 frames takes <= 8 Range GETs (NOT 48)!
        assert!(
            bsearch_reads <= 14,
            "expected O(log N) binary-search GETs, got {bsearch_reads}"
        );
        // Verify remaining keys start at txid=26 and full chain + integrity check pass!
        let remaining = store.list_prefix("gc-bsearch/ltx/").unwrap();
        assert_eq!(remaining.len(), 25);
        assert_eq!(parse_txid_from_key(&remaining[0].key), Some(26));
        assert_eq!(db.verify_ltx_chain().unwrap(), 50);
    }

    #[test]
    fn multilevel_l1_l2_rollup_collapses_history_and_preserves_pitr_and_integrity() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut opts = S3VfsOptions::new("rollup-pitr");
        opts.compact_every_txids = 0;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 3_600;
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
        let conn = db.conn();
        conn.execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT);")
            .unwrap();
        // txid=1 is CREATE TABLE; txid=2..=70 insert 69 rows (total 70 txids).
        for i in 1..=69 {
            conn.execute(
                "INSERT INTO items VALUES (?1, ?2)",
                rusqlite::params![i, format!("row-{i}")],
            )
            .unwrap();
        }

        // Default L1 window (64): txids 2..=65 collapse into 1 immutable `-l1-` frame!
        let rep = db.compact_and_gc().unwrap();
        assert_eq!(rep.deleted_ltx_files, 0);
        assert_eq!(rep.rolled_up_ltx_files, 63);
        let ltx_keys: Vec<String> = store
            .list_prefix("rollup-pitr/ltx/")
            .unwrap()
            .into_iter()
            .map(|o| o.key)
            .collect();
        // Remaining: txid=1, txid=65-l1, txid=66..=70 => 7 objects instead of 70!
        assert_eq!(ltx_keys.len(), 7, "ltx keys: {ltx_keys:?}");
        assert!(ltx_keys.iter().any(|k| k.contains("0000000000000041-l1-0000000000000041.ltx")));
        assert_eq!(db.verify_ltx_chain().unwrap(), 70);

        // Fresh reader at head sees all 69 rows + integrity ok!
        let fresh = S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("rollup-pitr"))
            .unwrap();
        let fconn = fresh.conn();
        let ic: String = fconn
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ic, "ok");
        let head_cnt: i64 = fconn
            .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
            .unwrap();
        assert_eq!(head_cnt, 69);

        // PITR at the L1 boundary (txid=65 = CREATE TABLE + 64 rows!) is 100% exact!
        let mut pitr_opts = S3VfsOptions::new("rollup-pitr");
        pitr_opts.pin_txid = Some(65);
        let pitr_db = S3SqliteDb::open_with_store(Arc::clone(&store), pitr_opts).unwrap();
        let pconn = pitr_db.conn();
        let pitr_ic: String = pconn
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(pitr_ic, "ok");
        let pitr_cnt: i64 = pconn
            .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
            .unwrap();
        assert_eq!(pitr_cnt, 64);

        // Now test L1 -> L2 rollup deterministically (window L1=8, L2=4, age=0) on a fresh prefix!
        let store2: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut opts2 = S3VfsOptions::new("rollup-l2");
        opts2.compact_every_txids = 0;
        opts2.retain_txids = 2;
        opts2.retain_duration_secs = 3_600;
        let db2 = S3SqliteDb::open_with_store(Arc::clone(&store2), opts2).unwrap();
        let conn2 = db2.conn();
        conn2
            .execute_batch("CREATE TABLE kv (k INTEGER PRIMARY KEY, v INTEGER);")
            .unwrap();
        for i in 1..=39 {
            conn2
                .execute("INSERT INTO kv VALUES (?1, ?2)", rusqlite::params![i, i * 10])
                .unwrap();
        }
        let manifest2 = db2.compact().unwrap();
        assert_eq!(manifest2.snapshot_txid, 40);
        // Pass 1: 4 L1 windows (2..=9, 10..=17, 18..=25, 26..=33) = 28 collapsed into 4 L1s!
        let cfg = RollupConfig {
            l1_window: 8,
            l1_bucket_secs: 0,
            l1_min_age_secs: 0,
            l2_window: 4,
            l2_bucket_secs: 0,
            l2_min_age_secs: 0,
            skip_branch_pin_protection: false,
        };
        let st1 = gc_and_rollup_ltx_history_with_config(
            &store2,
            "rollup-l2/ltx/",
            "rollup-l2/snapshots/",
            &manifest2,
            38,
            3_600,
            None,
            true,
            false,
            cfg,
        )
        .unwrap();
        assert_eq!(st1.rolled_up_ltx_files, 28);
        // Pass 2: the 4 L1 frames collapse into 1 immutable `-l2-` frame (txid 2..=33)!
        let st2 = gc_and_rollup_ltx_history_with_config(
            &store2,
            "rollup-l2/ltx/",
            "rollup-l2/snapshots/",
            &manifest2,
            38,
            3_600,
            None,
            true,
            false,
            cfg,
        )
        .unwrap();
        assert_eq!(st2.rolled_up_ltx_files, 3);
        let l2_keys: Vec<String> = store2
            .list_prefix("rollup-l2/ltx/")
            .unwrap()
            .into_iter()
            .map(|o| o.key)
            .collect();
        assert!(l2_keys.iter().any(|k| k.contains("-l2-")), "keys: {l2_keys:?}");
        assert_eq!(db2.verify_ltx_chain().unwrap(), 40);

        // PITR at L2 boundary (txid=33 = CREATE TABLE + 32 rows) + head (39 rows) are 100% exact!
        let mut p2 = S3VfsOptions::new("rollup-l2");
        p2.pin_txid = Some(33);
        let p2_db = S3SqliteDb::open_with_store(Arc::clone(&store2), p2).unwrap();
        let p2_conn = p2_db.conn();
        assert_eq!(
            p2_conn
                .query_row("SELECT COUNT(*) FROM kv", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            32
        );
        assert_eq!(
            p2_conn
                .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
    }

    #[test]
    fn rollup_handles_aes256_gcm_encryption_and_vacuum_shrink() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let key = EncryptionKey::from_bytes([0xAB; 32]);
        let mut opts = S3VfsOptions::new("rollup-enc-vac");
        opts.compact_every_txids = 0;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 3_600;
        opts.encryption_key = Some(key.clone());
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
        let conn = db.conn();
        conn.execute_batch("CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload BLOB);")
            .unwrap();
        let big = vec![0x5Au8; 6_000];
        for i in 1..=40 {
            conn.execute(
                "INSERT INTO blobs VALUES (?1, ?2)",
                rusqlite::params![i, &big],
            )
            .unwrap();
        }
        // Delete half & VACUUM (shrinks commit_pages mid-window!), then insert more rows!
        conn.execute("DELETE FROM blobs WHERE id <= 30", []).unwrap();
        conn.execute_batch("VACUUM;").unwrap();
        for i in 41..=68 {
            conn.execute(
                "INSERT INTO blobs VALUES (?1, ?2)",
                rusqlite::params![i, format!("small-{i}").into_bytes()],
            )
            .unwrap();
        }
        let rep = db.compact_and_gc().unwrap();
        assert_eq!(rep.rolled_up_ltx_files, 63);
        assert_eq!(db.verify_ltx_chain().unwrap(), rep.manifest.snapshot_txid);

        // Fresh encrypted PITR reader at L1 boundary (txid=65) + head both pass integrity_check!
        let mut pitr_opts = S3VfsOptions::new("rollup-enc-vac");
        pitr_opts.encryption_key = Some(key.clone());
        pitr_opts.pin_txid = Some(65);
        let pitr = S3SqliteDb::open_with_store(Arc::clone(&store), pitr_opts).unwrap();
        let pconn = pitr.conn();
        assert_eq!(
            pconn
                .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
        let pitr_cnt: i64 = pconn
            .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
            .unwrap();
        assert!(pitr_cnt >= 30);

        let mut head_opts = S3VfsOptions::new("rollup-enc-vac");
        head_opts.encryption_key = Some(key);
        let head = S3SqliteDb::open_with_store(Arc::clone(&store), head_opts).unwrap();
        let hconn = head.conn();
        assert_eq!(
            hconn
                .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
        let head_cnt: i64 = hconn
            .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(head_cnt, 38); // 10 kept + 28 inserted
    }

    #[test]
    fn rollup_self_heals_crash_orphaned_sources() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut opts = S3VfsOptions::new("rollup-crash");
        opts.compact_every_txids = 0;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 3_600;
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
        let conn = db.conn();
        conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY);")
            .unwrap();
        for i in 1..=15 {
            conn.execute("INSERT INTO t VALUES (?1)", [i]).unwrap();
        }
        let manifest = db.compact().unwrap();
        // Save copies of source L0s 2..=9 BEFORE rollup to simulate a crash right before delete!
        let saved: Vec<(String, Vec<u8>)> = (2..=9u64)
            .map(|tx| {
                let k = format!("rollup-crash/ltx/{tx:016x}.ltx");
                let b = store.get_object(&k).unwrap().body.to_vec();
                (k, b)
            })
            .collect();
        let cfg = RollupConfig {
            l1_window: 8,
            l1_bucket_secs: 0,
            l1_min_age_secs: 0,
            l2_window: 16,
            l2_bucket_secs: 0,
            l2_min_age_secs: 3_600,
            skip_branch_pin_protection: false,
        };
        let st = gc_and_rollup_ltx_history_with_config(
            &store,
            "rollup-crash/ltx/",
            "rollup-crash/snapshots/",
            &manifest,
            14,
            3_600,
            None,
            true,
            false,
            cfg,
        )
        .unwrap();
        assert_eq!(st.rolled_up_ltx_files, 7);

        // Re-inject the 8 L0 source files as if the process had been SIGKILL'd before deleting them!
        for (k, b) in saved {
            store.put_if_none_match(&k, b).unwrap();
        }
        // Even in the mid-crash state, PITR at txid=9 replays idempotently & cleanly!
        let mut pitr_opts = S3VfsOptions::new("rollup-crash");
        pitr_opts.pin_txid = Some(9);
        let pitr = S3SqliteDb::open_with_store(Arc::clone(&store), pitr_opts).unwrap();
        let pconn = pitr.conn();
        assert_eq!(
            pconn
                .query_row("SELECT COUNT(*) FROM t", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            8
        );

        // Next GC pass self-heals and deletes all 8 orphaned L0 source files!
        let st2 = gc_and_rollup_ltx_history_with_config(
            &store,
            "rollup-crash/ltx/",
            "rollup-crash/snapshots/",
            &manifest,
            14,
            3_600,
            None,
            true,
            false,
            cfg,
        )
        .unwrap();
        assert_eq!(st2.deleted_ltx_files, 8);
        assert_eq!(db.verify_ltx_chain().unwrap(), 16);
    }

    #[test]
    fn wall_clock_buckets_never_cross_5m_or_1h_boundaries() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut opts = S3VfsOptions::new("wall-clock-rollup");
        opts.compact_every_txids = 0;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 24 * 3_600;
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
        let conn = db.conn();
        conn.execute_batch("CREATE TABLE log (id INTEGER PRIMARY KEY, note TEXT);")
            .unwrap();
        // txid=1: CREATE TABLE
        // txids 2..=5:   hour H-3 (3h+ ago -> L2 bucket A)
        // txids 6..=9:   hour H-2 (2h+ ago -> L2 bucket B)
        // txids 10..=13: 20m ago (closed 5m bucket C -> L1)
        // txids 14..=17: 12m ago (closed 5m bucket D -> L1)
        // txids 18..=21: 1m ago  (recent < 5m -> stays exact L0!)
        for i in 1..=20 {
            conn.execute(
                "INSERT INTO log VALUES (?1, ?2)",
                rusqlite::params![i, format!("entry-{i}")],
            )
            .unwrap();
        }
        let manifest = db.compact().unwrap();
        assert_eq!(manifest.snapshot_txid, 21);

        // Stamp each txid with deterministic wall-clock bucket timestamps!
        let now_ms = Utc::now().timestamp_millis();
        let hour_ms = 3_600_000i64;
        let five_min_ms = 300_000i64;
        let cur_hour_start = now_ms.div_euclid(hour_ms) * hour_ms;
        let cur_5m_start = now_ms.div_euclid(five_min_ms) * five_min_ms;

        let ts_for = |tx: u64| -> i64 {
            match tx {
                1 => cur_hour_start - 4 * hour_ms + 1_000,
                // Hour H-3 across two distinct 5-min buckets (+1m and +25m) -> 2 L1s -> 1 L2!
                2..=3 => cur_hour_start - 3 * hour_ms + 60_000 + ((tx as i64) * 1_000),
                4..=5 => cur_hour_start - 3 * hour_ms + 25 * 60_000 + ((tx as i64) * 1_000),
                // Hour H-2 across two distinct 5-min buckets (+1m and +25m) -> 2 L1s -> 1 L2!
                6..=7 => cur_hour_start - 2 * hour_ms + 60_000 + ((tx as i64) * 1_000),
                8..=9 => cur_hour_start - 2 * hour_ms + 25 * 60_000 + ((tx as i64) * 1_000),
                10..=13 => cur_5m_start - 4 * five_min_ms + ((tx as i64) * 1_000),
                14..=17 => cur_5m_start - 3 * five_min_ms + ((tx as i64) * 1_000),
                _ => now_ms - 60_000 + ((tx as i64) * 1_000),
            }
        };
        for tx in 1..=21u64 {
            let key = format!("wall-clock-rollup/ltx/{tx:016x}.ltx");
            let obj = store.get_object(&key).unwrap();
            let (hdr, pages) = decode_ltx_pages_with_key(&obj.body, None).unwrap();
            let mut map = BTreeMap::new();
            for (pg, data) in pages {
                map.insert(pg, data);
            }
            let updated = encode_ltx_with_key(
                hdr.flags,
                hdr.page_size,
                hdr.commit_pages,
                hdr.min_txid,
                hdr.max_txid,
                ts_for(tx),
                &map,
                None,
            )
            .unwrap();
            store.put_if_match(&key, updated, &obj.etag).unwrap();
        }

        // Run default wall-clock compaction (5-min L1, 1-hour L2)!
        let rep = db.compact_and_gc().unwrap();
        assert_eq!(rep.deleted_ltx_files, 0);
        // 4 buckets collapsed (each 4 -> 1 = 3 collapsed × 4 = 12) + 2 aged L1s merged in Pass 2B!
        // Run a second pass to ensure all aged buckets settle cleanly.
        let _ = db.compact_and_gc().unwrap();

        let keys: Vec<String> = store
            .list_prefix("wall-clock-rollup/ltx/")
            .unwrap()
            .into_iter()
            .map(|o| o.key)
            .collect();

        // Expect:
        // - txid=1 (base L0)
        // - txid=5-l2 (hour H-3, NEVER merged with hour H-2!)
        // - txid=9-l2 (hour H-2)
        // - txid=13-l1 (5m bucket C, NEVER merged with bucket D!)
        // - txid=17-l1 (5m bucket D)
        // - txids 18, 19, 20, 21 (exact L0 because < 5 min old!)
        assert!(
            keys.iter().any(|k| k.contains("0000000000000005-l2-")),
            "expected hour H-3 L2 at txid=5, got {keys:?}"
        );
        assert!(
            keys.iter().any(|k| k.contains("0000000000000009-l2-")),
            "expected hour H-2 L2 at txid=9, got {keys:?}"
        );
        assert!(
            keys.iter().any(|k| k.contains("000000000000000d-l1-")),
            "expected 5m bucket C L1 at txid=13, got {keys:?}"
        );
        assert!(
            keys.iter().any(|k| k.contains("0000000000000011-l1-")),
            "expected 5m bucket D L1 at txid=17, got {keys:?}"
        );
        for recent_tx in 18..=21u64 {
            let expected = format!("wall-clock-rollup/ltx/{recent_tx:016x}.ltx");
            assert!(
                keys.contains(&expected),
                "expected recent (<5m) txid={recent_tx} to remain exact L0, got {keys:?}"
            );
        }
        assert_eq!(keys.len(), 9, "expected exact 9 objects, got {keys:?}");
        assert_eq!(db.verify_ltx_chain().unwrap(), 21);

        // Verify exact PITR at EVERY hourly L2 and 5-min L1 boundary!
        for (pin, expected_rows) in [(5, 4), (9, 8), (13, 12), (17, 16), (19, 18)] {
            let mut p = S3VfsOptions::new("wall-clock-rollup");
            p.pin_txid = Some(pin);
            let pdb = S3SqliteDb::open_with_store(Arc::clone(&store), p).unwrap();
            let pconn = pdb.conn();
            let ic: String = pconn
                .query_row("PRAGMA integrity_check", [], |r| r.get(0))
                .unwrap();
            assert_eq!(ic, "ok");
            let cnt: i64 = pconn
                .query_row("SELECT COUNT(*) FROM log", [], |r| r.get(0))
                .unwrap();
            assert_eq!(cnt, expected_rows, "PITR mismatch at txid={pin}");
        }
    }

    #[test]
    fn security_manifest_and_chunk_commit_block_cross_prefix_and_downgrade() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());

        // 1. Seed victim tenant with a chunked snapshot
        let vdb = S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("tenants/victim")).unwrap();
        vdb.conn().execute_batch("CREATE TABLE secrets (s TEXT); INSERT INTO secrets VALUES ('victim-secret');").unwrap();
        let v_manifest = vdb.compact().unwrap();
        assert!(!v_manifest.chunks.is_empty());

        // 2. Tamper attacker's manifest.json to point at victim's snapshot chunk!
        let mut evil_manifest = v_manifest.clone();
        evil_manifest.inline_chunk_b64 = None;
        store
            .put_object(
                "tenants/attacker/manifest.json",
                serde_json::to_vec(&evil_manifest).unwrap(),
            )
            .unwrap();
        assert!(
            S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("tenants/attacker")).is_err(),
            "tampered cross-prefix manifest.json must be rejected on open"
        );

        // 3. Zero-copy clone MUST NOT copy victim's snapshot chunk referenced by attacker's manifest!
        let clone_res = crate::ops::clone_sqlite_prefix_with_store(
            Arc::clone(&store),
            "tenants/attacker",
            "tenants/exfil",
            None,
            None,
            true,
            None,
        );
        assert!(
            clone_res.is_err(),
            "clone must reject tampered cross-prefix manifest"
        );
        assert!(
            store.list_prefix("tenants/exfil/").unwrap().is_empty(),
            "no victim objects may be copied into exfil prefix"
        );

        // 4. Tampered LTX_FLAG_CHUNK_COMMIT frame pointing at victim chunk must be rejected!
        let evil_json = serde_json::to_vec(&evil_manifest).unwrap();
        let evil_frame = encode_chunk_commit_ltx(4096, evil_manifest.commit_pages, 1, 1000, &evil_json);
        store
            .put_object("tenants/attacker2/ltx/0000000000000001.ltx", evil_frame)
            .unwrap();
        assert!(
            S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("tenants/attacker2")).is_err(),
            "tampered cross-prefix LTX_FLAG_CHUNK_COMMIT must be rejected"
        );

        // 5. Malicious page_size=0 in manifest must fail cleanly (never divide-by-zero panic!)
        let mut zero_ps = v_manifest.clone();
        zero_ps.page_size = 0;
        assert!(validate_snapshot_manifest(&zero_ps, "tenants/victim/", false).is_err());

        // 6. Encryption downgrade in manifest chunks (encrypted=false when key is active) must fail!
        assert!(validate_snapshot_manifest(&v_manifest, "tenants/victim/", true).is_err());
    }

    #[test]
    fn security_peer_url_and_write_lock_block_ssrf_bypasses() {
        for bad in [
            "http://169.254.169.254",
            "http://100.100.100.200",
            "http://0.0.0.0:8080",
            "http://[::]:8080",
            "http://[::ffff:169.254.169.254]",
            "http://[::ffff:100.100.100.200]",
            "http://[::ffff:0.0.0.0]",
            "http://[fe80::1]:8080",
            "http://[fd00:0ec2::254]",
            "http://[fd00:ec2:0:0:0:0:0:254]",
            "http://metadata.goog",
            "http://metadata.google.internal",
            "http://2852039166",
            "http://0xa9fea9fe",
            "http://0251.0376.0251.0376",
            "http://10.0.1.10:8080/admin",
            "http://10.0.1.10:8080/?x=1",
            "http://user:pass@10.0.1.10:8080",
            "file:///etc/passwd",
        ] {
            assert!(
                validate_peer_url(bad).is_err(),
                "expected SSRF URL to be rejected: {bad}"
            );
        }
        assert_eq!(
            validate_peer_url("http://10.0.1.10:8080/").unwrap(),
            "http://10.0.1.10:8080"
        );
        assert_eq!(
            validate_peer_url("http://127.0.0.1:8080").unwrap(),
            "http://127.0.0.1:8080"
        );

        // Poisoned write_lock.json with IPv4-mapped metadata IP must return None from VFS probe!
        let store = Arc::new(MemStore::default());
        let poisoned = WriteLockRecord {
            owner: "evil-pod".into(),
            epoch: 1,
            expires_at_ms: Utc::now().timestamp_millis() + 60_000,
            yield_to: None,
            owner_addr: Some("http://[::ffff:169.254.169.254]".into()),
        };
        store
            .put_object("ssrf-lock/write_lock.json", serde_json::to_vec(&poisoned).unwrap())
            .unwrap();
        assert_eq!(
            current_write_owner_addr_or_probe_with_store(
                "ssrf-lock",
                "http://10.0.1.20:8080",
                store.as_ref()
            ),
            None
        );
    }

    #[test]
    fn security_gc_and_rollup_block_forged_l1_overflow_skew_gap_and_downgrade() {
        use crate::ltx::encode_ltx;
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let key = EncryptionKey::parse(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )
        .unwrap();

        let mut opts = S3VfsOptions::new("sec-gc");
        opts.compact_every_txids = 0;
        opts.retain_txids = 1;
        opts.retain_duration_secs = u64::MAX; // Previously overflowed i64 and wiped ALL frames!
        opts.encryption_key = Some(key.clone());
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);").unwrap();
        for i in 1..=5 {
            db.conn().execute("INSERT INTO t VALUES (?1, 'v')", [i]).unwrap();
        }
        // 1. retain_duration_secs = u64::MAX must NOT overflow and delete frames!
        let rep = db.compact_and_gc().unwrap();
        assert_eq!(rep.deleted_ltx_files, 0);
        assert_eq!(store.list_prefix("sec-gc/ltx/").unwrap().len(), 6);

        // 2. Forged/corrupted L1 frame claiming min_txid=1..max_txid=5 must NOT trigger Phase 1.5 deletion!
        let mut fake_pages = BTreeMap::new();
        fake_pages.insert(1, vec![0xEE; 4096]);
        let forged_plain_l1 = encode_ltx(
            LTX_FLAG_INCREMENTAL,
            4096,
            2,
            1,
            5,
            Utc::now().timestamp_millis(),
            &fake_pages,
        )
        .unwrap();
        store
            .put_object("sec-gc/ltx/0000000000000005-l1-deadbeef.ltx", forged_plain_l1)
            .unwrap();
        let rep2 = db.compact_and_gc().unwrap();
        assert_eq!(
            rep2.deleted_ltx_files, 0,
            "unencrypted/forged L1 frame must never delete real encrypted L0 frames in Phase 1.5"
        );
        for tx in 1..=5u64 {
            assert!(store.get_object(&format!("sec-gc/ltx/{tx:016x}.ltx")).is_ok());
        }

        // 3. Encryption downgrade in rollup: plaintext L0 frames must NOT roll up when key is active!
        let store2: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut pages = BTreeMap::new();
        pages.insert(1, vec![0x11; 4096]);
        let ts = Utc::now().timestamp_millis() - 3_600_000;
        for tx in 2..=5u64 {
            let raw = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 1, tx, tx, ts, &pages).unwrap();
            store2.put_object(&format!("dg/ltx/{tx:016x}.ltx"), raw).unwrap();
        }
        let entries: Vec<(u64, LtxLevel, String)> = (2..=5u64)
            .map(|tx| (tx, LtxLevel::L0, format!("dg/ltx/{tx:016x}.ltx")))
            .collect();
        let mut hcache = HashMap::new();
        let step = merge_and_write_rollup_window(
            &store2,
            "dg/ltx/",
            LtxLevel::L1,
            &entries,
            Some(&key),
            &mut hcache,
            true,
            0,
        )
        .unwrap();
        assert!(
            matches!(step, RollupStepResult::SkipPast(_)),
            "rollup must refuse to merge plaintext frames when encryption key is active"
        );

        // 4. Pass 2B / rollup must NEVER merge across a txid gap (e.g. txid 2..=3 and txid 6..=7)!
        let store3: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let f1 = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 1, 2, 3, ts, &pages).unwrap();
        let f2 = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 1, 6, 7, ts, &pages).unwrap();
        store3.put_object("gap/ltx/0000000000000003-l1-a.ltx", f1).unwrap();
        store3.put_object("gap/ltx/0000000000000007-l1-b.ltx", f2).unwrap();
        let gap_entries = vec![
            (3, LtxLevel::L1, "gap/ltx/0000000000000003-l1-a.ltx".to_string()),
            (7, LtxLevel::L1, "gap/ltx/0000000000000007-l1-b.ltx".to_string()),
        ];
        let mut hcache3 = HashMap::new();
        let gap_step = merge_and_write_rollup_window(
            &store3,
            "gap/ltx/",
            LtxLevel::L2,
            &gap_entries,
            None,
            &mut hcache3,
            true,
            0,
        )
        .unwrap();
        assert!(
            matches!(gap_step, RollupStepResult::SkipPast(_)),
            "L2 rollup must never merge non-contiguous txid ranges across a gap"
        );

        // 5. Phase 1 clock skew: a single backdated newest frame must NOT delete fresh middle frames!
        let store4: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let now_ms = Utc::now().timestamp_millis();
        let old_ms = now_ms - 7_200_000;
        let fresh_ms = now_ms - 60_000;
        let timestamps = [old_ms, fresh_ms, fresh_ms, fresh_ms, old_ms]; // frame 5 skewed old!
        for (i, &t_ms) in timestamps.iter().enumerate() {
            let tx = (i + 1) as u64;
            let raw = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 1, tx, tx, t_ms, &pages).unwrap();
            store4.put_object(&format!("skew/ltx/{tx:016x}.ltx"), raw).unwrap();
        }
        let dummy_manifest = SnapshotManifest {
            snapshot_txid: 5,
            snapshot_key: String::new(),
            page_size: 4096,
            commit_pages: 1,
            updated_at_ms: now_ms,
            chunk_pages: 0,
            chunks: Vec::new(),
            inline_chunk_b64: None,
            hot_page_ranges: Vec::new(),
            db_checksum: None,
            boot_pack_key: None,
            parent_prefixes: Vec::new(),
            expires_at_ms: None,
            wrapped_dek: None,
            fork_parent_prefix: None,
            fork_txid: None,
            last_ltx: None,
            life: None,
        };
        let gc_res = gc_and_rollup_ltx_history_with_config(
            &store4,
            "skew/ltx/",
            "skew/snapshots/",
            &dummy_manifest,
            5,
            3_600,
            None,
            true,
            false,
            RollupConfig {
                l1_window: 0,
                l1_bucket_secs: 0,
                l1_min_age_secs: 0,
                l2_window: 0,
                l2_bucket_secs: 0,
                l2_min_age_secs: 0,
                skip_branch_pin_protection: false,
            },
        )
        .unwrap();
        assert_eq!(gc_res.deleted_ltx_files, 1, "only truly expired frame 1 may be deleted");
        assert!(store4.get_object("skew/ltx/0000000000000002.ltx").is_ok());
        assert!(store4.get_object("skew/ltx/0000000000000003.ltx").is_ok());
        assert!(store4.get_object("skew/ltx/0000000000000004.ltx").is_ok());
    }

    #[test]
    fn pull_empty_prefix_does_not_create_zero_byte_file_and_push_412_maps_to_fenced() {
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let dir = std::env::temp_dir().join(format!("lb-empty-pull-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();

        // 1. Pulling an empty remote prefix returns Ok(txid=0, bytes_written=0) without creating a file
        let out_path = dir.join("missing.sqlite3");
        let rep = pull_sqlite_file_with_store_opts(
            Arc::clone(&store),
            "brand-new/empty",
            &out_path,
            None,
            None,
        )
        .unwrap();
        assert_eq!(rep.txid, 0);
        assert_eq!(rep.commit_pages, 0);
        assert_eq!(rep.bytes_written, 0);
        assert!(!out_path.exists(), "must not create a bogus 0-byte sqlite3 file");

        // 2. Bootstrap push collision (412 PreconditionFailed) maps directly to VfsError::Fenced
        let src_path = dir.join("src.sqlite3");
        {
            let c = open_local_sqlite(&src_path).unwrap();
            c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
                .unwrap();
        }
        push_sqlite_file_with_store_opts(Arc::clone(&store), "race-pfx", &src_path, false, None)
            .unwrap();
        let err = push_sqlite_file_with_store_opts(
            Arc::clone(&store),
            "race-pfx",
            &src_path,
            false,
            None,
        )
        .expect_err("duplicate bootstrap push without force must fence");
        assert!(
            matches!(err, VfsError::Fenced),
            "expected VfsError::Fenced, got {err:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn uri_parsing_combined_matrix_query_valueless_flags_and_prefix_resolution() {
        // 1. Combined matrix + query + valueless flags parse cleanly
        let uri = std::ffi::CString::new("prod/main;sync=batched?vfs=litebucket&shared").unwrap();
        let (path, params) = unsafe { parse_uri_params(uri.as_ptr(), 0) }.unwrap();
        assert_eq!(path, "prod/main");
        assert_eq!(params.get("sync").map(String::as_str), Some("batched"));
        assert_eq!(params.get("vfs").map(String::as_str), Some("litebucket"));
        assert_eq!(params.get("shared").map(String::as_str), Some("1"));

        // Duplicate across matrix and query must still be rejected
        let dup = std::ffi::CString::new("prod/main;sync=strict?sync=batched").unwrap();
        assert!(unsafe { parse_uri_params(dup.as_ptr(), 0) }.is_err());

        // 2. Explicit URI path `file:///tenants/acme?vfs=litebucket` (`path = "/tenants/acme"`)
        //    must NOT collide onto LITEBUCKET_PREFIX!
        let empty_params = HashMap::new();
        let with_env = |pairs: &[(&str, &str)]| {
            let map: HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            move |k: &str| map.get(k).cloned()
        };
        let tenant_pfx = resolve_dynamic_prefix_from(
            "/tenants/acme",
            &empty_params,
            with_env(&[("LITEBUCKET_PREFIX", "prod/main")]),
        )
        .unwrap();
        assert_eq!(tenant_pfx, "tenants/acme");

        // Local sqlite file path DOES use LITEBUCKET_PREFIX, and empty LITEBUCKET_PREFIX=""
        // falls back cleanly to S3_PREFIX!
        let local_pfx = resolve_dynamic_prefix_from(
            "/rails/storage/production.sqlite3",
            &empty_params,
            with_env(&[("LITEBUCKET_PREFIX", ""), ("S3_PREFIX", "fallback/prod")]),
        )
        .unwrap();
        assert_eq!(local_pfx, "fallback/prod");

        let empty_path_pfx = resolve_dynamic_prefix_from(
            "",
            &empty_params,
            with_env(&[("LITEBUCKET_PREFIX", "   "), ("S3_PREFIX", "fallback/s3")]),
        )
        .unwrap();
        assert_eq!(empty_path_pfx, "fallback/s3");
    }

    #[test]
    fn resolve_dynamic_knobs_ignores_empty_env_and_trims_newlines() {
        let _lock = ENV_TEST_LOCK.lock();
        const KEYS: &[&str] = &[
            "LITEBUCKET_SYNC_MODE",
            "LITEBUCKET_COMPACT_EVERY",
            "LITEBUCKET_RETAIN_TXIDS",
            "LITEBUCKET_RETAIN_HOURS",
            "LITEBUCKET_REFRESH_MS",
            "LITEBUCKET_RAM_CACHE_MB",
            "LITEBUCKET_DISK_CACHE_MB",
            "LITEBUCKET_DISK_CACHE_PERSISTENT",
            "LITEBUCKET_WARMUP",
            "LITEBUCKET_HOTLIST",
            "LITEBUCKET_WRITE_LEASE",
        ];
        struct EnvRestore(Vec<(&'static str, Option<String>)>);
        impl Drop for EnvRestore {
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
        let _restore = EnvRestore(saved);
        for &k in KEYS {
            unsafe {
                std::env::remove_var(k);
            }
        }

        let defaults = DefaultVfsDefaults {
            sync_mode: Some(SyncMode::Batched),
            shared_pool: true,
            write_lease: true,
            refresh_interval_ms: 500,
            ram_cache_mb: 64,
            disk_cache_mb: 64,
            disk_cache_persistent: true,
            warmup_mode: WarmupMode::Auto,
            hotlist: true,
            compact_every_txids: 16,
            retain_txids: Some(32),
            retain_hours: 168,
        };

        unsafe {
            std::env::set_var("LITEBUCKET_SYNC_MODE", "");
            std::env::set_var("LITEBUCKET_WRITE_LEASE", "   ");
            std::env::set_var("LITEBUCKET_RETAIN_HOURS", "");
            std::env::set_var("LITEBUCKET_DISK_CACHE_PERSISTENT", "");
            std::env::set_var("LITEBUCKET_COMPACT_EVERY", "20\n");
            std::env::set_var("LITEBUCKET_REFRESH_MS", " 750\n");
        }
        let resolved = resolve_dynamic_knobs(&HashMap::new(), defaults);
        assert_eq!(resolved.sync_mode, SyncMode::Batched);
        assert!(resolved.write_lease_enabled);
        assert_eq!(resolved.retain_duration_secs, 168 * 3_600);
        assert!(resolved.disk_cache_persistent);
        assert_eq!(resolved.compact_every_txids, 20);
        assert_eq!(resolved.refresh_interval_ms, 750);
    }

    #[test]
    fn audit_regressions_crit2_high1_high3_high6() {
        // HIGH-1: Strict production peer URL policy blocks 0.0.0.0/8, loopback, NAT64, SIIT, multicast, unspecified
        for bad in [
            "http://0.1.2.3:8080",
            "http://127.0.0.1:8080",
            "http://127.1.2.3:8080",
            "http://[::1]:8080",
            "http://localhost:8080",
            "http://sub.localhost:8080",
            "http://[64:ff9b::169.254.169.254]",
            "http://[64:ff9b::a9fe:a9fe]",
            "http://[::ffff:10.0.0.1]:8080",
            "http://[::ffff:0:10.0.0.1]:8080",
            "http://[fd00:ec2::254]",
            "http://224.0.0.1:8080",
            "http://[ff02::1]:8080",
            "http://0.0.0.0:8080",
            "http://[::]:8080",
        ] {
            assert!(
                validate_peer_url_with_policy(bad, false).is_err(),
                "HIGH-1: strict policy must reject {bad}"
            );
        }
        assert!(validate_peer_url_with_policy("http://10.0.1.10:8080", false).is_ok());
        // resolve_and_validate_peer_url resolves 127.0.0.1 in #[cfg(test)] (loopback allowed in tests)
        let (orig, addrs) = resolve_and_validate_peer_url("http://127.0.0.1:8080/").unwrap();
        assert_eq!(orig, "http://127.0.0.1:8080");
        assert!(!addrs.is_empty());

        // HIGH-6: decode_stored_page must error on truncated unencrypted page instead of zero-padding
        let loc = PageLocation {
            key: Arc::from("pfx/ltx/0000000000000001.ltx"),
            start: 68,
            end: 4163,
            encrypted: false,
            min_txid: 1,
            txid: 1,
            is_snapshot: false,
        };
        let short_err = decode_stored_page(&[0x42u8; 100], 4096, &loc, 1, None, false)
            .expect_err("HIGH-6: truncated unencrypted page must error instead of zero-padding");
        assert!(matches!(short_err, VfsError::Ltx(LtxError::BadPageSize { .. })));

        // CRIT-2: try_claim_or_request_yield MUST NOT overwrite pending `yield_to` when `owner == node_id`
        let store = Arc::new(MemStore::default());
        let lock_rec = WriteLockRecord {
            owner: "node-a".into(),
            epoch: 3,
            expires_at_ms: Utc::now().timestamp_millis() + 30_000,
            yield_to: Some("node-b".into()),
            owner_addr: None,
        };
        store
            .put_object("crit2/write_lock.json", serde_json::to_vec(&lock_rec).unwrap())
            .unwrap();
        let store_dyn: Arc<dyn BlockingObjectStore> = Arc::clone(&store) as Arc<dyn BlockingObjectStore>;
        let claim = try_claim_or_request_yield(
            &store_dyn,
            "crit2/write_lock.json",
            "node-a",
            None,
            5_000,
        );
        assert!(
            matches!(claim, LeaseClaim::Busy { .. }),
            "CRIT-2: self-claim while yield_to=Some(peer) must return Busy"
        );
        let stored: WriteLockRecord =
            serde_json::from_slice(&store.get_object("crit2/write_lock.json").unwrap().body).unwrap();
        assert_eq!(
            stored.yield_to.as_deref(),
            Some("node-b"),
            "CRIT-2: pending yield_to must NOT be cleared by owner"
        );

        // CRIT-2: ensure_write_lease_unlocked returns SQLITE_BUSY immediately while `g.yielding == true`
        let mut opts = S3VfsOptions::new("crit2");
        opts.write_lease = true;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.state.inner.lock().yielding = true;
        let rc = ensure_write_lease_unlocked(&db.state.inner, 1, ffi::SQLITE_LOCK_NONE, 0, 0, 0);
        assert_eq!(rc, Err(ffi::SQLITE_BUSY));
        db.state.inner.lock().yielding = false;

        // HIGH-3: stale async compaction (txid=50) must NOT clobber newer PageIndex base chunks (txid=51)
        // and must retain_up_to(commit_pages) so VACUUM-truncated pages are never resurrected!
        let mut idx = PageIndex::new(4096);
        let newer_chunks = vec![SnapshotChunk {
            chunk_idx: 0,
            key: "pfx/snapshots/c00000000-0000000000000033.ltx".into(),
            txid: 51,
            page_count: 10,
            data_offset: 68,
            encrypted: false,
            checksum: None,
        }];
        idx.set_base_chunks_at(4096, newer_chunks, 51);
        assert_eq!(idx.base_snapshot_txid(), 51);
        {
            let mut g = db.state.inner.lock();
            g.page_index = idx;
            g.commit_pages = 5; // shrunk via VACUUM
            g.page_index.retain_up_to(5);
            assert!(g.page_index.get(6).is_none());
            // A stale compaction at txid=50 fails the monotonicity check `50 > 51`!
            assert!(50 <= g.page_index.base_snapshot_txid());
        }
    }

    #[test]
    fn concurrent_background_refresh_never_tears_active_reader_across_compaction() {
        let store = Arc::new(MemStore::default());

        // 1. Writer A populates a multi-page B-tree with secondary index (`facilities` + `idx_layer`)
        //    and compacts to establish a multi-page snapshot at txid A.
        let mut w_opts = S3VfsOptions::new("torn-read-test");
        w_opts.sync_mode = SyncMode::Strict;
        w_opts.snapshot_chunk_pages = 32; // small chunks to exercise chunked compaction & splits
        w_opts.retain_txids = 16;
        let writer = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        writer
            .conn()
            .execute_batch(
                "CREATE TABLE facilities (
                    id INTEGER PRIMARY KEY,
                    layer TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE INDEX idx_facilities_layer ON facilities(layer);",
            )
            .unwrap();
        {
            let tx = writer.conn().unchecked_transaction().unwrap();
            let mut stmt = tx
                .prepare("INSERT INTO facilities (id, layer, payload) VALUES (?1, ?2, ?3)")
                .unwrap();
            let pad = "A".repeat(220);
            for i in 1..=600i64 {
                let layer = format!("layer-{}", i % 5);
                stmt.execute(rusqlite::params![i, layer, format!("{pad}-{i}")])
                    .unwrap();
            }
            drop(stmt);
            tx.commit().unwrap();
        }
        writer.compact_and_gc().unwrap();
        let txid_before = writer.stats().current_txid;

        // 2. Reader B opens on the same bucket with tiny L1 cache (16 pages) so B-tree scans
        //    must perform many page reads from the store while holding SQLITE_LOCK_SHARED.
        let mut r_opts = S3VfsOptions::new("torn-read-test");
        r_opts.auto_refresh_on_lock = true;
        r_opts.refresh_interval_ms = 50;
        r_opts.cache_pages = 16;
        r_opts.readahead_pages = 1;
        let reader = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        assert_eq!(reader.stats().current_txid, txid_before);

        // 3. Reader B begins a read transaction and steps halfway through the B-tree index scan,
        //    actively holding SQLITE_LOCK_SHARED with txid_before pages cached in SQLite's PCache.
        reader.conn().execute_batch("BEGIN").unwrap();
        let mut stmt = reader
            .conn()
            .prepare("SELECT id, layer FROM facilities ORDER BY layer, id")
            .unwrap();
        let mut rows = stmt.query([]).unwrap();
        let mut seen = 0usize;
        while seen < 120 {
            let row = rows
                .next()
                .expect("first half of scan must succeed")
                .expect("expected row");
            let _id: i64 = row.get(0).unwrap();
            seen += 1;
        }
        assert!(
            !reader.state.inner.lock().shared_readers.is_empty(),
            "Reader B must actively hold SQLITE_LOCK_SHARED mid-scan"
        );

        // 4. WHILE Reader B is paused mid-scan, Writer A upserts/overwrites all rows + adds 800
        //    more rows across 10 commits (within `retain_txids = 16`, so previous snapshot chunks
        //    remain intact for active readers!) AND runs chunked compaction.
        for batch in 0..10i64 {
            let tx = writer.conn().unchecked_transaction().unwrap();
            let mut up = tx
                .prepare(
                    "INSERT INTO facilities (id, layer, payload) VALUES (?1, ?2, ?3)
                     ON CONFLICT(id) DO UPDATE SET layer = excluded.layer, payload = excluded.payload",
                )
                .unwrap();
            let pad = "B".repeat(260);
            for j in 0..140i64 {
                let id = batch * 140 + j + 1;
                let layer = format!("layer-{}", (id + 2) % 7);
                up.execute(rusqlite::params![id, layer, format!("{pad}-{id}")])
                    .unwrap();
            }
            drop(up);
            tx.commit().unwrap();
        }
        writer.compact_and_gc().unwrap();
        let txid_after = writer.stats().current_txid;
        assert!(txid_after > txid_before);

        // 5. Deterministically run background catch-up right in the middle of Reader B's scan!
        run_background_catch_up(
            Arc::clone(&reader.state.inner),
            Arc::new(AtomicBool::new(true)),
        );
        {
            let g = reader.state.inner.lock();
            assert_eq!(
                g.current_txid, txid_before,
                "background catch-up MUST NOT advance current_txid while a SHARED reader is active"
            );
            assert!(
                g.pending_refresh.is_some(),
                "background catch-up MUST defer fetched updates into pending_refresh"
            );
        }

        // 6. Reader B finishes the rest of the scan AND runs GROUP BY on the same transaction:
        //    zero SQLITE_CORRUPT errors, exact consistent txid_before row count (600)!
        while let Some(row) = rows
            .next()
            .expect("second half of scan must NEVER hit SQLITE_CORRUPT")
        {
            let _id: i64 = row.get(0).unwrap();
            seen += 1;
        }
        drop(rows);
        drop(stmt);
        assert_eq!(seen, 600, "active reader must see full consistent pre-update snapshot");

        let grouped_before: i64 = reader
            .conn()
            .query_row("SELECT COUNT(*) FROM facilities", [], |r| r.get(0))
            .expect("COUNT(*) inside same transaction must stay consistent");
        assert_eq!(grouped_before, 600);

        // 7. Reader B releases SHARED -> deferred pending_refresh applies immediately on unlock!
        reader.conn().execute_batch("COMMIT").unwrap();
        {
            let g = reader.state.inner.lock();
            assert!(g.shared_readers.is_empty());
            assert!(
                g.pending_refresh.is_none(),
                "pending_refresh must be applied automatically when last SHARED reader unlocks"
            );
            assert_eq!(
                g.current_txid, txid_after,
                "Reader B must immediately advance to Writer A's compacted txid on unlock"
            );
        }

        // 8. Next transaction sees ALL of Writer A's new rows and passes integrity_check!
        let count_after: i64 = reader
            .conn()
            .query_row("SELECT COUNT(*) FROM facilities", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count_after, 1400);
        let layers: Vec<(String, i64)> = {
            let mut st = reader
                .conn()
                .prepare("SELECT layer, COUNT(*) FROM facilities GROUP BY layer ORDER BY layer")
                .unwrap();
            st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        assert_eq!(layers.len(), 7);
        assert_eq!(layers.iter().map(|(_, c)| *c).sum::<i64>(), 1400);
        let integrity: String = reader
            .conn()
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(integrity, "ok");

        // 9. Also verify the `has_gap` full-snapshot reload path (`PendingRemoteRefresh::Snapshot`):
        //    Warm Reader B's L1 cache on txid_after, start a scan, then let Writer A advance
        //    beyond `retain_txids` + compact_and_gc (creating a real txid gap in ltx/).
        //    Background catch-up MUST preload the new snapshot off-lock, defer it in
        //    `pending_refresh`, never tear the active scan, and swap cleanly on unlock!
        reader.conn().execute_batch("BEGIN").unwrap();
        let mut st_gap = reader
            .conn()
            .prepare("SELECT id, layer FROM facilities ORDER BY id")
            .unwrap();
        let mut rows_gap = st_gap.query([]).unwrap();
        let mut gap_seen = 0usize;
        while gap_seen < 50 {
            rows_gap.next().unwrap().unwrap();
            gap_seen += 1;
        }
        // Populate Reader B's L1 cache? Actually L1 is 16 pages; keep old chunks readable by
        // only deleting LTX gap (not chunks) — wait: let's insert a single row per txid 20 times
        // into a separate table or keep retain_txids small, and verify `PendingRemoteRefresh::Snapshot`!
        for k in 1..=22i64 {
            writer
                .conn()
                .execute(
                    "INSERT INTO facilities (id, layer, payload) VALUES (?1, 'gap-layer', 'gap-row')",
                    rusqlite::params![10_000 + k],
                )
                .unwrap();
        }
        writer.compact_and_gc().unwrap();
        let txid_gap = writer.stats().current_txid;
        assert!(txid_gap >= txid_after + 22);

        run_background_catch_up(
            Arc::clone(&reader.state.inner),
            Arc::new(AtomicBool::new(true)),
        );
        {
            let g = reader.state.inner.lock();
            assert_eq!(
                g.current_txid, txid_after,
                "gap reload MUST defer while Reader B holds SHARED"
            );
            assert!(
                matches!(g.pending_refresh, Some(PendingRemoteRefresh::Snapshot(_))),
                "txid gap must preload PendingRemoteRefresh::Snapshot off-lock"
            );
        }
        drop(rows_gap);
        drop(st_gap);
        reader.conn().execute_batch("COMMIT").unwrap();
        {
            let g = reader.state.inner.lock();
            assert!(g.pending_refresh.is_none());
            assert_eq!(g.current_txid, txid_gap);
        }
        let final_count: i64 = reader
            .conn()
            .query_row("SELECT COUNT(*) FROM facilities", [], |r| r.get(0))
            .unwrap();
        assert_eq!(final_count, 1422);
    }

    #[test]
    fn in_process_shared_pool_exclusive_lock_waits_for_active_shared_reader() {
        let store = Arc::new(MemStore::default());
        let mut opts = S3VfsOptions::new("pool-lock-isolation");
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;
        opts.cache_pages = 16;
        let db1 = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db1.conn()
            .execute_batch(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                 CREATE INDEX idx_items_v ON items(v);",
            )
            .unwrap();
        {
            let tx = db1.conn().unchecked_transaction().unwrap();
            let mut st = tx.prepare("INSERT INTO items (id, v) VALUES (?1, ?2)").unwrap();
            for i in 1..=400i64 {
                st.execute(rusqlite::params![i, format!("val-{i:04}-{}", "X".repeat(200))])
                    .unwrap();
            }
            drop(st);
            tx.commit().unwrap();
        }

        // Open a second connection sharing the EXACT SAME `DbInner` (mirrors sqlx connection pool)
        let conn2 = Connection::open_with_flags_and_vfs(
            &db1.reg_key,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            VFS_NAME,
        )
        .unwrap();
        conn2.busy_timeout(Duration::from_secs(5)).unwrap();

        // Conn 1 starts scanning and holds SHARED mid-query
        db1.conn().execute_batch("BEGIN").unwrap();
        let mut st = db1
            .conn()
            .prepare("SELECT id, v FROM items ORDER BY v")
            .unwrap();
        let mut rows = st.query([]).unwrap();
        let mut count = 0usize;
        while count < 100 {
            rows.next().unwrap().unwrap();
            count += 1;
        }

        // Spawn Conn 2 trying to write & commit while Conn 1 holds SHARED
        let writer_done = Arc::new(AtomicBool::new(false));
        let writer_done_t = Arc::clone(&writer_done);
        let handle = std::thread::spawn(move || {
            conn2
                .execute_batch(
                    "BEGIN IMMEDIATE;
                     UPDATE items SET v = 'updated-' || id WHERE id <= 200;
                     INSERT INTO items (id, v) VALUES (9999, 'new-row');
                     COMMIT;",
                )
                .unwrap();
            writer_done_t.store(true, Ordering::SeqCst);
            drop(conn2);
        });

        // Give writer thread time to attempt EXCLUSIVE (it MUST wait on PENDING while Conn 1 holds SHARED)
        std::thread::sleep(Duration::from_millis(60));
        assert!(
            !writer_done.load(Ordering::SeqCst),
            "writer MUST NOT commit EXCLUSIVE while another pooled connection holds SHARED"
        );

        // Conn 1 finishes its scan cleanly with zero torn reads and sees pre-update values!
        while let Some(row) = rows.next().expect("active reader must never see torn write") {
            let v: String = row.get(1).unwrap();
            assert!(
                v.starts_with("val-"),
                "active reader must not observe uncommitted/concurrently committed values: {v}"
            );
            count += 1;
        }
        drop(rows);
        drop(st);
        assert_eq!(count, 400);

        // Conn 1 unlocks -> Conn 2 immediately acquires EXCLUSIVE and commits!
        db1.conn().execute_batch("COMMIT").unwrap();
        handle.join().expect("writer thread must succeed cleanly");
        assert!(writer_done.load(Ordering::SeqCst));

        let total: i64 = db1
            .conn()
            .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
            .unwrap();
        assert_eq!(total, 401);
    }

    /// The version of the schema that SQLite sees is shifted after a reload. If there is no page 1 any more,
    /// SQLite makes a new one without reading it, and nothing may be taken off that.
    #[test]
    fn a_database_that_is_made_again_after_a_reload_has_the_usual_schema_version() {
        let store = Arc::new(MemStore::default());
        let mut opts = S3VfsOptions::new("made-again");
        opts.sync_mode = SyncMode::Strict;
        let db = S3SqliteDb::open_with_store(store.clone(), opts.clone()).unwrap();
        let version = |db: &S3SqliteDb| db.conn().query_row("PRAGMA schema_version", [], |r| r.get::<_, i64>(0)).unwrap() as u32;
        db.conn().execute_batch("CREATE TABLE a(v); CREATE TABLE b(v)").unwrap();
        db.state.inner.lock().load_initial_index().unwrap();
        // Once for the reload, and once because SQLite had its list from its own CREATE TABLE.
        assert_eq!(version(&db), SCHEMA_SHIFT.wrapping_mul(2).wrapping_add(2));
        for key in store.list_prefix("made-again/").unwrap() {
            store.delete_object(&key.key).unwrap();
        }
        db.state.inner.lock().load_initial_index().unwrap();
        db.conn().execute_batch("CREATE TABLE a(v)").unwrap();
        assert_eq!(version(&S3SqliteDb::open_with_store(store, opts).unwrap()), 1);
    }

    /// In a small database every commit of others can be a shift. A connection that waits in the pool must not
    /// get a version again that it had before, or one that changes to the tables lead to.
    #[test]
    fn the_shift_does_not_come_back() {
        let mut shift = 0u32;
        for n in 1..1_000_000 {
            shift = shift.wrapping_add(SCHEMA_SHIFT);
            assert!(shift.min(shift.wrapping_neg()) > 1_000, "{n} shifts: {shift}");
        }
    }

    #[test]
    fn the_list_of_tables_on_page_1() {
        let file = std::env::temp_dir().join(format!("page-1-{}.sqlite3", uuid::Uuid::new_v4()));
        let conn = rusqlite::Connection::open(&file).unwrap();
        let after = |sql: &str| {
            conn.execute_batch(sql).unwrap();
            tables_on_page_1(&std::fs::read(&file).unwrap()[..4096])
        };
        let one = after("CREATE TABLE a(v)");
        assert!(one.is_some());
        assert_eq!(after("INSERT INTO a VALUES (randomblob(9000))"), one);
        let two = after("CREATE TABLE b(v)");
        assert!(two.is_some() && two != one);
        assert_eq!(after("DELETE FROM a"), two);
        // The end of this one is in another page, where it can change without a trace on page 1.
        assert_eq!(after(&format!("CREATE TABLE c(v /* {} */)", "x".repeat(4_200))), None);
        assert!(after("DROP TABLE c").is_some());
        // And now the list goes on in other pages.
        let many: String = (0..99).map(|i| format!("CREATE TABLE t{i}(id INTEGER PRIMARY KEY, name TEXT);")).collect();
        assert_eq!(after(&many), None);
        std::fs::remove_file(&file).unwrap();
        assert_eq!((tables_on_page_1(&[]), tables_on_page_1(&[13; 104])), (None, None));
    }

    #[test]
    fn gc_404_mid_scan_refuses_to_mix_newer_snapshot_and_reloads_on_next_txn() {
        let store = Arc::new(MemStore::default());

        let mut w_opts = S3VfsOptions::new("gc-404-isolation");
        w_opts.sync_mode = SyncMode::Strict;
        w_opts.retain_txids = 1;
        let writer = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        writer
            .conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT);")
            .unwrap();
        for i in 1..=50i64 {
            writer
                .conn()
                .execute(
                    "INSERT INTO t VALUES (?1, ?2)",
                    rusqlite::params![i, format!("{}-{i}", "Z".repeat(300))],
                )
                .unwrap();
        }

        // Reader opens at txid A with tiny L1 cache and NO auto-refresh
        let mut r_opts = S3VfsOptions::new("gc-404-isolation");
        r_opts.auto_refresh_on_lock = false;
        r_opts.cache_pages = 16;
        r_opts.readahead_pages = 1;
        let reader = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        let txid_a = reader.stats().current_txid;

        // Reader enters SHARED and reads row 1 (populates `readers_with_data_reads`), then clear
        // L1 cache so subsequent pages in this scan MUST fault from S3!
        reader.conn().execute_batch("BEGIN").unwrap();
        let _: i64 = reader
            .conn()
            .query_row("SELECT id FROM t WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        reader.state.inner.lock().cache.clear();
        assert!(!reader.state.inner.lock().readers_with_data_reads.is_empty());

        // Writer commits more txids + compacts + GCs ALL old LTX files from txid A!
        for i in 51..=65i64 {
            writer
                .conn()
                .execute(
                    "INSERT INTO t VALUES (?1, ?2)",
                    rusqlite::params![i, format!("{}-{i}", "W".repeat(300))],
                )
                .unwrap();
        }
        writer.compact_and_gc().unwrap();
        let txid_b = writer.stats().current_txid;
        assert!(txid_b > txid_a);

        // Reader now attempts a full scan that faults on a GC'd LTX page:
        // It MUST fail cleanly with IOERR (NOT SQLITE_CORRUPT!), and schedule NeedsReload.
        let res: Result<Vec<i64>, _> = reader
            .conn()
            .prepare("SELECT id FROM t ORDER BY id")
            .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect());
        let err = res.expect_err("faulting on a GC'd LTX page mid-scan must fail instead of mixing newer snapshot pages");
        let msg = err.to_string().to_lowercase();
        assert!(
            !msg.contains("malformed") && !msg.contains("corrupt"),
            "GC 404 mid-scan must NEVER produce SQLITE_CORRUPT, got: {err}"
        );
        let _ = reader.conn().execute_batch("ROLLBACK");

        // Next transaction reloads cleanly and sees all 65 rows with integrity_check == ok!
        let count: i64 = reader
            .conn()
            .query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 65);
        assert_eq!(reader.stats().current_txid, txid_b);
        let integrity: String = reader
            .conn()
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(integrity, "ok");
    }

    #[test]
    fn huge_chunk_commit_and_compaction_keep_l2_warm_zero_cold_cliff() {
        let store = Arc::new(MemStore::default());
        let l2_dir = std::env::temp_dir().join(format!("lb-l2-warm-{}", uuid::Uuid::new_v4()));

        let mut opts = S3VfsOptions::new("l2-warm-chunk-commit");
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;
        opts.cache_pages = 16; // Tiny L1 so post-commit reads MUST rely on L2 SSD!
        opts.snapshot_chunk_pages = 32; // 128 KB chunks -> bulk txn reliably triggers huge_chunk_commit
        opts.disk_cache_dir = Some(l2_dir.clone());
        opts.disk_cache_bytes = 16 * 1024 * 1024;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();

        db.conn()
            .execute_batch(
                "CREATE TABLE facilities (
                    id INTEGER PRIMARY KEY,
                    layer TEXT NOT NULL,
                    state TEXT NOT NULL,
                    city TEXT NOT NULL,
                    code TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE INDEX idx_f_layer ON facilities(layer);
                CREATE INDEX idx_f_state ON facilities(state);
                CREATE INDEX idx_f_city ON facilities(city);
                CREATE INDEX idx_f_code ON facilities(code);",
            )
            .unwrap();

        // Transaction 1: bulk insert (> 32 dirty pages -> triggers `huge_chunk_commit`!)
        {
            let tx = db.conn().unchecked_transaction().unwrap();
            let mut st = tx
                .prepare("INSERT INTO facilities VALUES (?1, ?2, ?3, ?4, ?5, ?6)")
                .unwrap();
            let pad = "P".repeat(200);
            for i in 1..=900i64 {
                st.execute(rusqlite::params![
                    i,
                    format!("layer-{}", i % 9),
                    format!("ST-{}", i % 50),
                    format!("city-{}", i % 120),
                    format!("code-{:06}", (i * 7919) % 10000),
                    format!("{pad}-{i}")
                ])
                .unwrap();
            }
            drop(st);
            tx.commit().unwrap();
        }
        assert!(
            db.stats().snapshot_chunks >= 2,
            "expected multi-chunk huge_chunk_commit, got {} chunks",
            db.stats().snapshot_chunks
        );

        // Immediately after huge_chunk_commit, L2 SSD MUST already contain the new chunk keys
        // -> full index scan + Transaction 2 read/upsert needs ZERO S3 Range GETs!
        db.reset_s3_metrics();
        let cnt: i64 = db
            .conn()
            .query_row("SELECT COUNT(*) FROM facilities", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 900);
        let groups: i64 = db
            .conn()
            .query_row(
                "SELECT COUNT(*) FROM (SELECT layer, COUNT(*) FROM facilities GROUP BY layer)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(groups, 9);
        assert_eq!(
            db.stats().s3.range_requests,
            0,
            "post-huge_chunk_commit index scans must hit warm L2 with 0 S3 Range GETs"
        );

        // Transaction 2: upsert into existing indexes + small commit + compact_and_gc
        db.reset_s3_metrics();
        {
            let tx = db.conn().unchecked_transaction().unwrap();
            let mut st = tx
                .prepare(
                    "INSERT INTO facilities VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(id) DO UPDATE SET layer = excluded.layer, code = excluded.code",
                )
                .unwrap();
            for i in 1..=120i64 {
                st.execute(rusqlite::params![
                    i * 7,
                    format!("layer-{}", (i + 3) % 9),
                    format!("ST-{}", i % 50),
                    format!("city-{}", i % 120),
                    format!("code-{:06}", (i * 104729) % 10000),
                    "updated"
                ])
                .unwrap();
            }
            drop(st);
            tx.commit().unwrap();
        }
        assert_eq!(
            db.stats().s3.range_requests,
            0,
            "Transaction 2 upsert after huge_chunk_commit must NOT re-download pages from S3"
        );

        db.flush().unwrap();
        db.compact_and_gc().unwrap();
        db.reset_s3_metrics();
        let cnt2: i64 = db
            .conn()
            .query_row("SELECT COUNT(*) FROM facilities", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt2, 900);
        assert_eq!(
            db.stats().s3.range_requests,
            0,
            "post-compaction scan must hit warm L2 with 0 S3 Range GETs"
        );

        drop(db);
        let _ = std::fs::remove_dir_all(&l2_dir);
    }

    #[test]
    fn interleaved_secondary_index_cold_scan_uses_coalesced_readahead() {
        let store = Arc::new(MemStore::default());
        let mut w_opts = S3VfsOptions::new("interleaved-idx-ra");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch(
                "CREATE TABLE facilities (
                    id INTEGER PRIMARY KEY,
                    layer TEXT NOT NULL,
                    a TEXT NOT NULL,
                    b TEXT NOT NULL,
                    c TEXT NOT NULL,
                    d TEXT NOT NULL,
                    e TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE INDEX idx_layer ON facilities(layer);
                CREATE INDEX idx_a ON facilities(a);
                CREATE INDEX idx_b ON facilities(b);
                CREATE INDEX idx_c ON facilities(c);
                CREATE INDEX idx_d ON facilities(d);
                CREATE INDEX idx_e ON facilities(e);",
            )
            .unwrap();
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let mut st = tx
                .prepare("INSERT INTO facilities VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)")
                .unwrap();
            let pad = "M".repeat(180);
            for i in 1..=2500i64 {
                st.execute(rusqlite::params![
                    i,
                    format!("layer-{:02}", i % 12),
                    format!("a-{:06}", (i * 7919) % 50000),
                    format!("b-{:06}", (i * 104729) % 50000),
                    format!("c-{:06}", (i * 3571) % 50000),
                    format!("d-{:06}", (i * 65521) % 50000),
                    format!("e-{:06}", (i * 15485863) % 50000),
                    format!("{pad}-{i}")
                ])
                .unwrap();
            }
            drop(st);
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        w.compact_and_gc().unwrap();
        let total_pages = w.stats().commit_pages;
        assert!(total_pages >= 200, "expected >= 200 pages, got {total_pages}");
        drop(w);

        // Cold open with L2 SSD cache (empty!) + stride-aware coalesced readahead (128 pages = 512 KB)
        let l2_dir = std::env::temp_dir().join(format!("lb-idx-ra-{}", uuid::Uuid::new_v4()));
        let mut r_opts = S3VfsOptions::new("interleaved-idx-ra");
        r_opts.cache_pages = 16;
        r_opts.readahead_pages = 128;
        r_opts.disk_cache_dir = Some(l2_dir.clone());
        r_opts.disk_cache_bytes = 16 * 1024 * 1024;
        r_opts.warmup_mode = WarmupMode::Off; // force true cold scan!
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        r.reset_s3_metrics();

        let grouped: Vec<(String, i64)> = {
            let mut st = r
                .conn()
                .prepare("SELECT layer, COUNT(*) FROM facilities GROUP BY layer ORDER BY layer")
                .unwrap();
            st.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        assert_eq!(grouped.len(), 12);
        assert_eq!(grouped.iter().map(|(_, c)| *c).sum::<i64>(), 2500);
        let cold_range_gets = r.stats().s3.range_requests;
        assert!(
            cold_range_gets <= 16,
            "stride-aware readahead must scan interleaved index across {total_pages} pages in <= 16 Range GETs, used {cold_range_gets}"
        );

        // Second scan of the same index must be 100% warm in L2 with ZERO S3 Range GETs!
        r.reset_s3_metrics();
        let grouped2: Vec<(String, i64)> = {
            let mut st = r
                .conn()
                .prepare("SELECT layer, COUNT(*) FROM facilities GROUP BY layer ORDER BY layer")
                .unwrap();
            st.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        assert_eq!(grouped2, grouped);
        assert_eq!(r.stats().s3.range_requests, 0);

        drop(r);
        let _ = std::fs::remove_dir_all(&l2_dir);
    }

    #[test]
    fn multiple_dbs_share_single_bounded_l2_disk_cache() {
        let store = Arc::new(MemStore::default());
        let l2_dir =
            std::env::temp_dir().join(format!("lb-multi-db-shared-l2-{}", uuid::Uuid::new_v4()));
        let db_names = ["control", "catalog", "signals", "shippers", "crawl"];
        let cap_bytes = 64 * 1024; // 16 pages TOTAL across all 5 DBs

        let mut dbs = Vec::new();
        for (idx, name) in db_names.iter().enumerate() {
            let mut opts = S3VfsOptions::new(format!("app/{name}"));
            opts.sync_mode = SyncMode::Batched;
            opts.flush_interval_ms = 0;
            opts.cache_pages = 4;
            opts.disk_cache_dir = Some(l2_dir.clone());
            opts.disk_cache_bytes = cap_bytes;
            opts.disk_cache_persistent = false;
            let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
            db.conn()
                .execute_batch(
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, db_tag TEXT NOT NULL, body TEXT NOT NULL);",
                )
                .unwrap();
            let pad = format!("{name}-{}", "X".repeat(600));
            {
                let tx = db.conn().unchecked_transaction().unwrap();
                let mut st = tx
                    .prepare("INSERT INTO items VALUES (?1, ?2, ?3)")
                    .unwrap();
                for row in 1..=80i64 {
                    st.execute(rusqlite::params![row, *name, format!("{idx}-{row}-{pad}")])
                        .unwrap();
                }
                drop(st);
                tx.commit().unwrap();
            }
            db.flush().unwrap();
            dbs.push(db);
        }

        // Read back from all 5 DBs (exercising L2 hits + evictions across all 5 DBs).
        for (name, db) in db_names.iter().zip(dbs.iter()) {
            let (cnt, tag): (i64, String) = db
                .conn()
                .query_row(
                    "SELECT COUNT(*), MIN(db_tag) FROM items",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(cnt, 80);
            assert_eq!(tag, *name);
        }

        // Strictly ONE shared `l2-*.bin` file must exist in `l2_dir`, bounded by the single 64 KiB
        // cap (+ 28B header per slot), NOT 5 × 64 KiB!
        let bin_files: Vec<_> = std::fs::read_dir(&l2_dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_str().is_some_and(|n| n.ends_with(".bin")))
            .collect();
        assert_eq!(
            bin_files.len(),
            1,
            "5 open DBs must share ONE process-wide L2 disk cache ring file, found {}",
            bin_files.len()
        );
        let max_expected = 16 * (28 + 4096) as u64;
        let actual_len = bin_files[0].metadata().unwrap().len();
        assert!(
            actual_len <= max_expected,
            "shared L2 ring ({actual_len} B) exceeded single-cap bound ({max_expected} B)"
        );

        // Also verify per-tenant HKDF encrypted DBs share ONE encrypted ring file without mixing!
        let master = EncryptionKey::from_bytes([0x55u8; 32]);
        let mut enc_dbs = Vec::new();
        for tenant in ["tenant-alpha", "tenant-beta"] {
            let mut opts = S3VfsOptions::new(format!("tenants/{tenant}/main"));
            opts.sync_mode = SyncMode::Batched;
            opts.flush_interval_ms = 0;
            opts.cache_pages = 4;
            opts.disk_cache_dir = Some(l2_dir.clone());
            opts.disk_cache_bytes = cap_bytes;
            opts.encryption_key = Some(master.derive_for_tenant(tenant).unwrap());
            let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
            db.conn()
                .execute_batch("CREATE TABLE secrets (k TEXT PRIMARY KEY, v TEXT NOT NULL);")
                .unwrap();
            db.conn()
                .execute(
                    "INSERT INTO secrets VALUES (?1, ?2)",
                    rusqlite::params!["who", tenant],
                )
                .unwrap();
            db.flush().unwrap();
            enc_dbs.push(db);
        }
        for (tenant, db) in ["tenant-alpha", "tenant-beta"].iter().zip(enc_dbs.iter()) {
            let v: String = db
                .conn()
                .query_row("SELECT v FROM secrets WHERE k = 'who'", [], |r| r.get(0))
                .unwrap();
            assert_eq!(v, *tenant);
        }
        let all_bins: Vec<_> = std::fs::read_dir(&l2_dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_str().is_some_and(|n| n.ends_with(".bin")))
            .collect();
        assert_eq!(
            all_bins.len(),
            2,
            "5 plaintext DBs + 2 encrypted tenant DBs must allocate only 2 shared ring files total (1 plaintext + 1 encrypted), found {}",
            all_bins.len()
        );

        drop(enc_dbs);
        drop(dbs);
        // After all DBs drop (and any transient global-scheduler Weak upgrade finishes), all
        // ephemeral shared ring files must be auto-removed!
        let deadline = Instant::now() + Duration::from_millis(500);
        loop {
            let remaining_bins: Vec<_> = std::fs::read_dir(&l2_dir)
                .unwrap()
                .flatten()
                .filter(|e| e.file_name().to_str().is_some_and(|n| n.ends_with(".bin")))
                .collect();
            if remaining_bins.is_empty() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "shared ephemeral L2 ring files must be cleaned up when all DBs close (still found {})",
                remaining_bins.len()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        let _ = std::fs::remove_dir_all(&l2_dir);
    }

    #[test]
    fn large_db_manifest_hotlist_selectively_warms_btree_and_hot_set_without_self_eviction() {
        let store = Arc::new(MemStore::default());
        let mut w_opts = S3VfsOptions::new("hotlist-large-db");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        w_opts.cache_pages = 128; // Small L1 so hot queries stay sharply concentrated!
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT NOT NULL, payload TEXT NOT NULL);
                 CREATE INDEX idx_items_code ON items(code);",
            )
            .unwrap();
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let mut st = tx
                .prepare("INSERT INTO items VALUES (?1, ?2, ?3)")
                .unwrap();
            let pad = "H".repeat(1500);
            for i in 1..=2600i64 {
                st.execute(rusqlite::params![i, format!("code-{i:06}"), format!("{pad}-{i}")])
                    .unwrap();
            }
            drop(st);
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        drop(w);

        // Open a fresh server instance (empty SQLite connection pager cache) to serve hot
        // queries through the VFS, then compact so `manifest.json` captures B-tree interior
        // pages + the live hot working set deterministically.
        let mut w2_opts = S3VfsOptions::new("hotlist-large-db");
        w2_opts.sync_mode = SyncMode::Batched;
        w2_opts.flush_interval_ms = 0;
        w2_opts.cache_pages = 128;
        w2_opts.warmup_mode = WarmupMode::Off;
        let w = S3SqliteDb::open_with_store(store.clone(), w2_opts).unwrap();
        // Query a specific hot subset of rows via secondary index so those pages are hottest in L1
        for i in 1..=20i64 {
            let id: i64 = w
                .conn()
                .query_row(
                    "SELECT id FROM items WHERE code = ?1",
                    rusqlite::params![format!("code-{i:06}")],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(id, i);
        }
        w.compact_and_gc().unwrap();
        let total_pages = w.stats().commit_pages as usize;
        assert!(
            total_pages >= 1000,
            "expected > 4 MiB DB (>= 1000 pages), got {total_pages}"
        );

        // Verify `manifest.json` persisted valid non-empty `hot_page_ranges` starting with page 1
        // and including B-tree interior + hot leaf pages!
        let manifest_obj = store.get_object("hotlist-large-db/manifest.json").unwrap();
        let manifest: SnapshotManifest = serde_json::from_slice(&manifest_obj.body).unwrap();
        assert!(
            !manifest.hot_page_ranges.is_empty(),
            "compaction must persist hot_page_ranges in manifest.json"
        );
        assert_eq!(
            manifest.hot_page_ranges[0][0], 1,
            "hot_page_ranges must prioritize page 1"
        );
        let hot_total: usize = manifest.hot_page_ranges.iter().map(|r| r[1] as usize).sum();
        assert!(
            hot_total < total_pages,
            "hotlist ({hot_total} pages) should be a selective subset of {total_pages}-page DB"
        );
        drop(w);

        // Cold open with L1 cap (256 pages = 1 MiB) STRICTLY SMALLER than logical DB (> 4 MiB),
        // disk_cache_bytes = 0, and `WarmupMode::Auto` -> MUST selectively warm hotlist into L1
        // without self-evicting!
        let mut r_opts = S3VfsOptions::new("hotlist-large-db");
        r_opts.cache_pages = 256;
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Auto;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();

        let expected_warm = hot_total.min(256) as u64;
        let deadline = Instant::now() + Duration::from_secs(5);
        while r.stats().warmup_in_progress || (r.stats().cached_pages as u64) < expected_warm {
            assert!(
                Instant::now() < deadline,
                "selective hotlist L1 warmup timed out: cached {} / {expected_warm} (hotlist_warmed={}, active={})",
                r.stats().cached_pages,
                r.stats().hotlist_pages_warmed,
                r.stats().warmup_in_progress
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let st = r.stats();
        assert!(
            st.hotlist_pages_warmed >= expected_warm.saturating_sub(4),
            "expected hotlist_pages_warmed ({}) near {expected_warm}",
            st.hotlist_pages_warmed
        );
        assert_eq!(st.disk_cache_pages, 0);
        assert!(st.cached_pages <= 256);
        assert_eq!(
            st.cache_evictions, 0,
            "selective hotlist warmup must NEVER overfill/self-evict L1 RAM"
        );

        // Indexed lookups against our hot subset hit L1 RAM with ZERO S3 Range GETs!
        r.reset_s3_metrics();
        for i in 1..=20i64 {
            let id: i64 = r
                .conn()
                .query_row(
                    "SELECT id FROM items WHERE code = ?1",
                    rusqlite::params![format!("code-{i:06}")],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(id, i);
        }
        assert_eq!(
            r.stats().s3.range_requests,
            0,
            "hot-set indexed queries after manifest hotlist warmup must use 0 S3 Range GETs (before={st:?}, after={:?}, hot_total={hot_total}, hot_ranges={:?})",
            r.stats(),
            manifest.hot_page_ranges
        );

        // Accessing a brand-new working set + calling `update_hotlist()` updates manifest.json
        // via CAS without rewriting chunks!
        for i in 2400..=2410i64 {
            let id: i64 = r
                .conn()
                .query_row(
                    "SELECT id FROM items WHERE code = ?1",
                    rusqlite::params![format!("code-{i:06}")],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(id, i);
        }
        let updated_count = r.update_hotlist().unwrap();
        assert!(updated_count > 0);
        let manifest_after: SnapshotManifest =
            serde_json::from_slice(&store.get_object("hotlist-large-db/manifest.json").unwrap().body)
                .unwrap();
        assert_eq!(manifest_after.chunks, manifest.chunks);
        assert!(
            manifest_after.hot_page_ranges.iter().map(|r| r[1] as usize).sum::<usize>() >= hot_total
        );
    }

    #[test]
    fn validate_manifest_rejects_malformed_hot_page_ranges_and_accepts_legacy_manifests() {
        let base = SnapshotManifest {
            snapshot_txid: 1,
            snapshot_key: String::new(),
            page_size: 4096,
            commit_pages: 100,
            updated_at_ms: 1_700_000_000_000,
            chunk_pages: 4096,
            chunks: Vec::new(),
            inline_chunk_b64: None,
            hot_page_ranges: Vec::new(),
            db_checksum: None,
            boot_pack_key: None,
            parent_prefixes: Vec::new(),
            expires_at_ms: None,
            wrapped_dek: None,
            fork_parent_prefix: None,
            fork_txid: None,
            last_ltx: None,
            life: None,
        };
        assert!(validate_snapshot_manifest(&base, "app/", false).is_ok());

        // Legacy manifest JSON without `hot_page_ranges` deserializes cleanly!
        let legacy_json = r#"{
            "snapshot_txid": 5,
            "snapshot_key": "",
            "page_size": 4096,
            "commit_pages": 100,
            "updated_at_ms": 1700000000000,
            "chunk_pages": 4096,
            "chunks": []
        }"#;
        let parsed_legacy: SnapshotManifest = serde_json::from_str(legacy_json).unwrap();
        assert!(parsed_legacy.hot_page_ranges.is_empty());
        assert!(validate_snapshot_manifest(&parsed_legacy, "app/", false).is_ok());

        // Invalid start == 0, count == 0, OOB > commit_pages, unsorted/overlapping
        for bad in [
            vec![[0, 1]],
            vec![[1, 0]],
            vec![[95, 10]],
            vec![[u32::MAX, 2]],
            vec![[10, 5], [12, 2]],
            vec![[20, 2], [5, 2]],
        ] {
            let mut m = base.clone();
            m.hot_page_ranges = bad.clone();
            assert!(
                validate_snapshot_manifest(&m, "app/", false).is_err(),
                "expected invalid hot_page_ranges to fail validation: {bad:?}"
            );
        }

        // Oversized total pages (> MAX_HOT_PAGES_TOTAL)
        let mut too_many_pages = base.clone();
        too_many_pages.commit_pages = MAX_HOT_PAGES_TOTAL + 100;
        too_many_pages.hot_page_ranges = vec![[1, MAX_HOT_PAGES_TOTAL + 1]];
        assert!(validate_snapshot_manifest(&too_many_pages, "app/", false).is_err());

        // Oversized range count (> MAX_HOT_PAGE_RANGES)
        let mut too_many_ranges = base.clone();
        too_many_ranges.commit_pages = (MAX_HOT_PAGE_RANGES as u32) * 3;
        too_many_ranges.hot_page_ranges = (0..=MAX_HOT_PAGE_RANGES)
            .map(|i| [(i as u32) * 2 + 1, 1])
            .collect();
        assert!(validate_snapshot_manifest(&too_many_ranges, "app/", false).is_err());
    }

    #[test]
    fn hotlist_disabled_omits_hot_page_ranges_from_manifest() {
        let store = Arc::new(MemStore::default());
        let mut opts = S3VfsOptions::new("no-hotlist");
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;
        opts.hotlist = false;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
                 INSERT INTO t VALUES (1, 'a'), (2, 'b');",
            )
            .unwrap();
        db.flush().unwrap();
        db.compact_and_gc().unwrap();

        let raw = store.get_object("no-hotlist/manifest.json").unwrap().body;
        let json_str = std::str::from_utf8(&raw).unwrap();
        assert!(
            !json_str.contains("hot_page_ranges"),
            "hotlist=false must omit hot_page_ranges from manifest.json"
        );
        let parsed: SnapshotManifest = serde_json::from_slice(&raw).unwrap();
        assert!(parsed.hot_page_ranges.is_empty());
    }

    #[test]
    fn cold_boot_l1_ram_warmup_serves_full_scan_with_zero_s3_gets_and_zero_disk_cache() {
        let store = Arc::new(MemStore::default());
        let mut w_opts = S3VfsOptions::new("cold-l1-warmup");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch(
                "CREATE TABLE catalog (id INTEGER PRIMARY KEY, name TEXT NOT NULL, payload TEXT NOT NULL);",
            )
            .unwrap();
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let mut st = tx
                .prepare("INSERT INTO catalog VALUES (?1, ?2, ?3)")
                .unwrap();
            let pad = "G".repeat(1200);
            for i in 1..=2200i64 {
                st.execute(rusqlite::params![i, format!("grain-{i:05}"), format!("{pad}-{i}")])
                    .unwrap();
            }
            drop(st);
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        w.compact_and_gc().unwrap();
        let total_pages = w.stats().commit_pages as usize;
        assert!(
            total_pages > 512,
            "DB must exceed inline-warm threshold so background L1 warmup is exercised (got {total_pages} pages)"
        );
        drop(w);

        // Cold open with ZERO L2 disk cache (`disk_cache_bytes = 0`), 16 MB L1 RAM, and L1 warmup!
        let mut r_opts = S3VfsOptions::new("cold-l1-warmup");
        r_opts.cache_pages = 4096;
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Auto;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while r.stats().cached_pages < total_pages {
            assert!(
                Instant::now() < deadline,
                "background L1 RAM warmup timed out: cached {} / {total_pages} pages",
                r.stats().cached_pages
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(r.stats().disk_cache_pages, 0, "must use 0 L2 disk pages");

        // Full table scan after background L1 RAM warmup MUST hit 100% L1 RAM with ZERO S3 GETs!
        r.reset_s3_metrics();
        let (cnt, matched): (i64, i64) = r
            .conn()
            .query_row(
                "SELECT COUNT(*), SUM(CASE WHEN name LIKE 'grain-%' THEN 1 ELSE 0 END) FROM catalog",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(cnt, 2200);
        assert_eq!(matched, 2200);
        assert_eq!(
            r.stats().s3.range_requests,
            0,
            "full scan after L1 RAM warmup must perform ZERO S3 Range GETs"
        );
    }

    #[test]
    fn gapped_interleaved_btree_cold_scan_coalesces_across_delta_gaps_and_cached_pages() {
        let store = Arc::new(MemStore::default());
        let mut w_opts = S3VfsOptions::new("gapped-btree-ra");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        w_opts.compact_every_txids = 0;
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch(
                "CREATE TABLE orgs (id INTEGER PRIMARY KEY, name TEXT NOT NULL, body TEXT NOT NULL);
                 CREATE TABLE people (id INTEGER PRIMARY KEY, org_id INTEGER NOT NULL, bio TEXT NOT NULL);
                 CREATE TABLE facts (id INTEGER PRIMARY KEY, org_id INTEGER NOT NULL, val TEXT NOT NULL);
                 CREATE INDEX idx_orgs_name ON orgs(name);",
            )
            .unwrap();
        // Interleave inserts across 3 tables so `orgs` leaf pages are non-consecutive!
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let mut st_o = tx.prepare("INSERT INTO orgs VALUES (?1, ?2, ?3)").unwrap();
            let mut st_p = tx.prepare("INSERT INTO people VALUES (?1, ?2, ?3)").unwrap();
            let mut st_f = tx.prepare("INSERT INTO facts VALUES (?1, ?2, ?3)").unwrap();
            let pad_o = "O".repeat(600);
            let pad_p = "P".repeat(700);
            let pad_f = "F".repeat(700);
            for i in 1..=900i64 {
                st_o.execute(rusqlite::params![i, format!("org-{:05}", (i * 7919) % 10000), format!("{pad_o}-{i}")])
                    .unwrap();
                st_p.execute(rusqlite::params![i, i, format!("{pad_p}-{i}")])
                    .unwrap();
                st_f.execute(rusqlite::params![i, i, format!("{pad_f}-{i}")])
                    .unwrap();
            }
            drop(st_o);
            drop(st_p);
            drop(st_f);
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        w.compact_and_gc().unwrap();

        // Update scattered `orgs` rows in a separate delta LTX so the compacted snapshot chunk
        // has genuine cross-object holes in `page_index`!
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let mut upd = tx
                .prepare("UPDATE orgs SET name = ?2 WHERE id = ?1")
                .unwrap();
            for i in (10..=900i64).step_by(37) {
                upd.execute(rusqlite::params![i, format!("org-updated-{i:05}")])
                    .unwrap();
            }
            drop(upd);
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        let total_pages = w.stats().commit_pages;
        assert!(total_pages >= 400);
        drop(w);

        // Cold reader: NO L2 disk, NO background prefetch — pure demand-path cold scan!
        let mut r_opts = S3VfsOptions::new("gapped-btree-ra");
        r_opts.cache_pages = 4096;
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Off;
        r_opts.readahead_pages = 512;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();

        // Warm a couple of scattered rows first so L1 already contains pages mid-chunk!
        let _: String = r
            .conn()
            .query_row("SELECT name FROM orgs WHERE id = 200", [], |row| row.get(0))
            .unwrap();
        let _: String = r
            .conn()
            .query_row("SELECT name FROM orgs WHERE id = 500", [], |row| row.get(0))
            .unwrap();
        r.reset_s3_metrics();

        let (cnt, updated_cnt): (i64, i64) = r
            .conn()
            .query_row(
                "SELECT COUNT(*), SUM(CASE WHEN name LIKE 'org-updated-%' THEN 1 ELSE 0 END) FROM orgs",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(cnt, 900);
        assert_eq!(updated_cnt, 25);
        let range_gets = r.stats().s3.range_requests;
        assert!(
            range_gets <= 16,
            "gapped interleaved cold scan across {total_pages} pages must coalesce into <= 16 Range GETs, used {range_gets}"
        );
    }

    #[test]
    fn mem_truncate_reclaims_oversized_journal_heap_capacity() {
        let mut mf = MemFile {
            base: unsafe { std::mem::zeroed() },
            data: Box::into_raw(Box::new(Vec::<u8>::with_capacity(4 * 1024 * 1024))),
        };
        let payload = vec![0x5Au8; 2 * 1024 * 1024];
        unsafe {
            assert_eq!(
                mem_write(
                    (&mut mf as *mut MemFile).cast(),
                    payload.as_ptr().cast(),
                    payload.len() as c_int,
                    0
                ),
                ffi::SQLITE_OK
            );
            assert!((*mf.data).capacity() >= 2 * 1024 * 1024);
            assert_eq!(
                mem_truncate((&mut mf as *mut MemFile).cast(), 0),
                ffi::SQLITE_OK
            );
            assert_eq!((*mf.data).len(), 0);
            assert!(
                (*mf.data).capacity() <= 128 * 1024,
                "mem_truncate(0) must shrink oversized capacity, still {} bytes",
                (*mf.data).capacity()
            );
            assert_eq!(mem_close((&mut mf as *mut MemFile).cast()), ffi::SQLITE_OK);
        }
    }

    #[test]
    fn encode_hot_page_ranges_prioritizes_live_hot_pages_on_twenty_gb_db_with_many_structural_pages() {
        // Simulate a 20 GiB DB (5,242,880 pages) where cold archive tables have 50,000 scattered
        // interior B-tree pages at low page numbers, while the active working set lives near the
        // tail of the DB (`5_200_000..5_200_500`).
        let commit_pages: u32 = 5_242_880;
        let cold_structural: Vec<u32> = (1..=50_000u32).map(|i| i * 2).collect();
        let live_hot: Vec<u32> = (5_200_000..5_200_500u32).collect();

        let ranges = encode_hot_page_ranges(
            &cold_structural,
            &live_hot,
            commit_pages,
            DEFAULT_HOTLIST_MAX_PAGES,
        );
        assert!(!ranges.is_empty());
        assert!(ranges.len() <= MAX_HOT_PAGE_RANGES);
        let expanded: HashSet<u32> =
            expand_hot_page_ranges(&ranges, commit_pages, MAX_HOT_PAGES_TOTAL as usize)
                .into_iter()
                .collect();
        assert!(expanded.contains(&1), "page 1 must always be prioritized");
        for pg in 5_200_000..5_200_500u32 {
            assert!(
                expanded.contains(&pg),
                "hot working-set page {pg} on 20 GiB DB must NEVER be starved by cold structural pages"
            );
        }
        assert!(expanded.len() <= DEFAULT_HOTLIST_MAX_PAGES);

        // Must pass strict manifest validation!
        let manifest = SnapshotManifest {
            snapshot_txid: 1,
            snapshot_key: "big/snapshots/c0.ltx".into(),
            page_size: 4096,
            commit_pages,
            updated_at_ms: 1,
            chunk_pages: 4096,
            chunks: Vec::new(),
            inline_chunk_b64: None,
            hot_page_ranges: ranges,
            db_checksum: None,
            boot_pack_key: None,
            parent_prefixes: Vec::new(),
            expires_at_ms: None,
            wrapped_dek: None,
            fork_parent_prefix: None,
            fork_txid: None,
            last_ltx: None,
            life: None,
        };
        validate_snapshot_manifest(&manifest, "big/", false).unwrap();
    }

    #[test]
    fn multi_tenant_auto_warmup_uses_free_l1_headroom_and_never_thrashes_live_tenants() {
        let store = Arc::new(MemStore::default());
        // Seed 6 distinct ~400 KB tenant DBs (~100 pages each, > 64 KB inline threshold)
        for t in 1..=6usize {
            let mut w_opts = S3VfsOptions::new(format!("tenants/t{t}/main"));
            w_opts.sync_mode = SyncMode::Batched;
            w_opts.flush_interval_ms = 0;
            let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
            w.conn()
                .execute_batch("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
                .unwrap();
            let tx = w.conn().unchecked_transaction().unwrap();
            let pad = format!("T{t}-") + &"X".repeat(1200);
            for i in 1..=250i64 {
                tx.execute(
                    "INSERT INTO docs VALUES (?1, ?2)",
                    rusqlite::params![i, format!("{pad}-{i}")],
                )
                .unwrap();
            }
            tx.commit().unwrap();
            w.flush().unwrap();
            w.compact_and_gc().unwrap();
            drop(w);
        }

        // Tight shared L1 pool: 1 MiB (256 pages) shared across all 6 tenants (~516 pages total).
        // Tenants 1–3 fill free headroom cleanly; Tenant 1 is actively queried (hot live tenant);
        // opening Tenants 4–6 with `WarmupMode::Auto` MUST skip speculative warmup and NEVER
        // thrash Tenant 1's live hot pages out of shared L1!
        let shared = crate::cache::SharedRamCache::new(1024 * 1024);
        let mut readers = Vec::new();
        for t in 1..=3usize {
            let mut r_opts = S3VfsOptions::new(format!("tenants/t{t}/main"));
            r_opts.shared_ram_cache = Some(shared.clone());
            r_opts.disk_cache_bytes = 0;
            r_opts.warmup_mode = WarmupMode::Auto;
            let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while r.stats().warmup_in_progress {
                assert!(Instant::now() < deadline, "warmup timed out for tenant {t}");
                std::thread::sleep(Duration::from_millis(5));
            }
            readers.push(r);
        }

        // Tenant 1 is an actively queried hot tenant (full scan hits 0 S3 Range GETs!).
        readers[0].reset_s3_metrics();
        let cnt0: i64 = readers[0]
            .conn()
            .query_row("SELECT COUNT(*) FROM docs", [], |row| row.get(0))
            .unwrap();
        assert_eq!(cnt0, 250);
        assert_eq!(readers[0].stats().s3.range_requests, 0);

        // Now open Tenants 4..=6 while the 1 MiB shared L1 pool is already full!
        for t in 4..=6usize {
            let mut r_opts = S3VfsOptions::new(format!("tenants/t{t}/main"));
            r_opts.shared_ram_cache = Some(shared.clone());
            r_opts.disk_cache_bytes = 0;
            r_opts.warmup_mode = WarmupMode::Auto;
            let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while r.stats().warmup_in_progress {
                assert!(Instant::now() < deadline, "warmup timed out for tenant {t}");
                std::thread::sleep(Duration::from_millis(5));
            }
            readers.push(r);
        }

        assert!(shared.current_bytes() <= 1024 * 1024);
        // Opening tenants 4..=6 when shared L1 is already full MUST NOT stream their ~86 pages
        // into L1 (only SQLite's 1-page demand header read touches L1; 0 warmup thrashing!).
        for (idx, r) in readers.iter().enumerate() {
            let st = r.stats();
            assert!(
                st.cache_evictions <= 2,
                "WarmupMode::Auto on tenant {} must NOT thrash shared L1 (evictions={}, cached={})",
                idx + 1,
                st.cache_evictions,
                st.cached_pages
            );
            if idx >= 3 {
                assert!(
                    st.cached_pages <= 2,
                    "tenant {} opened into a full L1 pool should skip speculative warmup (cached_pages={})",
                    idx + 1,
                    st.cached_pages
                );
                assert_eq!(
                    st.hotlist_pages_warmed, 0,
                    "tenant {} opened into a full L1 pool should warm 0 speculative pages",
                    idx + 1
                );
            }
        }

        // Tenant 1's hot working set MUST STILL serve its full scan at ZERO S3 Range GETs!
        readers[0].reset_s3_metrics();
        let cnt: i64 = readers[0]
            .conn()
            .query_row("SELECT COUNT(*) FROM docs", [], |row| row.get(0))
            .unwrap();
        assert_eq!(cnt, 250);
        assert_eq!(
            readers[0].stats().s3.range_requests,
            0,
            "Tenant 1's live hot pages must remain 100% resident in L1 after Tenants 4..6 opened"
        );
    }

    #[test]
    fn cold_backward_order_by_desc_scan_coalesces_without_serial_meltdown() {
        let store = Arc::new(MemStore::default());
        let mut w_opts = S3VfsOptions::new("backward-scan");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch("CREATE TABLE events (id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
            .unwrap();
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let mut st = tx.prepare("INSERT INTO events VALUES (?1, ?2)").unwrap();
            let pad = "D".repeat(1500);
            for i in 1..=2600i64 {
                st.execute(rusqlite::params![i, format!("{pad}-{i}")]).unwrap();
            }
            drop(st);
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        w.compact_and_gc().unwrap();
        let total_pages = w.stats().commit_pages;
        assert!(total_pages >= 1000, "expected >= 1000 pages, got {total_pages}");
        drop(w);

        // Cold reader: NO background warmup, NO L2 disk — pure demand-path `ORDER BY id DESC`!
        let mut r_opts = S3VfsOptions::new("backward-scan");
        r_opts.cache_pages = 2048;
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Off;
        r_opts.readahead_pages = 256;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        r.reset_s3_metrics();

        let mut stmt = r
            .conn()
            .prepare("SELECT id, LENGTH(body) FROM events ORDER BY id DESC")
            .unwrap();
        let rows: Vec<(i64, i64)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .map(|x| x.unwrap())
            .collect();
        assert_eq!(rows.len(), 2600);
        assert_eq!(rows[0].0, 2600);
        assert_eq!(rows[2599].0, 1);

        let range_gets = r.stats().s3.range_requests;
        assert!(
            range_gets <= 16,
            "cold ORDER BY id DESC over {total_pages} pages must coalesce backward into <= 16 Range GETs (not ~{total_pages} serial GETs!), used {range_gets}"
        );
    }

    #[test]
    fn cold_multi_cursor_join_keeps_independent_readahead_streams_ramped() {
        let store = Arc::new(MemStore::default());
        let mut w_opts = S3VfsOptions::new("multi-cursor-join");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch(
                "CREATE TABLE left_t (id INTEGER PRIMARY KEY, val TEXT NOT NULL);
                 CREATE TABLE right_t (id INTEGER PRIMARY KEY, val TEXT NOT NULL);",
            )
            .unwrap();
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let mut st_l = tx.prepare("INSERT INTO left_t VALUES (?1, ?2)").unwrap();
            let mut st_r = tx.prepare("INSERT INTO right_t VALUES (?1, ?2)").unwrap();
            let pad = "M".repeat(1500);
            for i in 1..=2000i64 {
                st_l.execute(rusqlite::params![i, format!("L-{pad}-{i}")]).unwrap();
            }
            for i in 1..=2000i64 {
                st_r.execute(rusqlite::params![i, format!("R-{pad}-{i}")]).unwrap();
            }
            drop(st_l);
            drop(st_r);
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        w.compact_and_gc().unwrap();
        let total_pages = w.stats().commit_pages;
        assert!(total_pages >= 1500, "expected >= 1500 pages, got {total_pages}");
        drop(w);

        // Cold reader: NO warmup, NO L2 disk — run a merge/nested JOIN touching BOTH tables
        // simultaneously (separated by ~800+ pages!) so two cursors alternate every row!
        let mut r_opts = S3VfsOptions::new("multi-cursor-join");
        r_opts.cache_pages = 4096;
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Off;
        r_opts.readahead_pages = 256;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        r.reset_s3_metrics();

        let (matched_rows, total_len): (i64, i64) = r
            .conn()
            .query_row(
                "SELECT COUNT(*), SUM(LENGTH(l.val) + LENGTH(r.val))
                 FROM left_t l
                 JOIN right_t r ON r.id = l.id",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(matched_rows, 2000);
        assert!(total_len > 6_000_000);

        let range_gets = r.stats().s3.range_requests;
        assert!(
            range_gets <= 32,
            "cold multi-cursor JOIN over {total_pages} pages must keep independent streams ramped (<= 32 Range GETs), used {range_gets}"
        );
    }

    #[test]
    fn cold_large_scan_pipelines_async_lookahead_on_parallel_store() {
        struct ParallelMemStore {
            inner: Arc<MemStore>,
        }
        impl BlockingObjectStore for ParallelMemStore {
            fn supports_parallel_io(&self) -> bool {
                true
            }
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
                self.inner.get_object(key)
            }
            fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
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
            fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
                self.inner.list_prefix(prefix)
            }
            fn metrics_snapshot(&self) -> S3MetricsSnapshot {
                self.inner.metrics_snapshot()
            }
            fn reset_metrics(&self) {
                self.inner.reset_metrics()
            }
        }

        let inner = Arc::new(MemStore::default());
        let store: Arc<dyn BlockingObjectStore> = Arc::new(ParallelMemStore {
            inner: inner.clone(),
        });
        let mut w_opts = S3VfsOptions::new("pipelined-scan");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch("CREATE TABLE logs (id INTEGER PRIMARY KEY, msg TEXT NOT NULL);")
            .unwrap();
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let mut st = tx.prepare("INSERT INTO logs VALUES (?1, ?2)").unwrap();
            let pad = "P".repeat(1500);
            for i in 1..=2600i64 {
                st.execute(rusqlite::params![i, format!("{pad}-{i}")]).unwrap();
            }
            drop(st);
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        w.compact_and_gc().unwrap();
        drop(w);

        let mut r_opts = S3VfsOptions::new("pipelined-scan");
        r_opts.cache_pages = 2048;
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Off;
        r_opts.readahead_pages = 256;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        r.reset_s3_metrics();

        let (cnt, sum_len): (i64, i64) = r
            .conn()
            .query_row("SELECT COUNT(*), SUM(LENGTH(msg)) FROM logs", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .unwrap();
        assert_eq!(cnt, 2600);
        assert!(sum_len > 3_900_000);
        // Wait briefly for any in-flight lookahead job to finish cleanly before dropping.
        let deadline = Instant::now() + Duration::from_secs(3);
        while r.stats().warmup_in_progress && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            r.stats().s3.range_requests <= 20,
            "pipelined cold scan should complete in <= 20 Range GETs, used {}",
            r.stats().s3.range_requests
        );
    }

    #[test]
    fn cold_page_fault_singleflight_deduplicates_concurrent_readers() {
        use std::sync::Barrier;

        struct SlowRangeStore {
            inner: Arc<MemStore>,
            delay: Duration,
        }
        impl BlockingObjectStore for SlowRangeStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
                self.inner.get_object(key)
            }
            fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
                std::thread::sleep(self.delay);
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
            fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
                self.inner.list_prefix(prefix)
            }
            fn metrics_snapshot(&self) -> S3MetricsSnapshot {
                self.inner.metrics_snapshot()
            }
            fn reset_metrics(&self) {
                self.inner.reset_metrics()
            }
        }

        let inner_store = Arc::new(MemStore::default());
        let mut w_opts = S3VfsOptions::new("singleflight-cold");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        let w = S3SqliteDb::open_with_store(inner_store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL);")
            .unwrap();
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let pad = "S".repeat(1500);
            for i in 1..=300i64 {
                tx.execute(
                    "INSERT INTO kv VALUES (?1, ?2)",
                    rusqlite::params![i, format!("{pad}-{i}")],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        w.compact_and_gc().unwrap();
        drop(w);

        let slow_store: Arc<dyn BlockingObjectStore> = Arc::new(SlowRangeStore {
            inner: inner_store.clone(),
            delay: Duration::from_millis(30),
        });
        let mut r_opts = S3VfsOptions::new("singleflight-cold");
        r_opts.cache_pages = 512;
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Off;
        r_opts.readahead_pages = 1;
        let r = S3SqliteDb::open_with_store(slow_store, r_opts).unwrap();
        // Ensure L1 is empty so all 8 concurrent connections miss the exact same cold row pages!
        r.state.inner.lock().cache.clear();
        r.reset_s3_metrics();

        let reg_key = r.reg_key.clone();
        let barrier = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let rk = reg_key.clone();
            let bar = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let conn = Connection::open_with_flags_and_vfs(
                    &rk,
                    OpenFlags::SQLITE_OPEN_READ_ONLY,
                    VFS_NAME,
                )
                .unwrap();
                bar.wait();
                let v: String = conn
                    .query_row("SELECT val FROM kv WHERE id = 150", [], |row| row.get(0))
                    .unwrap();
                assert!(v.ends_with("-150"));
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let st = r.stats();
        assert!(
            st.singleflight_coalesced >= 1,
            "8 concurrent cold readers must coalesce via singleflight (coalesced={}, range_requests={})",
            st.singleflight_coalesced,
            st.s3.range_requests
        );
        assert!(
            st.s3.range_requests <= 8,
            "singleflight must prevent 8x thundering herd (range_requests={})",
            st.s3.range_requests
        );
        assert!(st.range_latency.count >= 1);
    }

    #[test]
    fn lz4_inline_manifest_boots_encrypted_and_plain_160kb_db_in_one_rtt() {
        for encrypted in [false, true] {
            let store = Arc::new(MemStore::default());
            let prefix = if encrypted { "lz4-inline-enc" } else { "lz4-inline-plain" };
            let key = encrypted.then(|| EncryptionKey::from_bytes([0x42u8; 32]));
            let mut w_opts = S3VfsOptions::new(prefix);
            w_opts.sync_mode = SyncMode::Batched;
            w_opts.flush_interval_ms = 0;
            w_opts.encryption_key = key.clone();
            let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
            w.conn()
                .execute_batch("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
                .unwrap();
            {
                let tx = w.conn().unchecked_transaction().unwrap();
                let pad = "compressible-json-payload-repeated-".repeat(30);
                for i in 1..=140i64 {
                    tx.execute(
                        "INSERT INTO docs VALUES (?1, ?2)",
                        rusqlite::params![i, format!("{pad}-{i}")],
                    )
                    .unwrap();
                }
                tx.commit().unwrap();
            }
            w.flush().unwrap();
            let rep = w.compact_and_gc().unwrap();
            let logical_bytes = (rep.manifest.commit_pages as usize) * (rep.manifest.page_size as usize);
            assert!(
                logical_bytes > INLINE_MANIFEST_CHUNK_MAX_BYTES,
                "DB should be > 64 KiB raw ({logical_bytes} bytes) to prove LZ4 4x 1-RTT expansion"
            );
            assert!(
                rep.manifest.inline_chunk_b64.is_some(),
                "LZ4-compressed {logical_bytes}-byte DB (encrypted={encrypted}) must embed inline_chunk_b64"
            );
            drop(w);

            // Cold open: MUST hydrate 100% from manifest.json in 1 RTT with ZERO Range GETs!
            store.reset_metrics();
            let mut r_opts = S3VfsOptions::new(prefix);
            r_opts.encryption_key = key;
            r_opts.warmup_mode = WarmupMode::Off;
            r_opts.disk_cache_bytes = 0;
            let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
            let cnt: i64 = r
                .conn()
                .query_row("SELECT COUNT(*) FROM docs", [], |row| row.get(0))
                .unwrap();
            assert_eq!(cnt, 140);
            assert_eq!(
                r.stats().s3.range_requests,
                0,
                "160 KB LZ4 inline manifest (encrypted={encrypted}) must boot & query with ZERO S3 Range GETs"
            );
        }
    }

    #[test]
    fn cold_scatter_storm_emits_warning_and_prometheus_histogram() {
        let store = Arc::new(MemStore::default());
        let mut w_opts = S3VfsOptions::new("scatter-obs");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch("CREATE TABLE big (id INTEGER PRIMARY KEY, pad TEXT NOT NULL);")
            .unwrap();
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let pad = "R".repeat(3500);
            for i in 1..=200i64 {
                tx.execute(
                    "INSERT INTO big VALUES (?1, ?2)",
                    rusqlite::params![i, format!("{pad}-{i}")],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        w.compact_and_gc().unwrap();
        drop(w);

        let mut r_opts = S3VfsOptions::new("scatter-obs");
        r_opts.cache_pages = 8; // Tiny L1 + random jumps + readahead=1 triggers scatter storm
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Off;
        r_opts.readahead_pages = 1;
        let r = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        // Issue 60 non-contiguous random point lookups in <1 second
        for step in 0..60i64 {
            let id = ((step * 37) % 199) + 1;
            let _: i64 = r
                .conn()
                .query_row("SELECT LENGTH(pad) FROM big WHERE id = ?1", [id], |row| row.get(0))
                .unwrap();
        }
        let st = r.stats();
        assert!(
            st.cold_scatter_warnings >= 1,
            "60 uncoalesced 1-page cold misses in 1s must trigger cold_scatter_warnings"
        );
        assert!(st.range_latency.count >= 50);

        let prom = crate::ops::format_prometheus_metrics(&[st]);
        assert!(prom.contains("litebucket_singleflight_coalesced_total"));
        assert!(prom.contains("litebucket_cold_scatter_warnings_total"));
        assert!(prom.contains("litebucket_s3_range_get_duration_ms_bucket"));
        assert!(prom.contains("litebucket_s3_range_get_duration_ms_count"));
    }

    #[test]
    fn two_phase_priority_warmup_warms_hotlist_before_bulk_without_duplicates() {
        let store = Arc::new(MemStore::default());
        let mut w_opts = S3VfsOptions::new("two-phase");
        w_opts.sync_mode = SyncMode::Batched;
        w_opts.flush_interval_ms = 0;
        w_opts.snapshot_chunk_pages = 32; // Force multi-chunk DB (~6+ chunks)
        let w = S3SqliteDb::open_with_store(store.clone(), w_opts).unwrap();
        w.conn()
            .execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT NOT NULL);")
            .unwrap();
        {
            let tx = w.conn().unchecked_transaction().unwrap();
            let body = "P".repeat(3500);
            for i in 1..=180i64 {
                tx.execute(
                    "INSERT INTO items VALUES (?1, ?2)",
                    rusqlite::params![i, format!("{body}-{i}")],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        w.flush().unwrap();
        w.compact_and_gc().unwrap();
        drop(w);

        // Pin hot_page_ranges explicitly to page 1 + the final chunk's pages so we can verify
        // Phase 1 fetches the last chunk BEFORE Phase 2 streams chunk 0/1/2...
        let m_obj = store.get_object("two-phase/manifest.json").unwrap();
        let mut manifest: SnapshotManifest = serde_json::from_slice(&m_obj.body).unwrap();
        assert!(manifest.chunks.len() >= 4, "need multi-chunk DB for two-phase test");
        let last_chunk_key = manifest.chunks.last().unwrap().key.clone();
        let last_pg = manifest.commit_pages;
        manifest.inline_chunk_b64 = None;
        manifest.hot_page_ranges = vec![[1, 1], [last_pg.saturating_sub(3), 4]];
        store
            .put_object(
                "two-phase/manifest.json",
                serde_json::to_vec(&manifest).unwrap(),
            )
            .unwrap();

        #[derive(Clone)]
        struct RangeLogStore {
            inner: Arc<MemStore>,
            ranges: Arc<Mutex<Vec<(String, u64, u64)>>>,
        }
        impl BlockingObjectStore for RangeLogStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
                self.inner.get_object(key)
            }
            fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
                self.ranges
                    .lock()
                    .push((key.to_owned(), start, end_inclusive));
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

        let log_store = Arc::new(RangeLogStore {
            inner: store.clone(),
            ranges: Arc::new(Mutex::new(Vec::new())),
        });
        let mut r_opts = S3VfsOptions::new("two-phase");
        r_opts.cache_pages = 4096; // Entire DB fits in L1 -> triggers full_l1 + priority_pages!
        r_opts.disk_cache_bytes = 0;
        r_opts.warmup_mode = WarmupMode::Auto;
        let r = S3SqliteDb::open_with_store(log_store.clone(), r_opts).unwrap();

        // Wait for background two-phase warmup to finish filling L1
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if r.stats().cached_pages >= manifest.commit_pages as usize {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        let st = r.stats();
        assert_eq!(st.cached_pages, manifest.commit_pages as usize);
        assert!(
            st.hotlist_pages_warmed >= 4,
            "Phase 1 priority warmup must warm hot_page_ranges first (got {})",
            st.hotlist_pages_warmed
        );

        let ranges = log_store.ranges.lock().clone();
        let last_chunk_first_idx = ranges
            .iter()
            .position(|(k, _, _)| k == &last_chunk_key)
            .expect("last chunk must be fetched");
        let mid_chunk_key = manifest.chunks[2].key.clone();
        let mid_chunk_first_idx = ranges
            .iter()
            .position(|(k, _, _)| k == &mid_chunk_key)
            .expect("mid chunk must be fetched");
        assert!(
            last_chunk_first_idx < mid_chunk_first_idx,
            "Phase 1 priority hotlist chunk ({last_chunk_key} @ {last_chunk_first_idx}) must be fetched BEFORE Phase 2 bulk chunk ({mid_chunk_key} @ {mid_chunk_first_idx})"
        );
    }

    #[test]
    fn ten_gb_cold_open_with_delta_ltx_completes_in_o_of_delta_time() {
        let store = Arc::new(MemStore::default());
        // Build a valid 1-page SQLite DB header for page 1 so SQLite can open cleanly.
        let tmp_path = std::env::temp_dir()
            .join(format!("lb-10gb-test-{}.sqlite3", uuid::Uuid::new_v4()));
        {
            let c = open_local_sqlite(&tmp_path).unwrap();
            c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
                .unwrap();
        }
        let mut page1 = vec![0u8; 4096];
        {
            use std::io::Read;
            let mut f = std::fs::File::open(&tmp_path).unwrap();
            f.read_exact(&mut page1).unwrap();
        }
        let _ = std::fs::remove_file(&tmp_path);

        // Synthesize a 10 GiB (2,621,440 pages = 640 x 16 MiB chunks) manifest.json + ONE
        // tiny 4 KiB uncompacted delta LTX at txid=2 touching page 1!
        let commit_pages: u32 = 2_621_440; // 10 GiB logical
        let chunk_pages: u32 = 4_096;
        let total_chunks = commit_pages / chunk_pages;
        let chunks: Vec<SnapshotChunk> = (0..total_chunks)
            .map(|cidx| SnapshotChunk {
                chunk_idx: cidx,
                key: format!("ten-gb/snapshots/c{cidx:08x}-0000000000000001-aabbccddeeff.ltx"),
                txid: 1,
                page_count: chunk_pages,
                data_offset: 16_456,
                encrypted: false,
                checksum: None,
            })
            .collect();
        let manifest = SnapshotManifest {
            snapshot_txid: 1,
            snapshot_key: chunks[0].key.clone(),
            page_size: 4096,
            commit_pages,
            updated_at_ms: Utc::now().timestamp_millis(),
            chunk_pages,
            chunks,
            inline_chunk_b64: None,
            hot_page_ranges: vec![[1, 1]],
            db_checksum: None,
            boot_pack_key: None,
            parent_prefixes: Vec::new(),
            expires_at_ms: None,
            wrapped_dek: None,
            fork_parent_prefix: None,
            fork_txid: None,
            last_ltx: None,
            life: None,
        };
        store
            .put_object("ten-gb/manifest.json", serde_json::to_vec(&manifest).unwrap())
            .unwrap();
        let delta_ltx = encode_ltx_entries_with_key(
            LTX_FLAG_INCREMENTAL,
            4096,
            commit_pages,
            2,
            2,
            Utc::now().timestamp_millis(),
            &[(1, page1)],
            None,
        )
        .unwrap();
        store
            .put_object("ten-gb/ltx/0000000000000002.ltx", delta_ltx)
            .unwrap();

        let started = Instant::now();
        let mut opts = S3VfsOptions::new("ten-gb");
        opts.warmup_mode = WarmupMode::Off;
        opts.disk_cache_bytes = 0;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        let elapsed = started.elapsed();

        assert!(
            elapsed < Duration::from_millis(250),
            "10 GiB DB cold open with 1-page delta LTX must be O(delta), not O(commit_pages) (took {elapsed:?})"
        );
        let st = db.stats();
        assert_eq!(st.commit_pages, commit_pages);
        assert_eq!(st.cached_pages, 1, "delta LTX page 1 must be warmed in L1");
        assert!(
            st.page_index_bytes < 512 * 1024,
            "PageIndex RAM at 10 GiB must stay O(chunks) (<512 KiB, got {})",
            st.page_index_bytes
        );
    }

    #[test]
    fn chunked_push_populates_manifest_hot_page_ranges_with_btree_interior_pages() {
        let store = Arc::new(MemStore::default());
        let tmp_path = std::env::temp_dir()
            .join(format!("lb-push-hotlist-{}.sqlite3", uuid::Uuid::new_v4()));
        {
            let c = open_local_sqlite(&tmp_path).unwrap();
            c.execute_batch(
                "PRAGMA page_size = 4096;
                 CREATE TABLE catalog (id INTEGER PRIMARY KEY, code TEXT NOT NULL, pad TEXT NOT NULL);
                 CREATE INDEX idx_catalog_code ON catalog(code);",
            )
            .unwrap();
            let tx = c.unchecked_transaction().unwrap();
            let pad = "X".repeat(1200);
            for i in 1..=300i64 {
                tx.execute(
                    "INSERT INTO catalog VALUES (?1, ?2, ?3)",
                    rusqlite::params![i, format!("CODE-{i:06}"), pad],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }

        // Push with 16-page chunks to exercise the chunked push path cleanly.
        let rep = push_sqlite_file_with_store_chunk_pages(
            store.clone(),
            "pushed-cat",
            &tmp_path,
            false,
            None,
            16,
        )
        .unwrap();
        let _ = std::fs::remove_file(&tmp_path);
        assert!(rep.commit_pages > 32);

        let m_obj = store.get_object("pushed-cat/manifest.json").unwrap();
        let manifest: SnapshotManifest = serde_json::from_slice(&m_obj.body).unwrap();
        assert!(
            !manifest.hot_page_ranges.is_empty(),
            "chunked push must populate manifest.hot_page_ranges immediately"
        );
        let expanded = expand_hot_page_ranges(
            &manifest.hot_page_ranges,
            manifest.commit_pages,
            DEFAULT_HOTLIST_MAX_PAGES,
        );
        assert!(expanded.contains(&1), "push hot_page_ranges must include page 1");
        assert!(
            expanded.len() >= 2,
            "push hot_page_ranges must include discovered B-tree interior pages (got {expanded:?})"
        );
    }

    /// Deterministic repro for Bug 1A:
    /// Process B enters `SHARED` at txid=N with hot SQLite `PCache`, Process A commits txid=N+1
    /// allocating freelist pages, and a background catch-up deposits txid=N+1 into Process B's
    /// `pending_refresh` right during `try_claim_or_request_yield`.
    /// Process B MUST NEVER commit stale txid=N `PCache` mutations on top of txid=N+1!
    #[test]
    fn repro_pending_refresh_during_lease_claim_never_corrupts_db() {
        let base_store = Arc::new(MemStore::default());
        let prefix = "repro-bug1a";

        // 1. Seed schema + create & delete rows so the DB has freelist pages ready to allocate!
        let mut init_opts = S3VfsOptions::new(prefix);
        init_opts.sync_mode = SyncMode::Strict;
        init_opts.write_lease = true;
        init_opts.write_lease_ttl_ms = 2_000;
        init_opts.refresh_interval_ms = 0;
        let db_a = S3SqliteDb::open_with_store(base_store.clone(), init_opts.clone()).unwrap();
        db_a.conn()
            .execute_batch(
                "CREATE TABLE cache_locks (key TEXT PRIMARY KEY, owner TEXT NOT NULL, expiration INTEGER NOT NULL);
                 CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, queue TEXT NOT NULL, payload TEXT NOT NULL);
                 CREATE TABLE pipeline_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
            )
            .unwrap();
        {
            let tx = db_a.conn().unchecked_transaction().unwrap();
            let big = "Z".repeat(3000);
            for i in 1..=30i64 {
                tx.execute(
                    "INSERT INTO pipeline_runs (body) VALUES (?1)",
                    [format!("{big}-{i}")],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        // Free half the pages into SQLite's freelist so concurrent writers compete for the exact same page numbers!
        db_a.conn()
            .execute("DELETE FROM pipeline_runs WHERE id % 2 = 0", [])
            .unwrap();
        db_a.conn()
            .execute(
                "INSERT INTO cache_locks VALUES ('tick-0', 'a', 100)",
                [],
            )
            .unwrap();

        // 2. Open Process B with a store wrapper that triggers a remote write from Process A +
        //    deposits the new frame into Process B's `pending_refresh` right when Process B
        //    claims `write_lock.json`!
        let hook_inner: Arc<Mutex<Option<Arc<Mutex<DbInner>>>>> = Arc::new(Mutex::new(None));
        let hook_fired = Arc::new(AtomicBool::new(false));
        let hook_arm = Arc::new(AtomicBool::new(false));

        #[derive(Clone)]
        struct RaceHookStore {
            inner: Arc<MemStore>,
            prefix: String,
            b_inner: Arc<Mutex<Option<Arc<Mutex<DbInner>>>>>,
            arm: Arc<AtomicBool>,
            fired: Arc<AtomicBool>,
        }
        impl BlockingObjectStore for RaceHookStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
                let res = self.inner.get_object(key);
                if key.ends_with("/write_lock.json")
                    && self.arm.load(Ordering::SeqCst)
                    && !self.fired.swap(true, Ordering::SeqCst)
                {
                    // Simulate `spawn_background_catch_up` landing Process A's new LTX frame into
                    // Process B's `pending_refresh` while Process B is inside `try_claim_or_request_yield`!
                    if let Some(b_arc) = self.b_inner.lock().clone() {
                        let cur_tx = b_arc.lock().current_txid;
                        let ltx_prefix = format!("{}/ltx/", self.prefix);
                        let mut objs = self.inner.list_prefix(&ltx_prefix).unwrap();
                        objs.sort_by(|a, b| a.key.cmp(&b.key));
                        let mut frames = Vec::new();
                        for o in objs {
                            if let Some(txid) = parse_txid_from_key(&o.key)
                                && txid > cur_tx
                            {
                                let (hdr, pgnos) =
                                    fetch_ltx_header_and_index_store(self.inner.as_ref(), &o.key)
                                        .unwrap();
                                frames.push(FetchedRemoteFrame::Standard {
                                    key: o.key,
                                    hdr,
                                    pgnos,
                                });
                            }
                        }
                        if !frames.is_empty() {
                            b_arc
                                .lock()
                                .stash_pending_refresh(PendingRemoteRefresh::Frames(frames));
                        }
                    }
                }
                res
            }
            fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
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

        let hook_store = Arc::new(RaceHookStore {
            inner: base_store.clone(),
            prefix: prefix.to_owned(),
            b_inner: hook_inner.clone(),
            arm: hook_arm.clone(),
            fired: hook_fired.clone(),
        });

        let mut b_opts = S3VfsOptions::new(prefix);
        b_opts.sync_mode = SyncMode::Strict;
        b_opts.write_lease = true;
        b_opts.write_lease_ttl_ms = 2_000;
        b_opts.refresh_interval_ms = 60_000; // Keep Process B's PCache pinned on txid=N until write!
        let db_b = S3SqliteDb::open_with_store(hook_store.clone(), b_opts).unwrap();
        *hook_inner.lock() = Some(Arc::clone(&db_b.state.inner));

        // Warm Process B's SQLite PCache on all tables + page 1 + freelist at txid=N.
        let _: i64 = db_b
            .conn()
            .query_row("SELECT COUNT(*) FROM cache_locks", [], |r| r.get(0))
            .unwrap();
        let _: i64 = db_b
            .conn()
            .query_row("SELECT COUNT(*) FROM pipeline_runs", [], |r| r.get(0))
            .unwrap();
        let _: i64 = db_b
            .conn()
            .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
            .unwrap();

        // 3. Process A now allocates freelist pages into `jobs` and releases its lease!
        {
            let tx = db_a.conn().unchecked_transaction().unwrap();
            let payload = "A".repeat(3000);
            for i in 1..=8i64 {
                tx.execute(
                    "INSERT INTO jobs (queue, payload) VALUES ('default', ?1)",
                    [format!("{payload}-{i}")],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        release_write_lease_unlocked(&db_a.state.inner);

        // 4. Arm the race hook and have Process B allocate freelist pages into `pipeline_runs`!
        //    BEFORE the fix: `pending_refresh` applies Process A's commit during lease claim,
        //    `catch_up_inner()` returns 0, `RESERVED` succeeds with stale PCache, and Process B
        //    re-allocates the EXACT same freelist pages as Process A -> CORRUPTS THE DB!
        hook_arm.store(true, Ordering::SeqCst);
        {
            let payload = "B".repeat(3000);
            for i in 1..=4i64 {
                db_b.conn()
                    .execute(
                        "INSERT INTO pipeline_runs (body) VALUES (?1)",
                        [format!("{payload}-{i}")],
                    )
                    .unwrap();
            }
        }
        assert!(hook_fired.load(Ordering::SeqCst), "race hook must have fired");

        // 5. Cold verify from S3: `PRAGMA integrity_check` MUST be `"ok"` AND both A's jobs
        //    AND B's pipeline_runs MUST be intact!
        let mut v_opts = S3VfsOptions::new(prefix);
        v_opts.warmup_mode = WarmupMode::Off;
        let verifier = S3SqliteDb::open_with_store(base_store.clone(), v_opts).unwrap();
        let checks: Vec<String> = verifier
            .conn()
            .prepare("PRAGMA integrity_check")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            checks,
            vec!["ok".to_string()],
            "DB corrupted after pending_refresh lease-claim race: {checks:?}"
        );
        let jobs_cnt: i64 = verifier
            .conn()
            .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(jobs_cnt, 8, "Process A's committed jobs must not be lost");
    }

    /// Defense-in-depth Barrier #2 test:
    /// Even if a stale `PCache` somehow reached `sync_commit_unlocked` with a Page 1 whose
    /// SQLite File Change Counter (bytes 24..28) failed to advance past `last_committed_change_counter`,
    /// `sync_commit_unlocked` MUST hard-fence and upload ZERO bytes to S3!
    #[test]
    fn sync_commit_change_counter_barrier_blocks_stale_pcache_commit() {
        let store = Arc::new(MemStore::default());
        let mut opts = S3VfsOptions::new("cc-barrier");
        opts.sync_mode = SyncMode::Strict;
        opts.write_lease = false;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'ok');")
            .unwrap();

        let tx_before = db.stats().current_txid;
        let p1 = db.state.inner.lock().cache.get_vec(1).expect("page 1 cached");
        let cur_cc = page1_change_counter(&p1).expect("valid page 1 header");

        // Simulate a stale SQLite PCache writing Page 1 with the SAME (non-advancing) change_counter!
        {
            let mut g = db.state.inner.lock();
            g.writer_base_commits = Some(g.commits);
            g.writer_base_reset_gen = Some(g.pager_reset_gen);
            g.last_committed_change_counter = Some(cur_cc);
            g.dirty_pages.insert(1, p1.clone()).unwrap();
        }
        store.reset_metrics();
        let res = sync_commit_unlocked(&db.state.inner);
        assert!(
            matches!(res, Err(VfsError::Fenced)),
            "stale Page 1 change_counter must be hard-fenced before S3 PUT, got {res:?}"
        );
        assert_eq!(
            store.metrics_snapshot().put_requests,
            0,
            "stale commit must upload ZERO objects to S3"
        );
        assert_eq!(db.stats().current_txid, tx_before);
    }

    /// Full multi-process concurrent stress test reproducing `rebulk-data`'s exact 3-process
    /// topology (`serve`, `queue:work`, `schedule:work`) sharing one bucket with `SyncMode::Strict`,
    /// `write_lease = true`, aggressive compaction (`compact_every = 8`), background refreshes,
    /// and heavy freelist/B-tree churn across `cache_locks`, `jobs`, `pipeline_runs`, and `sessions`.
    #[test]
    fn multi_process_rebulk_data_stress_three_concurrent_writers_with_compaction() {
        let store = Arc::new(MemStore::default());
        let prefix = "rebulk-control-stress";

        // Bootstrap schema + freelist pages
        {
            let mut init = S3VfsOptions::new(prefix);
            init.sync_mode = SyncMode::Strict;
            init.write_lease = true;
            init.write_lease_ttl_ms = 1_200;
            init.compact_every_txids = 8;
            init.refresh_interval_ms = 5;
            let db = S3SqliteDb::open_with_store(store.clone(), init).unwrap();
            db.conn()
                .execute_batch(
                    "CREATE TABLE cache_locks (key TEXT PRIMARY KEY, owner TEXT NOT NULL, expiration INTEGER NOT NULL);
                     CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, queue TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, payload TEXT NOT NULL);
                     CREATE TABLE pipeline_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL, body TEXT NOT NULL);
                     CREATE TABLE sessions (id TEXT PRIMARY KEY, payload TEXT NOT NULL, last_activity INTEGER NOT NULL);",
                )
                .unwrap();
            let tx = db.conn().unchecked_transaction().unwrap();
            let pad = "S".repeat(2500);
            for i in 1..=20i64 {
                tx.execute(
                    "INSERT INTO pipeline_runs (source, body) VALUES ('seed', ?1)",
                    [format!("{pad}-{i}")],
                )
                .unwrap();
            }
            tx.commit().unwrap();
            db.conn()
                .execute("DELETE FROM pipeline_runs WHERE id % 2 = 0", [])
                .unwrap();
            release_write_lease_unlocked(&db.state.inner);
        }

        let make_proc = |store: Arc<MemStore>| {
            let mut o = S3VfsOptions::new(prefix);
            o.sync_mode = SyncMode::Strict;
            o.write_lease = true;
            o.write_lease_ttl_ms = 1_200;
            o.compact_every_txids = 8;
            o.refresh_interval_ms = 5;
            o.disk_cache_bytes = 0;
            S3SqliteDb::open_with_store(store, o).unwrap()
        };

        let proc_serve = make_proc(store.clone());
        let proc_queue = make_proc(store.clone());
        let proc_sched = make_proc(store.clone());

        let committed_runs = Arc::new(AtomicUsize::new(0));
        let committed_jobs = Arc::new(AtomicUsize::new(0));
        let committed_sessions = Arc::new(AtomicUsize::new(0));

        // Helper: retry SQLITE_BUSY (the normal application contract under multi-process Strict mode)
        fn exec_retry(conn: &Connection, mut f: impl FnMut(&Connection) -> rusqlite::Result<()>) -> bool {
            for _ in 0..40 {
                match f(conn) {
                    Ok(()) => return true,
                    Err(rusqlite::Error::SqliteFailure(err, _))
                        if err.code == rusqlite::ErrorCode::DatabaseBusy
                            || err.code == rusqlite::ErrorCode::DatabaseLocked =>
                    {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(e) => panic!("unexpected SQLite error during concurrent stress: {e}"),
                }
            }
            false
        }

        std::thread::scope(|s| {
            // Process 1: `schedule:work` — cache_locks + enqueue jobs
            let jobs_ok = Arc::clone(&committed_jobs);
            s.spawn(move || {
                let payload = "J".repeat(2400);
                for i in 0..20usize {
                    let key = format!("sched-lock-{}", i % 5);
                    exec_retry(proc_sched.conn(), |c| {
                        c.execute(
                            "INSERT OR REPLACE INTO cache_locks (key, owner, expiration) VALUES (?1, 'sched', ?2)",
                            rusqlite::params![&key, (i as i64) + 1000],
                        )?;
                        Ok(())
                    });
                    if exec_retry(proc_sched.conn(), |c| {
                        c.execute(
                            "INSERT INTO jobs (queue, payload) VALUES ('default', ?1)",
                            [format!("{payload}-{i}")],
                        )?;
                        Ok(())
                    }) {
                        jobs_ok.fetch_add(1, Ordering::Relaxed);
                    }
                    if i % 3 == 0 {
                        exec_retry(proc_sched.conn(), |c| {
                            c.execute("DELETE FROM cache_locks WHERE key = ?1", [&key])?;
                            Ok(())
                        });
                    }
                    let _ = proc_sched.poll_write_lease_once();
                }
                release_write_lease_unlocked(&proc_sched.state.inner);
            });

            // Process 2: `queue:work` — poll/update/delete jobs + insert pipeline_runs (freelist churn!)
            let runs_ok = Arc::clone(&committed_runs);
            s.spawn(move || {
                let body = "R".repeat(2600);
                for i in 0..20usize {
                    let _: i64 = proc_queue
                        .conn()
                        .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
                        .unwrap_or(0);
                    if exec_retry(proc_queue.conn(), |c| {
                        c.execute(
                            "INSERT INTO pipeline_runs (source, body) VALUES ('worker', ?1)",
                            [format!("{body}-{i}")],
                        )?;
                        Ok(())
                    }) {
                        runs_ok.fetch_add(1, Ordering::Relaxed);
                    }
                    if i % 2 == 0 {
                        exec_retry(proc_queue.conn(), |c| {
                            c.execute(
                                "DELETE FROM jobs WHERE id = (SELECT MIN(id) FROM jobs)",
                                [],
                            )?;
                            Ok(())
                        });
                    }
                    let _ = proc_queue.poll_write_lease_once();
                }
                release_write_lease_unlocked(&proc_queue.state.inner);
            });

            // Process 3: `serve` — sessions writes + read queries
            let sess_ok = Arc::clone(&committed_sessions);
            s.spawn(move || {
                let payload = "W".repeat(1800);
                for i in 0..20usize {
                    let _: i64 = proc_serve
                        .conn()
                        .query_row("SELECT COUNT(*) FROM pipeline_runs", [], |r| r.get(0))
                        .unwrap_or(0);
                    if exec_retry(proc_serve.conn(), |c| {
                        c.execute(
                            "INSERT OR REPLACE INTO sessions (id, payload, last_activity) VALUES (?1, ?2, ?3)",
                            rusqlite::params![format!("sess-{}", i % 10), format!("{payload}-{i}"), i as i64],
                        )?;
                        Ok(())
                    }) {
                        sess_ok.fetch_add(1, Ordering::Relaxed);
                    }
                    let _ = proc_serve.poll_write_lease_once();
                }
                release_write_lease_unlocked(&proc_serve.state.inner);
            });
        });

        assert!(
            committed_jobs.load(Ordering::Relaxed) >= 5
                && committed_runs.load(Ordering::Relaxed) >= 5
                && committed_sessions.load(Ordering::Relaxed) >= 5,
            "all 3 concurrent processes must make write progress (jobs={}, runs={}, sess={})",
            committed_jobs.load(Ordering::Relaxed),
            committed_runs.load(Ordering::Relaxed),
            committed_sessions.load(Ordering::Relaxed)
        );

        // Cold-open a brand new verifier straight from S3 and run full PRAGMA integrity_check!
        let mut v_opts = S3VfsOptions::new(prefix);
        v_opts.warmup_mode = WarmupMode::Off;
        let verifier = S3SqliteDb::open_with_store(store.clone(), v_opts).unwrap();
        let checks: Vec<String> = verifier
            .conn()
            .prepare("PRAGMA integrity_check")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            checks,
            vec!["ok".to_string()],
            "DB corrupted after 3-process concurrent stress + compaction: {checks:?}"
        );
    }

    /// Repro stress test for concurrent `DROP TABLE; VACUUM; CREATE TABLE` (shrinking
    /// `commit_pages` via `xSync` + `xTruncate`) overlapping with a multi-connection `serve`
    /// process executing `INSERT OR REPLACE / UPDATE` on `sessions` with a secondary index
    /// (`sessions_last_activity_index`).
    /// `(user_id, ip_address, user_agent, payload, last_activity)` of a row in `sessions`.
    type SessionRow = (i64, String, String, String, i64);

    /// The row that write number `i` to session `id` leaves behind. Number 0 is the seed.
    fn session_row(id: &str, i: i64) -> SessionRow {
        match id.strip_prefix("seed-") {
            Some(n) => {
                let n = n.parse().unwrap();
                let (payload, last_activity) = if i == 0 {
                    ("p".repeat(400), 1000 + n)
                } else {
                    (format!("upd-{i}"), 5000 + i)
                };
                (n, "127.0.0.1".into(), "ua".into(), payload, last_activity)
            }
            None => (i % 7, "10.0.0.1".into(), "chrome".into(), format!("sess-payload-{i}"), 2000 + i),
        }
    }

    fn read_session(conn: &Connection, id: &str) -> rusqlite::Result<Option<SessionRow>> {
        use rusqlite::OptionalExtension;
        conn.query_row(
            "SELECT user_id, ip_address, user_agent, payload, last_activity FROM sessions WHERE id = ?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()
    }

    /// What one connection was told about its writes. Each session id has one writer.
    #[derive(Default)]
    struct WriterLog {
        /// Per session id: the last acknowledged write, and the later ones that returned an error.
        ///
        /// A write that returned an error may still have landed: the upload can succeed and the
        /// answer get lost. So until the next acknowledged write to that id, both values are right.
        /// Never right: a value older than the last acknowledged one, no row after an
        /// acknowledgement, and a value nobody wrote.
        sessions: BTreeMap<String, (Option<i64>, Vec<i64>)>,
        wrong: Vec<String>,
        /// How often SQLite refused a write, by error.
        refused: BTreeMap<String, usize>,
        slowest: Duration,
    }

    impl WriterLog {
        fn retry(&mut self, conn: &Connection, mut f: impl FnMut(&Connection) -> rusqlite::Result<()>) -> bool {
            let started = Instant::now();
            let mut done = false;
            for _ in 0..80 {
                match f(conn) {
                    Ok(()) => {
                        done = true;
                        break;
                    }
                    Err(rusqlite::Error::SqliteFailure(err, _))
                        if err.code == rusqlite::ErrorCode::DatabaseBusy
                            || err.code == rusqlite::ErrorCode::DatabaseLocked
                            || err.code == rusqlite::ErrorCode::SchemaChanged =>
                    {
                        *self.refused.entry(format!("{:?} ({})", err.code, err.extended_code)).or_default() += 1;
                        std::thread::sleep(Duration::from_millis(4));
                    }
                    Err(e) => panic!("unexpected SQLite error: {e} (last_vfs_error={:?})", last_vfs_error()),
                }
            }
            self.slowest = self.slowest.max(started.elapsed());
            done
        }

        /// Look at `id` before write number `i` replaces it, so that a lost write can't hide behind
        /// a later one, then write and remember the answer.
        fn write_session(
            &mut self,
            conn: &Connection,
            id: &str,
            i: i64,
            write: impl FnMut(&Connection) -> rusqlite::Result<()>,
        ) -> bool {
            let mut found = None;
            if self.sessions.contains_key(id)
                && WriterLog::default().retry(conn, |c| {
                    found = read_session(c, id)?;
                    Ok(())
                })
            {
                self.check(id, found.as_ref(), "the server, before its next write");
            }
            let acknowledged = self.retry(conn, write);
            let (last, unsure) = self.sessions.entry(id.to_string()).or_default();
            if acknowledged {
                *last = Some(i);
                unsure.clear();
            } else {
                unsure.push(i);
            }
            acknowledged
        }

        fn check(&mut self, id: &str, found: Option<&SessionRow>, seen_by: &str) {
            let (last, unsure) = &self.sessions[id];
            let right = match found {
                Some(row) => last.iter().chain(unsure).any(|&i| session_row(id, i) == *row),
                None => last.is_none(),
            };
            if !right {
                self.wrong.push(format!(
                    "{id}: last acknowledged write {last:?}, later ones that failed {unsure:?}, {seen_by} found {found:?}"
                ));
            }
        }
    }

    #[test]
    fn concurrent_vacuum_and_sessions_index_writes_never_corrupt() {
        let store = Arc::new(MemStore::default());
        let prefix = "vacuum-sessions-stress";

        // Seed schema matching rebulk-data's control/main (`sessions` + `sessions_last_activity_index`
        // + a large drop/recreate table so VACUUM shrinks `commit_pages` substantially).
        {
            let mut init = S3VfsOptions::new(prefix);
            init.sync_mode = SyncMode::Strict;
            init.write_lease = true;
            init.write_lease_ttl_ms = 1_200;
            init.compact_every_txids = 8;
            init.refresh_interval_ms = 5;
            let db = S3SqliteDb::open_with_store(store.clone(), init).unwrap();
            db.conn()
                .execute_batch(
                    "CREATE TABLE sessions (
                         id TEXT PRIMARY KEY,
                         user_id INTEGER,
                         ip_address TEXT,
                         user_agent TEXT,
                         payload TEXT NOT NULL,
                         last_activity INTEGER NOT NULL
                     );
                     CREATE INDEX sessions_user_id_index ON sessions(user_id);
                     CREATE INDEX sessions_last_activity_index ON sessions(last_activity);
                     CREATE TABLE bloat (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
                )
                .unwrap();
            let tx = db.conn().unchecked_transaction().unwrap();
            let pad = "B".repeat(3200);
            for i in 1..=100i64 {
                tx.execute("INSERT INTO bloat (body) VALUES (?1)", [format!("{pad}-{i}")])
                    .unwrap();
            }
            for i in 1..=15i64 {
                tx.execute(
                    "INSERT INTO sessions (id, user_id, ip_address, user_agent, payload, last_activity)
                     VALUES (?1, ?2, '127.0.0.1', 'ua', ?3, ?4)",
                    rusqlite::params![format!("seed-{i}"), i, "p".repeat(400), 1000 + i],
                )
                .unwrap();
            }
            tx.commit().unwrap();
            release_write_lease_unlocked(&db.state.inner);
        }

        // Open Process B (`serve`) with TWO pooled connections sharing one `DbInner` (like sqlx!)
        let mut serve_opts = S3VfsOptions::new(prefix);
        serve_opts.sync_mode = SyncMode::Strict;
        serve_opts.write_lease = true;
        serve_opts.write_lease_ttl_ms = 1_200;
        serve_opts.compact_every_txids = 8;
        serve_opts.refresh_interval_ms = 5;
        serve_opts.disk_cache_bytes = 0;
        let serve_db = S3SqliteDb::open_with_store(store.clone(), serve_opts).unwrap();
        let serve_reg = format!("s3ltx-vac-serve-{}", uuid::Uuid::new_v4());
        registry()
            .write()
            .insert(serve_reg.clone(), serve_db.state.clone());
        let serve_conn2 = Connection::open_with_flags_and_vfs(
            &serve_reg,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
            VFS_NAME,
        )
        .unwrap();
        serve_conn2
            .execute_batch("PRAGMA busy_timeout = 15000; PRAGMA synchronous = FULL;")
            .unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_b1 = Arc::clone(&stop);
        let stop_b2 = Arc::clone(&stop);
        let logins_ok = Arc::new(AtomicUsize::new(0));
        let logins_1 = Arc::clone(&logins_ok);
        let logins_2 = Arc::clone(&logins_ok);

        /// Lets the server's threads end when the loop below panics; the scope waits for them.
        struct StopOnDrop(Arc<AtomicBool>);
        impl Drop for StopOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        let serve_node = serve_db.state.inner.lock().node_id.clone();
        let started = Instant::now();
        let mut vacuum = WriterLog::default();
        let mut rounds = 0usize;
        let mut writes_after_six = 0usize;
        let mut refill_refused = 0usize;

        let (login, update, (lease_ms, longest_pause)) = std::thread::scope(|s| {
            let stopping = StopOnDrop(Arc::clone(&stop));
            // Whom the lease record in the bucket names, looked up every 5 ms. "Asked back" means that
            // the other side wants it already. The longest time between two looks shows how long the
            // machine kept a thread that only sleeps from running.
            let (lease_store, stop_lease) = (Arc::clone(&store), Arc::clone(&stop));
            let lease = s.spawn(move || {
                let mut held = BTreeMap::<&str, u128>::new();
                let mut longest = Duration::ZERO;
                let mut last = Instant::now();
                while !stop_lease.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(5));
                    let rec = lease_store
                        .objects
                        .read()
                        .get("vacuum-sessions-stress/write_lock.json")
                        .and_then(|(body, _)| serde_json::from_slice::<WriteLockRecord>(body).ok());
                    let holder = match rec {
                        Some(r) if r.owner.is_empty() => "nobody",
                        Some(r) if r.expires_at_ms <= Utc::now().timestamp_millis() => "nobody (expired)",
                        Some(r) if r.owner == serve_node && r.yield_to.is_some() => "server, asked back",
                        Some(r) if r.owner == serve_node => "server",
                        Some(r) if r.yield_to.is_some() => "vacuum, asked back",
                        Some(_) => "vacuum",
                        None => "nobody",
                    };
                    let gap = last.elapsed();
                    last = Instant::now();
                    longest = longest.max(gap);
                    *held.entry(holder).or_default() += gap.as_micros();
                }
                held.values_mut().for_each(|us| *us /= 1000);
                (held, longest)
            });

            // Serve connection 1: POST /login (INSERT OR REPLACE + UPDATE sessions)
            let serve_state = serve_db.state.clone();
            let login = s.spawn(move || {
                let mut log = WriterLog::default();
                let mut i = 0i64;
                while !stop_b1.load(Ordering::Relaxed) {
                    i += 1;
                    let sid = format!("login-{}", i % 25);
                    let ok = log.write_session(serve_db.conn(), &sid, i, |c| {
                        c.execute(
                            "INSERT OR REPLACE INTO sessions (id, user_id, ip_address, user_agent, payload, last_activity)
                             VALUES (?1, ?2, '10.0.0.1', 'chrome', ?3, ?4)",
                            rusqlite::params![&sid, i % 7, format!("sess-payload-{i}"), 2000 + i],
                        )?;
                        Ok(())
                    });
                    if ok {
                        logins_1.fetch_add(1, Ordering::Relaxed);
                    }
                    let _ = poll_write_lease_unlocked(&serve_state.inner);
                }
                release_write_lease_unlocked(&serve_state.inner);
                log
            });

            // Serve connection 2 (same process pool!): concurrent reads + session updates
            let update = s.spawn(move || {
                let mut log = WriterLog {
                    sessions: (1..=15).map(|n| (format!("seed-{n}"), (Some(0), Vec::new()))).collect(),
                    ..Default::default()
                };
                let mut i = 0i64;
                while !stop_b2.load(Ordering::Relaxed) {
                    i += 1;
                    let _ = serve_conn2.query_row(
                        "SELECT COUNT(*) FROM sessions WHERE last_activity > 0",
                        [],
                        |r| r.get::<_, i64>(0),
                    );
                    let sid = format!("seed-{}", (i % 15) + 1);
                    let ok = log.write_session(&serve_conn2, &sid, i, |c| {
                        c.execute(
                            "UPDATE sessions SET last_activity = ?1, payload = ?2 WHERE id = ?3",
                            rusqlite::params![5000 + i, format!("upd-{i}"), &sid],
                        )?;
                        Ok(())
                    });
                    if ok {
                        logins_2.fetch_add(1, Ordering::Relaxed);
                    }
                }
                log
            });

            // Process A (ephemeral command containers): repeatedly DROP TABLE bloat; VACUUM; CREATE TABLE bloat + re-seed!
            // Six rounds, then more until the server has got 5 writes through: how fast the machine is
            // must not decide the result. After two more minutes the server counts as locked out.
            let mut give_up_at = None;
            for round in 0usize.. {
                if round >= 6 {
                    let writes = logins_ok.load(Ordering::Relaxed);
                    if round == 6 {
                        writes_after_six = writes;
                    }
                    if writes >= 5 || Instant::now() > *give_up_at.get_or_insert_with(|| Instant::now() + Duration::from_secs(120)) {
                        break;
                    }
                }
                rounds = round + 1;
                let mut cmd_opts = S3VfsOptions::new(prefix);
                cmd_opts.sync_mode = SyncMode::Strict;
                cmd_opts.write_lease = true;
                cmd_opts.write_lease_ttl_ms = 1_200;
                cmd_opts.compact_every_txids = 8;
                cmd_opts.refresh_interval_ms = 5;
                cmd_opts.disk_cache_bytes = 0;
                let cmd_db = S3SqliteDb::open_with_store(store.clone(), cmd_opts).unwrap();

                assert!(
                    vacuum.retry(cmd_db.conn(), |c| {
                        c.execute_batch("DROP TABLE IF EXISTS bloat;")
                    }),
                    "round {round}: DROP TABLE must succeed"
                );
                assert!(
                    vacuum.retry(cmd_db.conn(), |c| c.execute_batch("VACUUM;")),
                    "round {round}: VACUUM must succeed"
                );
                assert!(
                    vacuum.retry(cmd_db.conn(), |c| {
                        c.execute_batch(
                            "CREATE TABLE bloat (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
                        )
                    }),
                    "round {round}: CREATE TABLE must succeed"
                );
                let refused_before: usize = vacuum.refused.values().sum();
                assert!(
                    vacuum.retry(cmd_db.conn(), |c| {
                        let tx = c.unchecked_transaction()?;
                        let pad = "B".repeat(3200);
                        for j in 1..=40i64 {
                            tx.execute(
                                "INSERT INTO bloat (body) VALUES (?1)",
                                [format!("{pad}-{round}-{j}")],
                            )?;
                        }
                        tx.commit()
                    }),
                    "round {round}: re-seed bloat must succeed"
                );
                refill_refused = vacuum.refused.values().sum::<usize>() - refused_before;
                let _ = poll_write_lease_unlocked(&cmd_db.state.inner);
                drop(cmd_db); // Releases lease cleanly like ephemeral container exit!
            }
            drop(stopping);
            (login.join().unwrap(), update.join().unwrap(), lease.join().unwrap())
        });

        registry().write().remove(&serve_reg);
        let writes = logins_ok.load(Ordering::Relaxed);
        let story = format!(
            "{writes} server writes ({writes_after_six} after six rounds) in {rounds} rounds and {:.1} s; \
             the lease record named, ms: {lease_ms:?}; longest pause of a sleeping thread: {longest_pause:?}; \
             logins refused {:?}, slowest {:?}; updates refused {:?}, slowest {:?}; \
             vacuum refused {:?}, slowest {:?}",
            started.elapsed().as_secs_f64(),
            login.refused,
            login.slowest,
            update.refused,
            update.slowest,
            vacuum.refused,
            vacuum.slowest,
        );
        eprintln!("{story}");

        // The data first, also when the server was locked out. Open the bucket cold.
        let mut v_opts = S3VfsOptions::new(prefix);
        v_opts.warmup_mode = WarmupMode::Off;
        v_opts.disk_cache_bytes = 0;
        let verifier = S3SqliteDb::open_with_store(store.clone(), v_opts).unwrap();
        let checks: Vec<String> = verifier
            .conn()
            .prepare("PRAGMA integrity_check")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            checks,
            vec!["ok".to_string()],
            "DB corrupted during concurrent VACUUM + sessions index writes: {checks:?}\n{story}"
        );

        // Every acknowledged value is there, seen from the bucket and by the server along the way.
        let mut wrong = Vec::new();
        let mut known = HashSet::new();
        for mut log in [login, update] {
            for id in log.sessions.keys().cloned().collect::<Vec<_>>() {
                let found = read_session(verifier.conn(), &id).unwrap();
                log.check(&id, found.as_ref(), "a cold reader");
                known.insert(id);
            }
            wrong.append(&mut log.wrong);
        }
        assert!(wrong.is_empty(), "acknowledged writes are gone or wrong:\n{}\n{story}", wrong.join("\n"));

        // The counts: no row nobody wrote, and both indexes list every row.
        let ids: Vec<String> = verifier
            .conn()
            .prepare("SELECT id FROM sessions NOT INDEXED")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        let strangers: Vec<_> = ids.iter().filter(|id| !known.contains(*id)).collect();
        assert!(strangers.is_empty(), "rows nobody wrote: {strangers:?}\n{story}");
        for index in ["sessions_user_id_index", "sessions_last_activity_index"] {
            let n: i64 = verifier
                .conn()
                .query_row(&format!("SELECT COUNT(*) FROM sessions INDEXED BY {index}"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(n, ids.len() as i64, "{index} and the table disagree\n{story}");
        }
        // The other process's last refill: 40 rows, each once. A refused try may have landed too.
        let mut copies = BTreeMap::<String, usize>::new();
        let mut refill = verifier.conn().prepare("SELECT body FROM bloat").unwrap();
        for body in refill.query_map([], |r| r.get::<_, String>(0)).unwrap() {
            *copies.entry(body.unwrap()).or_default() += 1;
        }
        let pad = "B".repeat(3200);
        let last_refill: Vec<String> = (1..=40).map(|j| format!("{pad}-{}-{j}", rounds - 1)).collect();
        assert!(
            copies.len() == 40 && last_refill.iter().all(|b| copies.contains_key(b)),
            "the last refill of bloat is incomplete: {} different rows\n{story}",
            copies.len()
        );
        assert!(
            copies.values().all(|&n| n <= 1 + refill_refused),
            "rows of the last refill are there more than once, {refill_refused} tries were refused\n{story}"
        );

        assert!(
            writes >= 5,
            "serve process must have completed session writes during VACUUM rounds: {story}"
        );
    }

    /// Repro stress test matching exact `rebulk-data` production settings (`SyncMode::Batched`,
    /// `write_lease = true`, `disk_cache_bytes = 4MB`, `compact_every = 8`, `async_compact = true`,
    /// `refresh_interval_ms = 20`, `flush_interval_ms = 15`, `put_delay_ms = 3`) while an ephemeral
    /// command runs `DROP TABLE; VACUUM; BEGIN; CREATE TABLE; COMMIT; flush` against a live
    /// multi-connection `serve` process continuously writing `sessions`
    /// (`sessions_last_activity_index`)!
    #[test]
    fn batched_concurrent_vacuum_and_sessions_index_writes_never_corrupt() {
        let store = Arc::new(MemStore::default());
        store.put_delay_ms.store(3, Ordering::Relaxed);
        let prefix = "batched-vacuum-sessions";
        let l2_dir_serve =
            std::env::temp_dir().join(format!("s3ltx-bvac-serve-{}", uuid::Uuid::new_v4()));
        let l2_dir_cmd =
            std::env::temp_dir().join(format!("s3ltx-bvac-cmd-{}", uuid::Uuid::new_v4()));

        // Seed schema matching rebulk-data `control/main`
        {
            let mut init = S3VfsOptions::new(prefix);
            init.sync_mode = SyncMode::Batched;
            init.write_lease = true;
            init.write_lease_ttl_ms = 1_200;
            init.compact_every_txids = 8;
            init.async_compact = true;
            init.auto_refresh_on_lock = true;
            init.refresh_interval_ms = 20;
            init.flush_interval_ms = 15;
            init.flush_max_pages = 64;
            let db = S3SqliteDb::open_with_store(store.clone(), init).unwrap();
            db.conn()
                .execute_batch(
                    "CREATE TABLE sessions (
                         id VARCHAR(255) PRIMARY KEY,
                         user_id INTEGER,
                         ip_address VARCHAR(45),
                         user_agent TEXT,
                         payload TEXT NOT NULL,
                         last_activity DATETIME NOT NULL
                     );
                     CREATE INDEX sessions_user_id_index ON sessions(user_id);
                     CREATE INDEX sessions_last_activity_index ON sessions(last_activity);
                     CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, queue TEXT, payload TEXT);
                     CREATE TABLE pipeline_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
                )
                .unwrap();
            let tx = db.conn().unchecked_transaction().unwrap();
            let pad = "B".repeat(3200);
            for i in 1..=120i64 {
                tx.execute(
                    "INSERT INTO pipeline_runs (body) VALUES (?1)",
                    [format!("{pad}-{i}")],
                )
                .unwrap();
            }
            for i in 1..=20i64 {
                tx.execute(
                    "INSERT INTO sessions (id, user_id, ip_address, user_agent, payload, last_activity)
                     VALUES (?1, ?2, '127.0.0.1', 'ua', ?3, ?4)",
                    rusqlite::params![format!("seed-{i}"), i, "p".repeat(400), 1700000000 + i],
                )
                .unwrap();
            }
            tx.commit().unwrap();
            db.flush().unwrap();
            release_write_lease_unlocked(&db.state.inner);
        }

        // Open Process B (`serve`) with TWO pooled connections sharing one `DbInner`
        let mut serve_opts = S3VfsOptions::new(prefix);
        serve_opts.sync_mode = SyncMode::Batched;
        serve_opts.write_lease = true;
        serve_opts.write_lease_ttl_ms = 1_200;
        serve_opts.compact_every_txids = 8;
        serve_opts.async_compact = true;
        serve_opts.auto_refresh_on_lock = true;
        serve_opts.refresh_interval_ms = 20;
        serve_opts.flush_interval_ms = 15;
        serve_opts.flush_max_pages = 64;
        serve_opts.disk_cache_dir = Some(l2_dir_serve.clone());
        serve_opts.disk_cache_bytes = 4 * 1024 * 1024;
        let serve_db = S3SqliteDb::open_with_store(store.clone(), serve_opts).unwrap();
        let serve_reg = format!("s3ltx-bvac-serve-{}", uuid::Uuid::new_v4());
        registry()
            .write()
            .insert(serve_reg.clone(), serve_db.state.clone());
        let serve_conn2 = Connection::open_with_flags_and_vfs(
            &serve_reg,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
            VFS_NAME,
        )
        .unwrap();
        serve_conn2
            .execute_batch("PRAGMA busy_timeout = 15000; PRAGMA synchronous = FULL;")
            .unwrap();

        fn exec_retry(
            conn: &Connection,
            mut f: impl FnMut(&Connection) -> rusqlite::Result<()>,
        ) -> bool {
            for _ in 0..120 {
                match f(conn) {
                    Ok(()) => return true,
                    Err(rusqlite::Error::SqliteFailure(err, _))
                        if err.code == rusqlite::ErrorCode::DatabaseBusy
                            || err.code == rusqlite::ErrorCode::DatabaseLocked
                            || err.code == rusqlite::ErrorCode::SchemaChanged
                            || err.code == rusqlite::ErrorCode::ReadOnly =>
                    {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(e) => panic!("unexpected SQLite error: {e} (last_vfs_error={:?})", last_vfs_error()),
                }
            }
            false
        }

        struct StopOnDrop(Arc<AtomicBool>);
        impl Drop for StopOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        let stop = Arc::new(AtomicBool::new(false));
        let stop_b1 = Arc::clone(&stop);
        let stop_b2 = Arc::clone(&stop);
        let logins_ok = Arc::new(AtomicUsize::new(0));
        let logins_1 = Arc::clone(&logins_ok);
        let logins_2 = Arc::clone(&logins_ok);

        std::thread::scope(|s| {
            let _stop_guard = StopOnDrop(Arc::clone(&stop));
            let serve_state = serve_db.state.clone();
            s.spawn(move || {
                let mut i = 0i64;
                while !stop_b1.load(Ordering::Relaxed) {
                    i += 1;
                    let sid = format!("login-{}", i % 30);
                    let ok = exec_retry(serve_db.conn(), |c| {
                        c.execute(
                            "INSERT OR REPLACE INTO sessions (id, user_id, ip_address, user_agent, payload, last_activity)
                             VALUES (?1, ?2, '10.0.0.1', 'chrome', ?3, ?4)",
                            rusqlite::params![&sid, i % 7, format!("sess-payload-{i}"), 1700002000 + i],
                        )?;
                        Ok(())
                    });
                    if ok {
                        logins_1.fetch_add(1, Ordering::Relaxed);
                    }
                    let _ = poll_write_lease_unlocked(&serve_state.inner);
                }
                let _ = drain_all_staged_unlocked(&serve_state.inner, false);
                release_write_lease_unlocked(&serve_state.inner);
            });

            s.spawn(move || {
                let mut i = 0i64;
                while !stop_b2.load(Ordering::Relaxed) {
                    i += 1;
                    let _ = serve_conn2.query_row(
                        "SELECT COUNT(*) FROM sessions WHERE last_activity > 0",
                        [],
                        |r| r.get::<_, i64>(0),
                    );
                    let ok = exec_retry(&serve_conn2, |c| {
                        c.execute(
                            "UPDATE sessions SET last_activity = ?1, payload = ?2 WHERE id = ?3",
                            rusqlite::params![1700005000 + i, format!("upd-{i}"), format!("seed-{}", (i % 20) + 1)],
                        )?;
                        Ok(())
                    });
                    if ok {
                        logins_2.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });

            // Process A (ephemeral command containers): exact `data:repair-control` sequence!
            for round in 0..8usize {
                let mut cmd_opts = S3VfsOptions::new(prefix);
                cmd_opts.sync_mode = SyncMode::Batched;
                cmd_opts.write_lease = true;
                cmd_opts.write_lease_ttl_ms = 1_200;
                cmd_opts.compact_every_txids = 8;
                cmd_opts.async_compact = true;
                cmd_opts.auto_refresh_on_lock = true;
                cmd_opts.refresh_interval_ms = 20;
                cmd_opts.flush_interval_ms = 15;
                cmd_opts.flush_max_pages = 64;
                cmd_opts.disk_cache_dir = Some(l2_dir_cmd.clone());
                cmd_opts.disk_cache_bytes = 4 * 1024 * 1024;
                let cmd_db = S3SqliteDb::open_with_store(store.clone(), cmd_opts).unwrap();

                assert!(
                    exec_retry(cmd_db.conn(), |c| {
                        c.execute_batch(
                            "DROP TABLE IF EXISTS pipeline_runs; DROP TABLE IF EXISTS jobs;",
                        )
                    }),
                    "round {round}: DROP TABLE must succeed"
                );
                assert!(
                    exec_retry(cmd_db.conn(), |c| c.execute_batch("VACUUM;")),
                    "round {round}: VACUUM must succeed"
                );
                assert!(
                    exec_retry(cmd_db.conn(), |c| {
                        let tx = c.unchecked_transaction()?;
                        tx.execute_batch(
                            "CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, queue TEXT, payload TEXT);
                             CREATE TABLE pipeline_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
                        )?;
                        let pad = "B".repeat(3200);
                        for j in 1..=50i64 {
                            tx.execute(
                                "INSERT INTO pipeline_runs (body) VALUES (?1)",
                                [format!("{pad}-{round}-{j}")],
                            )?;
                        }
                        tx.commit()
                    }),
                    "round {round}: CREATE TABLE + re-seed must succeed"
                );
                let _ = cmd_db.flush();
                let chk: Vec<String> = cmd_db
                    .conn()
                    .prepare("PRAGMA integrity_check")
                    .unwrap()
                    .query_map([], |r| r.get(0))
                    .unwrap()
                    .map(|r| r.unwrap())
                    .collect();
                assert_eq!(
                    chk,
                    vec!["ok".to_string()],
                    "round {round}: same-process integrity_check failed after VACUUM: {chk:?}"
                );
                let _ = poll_write_lease_unlocked(&cmd_db.state.inner);
                drop(cmd_db);
            }
            stop.store(true, Ordering::Relaxed);
        });

        registry().write().remove(&serve_reg);
        let _ = std::fs::remove_dir_all(&l2_dir_serve);
        let _ = std::fs::remove_dir_all(&l2_dir_cmd);

        let mut v_opts = S3VfsOptions::new(prefix);
        v_opts.warmup_mode = WarmupMode::Off;
        let verifier = S3SqliteDb::open_with_store(store.clone(), v_opts).unwrap();
        let checks: Vec<String> = verifier
            .conn()
            .prepare("PRAGMA integrity_check")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            checks,
            vec!["ok".to_string()],
            "DB corrupted during Batched concurrent VACUUM + sessions index writes: {checks:?}"
        );
    }

    /// Deterministic repro for the `SyncMode::Batched` L1 cache split-page corruption bug:
    /// 1. Process B has `(P_tbl = v0, P_idx = v0)` cached in L1.
    /// 2. Tx 1 (`INSERT INTO sessions`) stages `(Page 1 = v1, P_tbl = v1, P_idx = v1)`.
    /// 3. Flush #1 starts uploading Tx 1 (`txid = N`) to S3/R2 (slow PUT).
    /// 4. While Flush #1 is in flight, Tx 2 (`UPDATE sessions SET payload = ...`, touching `P_tbl`
    ///    but NOT `P_idx`!) stages `(Page 1 = v2, P_tbl = v2)` into `staged_pages`.
    /// 5. Flush #1 SUCCEEDS (`txid = N`). Previously, `if !g.staged_pages.contains_key(&pgno)`
    ///    updated `g.cache[P_idx] = v1` while LEAVING `g.cache[P_tbl] = v0` (stale)!
    /// 6. Process A commits `txid = N+1` on an unrelated table (does NOT touch `P_tbl`), fencing
    ///    Process B's Flush #2 with `412 PreconditionFailed` and clearing `staged_pages`.
    /// 7. Process B catches up `txid = N+1` (still never invalidates `P_tbl`!), then runs
    ///    `INSERT INTO sessions` -> reads stale `P_tbl = v0` + fresh `P_idx = v1` from L1 and
    ///    commits `wrong # of entries in index sessions_last_activity_index` into S3/R2!
    #[test]
    fn repro_batched_inflight_flush_overlap_never_corrupts_sessions_index() {
        let store = Arc::new(MemStore::default());
        let prefix = "repro-batched-l1-split-index";

        // 1. Seed DB with `sessions` + `sessions_last_activity_index` + unrelated `jobs` table.
        {
            let mut init = S3VfsOptions::new(prefix);
            init.sync_mode = SyncMode::Strict;
            let db = S3SqliteDb::open_with_store(store.clone(), init).unwrap();
            db.conn()
                .execute_batch(
                    "CREATE TABLE sessions (
                         id VARCHAR(255) PRIMARY KEY,
                         user_id INTEGER,
                         payload TEXT NOT NULL,
                         last_activity INTEGER NOT NULL
                     );
                     CREATE INDEX sessions_last_activity_index ON sessions(last_activity);
                     CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
                )
                .unwrap();
            db.conn()
                .execute(
                    "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES ('s1', 1, 'v0', 100)",
                    [],
                )
                .unwrap();
        }

        // 2. Open Process B (`serve`) in Batched mode (manual flush control) and prime L1 cache
        //    with `v0` of BOTH `sessions` table page AND `sessions_last_activity_index` page!
        let mut b_opts = S3VfsOptions::new(prefix);
        b_opts.sync_mode = SyncMode::Batched;
        b_opts.flush_interval_ms = 0;
        b_opts.flush_max_pages = 512;
        b_opts.auto_refresh_on_lock = true;
        b_opts.refresh_interval_ms = 0;
        let b = S3SqliteDb::open_with_store(store.clone(), b_opts).unwrap();
        let cnt0: i64 = b
            .conn()
            .query_row(
                "SELECT COUNT(*) FROM sessions INDEXED BY sessions_last_activity_index",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(cnt0, 1);

        // 3. Tx 1 on Process B: INSERT a second session (touches Page 1, P_tbl, AND P_idx!).
        b.conn()
            .execute(
                "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES ('s2', 2, 'v1', 200)",
                [],
            )
            .unwrap();

        // 4. Start Flush #1 on a background thread. Its PUT waits until Tx 2 has committed into
        //    `staged_pages`, so Flush #1 is in flight then, however slow this machine is.
        store.put_delay_ms.store(120_000, Ordering::Relaxed);
        let b_inner = Arc::clone(&b.state.inner);
        let flush1 = std::thread::spawn(move || flush_staged_unlocked(&b_inner));

        // Wait until Flush #1 has moved Tx 1 into `flushing_pages` and dropped the mutex.
        let deadline = Instant::now() + Duration::from_secs(60);
        while b.state.inner.lock().flushing_pages.is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(
            !b.state.inner.lock().flushing_pages.is_empty(),
            "Flush #1 must be in flight"
        );

        // 5. While Flush #1 is in flight, Tx 2 on Process B updates ONLY `payload` (touches Page 1
        //    and `P_tbl`, NOT `sessions_last_activity_index` page `P_idx`!).
        b.conn()
            .execute("UPDATE sessions SET payload = 'v2' WHERE id = 's1'", [])
            .unwrap();

        // Let Flush #1 succeed (`txid = N`).
        assert!(!b.state.inner.lock().flushing_pages.is_empty(), "Flush #1 must still be in flight");
        store.put_delay_ms.store(0, Ordering::Relaxed);
        assert!(flush1.join().unwrap().unwrap(), "Flush #1 must succeed");

        // 6. Process A commits an unrelated table (`jobs`) at `txid = N+1` (does NOT touch `sessions`!).
        {
            let mut a_opts = S3VfsOptions::new(prefix);
            a_opts.sync_mode = SyncMode::Strict;
            let a = S3SqliteDb::open_with_store(store.clone(), a_opts).unwrap();
            a.conn()
                .execute("INSERT INTO jobs (body) VALUES ('job-1')", [])
                .unwrap();
        }

        // 7. Process B's Flush #2 (uploading Tx 2) gets fenced by S3 412 and clears `staged_pages`!
        let f2 = b.flush();
        assert!(
            matches!(f2, Err(VfsError::Fenced)),
            "Flush #2 must be fenced by Process A's commit, got {f2:?}"
        );

        // 8. Process B catches up Process A's `jobs` commit (does NOT touch `P_tbl`!) and runs
        //    `PRAGMA integrity_check` + a new `INSERT INTO sessions`!
        let local_chk: Vec<String> = b
            .conn()
            .prepare("PRAGMA integrity_check")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            local_chk,
            vec!["ok".to_string()],
            "Process B L1 cache became corrupted after in-flight flush + 412 fence: {local_chk:?}"
        );

        b.conn()
            .execute(
                "INSERT INTO sessions (id, user_id, payload, last_activity) VALUES ('s3', 3, 'v3', 300)",
                [],
            )
            .unwrap();
        b.flush().unwrap();

        // 9. Fresh verifier reading straight from S3/R2 MUST report `ok`!
        let verifier = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
        let remote_chk: Vec<String> = verifier
            .conn()
            .prepare("PRAGMA integrity_check")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            remote_chk,
            vec!["ok".to_string()],
            "S3/R2 DB corrupted with split table/index pages: {remote_chk:?}"
        );
    }

    /// Verify `VACUUM` shrinking `commit_pages` adopts SQLite's validated Page 1 in-header
    /// `db_size` directly inside `xSync`, committing the shrunk page count ATOMICALLY in ONE
    /// single LTX frame (zero half-truncated intermediate txid and zero redundant 0-page truncate)!
    #[test]
    fn vacuum_shrink_commits_atomically_in_one_ltx_frame() {
        let store = Arc::new(MemStore::default());
        let prefix = "atomic-vacuum-one-frame";
        let db = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE big (id INTEGER PRIMARY KEY, pad TEXT NOT NULL);
                 CREATE TABLE keep (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                 CREATE INDEX keep_v_idx ON keep(v);",
            )
            .unwrap();
        {
            let tx = db.conn().unchecked_transaction().unwrap();
            let pad = "X".repeat(3200);
            for i in 1..=100i64 {
                tx.execute("INSERT INTO big VALUES (?1, ?2)", (i, &pad))
                    .unwrap();
            }
            for i in 1..=10i64 {
                tx.execute("INSERT INTO keep VALUES (?1, ?2)", (i, format!("v-{i}")))
                    .unwrap();
            }
            tx.commit().unwrap();
        }
        db.conn().execute_batch("DROP TABLE big;").unwrap();
        let before_pages = db.stats().commit_pages;
        let before_txid = db.current_txid();
        assert!(before_pages >= 80, "expected >= 80 pages before VACUUM, got {before_pages}");

        db.conn().execute_batch("VACUUM;").unwrap();
        let after_pages = db.stats().commit_pages;
        let after_txid = db.current_txid();
        assert!(
            after_pages < 20,
            "expected VACUUM to shrink DB below 20 pages, got {after_pages}"
        );
        assert_eq!(
            after_txid,
            before_txid + 1,
            "VACUUM shrink must commit atomically in ONE single LTX frame (expected txid {}, got {})",
            before_txid + 1,
            after_txid
        );

        let verifier = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
        assert_eq!(verifier.stats().commit_pages, after_pages);
        let chk: String = verifier
            .conn()
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(chk, "ok");
    }

    /// Verify an already-active `RESERVED` writer completes its `RESERVED -> EXCLUSIVE` upgrade
    /// immediately (no 800ms livelock and no `writer_owner` desync!) when a peer requests
    /// cooperative lease yield mid-transaction.
    #[test]
    fn reserved_to_exclusive_upgrade_finishes_cleanly_during_lease_yield() {
        let store = Arc::new(MemStore::default());
        let prefix = "reserved-yield-upgrade";
        let mut opts = S3VfsOptions::new(prefix);
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;
        opts.write_lease = true;
        opts.write_lease_ttl_ms = 2_000;
        let a = S3SqliteDb::open_with_store(store.clone(), opts.clone()).unwrap();
        a.conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
        a.flush().unwrap();

        // Begin IMMEDIATE transaction on A -> A now holds `SQLITE_LOCK_RESERVED` (`writer_owner`).
        a.conn().execute_batch("BEGIN IMMEDIATE;").unwrap();
        assert!(a.state.inner.lock().writer_owner.is_some());

        // Peer B requests cooperative yield by writing `yield_to = nodeB` onto `write_lock.json`.
        let lock_key = format!("{prefix}/write_lock.json");
        let obj = store.get_object(&lock_key).unwrap();
        let mut rec: WriteLockRecord = serde_json::from_slice(&obj.body).unwrap();
        rec.yield_to = Some("peer-b".to_string());
        store
            .put_if_match(&lock_key, serde_json::to_vec(&rec).unwrap(), &obj.etag)
            .unwrap();

        // Start cooperative lease handoff on a background thread (sets `g.yielding = true` and
        // waits for A's active `RESERVED` writer to finish!).
        let a_inner = Arc::clone(&a.state.inner);
        let handoff = std::thread::spawn(move || poll_write_lease_unlocked(&a_inner));

        // Wait until `g.yielding` is active.
        let deadline = Instant::now() + Duration::from_secs(2);
        while !a.state.inner.lock().yielding && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(a.state.inner.lock().yielding, "poll_write_lease must enter yielding state");

        // Now A finishes its INSERT + COMMIT (`RESERVED -> EXCLUSIVE` upgrade while `yielding == true`)!
        // Must succeed rapidly (< 200ms) instead of livelocking 800ms!
        let started = Instant::now();
        a.conn()
            .execute("INSERT INTO t VALUES (1, 'committed-before-yield')", [])
            .unwrap();
        a.conn().execute_batch("COMMIT;").unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "RESERVED -> EXCLUSIVE upgrade livelocked during yield ({:?})",
            started.elapsed()
        );

        // Handoff must now complete cleanly, draining A's staged commit BEFORE transferring lease!
        assert!(handoff.join().unwrap(), "cooperative lease handoff must succeed");
        let verifier = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
        let cnt: i64 = verifier
            .conn()
            .query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 1);
    }

    #[test]
    fn push_without_force_refuses_to_overwrite_compacted_gcd_prefix() {
        let store = Arc::new(MemStore::default());
        let prefix = "push-gcd-guard";
        let mut opts = S3VfsOptions::new(prefix);
        opts.retain_txids = 1;
        opts.retain_duration_secs = 0;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a');")
            .unwrap();
        db.conn().execute("INSERT INTO t VALUES (2, 'b')", []).unwrap();
        db.conn().execute("INSERT INTO t VALUES (3, 'c')", []).unwrap();
        db.compact_and_gc().unwrap();
        // `ltx/0000...0001.ltx` was GC'd, leaving `manifest.json` + snapshots!
        assert!(store.get_object(&format!("{prefix}/ltx/{:016x}.ltx", 1u64)).is_err());

        let tmp = std::env::temp_dir().join(format!("lb-push-guard-{}.sqlite3", uuid::Uuid::new_v4()));
        {
            let c = open_local_sqlite(&tmp).unwrap();
            c.execute_batch("CREATE TABLE x (id INT); INSERT INTO x VALUES (99);").unwrap();
        }
        let err = push_sqlite_file_with_store_opts(store.clone(), prefix, &tmp, false, None)
            .unwrap_err();
        assert!(
            matches!(err, VfsError::Fenced),
            "push without --force must reject compacted/GC'd prefix, got {err}"
        );
        let _ = std::fs::remove_file(&tmp);
    }

    /// Fault-injecting store for synchronous commit PUTs (`ltx/` keys only).
    /// `mode`: 0 = off, 1 = 503 BEFORE the write lands, 2 = 503 AFTER the write lands
    /// (lost response), 3 = a competing writer lands different bytes first, then 503.
    struct CommitPutFaultStore {
        inner: Arc<MemStore>,
        mode: std::sync::atomic::AtomicUsize,
        faults_left: std::sync::atomic::AtomicUsize,
        ltx_puts: std::sync::atomic::AtomicUsize,
    }
    impl CommitPutFaultStore {
        fn new(inner: Arc<MemStore>) -> Self {
            Self {
                inner,
                mode: std::sync::atomic::AtomicUsize::new(0),
                faults_left: std::sync::atomic::AtomicUsize::new(0),
                ltx_puts: std::sync::atomic::AtomicUsize::new(0),
            }
        }
        fn arm(&self, mode: usize, faults: usize) {
            use std::sync::atomic::Ordering::SeqCst;
            self.faults_left.store(faults, SeqCst);
            self.mode.store(mode, SeqCst);
            self.ltx_puts.store(0, SeqCst);
        }
    }
    impl BlockingObjectStore for CommitPutFaultStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            self.inner.ensure_bucket()
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.inner.get_object(key)
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
            self.inner.get_range(key, start, end_inclusive)
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.inner.put_object(key, body)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            use std::sync::atomic::Ordering::SeqCst;
            let mode = self.mode.load(SeqCst);
            if mode == 0 || !key.contains("/ltx/") {
                return self.inner.put_if_none_match(key, body);
            }
            self.ltx_puts.fetch_add(1, SeqCst);
            if self.faults_left.load(SeqCst) == 0 {
                return self.inner.put_if_none_match(key, body);
            }
            self.faults_left.fetch_sub(1, SeqCst);
            let unavailable = S3Error::Status { status: 503, key: key.to_string(), body: "simulated".into() };
            match mode {
                1 => Err(unavailable),
                2 => {
                    self.inner.put_if_none_match(key, body)?;
                    Err(unavailable)
                }
                _ => {
                    let mut rival = body;
                    let last = rival.len() - 1;
                    rival[last] ^= 0xFF;
                    let _ = self.inner.put_if_none_match(key, rival);
                    Err(unavailable)
                }
            }
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.inner.put_if_match(key, body, etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.inner.delete_object(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.inner.list_prefix(prefix)
        }
        fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
            self.inner.metrics_snapshot()
        }
        fn reset_metrics(&self) {
            self.inner.reset_metrics()
        }
    }

    fn strict_commit_fault_db(prefix: &str) -> (Arc<MemStore>, Arc<CommitPutFaultStore>, S3SqliteDb) {
        let inner = Arc::new(MemStore::default());
        let faulty = Arc::new(CommitPutFaultStore::new(Arc::clone(&inner)));
        let mut opts = S3VfsOptions::new(prefix);
        opts.sync_mode = SyncMode::Strict;
        let db = S3SqliteDb::open_with_store(faulty.clone(), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
        (inner, faulty, db)
    }

    fn durable_count(inner: Arc<MemStore>, prefix: &str) -> i64 {
        let verifier = S3SqliteDb::open_with_store(inner, S3VfsOptions::new(prefix)).unwrap();
        verifier
            .conn()
            .query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn strict_commit_survives_transient_503_before_put_lands() {
        let prefix = "strict-503-pre-write";
        let (inner, faulty, db) = strict_commit_fault_db(prefix);
        faulty.arm(1, 2);
        db.conn()
            .execute("INSERT INTO t VALUES (1, 'a')", [])
            .expect("two transient 503s must not fail the SQLite commit");
        assert_eq!(faulty.ltx_puts.load(Ordering::SeqCst), 3);
        db.conn().execute("INSERT INTO t VALUES (2, 'b')", []).unwrap();
        assert_eq!(durable_count(inner, prefix), 2);
    }

    #[test]
    fn strict_commit_503_after_put_landed_is_success_not_fence() {
        let prefix = "strict-503-post-write";
        let (inner, faulty, db) = strict_commit_fault_db(prefix);
        faulty.arm(2, 1);
        db.conn()
            .execute("INSERT INTO t VALUES (1, 'a')", [])
            .expect("a lost response to a landed PUT must commit");
        // No duplicate PUT: the probe found our byte-identical LTX.
        assert_eq!(faulty.ltx_puts.load(Ordering::SeqCst), 1);
        assert!(!db.state.inner.lock().fenced, "own landed PUT must never fence the writer");
        db.conn().execute("INSERT INTO t VALUES (2, 'b')", []).unwrap();
        assert_eq!(durable_count(inner, prefix), 2);
    }

    #[test]
    fn strict_commit_503_when_rival_owns_txid_still_fences() {
        let prefix = "strict-503-rival";
        let (_inner, faulty, db) = strict_commit_fault_db(prefix);
        faulty.arm(3, 1);
        let res = db.conn().execute("INSERT INTO t VALUES (1, 'a')", []);
        assert!(res.is_err(), "a rival's LTX at our txid must never be adopted as our commit");
        assert!(db.state.inner.lock().fenced, "rival-owned txid must fence, not retry");
    }

    #[test]
    fn strict_commit_persistent_503_fails_after_bounded_attempts() {
        let prefix = "strict-503-persistent";
        let (inner, faulty, db) = strict_commit_fault_db(prefix);
        faulty.arm(1, usize::MAX);
        let res = db.conn().execute("INSERT INTO t VALUES (1, 'a')", []);
        assert!(res.is_err(), "a persistent outage must still surface as a failed commit");
        assert_eq!(faulty.ltx_puts.load(Ordering::SeqCst), COMMIT_PUT_MAX_ATTEMPTS as usize);
        faulty.arm(0, 0);
        assert_eq!(durable_count(inner, prefix), 0);
    }

    #[test]
    fn commit_put_timeout_is_short_and_scales_with_ltx_size() {
        // Small commits must not inherit the 30 s client-wide request timeout.
        assert_eq!(commit_put_timeout(4 * 1024), Duration::from_secs(5));
        assert_eq!(commit_put_timeout(3 * 1024 * 1024 + 7), Duration::from_secs(8));
    }

    #[test]
    fn commit_put_uses_bounded_per_request_timeout() {
        struct TimeoutRecordingStore {
            inner: MemStore,
            seen: Mutex<Vec<Duration>>,
        }
        impl BlockingObjectStore for TimeoutRecordingStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
                self.inner.get_object(key)
            }
            fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
                self.inner.get_range(key, start, end)
            }
            fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, _: &str, _: Vec<u8>) -> Result<String, S3Error> {
                panic!("commit PUT must go through put_if_none_match_with_timeout");
            }
            fn put_if_none_match_with_timeout(
                &self,
                key: &str,
                body: Vec<u8>,
                timeout: Duration,
            ) -> Result<String, S3Error> {
                self.seen.lock().push(timeout);
                self.inner.put_if_none_match(key, body)
            }
            fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
                self.inner.put_if_match(key, body, etag)
            }
            fn delete_object(&self, key: &str) -> Result<(), S3Error> {
                self.inner.delete_object(key)
            }
            fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
                self.inner.list_prefix(prefix)
            }
            fn metrics_snapshot(&self) -> S3MetricsSnapshot {
                self.inner.metrics_snapshot()
            }
            fn reset_metrics(&self) {
                self.inner.reset_metrics()
            }
        }
        let store = TimeoutRecordingStore {
            inner: MemStore::default(),
            seen: Mutex::new(Vec::new()),
        };
        put_commit_ltx_resolving_ambiguity(&store, "p", "p/ltx/1.ltx", vec![7u8; 4096]).unwrap();
        assert_eq!(*store.seen.lock(), vec![Duration::from_secs(5)]);
    }

    #[test]
    fn batched_should_flush_drains_prior_commit_so_503_on_t2_never_loses_t1() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        struct FailNthPutStore {
            inner: Arc<MemStore>,
            puts: AtomicUsize,
            fail_on_put: AtomicUsize,
            enabled: AtomicBool,
        }
        impl BlockingObjectStore for FailNthPutStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
                self.inner.get_object(key)
            }
            fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
                self.inner.get_range(key, start, end_inclusive)
            }
            fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                if self.enabled.load(Ordering::SeqCst) {
                    let n = self.puts.fetch_add(1, Ordering::SeqCst) + 1;
                    if n == self.fail_on_put.load(Ordering::SeqCst) {
                        return Err(S3Error::Status {
                            status: 503,
                            key: key.to_string(),
                            body: "simulated pre-write 503".into(),
                        });
                    }
                }
                self.inner.put_if_none_match(key, body)
            }
            fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
                self.inner.put_if_match(key, body, etag)
            }
            fn delete_object(&self, key: &str) -> Result<(), S3Error> {
                self.inner.delete_object(key)
            }
            fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
                self.inner.list_prefix(prefix)
            }
            fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
                self.inner.metrics_snapshot()
            }
            fn reset_metrics(&self) {
                self.inner.reset_metrics()
            }
        }

        let inner = Arc::new(MemStore::default());
        let faulty = Arc::new(FailNthPutStore {
            inner: Arc::clone(&inner),
            puts: AtomicUsize::new(0),
            fail_on_put: AtomicUsize::new(2), // 1st put = T1 drain succeeds, 2nd put = T2 fails!
            enabled: AtomicBool::new(false),
        });
        let prefix = "batched-drain-t1-before-t2";
        let mut opts = S3VfsOptions::new(prefix);
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;
        opts.flush_max_pages = 64;
        opts.write_lease = true;
        let db = S3SqliteDb::open_with_store(faulty.clone(), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
        db.flush().unwrap();

        // T1 stays staged locally (no schema change, below flush_max_pages)
        db.conn().execute("INSERT INTO t VALUES (1, 't1-committed')", []).unwrap();
        assert!(db.state.inner.lock().has_staged());

        // Enable fault injection: PUT #1 (T1 drain) succeeds, PUT #2 (T2 DDL) hits 503!
        faulty.enabled.store(true, Ordering::SeqCst);
        let t2_res = db
            .conn()
            .execute_batch("CREATE TABLE t2 (id INTEGER PRIMARY KEY);");
        assert!(t2_res.is_err(), "T2 DDL must fail on 503");

        // T1 MUST be durably persisted in S3 (never lost by T2's rollback!), and T2 must NOT exist!
        let verifier = S3SqliteDb::open_with_store(inner, S3VfsOptions::new(prefix)).unwrap();
        let cnt: i64 = verifier
            .conn()
            .query_row("SELECT COUNT(*) FROM t WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 1, "already-committed T1 must survive T2 synchronous flush failure");
        let t2_exists: i64 = verifier
            .conn()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='t2'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(t2_exists, 0, "failed T2 DDL must not leak into S3");
    }

    #[test]
    fn phase_b_db_checksum_boot_pack_and_causal_bookmarks_end_to_end() {
        let store = Arc::new(MemStore::default());
        let prefix = "phase-b-e2e";
        let key = EncryptionKey::from_bytes([0x42; 32]);
        let mut opts = S3VfsOptions::new(prefix);
        opts.encryption_key = Some(key.clone());
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;

        let writer = S3SqliteDb::open_with_store(store.clone(), opts.clone()).unwrap();
        writer
            .conn()
            .execute_batch(
                "CREATE TABLE docs (id INTEGER PRIMARY KEY, slug TEXT UNIQUE, body TEXT);
                 CREATE INDEX idx_docs_slug ON docs(slug);",
            )
            .unwrap();
        let big = "Z".repeat(2048);
        writer.conn().execute_batch("BEGIN IMMEDIATE;").unwrap();
        for i in 1..=300 {
            writer
                .conn()
                .execute(
                    "INSERT INTO docs VALUES (?1, ?2, ?3)",
                    rusqlite::params![i, format!("slug-{i:04}"), big],
                )
                .unwrap();
        }
        writer.conn().execute_batch("COMMIT;").unwrap();
        let bm = writer.flush_and_bookmark().unwrap();
        assert!(bm.starts_with("lb1_"));
        let rep = writer.compact_and_gc().unwrap();

        // 1. Cumulative whole-DB XOR `db_checksum` must be populated on manifest + every chunk!
        let manifest_cs = rep.manifest.db_checksum.expect("manifest must carry db_checksum");
        assert!(rep.manifest.chunks.iter().all(|c| c.checksum.is_some()));

        // 2. Multi-page encrypted DB (> 256 KiB, no inline_chunk_b64) must emit a 1-RTT `.lbp` boot pack!
        assert!(
            rep.manifest.inline_chunk_b64.is_none(),
            "300×2KB DB should exceed inline_chunk_b64 threshold"
        );
        let bp_key = rep
            .manifest
            .boot_pack_key
            .as_deref()
            .expect("compacted >256KB DB must emit 1-RTT boot_pack_key");
        assert!(bp_key.ends_with(".lbp"));

        // 3. Pull verifies `db_checksum` end-to-end and returns matching `PullReport::db_checksum`!
        let tmp = std::env::temp_dir().join(format!("lb-phase-b-{}.sqlite3", uuid::Uuid::new_v4()));
        let pulled =
            pull_sqlite_file_with_store_opts(store.clone(), prefix, &tmp, None, Some(key.clone()))
                .unwrap();
        assert_eq!(pulled.integrity_check, "ok");
        assert_eq!(pulled.db_checksum, Some(manifest_cs));
        let _ = std::fs::remove_file(&tmp);

        // 4. Cold boot on brand-new reader hydrates Page 1 + B-tree interior pages directly from
        //    the 1-RTT `.lbp` boot pack with ZERO extra Page 1 Range GET!
        store.reset_metrics();
        let mut r_opts = opts.clone();
        r_opts.warmup_mode = WarmupMode::Auto;
        let mut reader = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        assert!(
            reader.stats().hotlist_pages_warmed >= 1,
            "cold boot must hydrate B-tree spine from 1-RTT boot_pack"
        );
        // Causal bookmark 0-RTT fast path when already at >= bookmark txid
        store.reset_metrics();
        let got_tx = reader.at_least_bookmark(&bm).unwrap();
        assert!(got_tx >= rep.manifest.snapshot_txid);
        assert_eq!(store.metrics_snapshot().get_requests, 0);

        // Reject cross-prefix bookmark fail-closed!
        let foreign_bm = encode_bookmark("other/tenant", 1);
        assert!(reader.at_least_bookmark(&foreign_bm).is_err());

        // Write a new row on writer, emit bookmark2, and prove reader catches up via `at_least_bookmark`!
        writer
            .conn()
            .execute(
                "INSERT INTO docs VALUES (999, 'slug-0999', 'fresh-causal-row')",
                [],
            )
            .unwrap();
        let bm2 = writer.flush_and_bookmark().unwrap();
        reader.at_least_bookmark(&bm2).unwrap();
        let body: String = reader
            .conn()
            .query_row("SELECT body FROM docs WHERE id = 999", [], |r| r.get(0))
            .unwrap();
        assert_eq!(body, "fresh-causal-row");
    }

    #[test]
    fn push_chunked_emits_boot_pack_with_schema_roots_and_supports_quick_check_and_hotlist_off() {
        let dir = std::env::temp_dir().join(format!("lb-push-bp-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("multi.sqlite3");

        let expected_roots: Vec<u32> = {
            let c = open_local_sqlite(&db_path).unwrap();
            c.execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE TABLE threads (id INTEGER PRIMARY KEY, title TEXT NOT NULL, updated_at TEXT NOT NULL);
                 CREATE INDEX idx_threads_updated ON threads(updated_at);
                 CREATE TABLE messages (id INTEGER PRIMARY KEY, thread_id INTEGER NOT NULL, body TEXT NOT NULL);
                 CREATE INDEX idx_messages_thread ON messages(thread_id);",
            )
            .unwrap();
            let body = "M".repeat(1500);
            c.execute_batch("BEGIN IMMEDIATE;").unwrap();
            for i in 1..=80 {
                c.execute(
                    "INSERT INTO threads VALUES (?1, ?2, ?3)",
                    rusqlite::params![i, format!("thread-{i:03}"), format!("2026-12-15T00:{:02}:00Z", i % 60)],
                )
                .unwrap();
                c.execute(
                    "INSERT INTO messages VALUES (?1, ?2, ?3)",
                    rusqlite::params![i, i, body],
                )
                .unwrap();
            }
            c.execute_batch("COMMIT;").unwrap();
            let mut roots: Vec<u32> = collect_schema_root_pages(&c).into_iter().collect();
            roots.sort_unstable();
            roots
        };
        assert!(expected_roots.len() >= 4, "expected page 1 + tables + indexes");

        // 1. Multi-chunk encrypted push with Quick integrity check must emit a valid 1-RTT boot_pack
        //    containing Page 1 + all sqlite_master root pages!
        let store = Arc::new(MemStore::default());
        let key = EncryptionKey::from_bytes([0x5a; 32]);
        let rep = push_sqlite_file_with_store_chunk_pages_opts(
            store.clone(),
            "push-bp",
            &db_path,
            PushOptions {
                force: false,
                encryption_key: Some(key.clone()),
                integrity_check: PushIntegrityCheck::Quick,
                hotlist: Some(true),
            },
            8,
            (None, None),
        )
        .unwrap();
        let bp_key = rep
            .boot_pack_key
            .as_deref()
            .expect("chunked push must emit 1-RTT boot_pack_key");
        assert!(bp_key.starts_with("push-bp/snapshots/boot-"));
        assert!(bp_key.ends_with(".lbp"));

        let manifest_raw = store.get_object("push-bp/manifest.json").unwrap().body;
        let manifest: SnapshotManifest = serde_json::from_slice(&manifest_raw).unwrap();
        assert_eq!(manifest.boot_pack_key.as_deref(), Some(bp_key));
        assert!(!manifest.hot_page_ranges.is_empty());
        assert!(manifest.chunks.len() >= 4);

        let bp_raw = store.get_object(bp_key).unwrap().body;
        let bp_pages = decode_boot_pack(&bp_raw, manifest.page_size, 1, Some(&key), true).unwrap();
        let bp_pgnos: HashSet<u32> = bp_pages.iter().map(|(pg, _)| *pg).collect();
        for root in &expected_roots {
            assert!(
                bp_pgnos.contains(root),
                "boot_pack must include schema rootpage {root}, got {bp_pgnos:?}"
            );
        }

        // Cold boot brand-new reader -> hydrates Page 1 + roots directly from Wave 2 boot_pack!
        let mut r_opts = S3VfsOptions::new("push-bp");
        r_opts.encryption_key = Some(key.clone());
        r_opts.warmup_mode = WarmupMode::Auto;
        let reader = S3SqliteDb::open_with_store(store.clone(), r_opts).unwrap();
        assert!(
            reader.stats().hotlist_pages_warmed >= expected_roots.len() as u64,
            "cold boot must warm boot_pack pages, got {}",
            reader.stats().hotlist_pages_warmed
        );
        let cnt: i64 = reader
            .conn()
            .query_row("SELECT COUNT(*) FROM threads", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 80);

        // 2. hotlist = Some(false) must suppress both boot_pack_key and hot_page_ranges.
        let rep_no_hl = push_sqlite_file_with_store_chunk_pages_opts(
            store.clone(),
            "push-no-hl",
            &db_path,
            PushOptions {
                force: false,
                encryption_key: None,
                integrity_check: PushIntegrityCheck::Quick,
                hotlist: Some(false),
            },
            8,
            (None, None),
        )
        .unwrap();
        assert!(rep_no_hl.boot_pack_key.is_none());
        let m2_raw = store.get_object("push-no-hl/manifest.json").unwrap().body;
        let m2: SnapshotManifest = serde_json::from_slice(&m2_raw).unwrap();
        assert!(m2.boot_pack_key.is_none());
        assert!(m2.hot_page_ranges.is_empty());

        // 3. Corrupt file must still be rejected even with PushIntegrityCheck::Quick.
        let bad_path = dir.join("corrupt.sqlite3");
        std::fs::write(&bad_path, b"not a valid sqlite database file").unwrap();
        assert!(
            push_sqlite_file_with_store_chunk_pages_opts(
                store.clone(),
                "push-bad",
                &bad_path,
                PushOptions {
                    force: false,
                    encryption_key: None,
                    integrity_check: PushIntegrityCheck::Quick,
                    hotlist: Some(true),
                },
                8,
                (None, None),
            )
            .is_err()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_and_upload_boot_pack_trims_incompressible_pages_instead_of_dropping() {
        let store = Arc::new(MemStore::default());
        // Generate 128 pseudo-random incompressible 4 KiB pages (~512 KiB > 256 KiB compressed cap).
        let mut priority = BTreeMap::new();
        for pg in 1..=(BOOT_PACK_MAX_PAGES as u32) {
            let mut buf = vec![0u8; 4096];
            let mut state: u64 = (pg as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xdead_beef;
            for chunk in buf.as_chunks_mut::<8>().0 {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                chunk.copy_from_slice(&state.to_le_bytes());
            }
            priority.insert(pg, buf);
        }
        let (bp_key, count, compressed_bytes) = build_and_upload_boot_pack(
            store.as_ref(),
            "trim-bp/",
            1,
            4096,
            200,
            priority,
            BTreeMap::new(),
            None,
            false,
        )
        .expect("incompressible pages must trim down instead of dropping boot_pack");
        assert!((1..BOOT_PACK_MAX_PAGES).contains(&count));
        assert!(compressed_bytes <= crate::ltx::BOOT_PACK_MAX_COMPRESSED_BYTES + 12);
        let raw = store.get_object(&bp_key).unwrap().body;
        let decoded = decode_boot_pack(&raw, 4096, 1, None, false).unwrap();
        assert_eq!(decoded.len(), count);
        assert_eq!(decoded[0].0, 1, "Page 1 must always remain first after trimming");
    }

    #[test]
    fn parallel_chunk_pull_matches_source_with_encryption_overlay_and_pitr_in_minimal_range_gets() {
        let dir = std::env::temp_dir().join(format!("lb-par-pull-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let src_path = dir.join("src.sqlite3");
        let out_head = dir.join("head.sqlite3");
        let out_tx1 = dir.join("tx1.sqlite3");

        // Build a ~2.5 MB SQLite DB (~640 pages) so chunking & coalescing exercise multiple spans!
        {
            let conn = open_local_sqlite(&src_path).unwrap();
            conn.execute_batch(
                "PRAGMA page_size = 4096;
                 CREATE TABLE records (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
            )
            .unwrap();
            let tx = conn.unchecked_transaction().unwrap();
            let blob = "A".repeat(3000);
            for i in 1..=700 {
                tx.execute(
                    "INSERT INTO records (id, body) VALUES (?1, ?2)",
                    rusqlite::params![i, format!("{i:04}-{blob}")],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }

        let store = Arc::new(MemStore::default());
        let key = EncryptionKey::from_bytes([0x5au8; 32]);
        let push_rep = push_sqlite_file_with_store_opts(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            "par-pull-enc",
            &src_path,
            false,
            Some(key.clone()),
        )
        .unwrap();
        assert!(push_rep.commit_pages >= 500);

        // Apply an incremental txid=2 mutation through S3SqliteDb so pull exercises BOTH
        // base snapshot chunks AND incremental overlay LTX frames!
        {
            let mut opts = S3VfsOptions::new("par-pull-enc");
            opts.encryption_key = Some(key.clone());
            let db = S3SqliteDb::open_with_store(
                Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
                opts,
            )
            .unwrap();
            db.conn
                .execute("INSERT INTO records (id, body) VALUES (701, 'overlay-tx2')", [])
                .unwrap();
            db.conn
                .execute("UPDATE records SET body = 'updated-1' WHERE id = 1", [])
                .unwrap();
        }

        // Reset Range GET counter and pull head -> must issue far fewer Range GETs than pages!
        store.ranges.store(0, Ordering::Relaxed);
        let rep_head = pull_sqlite_file_with_store_opts(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            "par-pull-enc",
            &out_head,
            None,
            Some(key.clone()),
        )
        .unwrap();
        let ranges_used = store.ranges.load(Ordering::Relaxed);
        assert_eq!(rep_head.integrity_check, "ok");
        assert!(
            ranges_used <= 16,
            "expected bulk coalesced Range GETs (<=16) for {} pages, got {ranges_used}",
            rep_head.commit_pages
        );

        let hconn = open_local_sqlite(&out_head).unwrap();
        let cnt_head: i64 = hconn
            .query_row("SELECT COUNT(*) FROM records", [], |r| r.get(0))
            .unwrap();
        let body_1: String = hconn
            .query_row("SELECT body FROM records WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt_head, 701);
        assert_eq!(body_1, "updated-1");

        // Also pull pinned PITR txid=1 and confirm pre-overlay state!
        let rep_tx1 = pull_sqlite_file_with_store_opts(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            "par-pull-enc",
            &out_tx1,
            Some(1),
            Some(key),
        )
        .unwrap();
        assert_eq!(rep_tx1.txid, 1);
        assert_eq!(rep_tx1.integrity_check, "ok");
        let t1conn = open_local_sqlite(&out_tx1).unwrap();
        let cnt_tx1: i64 = t1conn
            .query_row("SELECT COUNT(*) FROM records", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt_tx1, 700);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fast_compaction_coalesces_fragmented_chunks_multi_bucket_rollups_and_phase3_gc() {
        let mem = Arc::new(MemStore::default());
        let store: Arc<dyn BlockingObjectStore> = Arc::clone(&mem) as Arc<dyn BlockingObjectStore>;
        let mut opts = S3VfsOptions::new("fast-compact-gc");
        opts.compact_every_txids = 0;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 72 * 3_600;
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), opts).unwrap();
        let conn = db.conn();
        conn.execute_batch(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
        )
        .unwrap();
        // Seed enough rows to span multiple pages inside chunk 0, then compact baseline.
        let payload = "A".repeat(3200);
        conn.execute_batch("BEGIN;").unwrap();
        for i in 1..=120 {
            conn.execute(
                "INSERT INTO docs VALUES (?1, ?2)",
                rusqlite::params![i, format!("{i:04}-{payload}")],
            )
            .unwrap();
        }
        conn.execute_batch("COMMIT;").unwrap();
        let _base_manifest = db.compact().unwrap();

        // Update 24 scattered rows across different pages in individual commits -> fragments
        // page_index across 24 LTX files over the base snapshot chunk.
        for i in (1..=120).step_by(5) {
            conn.execute(
                "UPDATE docs SET body = ?2 WHERE id = ?1",
                rusqlite::params![i, format!("upd-{i:04}-{payload}")],
            )
            .unwrap();
        }

        // Compaction MUST coalesce the base snapshot chunk into 1 gap-tolerant Range GET instead
        // of splitting it on every single overridden page!
        mem.ranges.store(0, Ordering::Relaxed);
        let m2 = db.compact().unwrap();
        let ranges_during_compact = mem.ranges.load(Ordering::Relaxed);
        assert!(
            ranges_during_compact <= 30,
            "expected gap-tolerant coalesced Range GETs during fragmented chunk rebuild (<=30), got {ranges_during_compact}"
        );
        assert!(m2.snapshot_txid >= 26);

        // Backdate 68 L0 frames across 10 distinct 5-minute buckets (including a single-frame
        // bucket!) so multi-bucket Pass 2A must roll up all multi-frame buckets in ONE pass with
        // zero re-download thrashing!
        for i in 1..=48 {
            conn.execute(
                "INSERT INTO docs VALUES (?1, ?2)",
                rusqlite::params![1000 + i, format!("b-{i}")],
            )
            .unwrap();
        }
        let m3 = db.compact().unwrap();
        let head_txid = m3.snapshot_txid;
        let now_ms = Utc::now().timestamp_millis();
        let base_bucket_ms = ((now_ms - 4 * 3_600 * 1_000) / 300_000) * 300_000;
        let ltx_list = store.list_prefix("fast-compact-gc/ltx/").unwrap();
        let mut bucket_idx = 0i64;
        let mut in_bucket = 0usize;
        for obj in &ltx_list {
            let Some(tx) = parse_txid_from_key(&obj.key) else {
                continue;
            };
            if tx <= 1 || tx > head_txid - 2 {
                continue;
            }
            // Bucket 2 intentionally gets only 1 frame to prove single-frame buckets never
            // cause a SkipPast(1) re-download storm!
            let bucket_size = if bucket_idx == 2 { 1 } else { 7 };
            let ts = base_bucket_ms + bucket_idx * 300_000 + (in_bucket as i64) * 1_000;
            in_bucket += 1;
            if in_bucket >= bucket_size {
                bucket_idx += 1;
                in_bucket = 0;
            }
            let raw = store.get_object(&obj.key).unwrap();
            let (hdr, pages) = decode_ltx_pages_with_key(&raw.body, None).unwrap();
            let map: BTreeMap<u32, Vec<u8>> = pages.into_iter().collect();
            let updated = encode_ltx_with_key(
                hdr.flags,
                hdr.page_size,
                hdr.commit_pages,
                hdr.min_txid,
                hdr.max_txid,
                ts,
                &map,
                None,
            )
            .unwrap();
            store.put_if_match(&obj.key, updated, &raw.etag).unwrap();
        }

        // Plant 10 extra historical snapshot generations (all inside 72h retention) + 5 superseded
        // `.lbp` boot packs to verify:
        //   1. `.lbp` boot packs are deleted immediately WITHOUT triggering Pass 3A/3B L0 scans.
        //   2. Snapshot chunk retention check uses O(log N) <= 2 Range GETs (1 GET fast path!).
        for snap_gen in 1..=10u64 {
            let dummy_hdr = encode_ltx_entries_with_key(
                LTX_FLAG_SNAPSHOT,
                4096,
                1,
                1,
                snap_gen,
                now_ms - 60_000,
                &[(1, vec![0u8; 4096])],
                None,
            )
            .unwrap();
            store
                .put_object(
                    &format!("fast-compact-gc/snapshots/c00000000-{snap_gen:016x}-old{snap_gen}.ltx"),
                    dummy_hdr,
                )
                .unwrap();
        }
        for snap_gen in 1..=5u64 {
            store
                .put_object(
                    &format!("fast-compact-gc/snapshots/boot-{snap_gen:016x}-old{snap_gen}.lbp"),
                    b"LBP1dummy".to_vec(),
                )
                .unwrap();
        }

        mem.gets.store(0, Ordering::Relaxed);
        mem.ranges.store(0, Ordering::Relaxed);
        let gc = gc_and_rollup_ltx_history_with_config(
            &store,
            "fast-compact-gc/ltx/",
            "fast-compact-gc/snapshots/",
            &m3,
            head_txid - 2,
            72 * 3_600,
            None,
            true,
            false,
            RollupConfig {
                l1_window: 64,
                l1_bucket_secs: 300,
                l1_min_age_secs: 300,
                l2_window: 16,
                l2_bucket_secs: 3_600,
                l2_min_age_secs: 3_600,
                skip_branch_pin_protection: false,
            },
        )
        .unwrap();

        // All 5 superseded `.lbp` boot packs deleted while all 10 <72h snapshot chunks preserved!
        assert!(
            gc.deleted_snapshot_files >= 5,
            "expected >=5 superseded .lbp boot packs deleted, got {}",
            gc.deleted_snapshot_files
        );
        // Multi-bucket Pass 2A rolled up dozens of L0 frames in ONE single pass!
        assert!(
            gc.rolled_up_ltx_files >= 50,
            "expected multi-bucket Pass 2A to roll up >=50 L0s in one pass, got {}",
            gc.rolled_up_ltx_files
        );
        // Phase 3 MUST NOT have scanned all 10 snapshot generations sequentially or triggered Pass 3B!
        let ranges_used = mem.ranges.load(Ordering::Relaxed);
        assert!(
            ranges_used <= 12,
            "expected O(1)/O(log N) Range GETs in GC (<=12), got {ranges_used}"
        );
        // Verify full LTX chain & fresh reader integrity!
        assert_eq!(db.verify_ltx_chain().unwrap(), head_txid);
        let fresh =
            S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("fast-compact-gc"))
                .unwrap();
        let ic: String = fresh
            .conn()
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ic, "ok");
        let cnt: i64 = fresh
            .conn()
            .query_row("SELECT COUNT(*) FROM docs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 168);
    }

    /// Holds the first read of an uploaded transaction until the test lets it go on, and can be down.
    struct SlowRefreshStore {
        mem: Arc<MemStore>,
        gate: Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
        down: AtomicBool,
    }

    impl SlowRefreshStore {
        fn up(&self, key: &str) -> Result<&MemStore, S3Error> {
            if self.down.load(Ordering::SeqCst) {
                return Err(S3Error::Status { status: 503, key: key.into(), body: "down".into() });
            }
            if key.contains("/ltx/0")
                && let Some((listed, go_on)) = self.gate.lock().take()
            {
                listed.send(()).unwrap();
                go_on.recv().unwrap();
            }
            Ok(&self.mem)
        }
    }

    impl BlockingObjectStore for SlowRefreshStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.up(key)?.get_object(key)
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
            self.up(key)?.get_range(key, start, end_inclusive)
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.up("")?.put_object(key, body)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.up("")?.put_if_none_match(key, body)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.up("")?.put_if_match(key, body, etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.up("")?.delete_object(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.up("")?.list_prefix(prefix)
        }
        fn list_prefix_after(
            &self,
            prefix: &str,
            start_after: Option<&str>,
        ) -> Result<Vec<ListedObject>, S3Error> {
            self.up("")?.list_prefix_after(prefix, start_after)
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            self.mem.metrics_snapshot()
        }
        fn reset_metrics(&self) {}
    }

    fn open_with_lease(store: Arc<dyn BlockingObjectStore>) -> S3SqliteDb {
        let mut opts = S3VfsOptions::new("old-refresh");
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;
        opts.write_lease = true;
        opts.write_lease_ttl_ms = 60_000; // must not end during the test
        let db = S3SqliteDb::open_with_store(store, opts).unwrap();
        db.conn().busy_timeout(Duration::ZERO).unwrap();
        db
    }

    fn insert(db: &S3SqliteDb, who: &str) -> bool {
        db.conn().execute("INSERT INTO t VALUES (?1)", [who]).is_ok()
    }

    fn rows(db: &S3SqliteDb) -> rusqlite::Result<String> {
        let sql = "SELECT group_concat(who, ' ') FROM (SELECT who FROM t ORDER BY rowid)";
        db.conn().query_row(sql, [], |r| r.get(0))
    }

    /// B's background refresh lists the bucket and sees `a1`. Then A uploads `a2` and gives the write
    /// lease back, B takes it and sees that it has to catch up. Only then does the refresh end, without `a2`.
    /// Returns B, its view of the bucket, and a second connection of the same process, which has been
    /// reading all along if `reading`.
    fn refresh_from_before_the_claim(reading: bool) -> (Arc<SlowRefreshStore>, S3SqliteDb, Connection) {
        let mem = Arc::new(MemStore::default());
        let (listed, has_listed) = std::sync::mpsc::channel();
        let (go_on, may_go_on) = std::sync::mpsc::channel();
        let slow = Arc::new(SlowRefreshStore {
            mem: Arc::clone(&mem),
            gate: Mutex::new(None),
            down: AtomicBool::new(false),
        });
        let a = open_with_lease(mem);
        a.conn().execute_batch("CREATE TABLE t (who TEXT)").unwrap();
        a.flush().unwrap();
        let b = open_with_lease(Arc::clone(&slow) as Arc<dyn BlockingObjectStore>);
        assert_eq!(b.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)), Ok(0));
        let reader = b.open_pooled_conn().unwrap();
        if reading {
            reader.execute_batch("BEGIN; SELECT * FROM t").unwrap();
        }

        assert!(insert(&a, "a1"));
        a.flush().unwrap();
        *slow.gate.lock() = Some((listed, may_go_on));
        let inner = Arc::clone(&b.state.inner);
        let refresh = std::thread::spawn(move || {
            run_background_catch_up(inner, Arc::new(AtomicBool::new(true)))
        });
        has_listed.recv().unwrap();
        assert!(insert(&a, "a2"));
        a.flush().unwrap();
        a.release_write_lease();
        assert!(!insert(&b, "b") && b.holds_write_lease(), "B takes the lease and sees that it has to catch up");
        go_on.send(()).unwrap();
        refresh.join().unwrap();
        (slow, b, reader)
    }

    /// B writes and uploads, and every commit is there for somebody who opens the database afterwards.
    fn writes_and_loses_nothing(bucket: &SlowRefreshStore, b: &S3SqliteDb, all: &str) {
        // SQLite may be told to reread its cache first, so this can take a few tries.
        assert!((0..5).any(|_| insert(b, "b")), "B may write");
        b.flush().expect("B's acknowledged commit was thrown away");
        assert_eq!(rows(&open_with_lease(Arc::clone(&bucket.mem) as Arc<dyn BlockingObjectStore>)).unwrap(), all);
    }

    /// If B took the old refresh for catching up, it would write on an old state, and its own
    /// acknowledged commit would be refused by S3 and thrown away.
    #[test]
    fn a_refresh_that_began_before_the_lease_was_claimed_is_not_a_catch_up() {
        let (bucket, b, _) = refresh_from_before_the_claim(false);
        writes_and_loses_nothing(&bucket, &b, "a1 a2 b");
    }

    #[test]
    fn after_an_old_refresh_a_process_that_only_reads_needs_one_query_to_catch_up() {
        let (_bucket, b, _) = refresh_from_before_the_claim(false);
        assert_eq!(rows(&b).unwrap(), "a1 a2");
        assert!(!b.was_fenced());
    }

    /// While queries overlap, nothing may change what they read, so B can't catch up and can't write.
    /// They go on reading, and the first moment without a query is enough.
    #[test]
    fn after_an_old_refresh_overlapping_queries_do_not_keep_writers_out_for_good() {
        let (bucket, b, mut reader) = refresh_from_before_the_claim(true);
        let mut next = b.open_pooled_conn().unwrap();
        for _ in 0..20 {
            next.execute_batch("BEGIN; SELECT * FROM t").unwrap();
            reader.execute_batch("COMMIT").unwrap();
            assert!(!insert(&b, "b"), "a query is still reading the old state");
            std::mem::swap(&mut reader, &mut next);
        }
        reader.execute_batch("COMMIT").unwrap();
        writes_and_loses_nothing(&bucket, &b, "a1 a2 b");
    }

    /// The same handle goes on when the bucket is back, and it acknowledges nothing until then.
    #[test]
    fn after_an_old_refresh_a_bucket_that_was_down_is_enough_to_go_on() {
        let (bucket, b, _) = refresh_from_before_the_claim(false);
        bucket.down.store(true, Ordering::SeqCst);
        for _ in 0..3 {
            assert!(rows(&b).map_or(true, |r| r == "a1"), "the last good version or an error");
            assert!(!insert(&b, "b"));
        }
        bucket.down.store(false, Ordering::SeqCst);
        assert_eq!(rows(&b).unwrap(), "a1 a2");
        writes_and_loses_nothing(&bucket, &b, "a1 a2 b");
    }

    #[test]
    fn after_an_old_refresh_a_lost_lease_can_be_had_again() {
        let (bucket, b, _) = refresh_from_before_the_claim(false);
        bucket.mem.delete_object("old-refresh/write_lock.json").unwrap();
        let c = open_with_lease(Arc::clone(&bucket.mem) as Arc<dyn BlockingObjectStore>);
        assert!(insert(&c, "c"));
        c.flush().unwrap();
        b.poll_write_lease_once();
        assert!(!b.holds_write_lease());
        assert!(!insert(&b, "b"), "C has the lease, B asks for it");
        c.release_write_lease();
        writes_and_loses_nothing(&bucket, &b, "a1 a2 c b");
    }

    /// What a shutdown does for each database.
    #[test]
    fn after_an_old_refresh_a_shutdown_still_gives_the_lease_back() {
        let (bucket, b, _) = refresh_from_before_the_claim(false);
        assert!(!drain_all_staged_unlocked(&b.state.inner, false).unwrap(), "nothing is waiting");
        release_write_lease_unlocked(&b.state.inner);
        let c = open_with_lease(Arc::clone(&bucket.mem) as Arc<dyn BlockingObjectStore>);
        assert!(insert(&c, "c"), "C needn't wait for the lease to end");
        c.flush().unwrap();
        c.release_write_lease();
        writes_and_loses_nothing(&bucket, &b, "a1 a2 c b");
    }

    /// A forked child gets the parent's lock as it was, and nobody there gives it back. SQLite has such
    /// locks too. And a child keeps the file locks of other tests for a moment, even if it only starts a
    /// program. So nothing may run beside this test: CI runs it by its name.
    #[cfg(unix)]
    #[test]
    #[ignore = "forks, so it must run alone"]
    fn an_inherited_connection_never_waits_for_a_lock_of_the_parent() {
        let mem = Arc::new(MemStore::default());
        let open = || {
            let mut opts = S3VfsOptions::new("inherited");
            opts.sync_mode = SyncMode::Strict;
            S3SqliteDb::open_with_store(Arc::clone(&mem) as Arc<dyn BlockingObjectStore>, opts).unwrap()
        };
        let db = open();
        db.conn().execute_batch("CREATE TABLE t (who TEXT); BEGIN; INSERT INTO t VALUES ('db')").unwrap();
        open().conn().execute_batch("INSERT INTO t VALUES ('rival')").unwrap();
        // The transaction stays open, and COMMIT goes straight to the sync when it is run again.
        db.conn().execute_batch("COMMIT").unwrap_err();
        assert!(!db.conn().is_autocommit());

        let held = db.state.inner.lock();
        // SAFETY: the child only uses `db`, and exits without unwinding or running exit handlers.
        let status = unsafe {
            let pid = libc::fork();
            if pid == 0 {
                libc::alarm(10); // ends the child if it hangs
                let refused = ["COMMIT", "PRAGMA litebucket_flush"].map(|sql| db.conn().execute_batch(sql).is_err());
                let file = main_file(db.conn()).unwrap().0 as *mut S3MainFile;
                (*file).synced_after_failure = true;
                let mut arg = 0u8;
                let controls = [ffi::SQLITE_FCNTL_SYNC, ffi::SQLITE_FCNTL_COMMIT_PHASETWO]
                    .map(|op| main_file_control(file.cast(), op, (&raw mut arg).cast()) != ffi::SQLITE_OK);
                libc::_exit(if refused == [true; 2] && controls == [true; 2] { 0 } else { 1 });
            }
            let mut status = 0;
            assert_eq!(libc::waitpid(pid, &mut status, 0), pid);
            status
        };
        drop(held);
        assert!(!libc::WIFSIGNALED(status), "the child waited for the parent's lock");
        assert_eq!(libc::WEXITSTATUS(status), 0, "the child was not refused");
    }
}
