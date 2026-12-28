//! Gear 1 — Hardened Incremental SQLite WAL-Frame Replicator (Litestream-Parity Sidecar).
//!
//! Lets persistent-disk deployments (Kamal / single VPS) run 100% stock WAL SQLite on local
//! NVMe with zero VFS in the app's hot path while streaming **incremental 4 KB page diffs**
//! directly into LiteBucket's native `LTX1` S3/R2 bucket format (with `If-None-Match: *`
//! monotonic TXID fencing, AES-256-GCM / per-tenant HKDF encryption, timestamp PITR, and
//! instant interoperability with Gear 2 VFS pods, read replicas, `clone`, and `pitr`).
//!
//! ## Production Hardening
//! - **Persistent SQLite WAL read-mark (`BEGIN DEFERRED; SELECT 1`)**: pins SQLite's WAL read
//!   mark at the last synced position so auto-checkpoints can never overwrite unsynced frames.
//! - **Tail-seek incremental reading**: reads only the 32-byte WAL header when idle and seeks
//!   directly to `synced_wal_frames` to checksum & upload only newly appended frames (O(delta)).
//! - **Lossless controlled checkpointing**: once `synced_wal_frames >= checkpoint_threshold_pages`,
//!   runs `PRAGMA wal_checkpoint(TRUNCATE)` and verifies `(busy == 0 && log == synced_wal_frames)`
//!   so the next WAL salt starts cleanly at frame 0 with **zero full-DB re-uploads**.
//! - **Built-in periodic compaction & PITR retention GC**: compacts incremental LTX frames into
//!   snapshot chunks while respecting `retain_txids` and `retain_duration_secs`.
//! - **Strict split-brain fencing**: maps S3 `412 Precondition Failed` directly to
//!   [`VfsError::Fenced`] so a duplicate writer halts cleanly instead of retrying blindly.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, TryRecvError, channel};
use std::time::Instant;

use chrono::Utc;
use litebucket_cas::fork::PerProcess;
use litebucket_cas::{BlockingObjectStore, S3Config, S3Error};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::crypto::{EncryptionKey, sanitize_tenant_id};
use crate::local_snapshot::{
    LocalSnapshot, committed_wal_frames, read_change_counter, read_db_header,
};
use crate::ltx::{
    BOOT_PACK_MAX_PAGES, LTX_FLAG_INCREMENTAL, LTX_FLAG_SNAPSHOT, LTX_HEADER_SIZE, LtxHeader,
    encode_chunk_commit_ltx, encode_ltx_entries_with_key, page_checksum,
};
use crate::ops::discover_remote_head_info_with_store;
use crate::page_index::{DEFAULT_SNAPSHOT_CHUNK_PAGES, SnapshotChunk};
use crate::vfs::{
    DEFAULT_HOTLIST_MAX_PAGES, GrowingBucket, S3SqliteDb, S3VfsOptions, SnapshotManifest, VfsError,
    build_and_upload_boot_pack, encode_hot_page_ranges, first_commit_counts,
    hotlist_enabled_from_env, is_sqlite_btree_structural_page, nothing_there,
    open_existing_local_sqlite, open_local_sqlite, open_local_sqlite_ro, parse_txid_from_key_pub,
    push_sqlite_file_for_replicator, put_empty_manifest, restore_sqlite_file, say_on_stderr,
};

const WAL_MAGIC_LE: u32 = 0x377f_0682;
const WAL_MAGIC_BE: u32 = 0x377f_0683;
pub(crate) const WAL_HEADER_SIZE: usize = 32;
const WAL_FRAME_HEADER_SIZE: usize = 24;
const WAL_POS_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WalHeader {
    big_endian: bool,
    pub(crate) page_size: usize,
    checkpoint_seq: u32,
    salt1: u32,
    salt2: u32,
    cksum1: u32,
    cksum2: u32,
}

/// Process-wide cap on concurrent detached replicator background compaction threads so a
/// multi-tenant restart can never fan out 40+ simultaneous compactions and blow process RSS.
/// Wrapped in [`PerProcess`] so a forked child starts fresh at `0` instead of inheriting parent
/// thread counts that no longer exist in the child.
const MAX_CONCURRENT_REPLICATOR_COMPACTIONS: usize = 4;
static ACTIVE_BG_COMPACTIONS: PerProcess<AtomicUsize> = PerProcess::new();

/// Upper bound on pages tracked in-memory for zero-egress local compaction digests (`2,097,152`
/// pages = 8 GiB at 4 KiB pages = 32 MiB max digest table per database). Databases above this
/// threshold skip in-memory digest tracking (except explicit `passive_shadow` mode) and compact
/// authoritatively from S3 Range GETs.
pub(crate) const MAX_TRACKED_HASH_PAGES: u32 = 2_097_152;

fn active_bg_compactions() -> &'static AtomicUsize {
    ACTIVE_BG_COMPACTIONS.get_or_init(|| AtomicUsize::new(0))
}

fn try_acquire_bg_compaction_slot() -> bool {
    let counter = active_bg_compactions();
    let mut cur = counter.load(Ordering::Acquire);
    while cur < MAX_CONCURRENT_REPLICATOR_COMPACTIONS {
        match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
    false
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct PersistedWalPosition {
    version: u32,
    prefix: String,
    txid: u64,
    commit_pages: u32,
    main_mtime_nanos: Option<u64>,
    main_len: Option<u64>,
    change_counter: Option<u32>,
    wal_header: Option<WalHeader>,
    synced_wal_frames: usize,
    running_wal_cksum: (u32, u32),
    cleanly_truncated: bool,
    restarted_wal: Option<(u32, u32, u32)>,
    /// `main_mtime_nanos` comes from [`settled_file_stamp`]. Older releases took it at once, so a
    /// commit right after it may have left it as it was.
    #[serde(default)]
    stamp_is_settled: bool,
    /// Older releases looked for the `-wal` beside a link to the database, and so missed what was in it.
    #[serde(default)]
    follows_links: bool,
    /// `(dev, ino)` of the resolved database file at the synced position (Unix only). Prevents a
    /// symlink retargeted to a different file (even with identical mtime/size) from hydrating or
    /// serving local compaction pages for the wrong file.
    #[serde(default)]
    main_file_id: Option<(u64, u64)>,
}

/// Optional mutation-testing hooks for [`WalReplicator`] (always all-false in production).
/// Used by `litebucket-sim mutate` to prove our WAL-replicator DST world catches real bugs.
#[derive(Debug, Clone, Copy, Default)]
pub struct WalReplicatorMutantHooks {
    /// Skip main-DB stamp, change-counter, and WAL-frame checksum validation when hydrating
    /// from `<db>-litebucket-pos.json`.
    pub ignore_pos_validation: bool,
    /// Skip acquiring `BEGIN IMMEDIATE` on the write-lock connection before releasing the
    /// read-mark during controlled checkpoints (re-introduces the concurrent-writer race).
    pub skip_checkpoint_write_lock: bool,
    /// Called with the database path inside the controlled-checkpoint window: after the read-mark
    /// is released and before `PRAGMA wal_checkpoint(PASSIVE)`. Lets the simulator attempt a write
    /// at the one moment `BEGIN IMMEDIATE` must block it, instead of hoping a thread lands there.
    pub in_checkpoint_window: Option<fn(&Path)>,
    /// Remember the modification time of the main file without waiting until the next write is
    /// sure to change it.
    pub trust_fresh_stamps: bool,
    /// Forget uploads that got no answer once a look at the bucket finds nothing.
    pub forget_unanswered_puts: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct WalFrame {
    pub(crate) pgno: u32,
    pub(crate) db_size_after_commit: u32,
    pub(crate) page: Vec<u8>,
}

/// Header, committed frames, and the running checksum after the last of them.
pub(crate) type CommittedWal = (WalHeader, Vec<WalFrame>, (u32, u32));

/// Configuration for [`WalReplicator`] controlling checkpointing, compaction, and PITR retention.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WalReplicatorConfig {
    /// Trigger controlled `PRAGMA wal_checkpoint(TRUNCATE)` once this many WAL frames have been
    /// durably synced to S3/R2 (default `1000` ≈ 4 MB; `0` disables automatic checkpointing).
    pub checkpoint_threshold_pages: usize,
    /// Automatically compact LTX frames into snapshot chunks & run GC every N synced transactions
    /// (default `0` in `Default::default()` for unit tests; `64` in [`Self::production`]).
    pub compact_every_txids: u64,
    /// Minimum wall-clock interval in seconds between periodic compactions (`0` = txid-count only,
    /// the default in [`Self::production`] and [`Self::passive_shadow_production`]). Opt-in (e.g.
    /// `3600` = 1 hour) to keep steady-trickle apps from rebuilding 16 MB snapshot chunks every few
    /// minutes.
    pub compact_min_interval_secs: u64,
    /// Hard transaction-count ceiling that overrides `compact_min_interval_secs` during heavy write
    /// bursts so L0 LTX history never grows unbounded (`0` = disabled by default).
    pub compact_max_txids: u64,
    /// Minimum historical LTX transactions retained across compaction GC (default `32`).
    pub retain_txids: u64,
    /// Minimum time-based PITR retention window in seconds (`0` = txid-count only).
    pub retain_duration_secs: u64,
    /// Snapshot chunk size in pages during streamed full bootstraps (`0` = env
    /// `LITEBUCKET_SNAPSHOT_CHUNK_PAGES` or default `4096` ≈ 16 MB).
    pub snapshot_chunk_pages: u32,
    /// Allow overwriting a populated remote DB (`txid > 1`, `>= 64` pages) with a tiny/empty local
    /// DB (`<= 16` pages) on replicator cold start (default `false` to prevent accidental wipes).
    pub allow_destructive_shrink: bool,
    /// Persist incremental WAL replication position in `<db>-litebucket-pos.json` (mode `0600`,
    /// atomic rename) so rolling deploys and process restarts resume incrementally instead of
    /// re-uploading a full database snapshot (default `true`).
    pub persist_position: bool,
    /// Passive shadow replication mode for running safely alongside another primary replicator
    /// (such as Litestream):
    /// - Never runs `PRAGMA wal_checkpoint(...)` or acquires `BEGIN IMMEDIATE` write locks.
    /// - Never holds a persistent WAL read-mark between ticks (so external checkpointers can
    ///   freely truncate/restart the WAL without growth or contention).
    /// - Uses 100% read-only `BEGIN DEFERRED` snapshots even on initial `txid == 1` bootstrap.
    /// - Disables boot-time auto-restore in [`WalReplicatorPool`].
    pub passive_shadow: bool,
    /// Optional directory for storing persisted WAL position bookmark files (e.g.
    /// `/rails/storage/.litebucket-shadow`) instead of placing `<db>-litebucket-pos.json` next
    /// to live SQLite database files.
    pub position_dir: Option<PathBuf>,
    /// Run periodic snapshot compaction & PITR GC on a detached background worker thread instead
    /// of blocking the incremental WAL shipping loop (`true` in [`Self::production`] and
    /// [`Self::passive_shadow_production`], `false` in [`Default::default`] and deterministic
    /// simulators). Keeps WAL RPO at ~2s even while multi-chunk compaction runs.
    pub async_compact: bool,
    /// The `litebucket` program, if that is what runs here. A line about a broken backup names a command only then.
    #[doc(hidden)]
    pub program: Option<PathBuf>,
    /// Only ever upload the first commit of a database that nobody has created before. If there is something already, or if somebody
    /// else was faster, that is [`VfsError::Fenced`].
    #[doc(hidden)]
    pub only_a_new_name: bool,
    /// How long to wait at least between two looks at the backup (default: a minute). For tests.
    #[doc(hidden)]
    pub look_every: Option<std::time::Duration>,
}

impl Default for WalReplicatorConfig {
    fn default() -> Self {
        Self {
            checkpoint_threshold_pages: 1000,
            compact_every_txids: 0,
            compact_min_interval_secs: 0,
            compact_max_txids: 0,
            retain_txids: 32,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 0,
            allow_destructive_shrink: false,
            persist_position: true,
            passive_shadow: false,
            position_dir: None,
            async_compact: false,
            program: None,
            only_a_new_name: false,
            look_every: None,
        }
    }
}

impl WalReplicatorConfig {
    /// Production defaults for `litebucket replicate`: controlled checkpointing every 1,000 WAL
    /// pages (~4 MB), automatic non-blocking background snapshot compaction every 64 synced
    /// transactions (with opt-in `compact_min_interval_secs` / `compact_max_txids` time-gating),
    /// and 7-day (`168h`) time-based PITR retention.
    pub fn production() -> Self {
        Self {
            checkpoint_threshold_pages: 1000,
            compact_every_txids: 64,
            compact_min_interval_secs: 0,
            compact_max_txids: 0,
            retain_txids: 32,
            retain_duration_secs: 168 * 3_600,
            snapshot_chunk_pages: 0,
            allow_destructive_shrink: false,
            persist_position: true,
            passive_shadow: false,
            position_dir: None,
            async_compact: true,
            program: None,
            only_a_new_name: false,
            look_every: None,
        }
    }

    /// Production defaults for passive shadow replication alongside Litestream.
    pub fn passive_shadow_production() -> Self {
        Self {
            checkpoint_threshold_pages: 0,
            passive_shadow: true,
            ..Self::production()
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct WalSyncReport {
    pub prefix: String,
    pub mode: String, // "bootstrap", "incremental_wal", "wal_reset_sync", "noop"
    pub txid: u64,
    pub pages_shipped: usize,
    pub commit_pages: u32,
    pub bytes_uploaded: usize,
    pub wal_frames_synced: usize,
    pub checkpointed: bool,
    pub compacted: bool,
}

fn wal_checksum(data: &[u8], init: (u32, u32), big_endian: bool) -> (u32, u32) {
    let mut s0 = init.0;
    let mut s1 = init.1;
    let mut i = 0;
    while i + 8 <= data.len() {
        let w0 = if big_endian {
            u32::from_be_bytes([data[i], data[i + 1], data[i + 2], data[i + 3]])
        } else {
            u32::from_le_bytes([data[i], data[i + 1], data[i + 2], data[i + 3]])
        };
        let w1 = if big_endian {
            u32::from_be_bytes([data[i + 4], data[i + 5], data[i + 6], data[i + 7]])
        } else {
            u32::from_le_bytes([data[i + 4], data[i + 5], data[i + 6], data[i + 7]])
        };
        s0 = s0.wrapping_add(w0).wrapping_add(s1);
        s1 = s1.wrapping_add(w1).wrapping_add(s0);
        i += 8;
    }
    (s0, s1)
}

fn parse_wal_header(buf: &[u8]) -> Option<WalHeader> {
    if buf.len() < WAL_HEADER_SIZE {
        return None;
    }
    let magic = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let big_endian = match magic {
        WAL_MAGIC_LE => false,
        WAL_MAGIC_BE => true,
        _ => return None,
    };
    let page_size = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]) as usize;
    if page_size < 512 || !page_size.is_power_of_two() || page_size > 65536 {
        return None;
    }
    let checkpoint_seq = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
    let salt1 = u32::from_be_bytes([buf[16], buf[17], buf[18], buf[19]]);
    let salt2 = u32::from_be_bytes([buf[20], buf[21], buf[22], buf[23]]);
    let cksum1 = u32::from_be_bytes([buf[24], buf[25], buf[26], buf[27]]);
    let cksum2 = u32::from_be_bytes([buf[28], buf[29], buf[30], buf[31]]);
    let computed = wal_checksum(&buf[0..24], (0, 0), big_endian);
    if computed != (cksum1, cksum2) {
        return None;
    }
    Some(WalHeader {
        big_endian,
        page_size,
        checkpoint_seq,
        salt1,
        salt2,
        cksum1,
        cksum2,
    })
}

/// Parse valid, checksum-verified, committed frames from a WAL tail slice starting with `init_cksum`.
/// Returns `(committed_frames, end_cksum_after_last_commit)`.
fn parse_wal_tail(
    hdr: &WalHeader,
    tail: &[u8],
    init_cksum: (u32, u32),
    max_frames: usize,
) -> (Vec<WalFrame>, (u32, u32)) {
    let frame_size = WAL_FRAME_HEADER_SIZE + hdr.page_size;
    let mut frames = Vec::new();
    let mut running = init_cksum;
    let mut last_commit_cksum = init_cksum;
    let mut last_commit_len = 0usize;
    let mut offset = 0usize;

    while frames.len() < max_frames && offset + frame_size <= tail.len() {
        let fh = &tail[offset..offset + WAL_FRAME_HEADER_SIZE];
        let page = &tail[offset + WAL_FRAME_HEADER_SIZE..offset + frame_size];
        let pgno = u32::from_be_bytes([fh[0], fh[1], fh[2], fh[3]]);
        let db_size = u32::from_be_bytes([fh[4], fh[5], fh[6], fh[7]]);
        let f_salt1 = u32::from_be_bytes([fh[8], fh[9], fh[10], fh[11]]);
        let f_salt2 = u32::from_be_bytes([fh[12], fh[13], fh[14], fh[15]]);
        let f_cksum1 = u32::from_be_bytes([fh[16], fh[17], fh[18], fh[19]]);
        let f_cksum2 = u32::from_be_bytes([fh[20], fh[21], fh[22], fh[23]]);

        if f_salt1 != hdr.salt1 || f_salt2 != hdr.salt2 || pgno == 0 {
            break;
        }
        running = wal_checksum(&fh[0..8], running, hdr.big_endian);
        running = wal_checksum(page, running, hdr.big_endian);
        if running != (f_cksum1, f_cksum2) {
            break;
        }
        frames.push(WalFrame {
            pgno,
            db_size_after_commit: db_size,
            page: page.to_vec(),
        });
        if db_size > 0 {
            last_commit_len = frames.len();
            last_commit_cksum = running;
        }
        offset += frame_size;
    }

    frames.truncate(last_commit_len);
    (frames, last_commit_cksum)
}

/// Parse all valid, checksum-verified, committed frames from a full SQLite `-wal` byte slice.
pub(crate) fn parse_committed_wal(raw: &[u8]) -> Option<CommittedWal> {
    parse_committed_wal_up_to(raw, usize::MAX)
}

/// The same, but only the first `counted` frames, see [`committed_wal_frames`].
pub(crate) fn parse_committed_wal_up_to(raw: &[u8], counted: usize) -> Option<CommittedWal> {
    let hdr = parse_wal_header(raw)?;
    let (frames, end_cksum) =
        parse_wal_tail(&hdr, &raw[WAL_HEADER_SIZE..], (hdr.cksum1, hdr.cksum2), counted);
    Some((hdr, frames, end_cksum))
}

/// Zero-copy summary of committed WAL frames inside a contiguous `-wal` buffer.
///
/// Stores only `(pgno -> byte offset into raw)` for the latest committed version of each page,
/// avoiding thousands of per-frame `4 KiB` heap allocations when snapshotting a live WAL.
pub(crate) struct ParsedWalOffsets {
    pub(crate) header: WalHeader,
    pub(crate) frames: usize,
    pub(crate) cksum: (u32, u32),
    pub(crate) commit_pages: Option<u32>,
    pub(crate) overlay_offsets: BTreeMap<u32, usize>,
}

/// Zero-copy equivalent of [`parse_committed_wal_up_to`] over the first `counted` WAL frames.
pub(crate) fn parse_committed_wal_offsets_up_to(
    raw: &[u8],
    counted: usize,
) -> Option<ParsedWalOffsets> {
    let hdr = parse_wal_header(raw)?;
    let frame_size = WAL_FRAME_HEADER_SIZE + hdr.page_size;
    let init_cksum = (hdr.cksum1, hdr.cksum2);
    let mut running = init_cksum;
    let mut last_commit_cksum = init_cksum;
    let mut last_commit_frames = 0usize;
    let mut last_commit_pages = None;
    let mut overlay_offsets = BTreeMap::new();
    let mut pending: Vec<(u32, usize)> = Vec::new();
    let mut seen_frames = 0usize;
    let mut offset = WAL_HEADER_SIZE;

    while seen_frames < counted && offset + frame_size <= raw.len() {
        let fh = &raw[offset..offset + WAL_FRAME_HEADER_SIZE];
        let page_off = offset + WAL_FRAME_HEADER_SIZE;
        let page = &raw[page_off..offset + frame_size];
        let pgno = u32::from_be_bytes([fh[0], fh[1], fh[2], fh[3]]);
        let db_size = u32::from_be_bytes([fh[4], fh[5], fh[6], fh[7]]);
        let f_salt1 = u32::from_be_bytes([fh[8], fh[9], fh[10], fh[11]]);
        let f_salt2 = u32::from_be_bytes([fh[12], fh[13], fh[14], fh[15]]);
        let f_cksum1 = u32::from_be_bytes([fh[16], fh[17], fh[18], fh[19]]);
        let f_cksum2 = u32::from_be_bytes([fh[20], fh[21], fh[22], fh[23]]);

        if f_salt1 != hdr.salt1 || f_salt2 != hdr.salt2 || pgno == 0 {
            break;
        }
        running = wal_checksum(&fh[0..8], running, hdr.big_endian);
        running = wal_checksum(page, running, hdr.big_endian);
        if running != (f_cksum1, f_cksum2) {
            break;
        }
        seen_frames += 1;
        pending.push((pgno, page_off));
        if db_size > 0 {
            for (p, off) in pending.drain(..) {
                overlay_offsets.insert(p, off);
            }
            last_commit_frames = seen_frames;
            last_commit_cksum = running;
            last_commit_pages = Some(db_size);
        }
        offset += frame_size;
    }

    Some(ParsedWalOffsets {
        header: hdr,
        frames: last_commit_frames,
        cksum: last_commit_cksum,
        commit_pages: last_commit_pages,
        overlay_offsets,
    })
}

/// Read only the 32-byte WAL header and current file size (O(1) — zero full-WAL allocation!).
fn read_wal_header_and_len(wal_path: &Path) -> Option<(WalHeader, u64)> {
    let mut f = File::open(wal_path).ok()?;
    let len = f.metadata().ok()?.len();
    if len < WAL_HEADER_SIZE as u64 {
        return None;
    }
    let mut hdr_buf = [0u8; WAL_HEADER_SIZE];
    f.read_exact(&mut hdr_buf).ok()?;
    let hdr = parse_wal_header(&hdr_buf)?;
    Some((hdr, len))
}

/// Seek directly to `start_frame` in the `-wal` file and read/verify only newly appended frames,
/// of the first `counted` ones. `None` if this WAL has started over, or if `start_frame` is past them.
fn read_wal_tail_frames(
    wal_path: &Path,
    hdr: &WalHeader,
    start_frame: usize,
    init_cksum: (u32, u32),
    counted: usize,
) -> Option<(Vec<WalFrame>, (u32, u32))> {
    let new_frames = counted.checked_sub(start_frame)?;
    let mut f = File::open(wal_path).ok()?;
    let len = f.metadata().ok()?.len();
    let frame_size = (WAL_FRAME_HEADER_SIZE + hdr.page_size) as u64;
    let start_offset = (WAL_HEADER_SIZE as u64).checked_add((start_frame as u64).checked_mul(frame_size)?)?;
    if len < start_offset + frame_size {
        return Some((Vec::new(), init_cksum));
    }
    // Re-check 32-byte header inside the same FD to guarantee the salt didn't rotate mid-open.
    let mut hdr_buf = [0u8; WAL_HEADER_SIZE];
    f.read_exact(&mut hdr_buf).ok()?;
    let cur_hdr = parse_wal_header(&hdr_buf)?;
    if cur_hdr.salt1 != hdr.salt1 || cur_hdr.salt2 != hdr.salt2 {
        return None;
    }
    f.seek(SeekFrom::Start(start_offset)).ok()?;
    let mut tail = Vec::with_capacity((len - start_offset) as usize);
    f.read_to_end(&mut tail).ok()?;
    Some(parse_wal_tail(hdr, &tail, init_cksum, new_frames))
}

pub(crate) fn normalize_page1_for_vfs(pgno: u32, page: &mut [u8]) {
    if pgno == 1 && page.len() >= 20 {
        if page[18] == 2 {
            page[18] = 1;
        }
        if page[19] == 2 {
            page[19] = 1;
        }
    }
}

/// The file that SQLite uses for the database at `path`: what a link points to, also if there is no such file
/// yet. SQLite keeps `-wal`, `-shm` and `-journal` beside this one, so everything of ours belongs there too.
pub fn real_path(path: &Path) -> PathBuf {
    let mut path = path.to_path_buf();
    // SQLite follows as many.
    for _ in 0..200 {
        if let Ok(real) = path.canonicalize() {
            return real;
        }
        let Ok(target) = path.read_link() else { break };
        path = path.with_file_name("").join(target);
    }
    match (path.with_file_name(".").canonicalize(), path.file_name()) {
        (Ok(dir), Some(name)) => dir.join(name),
        _ => path,
    }
}

fn beside_real_file(db_path: &Path, suffix: &str) -> PathBuf {
    let mut name = real_path(db_path).into_os_string();
    name.push(suffix);
    name.into()
}

pub(crate) fn wal_path_for(db_path: &Path) -> PathBuf {
    beside_real_file(db_path, "-wal")
}

/// Path of the persisted WAL replication position bookmark (`<db_path>-litebucket-pos.json`).
pub fn wal_pos_path_for(db_path: &Path) -> PathBuf {
    beside_real_file(db_path, "-litebucket-pos.json")
}

/// Verify in O(1) (a single 24-byte seek) that the WAL file at `wal_path` still has `hdr` and
/// that the last synced commit frame (`synced_wal_frames`, 1-based) carries the exact expected
/// salt and cumulative checksum.
fn verify_wal_synced_boundary(
    wal_path: &Path,
    hdr: &WalHeader,
    synced_wal_frames: usize,
    expected_cksum: (u32, u32),
) -> bool {
    let Ok(mut f) = File::open(wal_path) else {
        return false;
    };
    let Ok(len) = f.metadata().map(|m| m.len()) else {
        return false;
    };
    if len < WAL_HEADER_SIZE as u64 {
        return false;
    }
    let mut hdr_buf = [0u8; WAL_HEADER_SIZE];
    if f.read_exact(&mut hdr_buf).is_err() {
        return false;
    }
    let Some(cur_hdr) = parse_wal_header(&hdr_buf) else {
        return false;
    };
    if cur_hdr != *hdr {
        return false;
    }
    if synced_wal_frames == 0 {
        return expected_cksum == (hdr.cksum1, hdr.cksum2);
    }
    let frame_size = (WAL_FRAME_HEADER_SIZE + hdr.page_size) as u64;
    let Some(end_offset) =
        (WAL_HEADER_SIZE as u64).checked_add((synced_wal_frames as u64).saturating_mul(frame_size))
    else {
        return false;
    };
    if len < end_offset {
        return false;
    }
    let last_frame_off = end_offset - frame_size;
    if f.seek(SeekFrom::Start(last_frame_off)).is_err() {
        return false;
    }
    let mut fh = [0u8; WAL_FRAME_HEADER_SIZE];
    if f.read_exact(&mut fh).is_err() {
        return false;
    }
    let pgno = u32::from_be_bytes([fh[0], fh[1], fh[2], fh[3]]);
    let db_size = u32::from_be_bytes([fh[4], fh[5], fh[6], fh[7]]);
    let f_salt1 = u32::from_be_bytes([fh[8], fh[9], fh[10], fh[11]]);
    let f_salt2 = u32::from_be_bytes([fh[12], fh[13], fh[14], fh[15]]);
    let f_cksum1 = u32::from_be_bytes([fh[16], fh[17], fh[18], fh[19]]);
    let f_cksum2 = u32::from_be_bytes([fh[20], fh[21], fh[22], fh[23]]);
    pgno != 0
        && db_size > 0
        && f_salt1 == hdr.salt1
        && f_salt2 == hdr.salt2
        && (f_cksum1, f_cksum2) == expected_cksum
}

const PAGE_HASHES_MAGIC: &[u8; 8] = b"LBPH0001";

#[derive(Debug, Clone)]
struct SyncedPageHashes {
    txid: u64,
    page_size: u32,
    hashes: Arc<Vec<[u8; 16]>>,
    /// `true` only when the full digest table originated from a full upload performed in this
    /// session (or a chain of verified increments from it). Legacy on-disk `LBPH0001` `.hashes`
    /// files loaded across restart set this to `false` so they can never authorize local
    /// compaction pages against a different bucket or recreated prefix.
    verified_in_session: bool,
}

pub(crate) fn page_content_hash16(data: &[u8]) -> [u8; 16] {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(data);
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

fn write_page_hashes_atomic(
    path: &Path,
    prefix: &str,
    sp: &SyncedPageHashes,
) -> std::io::Result<()> {
    use sha2::{Digest, Sha256};
    let norm_prefix = prefix.trim_matches('/').as_bytes();
    let mut buf = Vec::with_capacity(
        8 + 4 + norm_prefix.len() + 8 + 4 + 4 + sp.hashes.len() * 16 + 32,
    );
    buf.extend_from_slice(PAGE_HASHES_MAGIC);
    buf.extend_from_slice(&(norm_prefix.len() as u32).to_be_bytes());
    buf.extend_from_slice(norm_prefix);
    buf.extend_from_slice(&sp.txid.to_be_bytes());
    buf.extend_from_slice(&sp.page_size.to_be_bytes());
    buf.extend_from_slice(&(sp.hashes.len() as u32).to_be_bytes());
    for h in sp.hashes.iter() {
        buf.extend_from_slice(h);
    }
    let footer = Sha256::digest(&buf);
    buf.extend_from_slice(&footer);

    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(format!(".tmp.{}.{}", std::process::id(), uuid::Uuid::new_v4().simple()));
    let tmp_path = PathBuf::from(tmp_os);

    // raw open: our own state file.
    let mut opts = OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let mut f = opts.open(&tmp_path)?;
    if let Err(e) = f.write_all(&buf).and_then(|()| f.sync_all()) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(e);
    }
    drop(f);
    if let Err(e) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(e);
    }
    Ok(())
}

fn read_page_hashes(path: &Path, expected_prefix: &str) -> Option<SyncedPageHashes> {
    use sha2::{Digest, Sha256};
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return None;
    }
    // raw open: our own state file.
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let mut f = opts.open(path).ok()?;
    let mut raw = Vec::new();
    f.read_to_end(&mut raw).ok()?;
    if raw.len() < 8 + 4 + 8 + 4 + 4 + 32 {
        return None;
    }
    let (body, footer) = raw.split_at(raw.len() - 32);
    let computed = Sha256::digest(body);
    if computed.as_slice() != footer {
        return None;
    }
    if &body[0..8] != PAGE_HASHES_MAGIC {
        return None;
    }
    let pfx_len = u32::from_be_bytes([body[8], body[9], body[10], body[11]]) as usize;
    let header_end = 12usize.checked_add(pfx_len)?.checked_add(16)?;
    if body.len() < header_end {
        return None;
    }
    let stored_prefix = std::str::from_utf8(&body[12..12 + pfx_len]).ok()?;
    if stored_prefix != expected_prefix.trim_matches('/') {
        return None;
    }
    let off = 12 + pfx_len;
    let txid = u64::from_be_bytes(body[off..off + 8].try_into().ok()?);
    let page_size = u32::from_be_bytes(body[off + 8..off + 12].try_into().ok()?);
    let commit_pages = u32::from_be_bytes(body[off + 12..off + 16].try_into().ok()?) as usize;
    let hash_bytes = &body[header_end..];
    if hash_bytes.len() != commit_pages.checked_mul(16)? {
        return None;
    }
    let (chunks, remainder) = hash_bytes.as_chunks::<16>();
    if !remainder.is_empty() || chunks.len() != commit_pages {
        return None;
    }
    let hashes = Arc::new(chunks.to_vec());
    Some(SyncedPageHashes {
        txid,
        page_size,
        hashes,
        verified_in_session: false,
    })
}

fn write_persisted_position_atomic(pos_path: &Path, pos: &PersistedWalPosition) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(pos)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let mut tmp_os = pos_path.as_os_str().to_os_string();
    tmp_os.push(format!(".tmp.{}.{}", std::process::id(), uuid::Uuid::new_v4().simple()));
    let tmp_path = PathBuf::from(tmp_os);

    // raw open: our own state file.
    let mut opts = OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let mut f = opts.open(&tmp_path)?;
    if let Err(e) = f.write_all(&bytes).and_then(|()| f.sync_all()) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(e);
    }
    drop(f);
    if let Err(e) = std::fs::rename(&tmp_path, pos_path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(e);
    }
    Ok(())
}

fn read_persisted_position(pos_path: &Path) -> Option<PersistedWalPosition> {
    let meta = std::fs::symlink_metadata(pos_path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return None;
    }
    // raw open: our own state file.
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let mut f = opts.open(pos_path).ok()?;
    let mut raw = Vec::new();
    f.read_to_end(&mut raw).ok()?;
    serde_json::from_slice(&raw).ok()
}

/// Prepare a freshly restored local SQLite file for zero-snapshot incremental WAL replication:
/// switches the DB to `PRAGMA journal_mode=WAL` (so opening the app later won't mutate Page 1's
/// journal-mode bytes or file mtime) and records a clean `PersistedWalPosition` bookmark at
/// `(txid, commit_pages)`. Subsequent writes by the app will stream only their WAL delta.
///
/// Only safe while nobody else can open the file. [`crate::restore_sqlite_file`] and
/// [`crate::pull_sqlite_file_for_replication`] do it before the file gets its name.
pub fn prepare_restored_db_for_incremental_sync(
    db_path: &Path,
    prefix: &str,
    txid: u64,
    commit_pages: u32,
) -> Result<(), VfsError> {
    if txid == 0 || !db_path.exists() {
        return Ok(());
    }
    // Somebody has it open. Without a position, the first sync uploads everything.
    if wal_path_for(db_path).exists() {
        return Ok(());
    }
    prepare_unnamed_db(db_path, db_path, prefix, txid, commit_pages)
}

/// The same for a file that will be renamed to `db_path`.
pub(crate) fn prepare_unnamed_db(
    file: &Path,
    db_path: &Path,
    prefix: &str,
    txid: u64,
    commit_pages: u32,
) -> Result<(), VfsError> {
    {
        let conn = open_local_sqlite(file)?;
        let _ = conn.busy_timeout(std::time::Duration::from_millis(250));
        let _: String = conn.query_row("PRAGMA journal_mode=WAL;", [], |r| r.get(0))?;
    }
    let stamp = settled_file_stamp(file);
    let file_id = file_identity(file);
    let cc = read_change_counter(file);
    let pos = PersistedWalPosition {
        version: WAL_POS_VERSION,
        prefix: prefix.trim_matches('/').to_string(),
        txid,
        commit_pages,
        main_mtime_nanos: stamp.map(|s| s.0),
        main_len: stamp.map(|s| s.1),
        change_counter: cc,
        wal_header: None,
        synced_wal_frames: 0,
        running_wal_cksum: (0, 0),
        cleanly_truncated: true,
        restarted_wal: None,
        stamp_is_settled: true,
        follows_links: true,
        main_file_id: file_id,
    };
    if let Err(e) = write_persisted_position_atomic(&wal_pos_path_for(db_path), &pos) {
        tracing::warn!(
            prefix = %prefix,
            path = %db_path.display(),
            error = %e,
            "failed to write post-restore WAL position bookmark (will fall back safely on next sync)"
        );
    }
    Ok(())
}

fn prefix_slash(prefix: &str) -> String {
    let p = prefix.trim_matches('/');
    if p.is_empty() {
        String::new()
    } else {
        format!("{p}/")
    }
}

fn map_put_err(err: S3Error) -> VfsError {
    match err {
        S3Error::PreconditionFailed(_) => VfsError::Fenced,
        other => VfsError::S3(other),
    }
}

#[derive(Debug, Clone)]
enum AmbiguousPageHashUpdate {
    Delta {
        expected_prev_txid: u64,
        page_size: u32,
        commit_pages: u32,
        dirty: Vec<(u32, [u8; 16])>,
    },
    Full(SyncedPageHashes),
}

#[derive(Debug, Clone)]
struct PendingAmbiguousPut {
    txid: u64,
    expected_crc: u64,
    commit_pages: u32,
    next_wal_header: Option<WalHeader>,
    next_synced_wal_frames: usize,
    next_running_wal_cksum: (u32, u32),
    next_main_stamp: Option<(u64, u64)>,
    next_file_id: Option<(u64, u64)>,
    next_cc: Option<u32>,
    next_cleanly_truncated: bool,
    is_full_sync: bool,
    is_delta_reset: bool,
    hash_update: Option<AmbiguousPageHashUpdate>,
}

/// What the bucket holds for the transaction after our last one, if we have uploads for it that got
/// no answer.
#[derive(Clone, Copy, PartialEq, Eq)]
enum NextTransaction {
    /// Nothing yet, or we have no such upload.
    Missing,
    Ours,
    SomebodyElses,
}

/// Where a restore of the newest state begins: the snapshot in the manifest and its pieces. Without a manifest, at commit 1.
#[derive(PartialEq)]
struct Newest {
    txid: u64,
    pieces: Vec<String>,
}

impl Newest {
    fn read(store: &dyn BlockingObjectStore, ps: &str) -> Result<Self, VfsError> {
        let there = match store.get_object(&format!("{ps}manifest.json")) {
            Err(S3Error::NotFound(_)) => return Ok(Self { txid: 0, pieces: Vec::new() }),
            there => there?,
        };
        let m: SnapshotManifest = serde_json::from_slice(&there.body)
            .map_err(|e| VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}"))))?;
        // A branch also uses its parent's. For the bucket, `x//y` and `x/y` are the same.
        let clean = |key: &str| S3Config::validate_and_normalize_key(key).unwrap_or_default();
        let ours = clean(&format!("{ps}snapshots")) + "/";
        let pieces = m.chunks.into_iter().map(|c| c.key).filter(|key| clean(key).starts_with(&ours)).collect();
        Ok(Self { txid: m.snapshot_txid, pieces })
    }

    /// The first file that isn't there. A list can lag behind, so whatever it doesn't have is asked for by its name.
    fn missing(&self, store: &dyn BlockingObjectStore, ps: &str, up_to: u64) -> Result<Option<String>, VfsError> {
        let is_there = |key: &str| match store.get_range(key, 0, 0) {
            Ok(_) => Ok(true),
            Err(S3Error::NotFound(_)) => Ok(false),
            Err(e) => Err(VfsError::S3(e)),
        };
        let commit = |txid: u64| format!("{ps}ltx/{txid:016x}.ltx");
        let first_gap = |from: u64, to: u64| -> Result<Option<String>, VfsError> {
            for txid in from..=to {
                if !is_there(&commit(txid))? {
                    let begins = txid == 1 && self.txid == 0;
                    return Ok(Some(if begins { format!("{ps}manifest.json") } else { commit(txid) }));
                }
            }
            Ok(None)
        };
        let commits = store.list_prefix_after(&format!("{ps}ltx/"), Some(&commit(self.txid)))?.into_iter();
        let commits = commits.filter_map(|o| Some((parse_txid_from_key_pub(&o.key)?, o.key))).filter(|(txid, _)| *txid > self.txid);
        let commits: Vec<(u64, String)> = commits.collect();
        let mut next = self.txid + 1;
        for (txid, key) in &commits {
            let txid = *txid;
            // A merged one is named after its last commit. It follows on from the one before it, only the first may not.
            let merged = key.contains("-l1-") || key.contains("-l2-");
            let from = match merged {
                false => txid,
                true if next > 1 => next,
                true => match store.get_range(key, 0, (LTX_HEADER_SIZE - 1) as u64) {
                    Ok(header) => LtxHeader::decode(&header)?.min_txid,
                    Err(e) => return Err(VfsError::S3(e)),
                },
            };
            if from > next
                && let Some(missing) = first_gap(next, from - 1)?
            {
                return Ok(Some(missing));
            }
            next = next.max(txid + 1);
        }
        if let Some(missing) = first_gap(next, up_to)? {
            return Ok(Some(missing));
        }
        // A list costs about as much as ten reads.
        let mut listed = HashSet::new();
        if self.pieces.len() > 10 {
            listed.extend(store.list_prefix(&format!("{ps}snapshots/"))?.into_iter().map(|o| o.key));
        }
        for piece in self.pieces.iter().filter(|piece| !listed.contains(*piece)) {
            if !is_there(piece)? {
                // A whole upload since then replaces all of them. Its own manifest is usually there at once, but it can get lost.
                for (_, key) in &commits {
                    let header = store.get_range(key, 0, (LTX_HEADER_SIZE - 1) as u64)?;
                    if LtxHeader::decode(&header)?.is_chunk_commit() {
                        return Ok(None);
                    }
                }
                return Ok(Some(piece.clone()));
            }
        }
        Ok(None)
    }
}

/// What a restore of the newest state needs and the bucket doesn't have. `None`: everything is there. Whatever only an older point
/// in time needs doesn't count.
fn missing_for_a_restore(store: &dyn BlockingObjectStore, ps: &str, up_to: u64) -> Result<Option<String>, VfsError> {
    let mut now = Newest::read(store, ps)?;
    loop {
        let Some(missing) = now.missing(store, ps, up_to)? else { return Ok(None) };
        // A cleanup may have replaced the manifest since, and deleted what only the old one needed.
        let again = Newest::read(store, ps)?;
        if again == now {
            return Ok(Some(missing));
        }
        now = again;
    }
}

/// What the looks at a backup have found so far, and what has been said about it.
#[derive(Clone, Copy, Default)]
struct Broken {
    /// Looks in a row that found something missing. One alone can be a wrong answer of the bucket.
    looks: u32,
    said: Option<Instant>,
    said_all: Option<Instant>,
}

impl Broken {
    const AGAIN: std::time::Duration = std::time::Duration::from_secs(5 * 60);
    const ALL_AGAIN: std::time::Duration = std::time::Duration::from_secs(60 * 60);

    /// How many of the three lines are due now.
    fn lines_due(&mut self, now: Instant) -> usize {
        let due = |last: Option<Instant>, every| last.is_none_or(|at| now.saturating_duration_since(at) >= every);
        if self.looks < 2 || !due(self.said, Self::AGAIN) {
            return 0;
        }
        self.said = Some(now);
        if !due(self.said_all, Self::ALL_AGAIN) {
            return 1;
        }
        self.said_all = Some(now);
        3
    }
}

/// Everything that the lines about a broken backup name.
struct AboutBroken {
    prefix: String,
    db_path: PathBuf,
    program: Option<PathBuf>,
    encrypted: bool,
    tenant_key_id: Option<String>,
}

impl AboutBroken {
    fn lines(&self, missing: &str, now: &str) -> [String; 3] {
        let quoted = |s: &str| format!("'{}'", s.replace('\'', r"'\''"));
        // SQLite keeps the newest rows beside the real file, not beside a link to it.
        let path = self.db_path.canonicalize().or_else(|_| std::path::absolute(&self.db_path)).unwrap_or(self.db_path.clone());
        let prefix = self.prefix.trim_matches('/');
        let path = path.display().to_string();
        // `safe-copy` takes everything after the last `=` for the name.
        let copy = match self.program.as_ref().filter(|_| !prefix.contains('=')) {
            Some(program) => {
                let encrypted = if self.encrypted { " --encrypted" } else { "" };
                let key_id = self.tenant_key_id.as_ref().map(|id| format!(" --tenant-key-id {}", quoted(id))).unwrap_or_default();
                format!(
                    "make a safe copy now, everything can keep running: {} safe-copy{encrypted}{key_id} --db {}",
                    quoted(&program.display().to_string()),
                    quoted(&format!("{path}={prefix}-copy-{now}")),
                )
            }
            None => format!("make a safe copy of {path} now, everything can keep running. There is no command for it here, but the README has one"),
        };
        [
            format!("{prefix}: nobody can restore this backup any more. Missing in the bucket: {missing}. New commits don't repair it."),
            format!("{prefix}: {copy}"),
            format!(
                "{prefix}: how to repair it: README, \"A backup that nobody can restore\", \
                 https://github.com/cole-robertson/litebucket#a-backup-that-nobody-can-restore"
            ),
        ]
    }
}

struct Looking(Arc<AtomicBool>);

impl Drop for Looking {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Hardened incremental SQLite WAL-frame replicator shipping native LiteBucket `LTX1` frames to S3/R2.
pub struct WalReplicator {
    store: Arc<dyn BlockingObjectStore>,
    /// As we were given it. It may be a link.
    given_path: PathBuf,
    /// What [`real_path`] says about it, looked up once per pass, so that one pass never mixes two files.
    db_path: PathBuf,
    prefix: String,
    encryption_key: Option<EncryptionKey>,
    config: WalReplicatorConfig,
    current_txid: u64,
    last_commit_pages: u32,
    last_wal_header: Option<WalHeader>,
    synced_wal_frames: usize,
    running_wal_cksum: (u32, u32),
    /// True only after a mathematically verified `PRAGMA wal_checkpoint(RESTART)` (or clean
    /// empty-WAL bootstrap) where `busy == 0 && log_frames == synced_wal_frames`, allowing the
    /// next fresh WAL salt to stream incrementally from frame 0 with ZERO full-DB re-upload!
    cleanly_truncated: bool,
    /// When `cleanly_truncated` came from a lossless `PRAGMA wal_checkpoint(RESTART)`, stores
    /// `(salt1, salt2, checkpoint_seq)` of the restarted WAL so idle ticks return `noop` and
    /// Fast Path B proves ZERO external checkpoints intervened before the next WAL salt!
    restarted_wal: Option<(u32, u32, u32)>,
    last_main_mtime_and_len: Option<(u64, u64)>,
    /// `(dev, ino)` of the resolved target file at `current_txid` (Unix only).
    synced_file_id: Option<(u64, u64)>,
    /// SQLite Page 1 File Change Counter (bytes 24..28) from our last durably synced state.
    last_synced_change_counter: Option<u32>,
    /// Uploads of the next transaction that got no answer, oldest first. Any of them may still
    /// arrive, at any time, until that transaction is there. Then we must know our own one from a
    /// competing writer's.
    unanswered_puts: Vec<PendingAmbiguousPut>,
    txids_since_compact: u64,
    /// `(txid, payload_crc64)` of the most recent LTX object uploaded by this replicator, used to
    /// cryptographically verify S3 matches our local SQLite snapshot before zero-egress compaction.
    last_uploaded_ltx: Option<(u64, u64)>,
    /// Wall-clock timestamp of the most recent completed (or startup) compaction window.
    last_compact_at: Option<Instant>,
    /// Shared per-prefix singleflight guard ensuring at most one detached background compaction
    /// runs at a time when `config.async_compact` is enabled.
    compacting_in_flight: Arc<AtomicBool>,
    bg_compaction_count: Arc<AtomicU64>,
    bg_compacted_txid: Arc<AtomicU64>,
    bg_compact_last_err_secs: Arc<AtomicU64>,
    growing: Arc<Mutex<GrowingBucket>>,
    deferred_bg_compaction: bool,
    local_compaction_count: Arc<AtomicU64>,
    last_reported_bg_compactions: u64,
    last_bg_compacted_txid: u64,
    /// Persistent read-only SQLite connection holding an open read-mark (`BEGIN DEFERRED; SELECT 1`)
    /// so SQLite's auto-checkpoint cannot wrap/overwrite unsynced WAL frames between sync ticks.
    read_mark_conn: Option<rusqlite::Connection>,
    read_mark_active: bool,
    /// For the line about a broken backup: the key of this database was made for this id.
    tenant_key_id: Option<String>,
    /// The look that is under way, when the last one began and at which txid, and what they have found.
    look: Option<Receiver<Broken>>,
    looked: Option<(Instant, u64)>,
    broken: Broken,
    /// All databases of a pool share this, and look one after the other: the passes come first.
    looking: Arc<AtomicBool>,
    /// Telemetry counters for testing & observability.
    full_sync_count: u64,
    delta_reset_sync_count: u64,
    checkpoint_count: u64,
    compaction_count: u64,
    resumed_from_position_count: u64,
    checkpoint_tail_flushes: u64,
    /// Per-page 128-bit content digests matching the exact normalized pages committed at
    /// `current_txid`, used in `passive_shadow` mode to convert external WAL checkpoints
    /// (e.g. Litestream's 1-minute checkpoint) into O(dirty pages) incremental LTX deltas
    /// instead of re-uploading the entire database!
    synced_page_hashes: Option<SyncedPageHashes>,
    warned_non_wal: bool,
    mutants: WalReplicatorMutantHooks,
}

struct WriteLockGuard(Option<rusqlite::Connection>);

impl Drop for WriteLockGuard {
    fn drop(&mut self) {
        if let Some(ref conn) = self.0 {
            let _ = conn.execute_batch("ROLLBACK;");
        }
    }
}

impl Drop for WalReplicator {
    fn drop(&mut self) {
        if self.tracks_page_hashes() && self.config.persist_position {
            self.save_page_hashes();
        }
        self.release_read_mark();
    }
}

impl WalReplicator {
    pub fn new(
        store: Arc<dyn BlockingObjectStore>,
        db_path: impl Into<PathBuf>,
        prefix: impl Into<String>,
        encryption_key: Option<EncryptionKey>,
    ) -> Self {
        Self::with_config(
            store,
            db_path,
            prefix,
            encryption_key,
            WalReplicatorConfig::default(),
        )
    }

    pub fn with_config(
        store: Arc<dyn BlockingObjectStore>,
        db_path: impl Into<PathBuf>,
        prefix: impl Into<String>,
        encryption_key: Option<EncryptionKey>,
        mut config: WalReplicatorConfig,
    ) -> Self {
        if config.passive_shadow {
            config.checkpoint_threshold_pages = 0;
        }
        let given_path = db_path.into();
        let last_compact_at = if config.compact_min_interval_secs > 0 {
            Some(Instant::now())
        } else {
            None
        };
        Self {
            store,
            db_path: real_path(&given_path),
            given_path,
            prefix: prefix.into(),
            encryption_key,
            config,
            current_txid: 0,
            last_commit_pages: 0,
            last_wal_header: None,
            synced_wal_frames: 0,
            running_wal_cksum: (0, 0),
            cleanly_truncated: false,
            restarted_wal: None,
            last_main_mtime_and_len: None,
            synced_file_id: None,
            last_synced_change_counter: None,
            unanswered_puts: Vec::new(),
            txids_since_compact: 0,
            last_uploaded_ltx: None,
            last_compact_at,
            compacting_in_flight: Arc::new(AtomicBool::new(false)),
            bg_compaction_count: Arc::new(AtomicU64::new(0)),
            bg_compacted_txid: Arc::new(AtomicU64::new(0)),
            bg_compact_last_err_secs: Arc::new(AtomicU64::new(0)),
            growing: Arc::default(),
            deferred_bg_compaction: false,
            local_compaction_count: Arc::new(AtomicU64::new(0)),
            last_reported_bg_compactions: 0,
            last_bg_compacted_txid: 0,
            read_mark_conn: None,
            read_mark_active: false,
            tenant_key_id: None,
            look: None,
            looked: None,
            broken: Broken::default(),
            looking: Arc::default(),
            full_sync_count: 0,
            delta_reset_sync_count: 0,
            checkpoint_count: 0,
            compaction_count: 0,
            resumed_from_position_count: 0,
            checkpoint_tail_flushes: 0,
            synced_page_hashes: None,
            warned_non_wal: false,
            mutants: WalReplicatorMutantHooks::default(),
        }
    }

    /// Attach optional mutation-testing hooks (for `litebucket-sim mutate` only).
    pub fn with_mutants(mut self, mutants: WalReplicatorMutantHooks) -> Self {
        self.mutants = mutants;
        self
    }

    fn settled_stamp(&self) -> Option<(u64, u64)> {
        self.how_to_stamp()(&self.db_path)
    }

    fn how_to_stamp(&self) -> fn(&Path) -> Option<(u64, u64)> {
        if self.mutants.trust_fresh_stamps { file_stamp } else { settled_file_stamp }
    }

    fn warn_if_not_wal_mode(&mut self) {
        if self.warned_non_wal {
            return;
        }
        if let Ok(conn) = open_local_sqlite_ro(&self.db_path)
            && let Ok(mode) = conn.query_row("PRAGMA journal_mode;", [], |r| r.get::<_, String>(0))
            && !mode.trim().eq_ignore_ascii_case("wal")
        {
            self.warned_non_wal = true;
            tracing::warn!(
                prefix = %self.prefix,
                path = %self.db_path.display(),
                journal_mode = %mode,
                "local SQLite database is not in WAL mode (run `PRAGMA journal_mode=WAL;`); falling back to full-DB snapshots on every write instead of incremental WAL streaming"
            );
        }
    }

    /// The real file, if we were given a link.
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub fn current_txid(&self) -> u64 {
        self.current_txid
    }

    pub fn full_sync_count(&self) -> u64 {
        self.full_sync_count
    }

    pub fn delta_reset_sync_count(&self) -> u64 {
        self.delta_reset_sync_count
    }

    pub fn checkpoint_count(&self) -> u64 {
        self.checkpoint_count
    }

    pub fn compaction_count(&self) -> u64 {
        self.compaction_count + self.bg_compaction_count.load(Ordering::Acquire)
    }

    pub fn local_compaction_count(&self) -> u64 {
        self.local_compaction_count.load(Ordering::Acquire)
    }

    /// True while a detached background compaction is currently running for this prefix.
    pub fn is_compacting(&self) -> bool {
        self.compacting_in_flight.load(Ordering::Acquire)
    }

    /// Number of cold starts hydrated incrementally from `<db>-litebucket-pos.json` (0 full snapshot).
    pub fn resumed_from_position_count(&self) -> u64 {
        self.resumed_from_position_count
    }

    /// Number of times `maybe_controlled_checkpoint` flushed concurrent tail frames while holding
    /// `BEGIN IMMEDIATE` prior to `PRAGMA wal_checkpoint(PASSIVE)`.
    pub fn checkpoint_tail_flushes(&self) -> u64 {
        self.checkpoint_tail_flushes
    }

    fn position_file_path(&self) -> PathBuf {
        if let Some(ref dir) = self.config.position_dir {
            let norm = self.prefix.trim_matches('/');
            let mut hash: u64 = 0xcbf29ce484222325;
            for b in norm.as_bytes() {
                hash ^= u64::from(*b);
                hash = hash.wrapping_mul(0x100000001b3);
            }
            let safe_prefix: String = norm
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                        c
                    } else {
                        '_'
                    }
                })
                .take(48)
                .collect();
            let stem = if safe_prefix.is_empty() {
                "default".to_string()
            } else {
                safe_prefix
            };
            dir.join(format!("{stem}-{hash:016x}.litebucket-pos.json"))
        } else {
            wal_pos_path_for(&self.db_path)
        }
    }

    fn page_hashes_file_path(&self) -> PathBuf {
        self.position_file_path().with_extension("hashes")
    }

    fn tracks_page_hashes(&self) -> bool {
        self.config.passive_shadow || self.config.compact_every_txids > 0
    }

    fn save_page_hashes(&self) {
        if !self.config.passive_shadow || !self.config.persist_position {
            return;
        }
        let Some(ref sp) = self.synced_page_hashes else {
            return;
        };
        if sp.txid == 0 || sp.txid != self.current_txid || sp.hashes.len() != self.last_commit_pages as usize {
            return;
        }
        let path = self.page_hashes_file_path();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Err(e) = write_page_hashes_atomic(&path, &self.prefix, sp) {
            tracing::warn!(
                prefix = %self.prefix,
                path = %self.db_path.display(),
                error = %e,
                "failed to persist synced page hashes"
            );
        }
    }

    fn try_load_page_hashes(&mut self, remote_txid: u64, remote_commit_pages: u32) {
        if !self.config.passive_shadow || !self.config.persist_position || remote_txid == 0 {
            return;
        }
        let path = self.page_hashes_file_path();
        if let Some(sp) = read_page_hashes(&path, &self.prefix)
            && sp.txid == remote_txid
            && sp.hashes.len() == remote_commit_pages as usize
            && sp.page_size >= 512
            && sp.page_size.is_power_of_two()
        {
            self.synced_page_hashes = Some(sp);
        }
    }

    fn check_destructive_shrink_pages(
        &self,
        remote_txid: u64,
        remote_commit_pages: u32,
        local_pages: u32,
    ) -> Result<(), VfsError> {
        if !self.config.allow_destructive_shrink
            && remote_txid >= 1
            && remote_commit_pages >= 8
        {
            let fresh_vs_populated =
                local_pages <= 64 && local_pages.saturating_mul(4) < remote_commit_pages;
            let tx1_tiny_vs_populated =
                remote_txid == 1 && local_pages <= 16 && local_pages < remote_commit_pages;
            if fresh_vs_populated || tx1_tiny_vs_populated {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "refusing to overwrite populated remote DB '{}' (txid={}, {} pages) with tiny/empty local DB ({} pages). That lasts only until the local DB has grown, past 64 pages at the latest: then it replaces the backup. So stop the app at once. To get the backup back, move the local file away together with its -wal, -shm and -litebucket-pos.json: the next start restores it, unless the app creates it again first (in tenants_dir, pull it yourself). If the local DB is the right one, start once with replace_larger_backup: true (start_replicator, startReplicator) or --force-overwrite (command line), then take it out again",
                    self.prefix, remote_txid, remote_commit_pages, local_pages
                ))));
            }
        }
        Ok(())
    }

    fn check_destructive_shrink(
        &self,
        remote_txid: u64,
        remote_commit_pages: u32,
        wal_path: &Path,
    ) -> Result<(), VfsError> {
        // Treat a genuinely 0-byte or uninitialized file as `0` pages so replacing a
        // populated backup with an empty file is refused just like a tiny initialized DB.
        let local_pages = local_db_committed_pages(&self.db_path, wal_path).unwrap_or(0);
        self.check_destructive_shrink_pages(remote_txid, remote_commit_pages, local_pages)
    }

    fn save_position(&self) {
        if !self.config.persist_position || self.current_txid == 0 {
            return;
        }
        let pos_path = self.position_file_path();
        if let Some(parent) = pos_path.parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }
        let main_cc = read_change_counter(&self.db_path);
        let pos = PersistedWalPosition {
            version: WAL_POS_VERSION,
            prefix: self.prefix.trim_matches('/').to_string(),
            txid: self.current_txid,
            commit_pages: self.last_commit_pages,
            main_mtime_nanos: self.last_main_mtime_and_len.map(|s| s.0),
            main_len: self.last_main_mtime_and_len.map(|s| s.1),
            change_counter: main_cc,
            wal_header: self.last_wal_header.clone(),
            synced_wal_frames: self.synced_wal_frames,
            running_wal_cksum: self.running_wal_cksum,
            cleanly_truncated: self.cleanly_truncated,
            restarted_wal: self.restarted_wal,
            stamp_is_settled: true,
            follows_links: true,
            main_file_id: self.synced_file_id,
        };
        if let Err(e) = write_persisted_position_atomic(&pos_path, &pos) {
            tracing::warn!(
                prefix = %self.prefix,
                path = %self.db_path.display(),
                error = %e,
                "failed to persist WAL position bookmark"
            );
        }
    }

    /// Whether our first commit counts, asked right before it and right after it (`committed`). This is the only place that decides that.
    ///
    /// Since we looked for the last time, somebody can have created a database here, and cleaned its first commit up. Then its name was
    /// free for ours again. A cleanup leaves a manifest. So without one, ours is the first. With one, nobody can tell: they may also have
    /// gone on from ours. Then it says so and deletes nothing. A DELETE has no condition, so one that arrives late could hit the first
    /// commit of the next database with this name.
    fn check_that_we_are_the_first(&self, pfx: &str, committed: bool) -> Result<(), VfsError> {
        if !self.config.only_a_new_name {
            return Ok(());
        }
        match self.store.get_object(&format!("{pfx}manifest.json")) {
            Err(S3Error::NotFound(_)) => Ok(()),
            Err(e) => Err(VfsError::S3(e)),
            Ok(_) if !committed => Err(VfsError::Fenced),
            Ok(_) => Err(VfsError::S3(S3Error::Config(
                "somebody else uses this name by now, so it can't be told whether this copy counts. Nothing of theirs was changed".into(),
            ))),
        }
    }

    fn try_hydrate_from_persisted_position(
        &mut self,
        remote_txid: u64,
        remote_commit_pages: u32,
        wal_path: &Path,
    ) -> bool {
        if !self.config.persist_position {
            return false;
        }
        let Some(pos) = read_persisted_position(&self.position_file_path()) else {
            return false;
        };
        if !self.mutants.ignore_pos_validation {
            if pos.version != WAL_POS_VERSION
                || pos.prefix != self.prefix.trim_matches('/')
                || pos.txid != remote_txid
                || pos.commit_pages != remote_commit_pages
            {
                return false;
            }
            let Some(cur_stamp) = file_stamp(&self.db_path) else {
                return false;
            };
            let Some((saved_mtime, saved_len)) = pos.main_mtime_nanos.zip(pos.main_len) else {
                return false;
            };
            if cur_stamp != (saved_mtime, saved_len) {
                return false;
            }
            if let Some(saved_id) = pos.main_file_id
                && file_identity(&self.db_path) != Some(saved_id)
            {
                return false;
            }
            if pos.change_counter.is_some()
                && read_change_counter(&self.db_path) != pos.change_counter
            {
                return false;
            }
            // Without a WAL, the file's time is all we have to go by.
            if !pos.stamp_is_settled && read_wal_header_and_len(wal_path).is_none() {
                tracing::info!(
                    prefix = %self.prefix,
                    path = %self.db_path.display(),
                    "an older release wrote this bookmark, which may have missed a commit; uploading once more"
                );
                return false;
            }
            // A position beside the real file is one of ours. In a `position_dir`, it can be an older one.
            if !pos.follows_links && self.config.position_dir.is_some() && pos.wal_header.is_none() {
                tracing::info!(
                    prefix = %self.prefix,
                    path = %self.db_path.display(),
                    "an older release wrote this bookmark, and missed the newest rows if it was given a link to the database; uploading once more"
                );
                return false;
            }
            if pos.cleanly_truncated {
                if let Some((prev_s1, prev_s2, prev_seq)) = pos.restarted_wal
                    && let Some((cur_hdr, _)) = read_wal_header_and_len(wal_path)
                {
                    let same_restarted = cur_hdr.salt1 == prev_s1
                        && cur_hdr.salt2 == prev_s2
                        && cur_hdr.checkpoint_seq == prev_seq;
                    // In SQLite's `walRestartLog`, `salt1` is shared via `-shm` and bumps
                    // by exactly +1 across all connections, whereas `checkpoint_seq` is
                    // connection-local when multiple writer connections take turns restarting.
                    let next_generation = cur_hdr.salt1 == prev_s1.wrapping_add(1);
                    if !same_restarted && !next_generation {
                        return false;
                    }
                }
                // When `restarted_wal` is `None` (post-restore, empty-WAL bootstrap, or empty-WAL
                // reset), the main DB `(mtime, len, change_counter)` was already verified untouched
                // above, so any newly created WAL sits strictly on top of that exact main DB
                // regardless of the writer connection's local `checkpoint_seq`.
            } else if let Some(ref wh) = pos.wal_header {
                // Older releases may have uploaded, and noted, more than what counts.
                if !committed_wal_frames(&self.db_path).is_ok_and(|n| n >= pos.synced_wal_frames)
                    || !verify_wal_synced_boundary(
                        wal_path,
                        wh,
                        pos.synced_wal_frames,
                        pos.running_wal_cksum,
                    )
                {
                    return false;
                }
            } else if read_wal_header_and_len(wal_path).is_some() {
                return false;
            }
        }

        self.last_wal_header = pos.wal_header;
        self.synced_wal_frames = pos.synced_wal_frames;
        self.running_wal_cksum = pos.running_wal_cksum;
        self.cleanly_truncated = pos.cleanly_truncated;
        self.restarted_wal = pos.restarted_wal;
        self.last_main_mtime_and_len = if self.mutants.ignore_pos_validation {
            file_stamp(&self.db_path)
        } else {
            pos.main_mtime_nanos.zip(pos.main_len)
        };
        self.last_synced_change_counter = pos.change_counter;
        self.synced_file_id = file_identity(&self.db_path);
        self.resumed_from_position_count += 1;
        if self.last_wal_header.is_some() && !self.cleanly_truncated {
            self.pin_or_advance_read_mark();
        }
        true
    }

    /// Pin (or advance) a SQLite WAL read-mark on our read-only local connection so SQLite's
    /// auto-checkpoint can never wrap/overwrite unsynced WAL frames while allowing concurrent
    /// writers full speed.
    fn pin_or_advance_read_mark(&mut self) {
        if self.config.passive_shadow {
            // Passive shadow mode must NEVER hold a long-lived WAL read-mark between ticks so
            // Litestream (or SQLite auto-checkpoint) can freely checkpoint and truncate the WAL.
            self.release_read_mark();
            return;
        }
        self.release_read_mark();
        if self.read_mark_conn.is_none() {
            self.read_mark_conn = open_local_sqlite_ro(&self.db_path).ok();
        }
        if let Some(ref conn) = self.read_mark_conn {
            if conn.execute_batch("BEGIN DEFERRED;").is_ok() {
                // Touching `sqlite_master` acquires the SHARED WAL read-mark immediately.
                let _ = conn.query_row("SELECT 1 FROM sqlite_master LIMIT 1;", [], |_| Ok(()));
                self.read_mark_active = true;
            } else {
                // Connection became stale (e.g. file replaced); drop so next tick re-opens cleanly.
                self.read_mark_conn = None;
                self.read_mark_active = false;
            }
        }
    }

    fn release_read_mark(&mut self) {
        if self.read_mark_active {
            if let Some(ref conn) = self.read_mark_conn {
                let _ = conn.execute_batch("ROLLBACK;");
            }
            self.read_mark_active = false;
        }
    }

    /// Perform controlled lossless WAL checkpointing when `synced_wal_frames` reaches
    /// `config.checkpoint_threshold_pages`.
    ///
    /// Uses two-connection write-locked `PRAGMA wal_checkpoint(PASSIVE)` choreography:
    /// 1. Acquire `BEGIN IMMEDIATE` on a dedicated write-lock connection *while still holding*
    ///    our WAL read-mark (blocks concurrent writers without blocking readers).
    /// 2. Flush any newly committed WAL tail frames that landed before `BEGIN IMMEDIATE` took hold.
    /// 3. Release our read-mark and run `PRAGMA wal_checkpoint(PASSIVE)` on a second RW connection
    ///    (`PASSIVE` takes only `WAL_CKPT_LOCK`, not `WAL_WRITE_LOCK`, so it succeeds atomically
    ///    while `BEGIN IMMEDIATE` holds off all writers!).
    /// 4. Snapshot the post-checkpoint main DB `(mtime, len)` before releasing `BEGIN IMMEDIATE`.
    ///
    /// Returns `Ok((checkpointed, tail_pages_shipped, tail_bytes_uploaded))`.
    fn maybe_controlled_checkpoint(&mut self) -> Result<(bool, usize, usize), VfsError> {
        let thresh = self.config.checkpoint_threshold_pages;
        if thresh == 0 || self.synced_wal_frames < thresh {
            return Ok((false, 0, 0));
        }
        let Some(last_hdr) = self.last_wal_header.clone() else {
            return Ok((false, 0, 0));
        };
        let expected_salt = (last_hdr.salt1, last_hdr.salt2);
        let expected_ckpt_seq = last_hdr.checkpoint_seq;
        // Already cleanly restarted this exact WAL salt — don't loop checkpoints while idle.
        if self.restarted_wal == Some((expected_salt.0, expected_salt.1, expected_ckpt_seq)) {
            return Ok((false, 0, 0));
        }
        let wal_path = wal_path_for(&self.db_path);

        // Step 1: Acquire `BEGIN IMMEDIATE` on a dedicated connection *before* releasing our
        // read-mark so no concurrent writer can slip unsynced frames into the checkpoint window!
        let write_guard = if !self.mutants.skip_checkpoint_write_lock {
            let Ok(wc) = open_existing_local_sqlite(&self.db_path) else {
                return Ok((false, 0, 0));
            };
            let _ = wc.busy_timeout(std::time::Duration::from_millis(50));
            if wc.execute_batch("BEGIN IMMEDIATE;").is_err() {
                // Active writer is holding the write lock right now; defer checkpoint cleanly.
                return Ok((false, 0, 0));
            }
            WriteLockGuard(Some(wc))
        } else {
            WriteLockGuard(None)
        };

        // Step 2: While writers are locked out, check WAL header & ship any committed tail frames
        // that arrived before `BEGIN IMMEDIATE` acquired the lock!
        let mut tail_pages_shipped = 0usize;
        let mut tail_bytes_uploaded = 0usize;
        if let Some((cur_hdr, _)) = read_wal_header_and_len(&wal_path) {
            if cur_hdr.salt1 != expected_salt.0 || cur_hdr.salt2 != expected_salt.1 {
                drop(write_guard);
                return Ok((false, 0, 0));
            }
            if !self.mutants.skip_checkpoint_write_lock
                && let Some((tail_frames, tail_cksum)) = read_wal_tail_frames(
                    &wal_path,
                    &last_hdr,
                    self.synced_wal_frames,
                    self.running_wal_cksum,
                    committed_wal_frames(&self.db_path)?,
                )
                && !tail_frames.is_empty()
            {
                let (tp, tb) = self.upload_incremental_batch(
                    &self.db_path.clone(),
                    self.synced_file_id,
                    &last_hdr,
                    &tail_frames,
                    tail_cksum,
                )?;
                tail_pages_shipped = tp;
                tail_bytes_uploaded = tb;
                self.checkpoint_tail_flushes += 1;
            }
        }

        let synced_before = self.synced_wal_frames as i64;
        // Step 3: Release our read-mark while `write_guard` still blocks all writers.
        self.release_read_mark();
        if let Some(hook) = self.mutants.in_checkpoint_window {
            hook(&self.db_path);
        }

        let pre_ckpt_salt_ok = match read_wal_header_and_len(&wal_path) {
            Some((h, _)) => h.salt1 == expected_salt.0 && h.salt2 == expected_salt.1,
            None => false,
        };

        // Step 4: Run `PRAGMA wal_checkpoint(PASSIVE)` on a separate RW connection.
        // Because `PASSIVE` needs only `WAL_CKPT_LOCK` (not `WAL_WRITE_LOCK`), it backfills
        // every synced frame atomically while `write_guard` holds `BEGIN IMMEDIATE`.
        enum CkptResult {
            Lossless,
            DeferredBusy,
            NeedsResetSync,
        }
        let ckpt_res = match open_existing_local_sqlite(&self.db_path) {
            Ok(ckpt_conn) => {
                let _ = ckpt_conn.busy_timeout(std::time::Duration::from_millis(50));
                match ckpt_conn.query_row("PRAGMA wal_checkpoint(PASSIVE);", [], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
                }) {
                    Ok((busy, log, done)) => {
                        let salt_after_ok = match read_wal_header_and_len(&wal_path) {
                            Some((h, _)) => {
                                h.salt1 == expected_salt.0
                                    && h.salt2 == expected_salt.1
                                    && h.checkpoint_seq == expected_ckpt_seq
                            }
                            None => false,
                        };
                        if pre_ckpt_salt_ok
                            && salt_after_ok
                            && busy == 0
                            && synced_before > 0
                            && log == synced_before
                            && done == synced_before
                        {
                            CkptResult::Lossless
                        } else if pre_ckpt_salt_ok
                            && salt_after_ok
                            && log == synced_before
                            && (busy != 0 || done < log)
                        {
                            // Another reader pinned an older snapshot; WAL is intact on the same
                            // salt with zero unsynced frames -> defer checkpoint, no full sync!
                            CkptResult::DeferredBusy
                        } else {
                            // Unexpected WAL rotation or unsynced frames checkpointed (e.g. external
                            // checkpoint or mutant_skip_checkpoint_write_lock) -> safe full sync!
                            CkptResult::NeedsResetSync
                        }
                    }
                    Err(_) => CkptResult::DeferredBusy,
                }
            }
            Err(_) => CkptResult::DeferredBusy,
        };

        match ckpt_res {
            CkptResult::Lossless => {
                self.checkpoint_count += 1;
                // Record post-checkpoint main DB stamp *before* dropping `write_guard` so no
                // concurrent writer can mutate the DB or restart the WAL in between!
                self.cleanly_truncated = true;
                self.restarted_wal = Some((expected_salt.0, expected_salt.1, expected_ckpt_seq));
                // Wait here, where nobody can write, and not later, when a commit may slip in.
                self.last_main_mtime_and_len = self.settled_stamp();
                if self.last_main_mtime_and_len.is_none() {
                    tracing::warn!(
                        prefix = %self.prefix,
                        path = %self.db_path.display(),
                        "this filesystem does not store file times finely enough to tell whether the database changed; the next commit will upload all of it"
                    );
                }
                self.last_synced_change_counter = read_change_counter(&self.db_path);
                self.save_position();
                drop(write_guard);
                Ok((true, tail_pages_shipped, tail_bytes_uploaded))
            }
            CkptResult::NeedsResetSync => {
                self.checkpoint_count += 1;
                self.last_wal_header = None;
                self.synced_wal_frames = 0;
                self.running_wal_cksum = (0, 0);
                self.cleanly_truncated = false;
                self.restarted_wal = None;
                self.last_main_mtime_and_len = None;
                drop(write_guard);
                Ok((true, tail_pages_shipped, tail_bytes_uploaded))
            }
            CkptResult::DeferredBusy => {
                drop(write_guard);
                self.pin_or_advance_read_mark();
                Ok((false, tail_pages_shipped, tail_bytes_uploaded))
            }
        }
    }

    fn reap_bg_compaction(&mut self) -> bool {
        let done_count = self.bg_compaction_count.load(Ordering::Acquire);
        if done_count <= self.last_reported_bg_compactions {
            return false;
        }
        self.last_reported_bg_compactions = done_count;
        self.last_compact_at = Some(Instant::now());
        let snap_txid = self.bg_compacted_txid.load(Ordering::Acquire);
        if snap_txid > self.last_bg_compacted_txid {
            self.last_bg_compacted_txid = snap_txid;
            self.txids_since_compact = self.current_txid.saturating_sub(snap_txid);
        } else {
            self.txids_since_compact = 0;
        }
        true
    }

    fn should_compact(&self) -> bool {
        if self.config.compact_every_txids == 0
            || self.txids_since_compact < self.config.compact_every_txids
        {
            return false;
        }
        if self.config.compact_min_interval_secs > 0 {
            let hard_cap = if self.config.compact_max_txids > 0 {
                self.config
                    .compact_max_txids
                    .max(self.config.compact_every_txids)
            } else {
                0
            };
            if hard_cap > 0 && self.txids_since_compact >= hard_cap {
                return true;
            }
            if let Some(last) = self.last_compact_at
                && last.elapsed() < std::time::Duration::from_secs(self.config.compact_min_interval_secs)
            {
                return false;
            }
        }
        true
    }

    /// Build a zero-I/O descriptor for local zero-egress compaction ONLY when we hold both the
    /// exact LTX CRC64 and the complete 128-bit per-page digest table for `self.current_txid`.
    ///
    /// Performs ZERO disk I/O and opens ZERO SQLite connections on the main sync thread; the
    /// compactor opens a short-lived `LocalSnapshot` per dirty chunk, verifies every page byte
    /// against `expected_page_hashes`, and closes the snapshot *before* any S3 upload.
    fn build_local_compaction_source(&self) -> Option<crate::vfs::LocalCompactionSource> {
        let (crc_txid, expected_ltx_crc) = self.last_uploaded_ltx?;
        if crc_txid != self.current_txid {
            return None;
        }
        let sp = self.synced_page_hashes.as_ref()?;
        if !sp.verified_in_session
            || sp.txid != self.current_txid
            || sp.hashes.len() != self.last_commit_pages as usize
            || sp.page_size < 512
        {
            return None;
        }
        Some(crate::vfs::LocalCompactionSource {
            // Pass `given_path` (which may be a symlink) together with `synced_file_id` so
            // `LocalSnapshot::open_for_compaction` detects if a symlink was retargeted to a
            // different file before or during compaction and falls back to S3.
            db_path: self.given_path.clone(),
            stamp_of: self.how_to_stamp(),
            expected_file_id: self.synced_file_id,
            expected_txid: self.current_txid,
            expected_ltx_crc,
            page_size: sp.page_size,
            commit_pages: self.last_commit_pages,
            expected_page_hashes: Arc::clone(&sp.hashes),
            used_local_pages: AtomicU64::new(0),
        })
    }

    fn maybe_compact(&mut self) -> bool {
        const BG_COMPACT_RETRY_BACKOFF_SECS: u64 = 30;
        let bg_completed = self.reap_bg_compaction();
        if !self.should_compact() {
            return bg_completed;
        }

        if self.config.async_compact && self.store.supports_parallel_io() {
            let now_secs = Utc::now().timestamp().max(0) as u64;
            let last_err = self.bg_compact_last_err_secs.load(Ordering::Acquire);
            if last_err > 0 && now_secs.saturating_sub(last_err) < BG_COMPACT_RETRY_BACKOFF_SECS {
                return bg_completed;
            }
            if self
                .compacting_in_flight
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return bg_completed;
            }

            if !try_acquire_bg_compaction_slot() {
                self.compacting_in_flight.store(false, Ordering::Release);
                self.deferred_bg_compaction = true;
                return bg_completed;
            }
            self.deferred_bg_compaction = false;

            let local_source = self.build_local_compaction_source();
            let store = Arc::clone(&self.store);
            let prefix = self.prefix.clone();
            let encryption_key = self.encryption_key.clone();
            let retain_txids = self.config.retain_txids;
            let retain_duration_secs = self.config.retain_duration_secs;
            let snapshot_chunk_pages = self.config.snapshot_chunk_pages;
            let in_flight = Arc::clone(&self.compacting_in_flight);
            let bg_count = Arc::clone(&self.bg_compaction_count);
            let bg_txid = Arc::clone(&self.bg_compacted_txid);
            let bg_err_secs = Arc::clone(&self.bg_compact_last_err_secs);
            let growing = Arc::clone(&self.growing);
            let local_count = Arc::clone(&self.local_compaction_count);

            let spawn_res = std::thread::Builder::new()
                .name("litebucket-wal-compact".into())
                .spawn(move || {
                    struct ClearInFlight(Arc<AtomicBool>);
                    impl Drop for ClearInFlight {
                        fn drop(&mut self) {
                            self.0.store(false, Ordering::Release);
                            active_bg_compactions().fetch_sub(1, Ordering::AcqRel);
                        }
                    }
                    let _guard = ClearInFlight(in_flight);
                    let started = Instant::now();
                    let mut opts = S3VfsOptions::new(&prefix);
                    opts.encryption_key = encryption_key;
                    opts.retain_txids = retain_txids;
                    opts.retain_duration_secs = retain_duration_secs;
                    if snapshot_chunk_pages >= 4 {
                        opts.snapshot_chunk_pages = snapshot_chunk_pages;
                    }
                    let compaction = S3SqliteDb::compact_prefix_with_local_source(
                        store,
                        opts,
                        local_source,
                    );
                    growing
                        .lock()
                        .after_ref(&prefix, compaction.as_ref().map(|(r, _)| r));
                    match compaction {
                        Ok((report, used_local)) => {
                            bg_err_secs.store(0, Ordering::Release);
                            bg_txid.fetch_max(report.manifest.snapshot_txid, Ordering::AcqRel);
                            bg_count.fetch_add(1, Ordering::AcqRel);
                            if used_local {
                                local_count.fetch_add(1, Ordering::AcqRel);
                            }
                            tracing::info!(
                                prefix = %prefix,
                                snapshot_txid = report.manifest.snapshot_txid,
                                chunks = report.manifest.chunks.len(),
                                deleted_ltx = report.deleted_ltx_files,
                                rolled_up_ltx = report.rolled_up_ltx_files,
                                deleted_snapshots = report.deleted_snapshot_files,
                                local_source = used_local,
                                elapsed_ms = started.elapsed().as_millis() as u64,
                                "WalReplicator background compaction complete"
                            );
                        }
                        Err(e) => {
                            let err_ts = Utc::now().timestamp().max(0) as u64;
                            bg_err_secs.store(err_ts, Ordering::Release);
                            tracing::warn!(
                                prefix = %prefix,
                                elapsed_ms = started.elapsed().as_millis() as u64,
                                error = %e,
                                "WalReplicator background compaction failed; will retry"
                            );
                        }
                    }
                });
            if let Err(e) = spawn_res {
                self.compacting_in_flight.store(false, Ordering::Release);
                active_bg_compactions().fetch_sub(1, Ordering::AcqRel);
                tracing::warn!(
                    prefix = %self.prefix,
                    error = %e,
                    "failed to spawn background compaction thread; will retry"
                );
            }
            return bg_completed;
        }

        let local_source = self.build_local_compaction_source();
        let mut opts = S3VfsOptions::new(&self.prefix);
        opts.encryption_key = self.encryption_key.clone();
        opts.retain_txids = self.config.retain_txids;
        opts.retain_duration_secs = self.config.retain_duration_secs;
        if self.config.snapshot_chunk_pages >= 4 {
            opts.snapshot_chunk_pages = self.config.snapshot_chunk_pages;
        }
        let compaction = S3SqliteDb::compact_prefix_with_local_source(
            Arc::clone(&self.store),
            opts,
            local_source,
        );
        self.growing
            .lock()
            .after_ref(&self.prefix, compaction.as_ref().map(|(r, _)| r));
        match compaction {
            Ok((_, used_local)) => {
                self.txids_since_compact = 0;
                self.compaction_count += 1;
                self.last_compact_at = Some(Instant::now());
                if used_local {
                    self.local_compaction_count.fetch_add(1, Ordering::AcqRel);
                }
                true
            }
            Err(e) => {
                tracing::warn!(prefix = %self.prefix, error = %e, "WalReplicator periodic compaction failed; will retry");
                bg_completed
            }
        }
    }

    fn remember_unanswered_put(&mut self, put: PendingAmbiguousPut) {
        // An outage can last for hours. One that is older than this many attempts has long arrived,
        // or never will.
        const MOST: usize = 1000;
        for older in &mut self.unanswered_puts {
            // As large as the database is long. Without them, the next comparison starts afresh.
            older.hash_update = None;
        }
        if self.unanswered_puts.len() == MOST {
            self.unanswered_puts.remove(0);
        }
        self.unanswered_puts.push(put);
    }

    /// Find out whether the next transaction is in the bucket by now, and whose it is. If one of our
    /// uploads without an answer has arrived, go on from there.
    fn settle_unanswered_puts(&mut self) -> Result<NextTransaction, VfsError> {
        let next_txid = self.current_txid + 1;
        // Once a transaction is there, others for the same txid are refused when they arrive.
        self.unanswered_puts.retain(|put| put.txid == next_txid);
        if self.unanswered_puts.is_empty() {
            return Ok(NextTransaction::Missing);
        }
        let key = format!("{}ltx/{next_txid:016x}.ltx", prefix_slash(&self.prefix));
        let header = match self.store.get_range(&key, 0, (LTX_HEADER_SIZE - 1) as u64) {
            Ok(bytes) => LtxHeader::decode(&bytes)?,
            Err(S3Error::NotFound(_)) => {
                if self.mutants.forget_unanswered_puts {
                    self.unanswered_puts.clear();
                }
                return Ok(NextTransaction::Missing);
            }
            Err(e) => return Err(VfsError::S3(e)),
        };
        let mut ours = std::mem::take(&mut self.unanswered_puts)
            .into_iter()
            .filter(|put| put.expected_crc == header.payload_crc64);
        // Attempts with the same content are the same transaction. The newest knows most.
        match ours.next_back() {
            Some(landed) => {
                self.adopt_put(landed);
                Ok(NextTransaction::Ours)
            }
            None => Ok(NextTransaction::SomebodyElses),
        }
    }

    /// Our own upload of this transaction is in the bucket, although nobody told us at the time.
    fn adopt_put(&mut self, landed: PendingAmbiguousPut) {
        match landed.hash_update {
            Some(AmbiguousPageHashUpdate::Full(sp)) => {
                self.synced_page_hashes = Some(sp);
            }
            Some(AmbiguousPageHashUpdate::Delta {
                expected_prev_txid,
                page_size,
                commit_pages,
                dirty,
            }) => {
                if let Some(ref mut sp) = self.synced_page_hashes {
                    if sp.txid == expected_prev_txid
                        && sp.page_size == page_size
                        && (self.config.passive_shadow || commit_pages <= MAX_TRACKED_HASH_PAGES)
                    {
                        let hashes = Arc::make_mut(&mut sp.hashes);
                        let target_len = commit_pages as usize;
                        if target_len > hashes.len() {
                            let zero_hash =
                                page_content_hash16(&vec![0u8; page_size as usize]);
                            hashes.resize(target_len, zero_hash);
                        } else if target_len < hashes.len() {
                            hashes.truncate(target_len);
                        }
                        for (pg, h) in dirty {
                            if pg >= 1 && (pg as usize) <= hashes.len() {
                                hashes[(pg - 1) as usize] = h;
                            }
                        }
                        sp.txid = landed.txid;
                    } else {
                        self.synced_page_hashes = None;
                    }
                }
            }
            None => {
                self.synced_page_hashes = None;
            }
        }
        self.current_txid = landed.txid;
        self.last_commit_pages = landed.commit_pages;
        self.last_wal_header = landed.next_wal_header;
        self.synced_wal_frames = landed.next_synced_wal_frames;
        self.running_wal_cksum = landed.next_running_wal_cksum;
        self.last_main_mtime_and_len = landed.next_main_stamp;
        self.synced_file_id = landed.next_file_id;
        self.last_synced_change_counter = landed.next_cc;
        let wal_empty_now = std::fs::metadata(wal_path_for(&self.db_path))
            .map(|m| m.len() == 0)
            .unwrap_or(true);
        self.cleanly_truncated = landed.next_cleanly_truncated
            && wal_empty_now
            && file_stamp(&self.db_path) == landed.next_main_stamp;
        self.restarted_wal = None;
        self.txids_since_compact += 1;
        self.last_uploaded_ltx = Some((landed.txid, landed.expected_crc));
        if landed.is_full_sync {
            self.full_sync_count += 1;
        }
        if landed.is_delta_reset {
            self.delta_reset_sync_count += 1;
        }
        if self.last_wal_header.is_some() {
            self.pin_or_advance_read_mark();
        }
        self.save_position();
        if landed.is_full_sync || landed.is_delta_reset {
            self.save_page_hashes();
        }
    }

    /// Perform one incremental sync pass:
    /// - First run (empty S3 prefix): bootstraps `txid=1` cleanly from the local DB (+ WAL) and
    ///   pins a SQLite WAL read-mark.
    /// - Subsequent runs (same WAL salt, or first write after a lossless controlled checkpoint):
    ///   reads ONLY the 32-byte header when idle, or seeks directly to `synced_wal_frames` to
    ///   upload ONLY newly committed 4 KB WAL frames via `If-None-Match: *` (returns
    ///   [`VfsError::Fenced`] on 412 split-brain!).
    /// - Uncontrolled WAL salt rotation / non-WAL file change: safely uploads full committed state
    ///   at `current_txid + 1` so the LTX chain & PITR history remain 100% lossless.
    ///
    /// Looks now and then whether the backup can still be restored, see [`Self::is_broken`]. That never changes what is uploaded.
    pub fn sync_once(&mut self) -> Result<WalSyncReport, VfsError> {
        let result = self.sync_until_settled();
        if result.is_ok() {
            self.look_if_due();
        }
        result
    }

    /// Two looks in a row have found that nobody can restore this backup any more: a part of it is missing in the bucket. It has
    /// been said on stderr, and is said again every few minutes.
    pub fn is_broken(&self) -> bool {
        self.broken.looks >= 2
    }

    /// At most once a minute, and only if we have uploaded something since. In a thread of its own, also for writing the lines:
    /// neither the bucket nor a full stderr may hold up the next pass, the start of the app or its end.
    fn look_if_due(&mut self) {
        match self.look.as_ref().map(Receiver::try_recv) {
            Some(Err(TryRecvError::Empty)) => return,
            Some(Ok(broken)) => self.broken = broken,
            // It got no answer. That says nothing, neither good nor bad.
            Some(Err(TryRecvError::Disconnected)) | None => {}
        }
        self.look = None;
        let every = self.config.look_every.unwrap_or(std::time::Duration::from_secs(60));
        let nothing_new = |txid| txid == self.current_txid && self.broken.looks == 0;
        if self.current_txid == 0
            || self.config.only_a_new_name
            || self.looked.is_some_and(|(at, txid)| at.elapsed() < every || nothing_new(txid))
            || self.looking.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let looking = Looking(Arc::clone(&self.looking));
        self.looked = Some((Instant::now(), self.current_txid));
        let (store, ps, up_to, mut broken) = (Arc::clone(&self.store), prefix_slash(&self.prefix), self.current_txid, self.broken);
        let about = AboutBroken {
            prefix: self.prefix.clone(),
            db_path: self.db_path.clone(),
            program: self.config.program.clone(),
            encrypted: self.encryption_key.is_some(),
            tenant_key_id: self.tenant_key_id.clone(),
        };
        let (answer, look) = channel();
        self.look = Some(look);
        let look = move || {
            let _looking = looking;
            match missing_for_a_restore(store.as_ref(), &ps, up_to) {
                Err(e) => tracing::debug!(prefix = %ps, error = %e, "can't tell whether this backup can be restored"),
                Ok(None) => drop(answer.send(Broken::default())),
                Ok(Some(missing)) => {
                    broken.looks += 1;
                    let due = broken.lines_due(Instant::now());
                    let _ = answer.send(broken);
                    let until = Instant::now() + std::time::Duration::from_secs(1);
                    for line in &about.lines(&missing, &Utc::now().format("%Y%m%d-%H%M").to_string())[..due] {
                        say_on_stderr(line, until);
                    }
                }
            }
        };
        if self.store.supports_parallel_io() {
            // Without a thread, there is no answer, and the next look is due in a minute.
            let _ = std::thread::Builder::new().name("litebucket-wal-look".into()).spawn(look);
        } else {
            look();
        }
    }

    fn sync_until_settled(&mut self) -> Result<WalSyncReport, VfsError> {
        loop {
            let result = self.sync_once_inner();
            // Somebody else got there first, or an earlier upload of ours did, which had not
            // arrived yet when we looked. In that case, upload what came after it.
            if matches!(result, Err(VfsError::Fenced))
                && self.settle_unanswered_puts()? == NextTransaction::Ours
            {
                continue;
            }
            return result;
        }
    }

    /// What we know is about the old file if a link points to another one by now.
    fn follow_link(&mut self) {
        let real = real_path(&self.given_path);
        if real == self.db_path {
            return;
        }
        tracing::info!(prefix = %self.prefix, path = %real.display(), "the link to the database points to another file; uploading all of it");
        self.db_path = real;
        self.read_mark_conn = None;
        self.read_mark_active = false;
        self.last_wal_header = None;
        self.synced_wal_frames = 0;
        self.running_wal_cksum = (0, 0);
        self.cleanly_truncated = false;
        self.restarted_wal = None;
        self.last_main_mtime_and_len = None;
        self.last_uploaded_ltx = None;
        self.synced_page_hashes = None;
        for put in &mut self.unanswered_puts {
            put.next_wal_header = None;
            put.next_cleanly_truncated = false;
            put.next_main_stamp = None;
            put.hash_update = None;
        }
    }

    fn sync_once_inner(&mut self) -> Result<WalSyncReport, VfsError> {
        if !self.given_path.exists() {
            return Err(VfsError::S3(S3Error::Config(format!(
                "local sqlite file not found: {}",
                self.given_path.display()
            ))));
        }
        self.follow_link();

        // An upload without an answer may have arrived since. Look before we upload the same frames
        // again. If there is nothing yet, it can still arrive.
        if self.settle_unanswered_puts()? == NextTransaction::SomebodyElses {
            return Err(VfsError::Fenced);
        }

        // Discover existing remote head in O(1) S3 calls if we haven't bootstrapped yet (NEVER
        // swallow S3 errors here or a transient network blip could attempt to bootstrap at txid=1!)
        if self.current_txid == 0 {
            let init_wal_path = wal_path_for(&self.db_path);
            match discover_remote_head_info_with_store(&self.store, &self.prefix) {
                Ok(Some(_)) if self.config.only_a_new_name => return Err(VfsError::Fenced),
                Ok(Some(info)) => {
                    let txid = info.txid;
                    let commit_pages = info.commit_pages;
                    // Cold-start anti-clobber guard: refuse to silently overwrite a populated
                    // remote production DB with a brand-new tiny/empty local SQLite file (e.g.
                    // fresh migrations before restore, or accidental dev laptop run).
                    self.check_destructive_shrink(txid, commit_pages, &init_wal_path)?;
                    self.current_txid = txid;
                    self.last_commit_pages = commit_pages;
                    // Seed compaction backlog & wall-clock cooldown from remote `manifest.json`
                    // ONLY when opt-in time-gated / burst-capped scheduling is configured, so
                    // default `64/0/0` restarts keep v0.8.1's zero-backlog start and never trigger
                    // a multi-tenant compaction burst on deploy.
                    if self.config.compact_min_interval_secs > 0 || self.config.compact_max_txids > 0
                    {
                        self.txids_since_compact = txid.saturating_sub(info.snapshot_txid);
                    }
                    if self.config.compact_min_interval_secs > 0 {
                        if info.manifest_updated_at_ms > 0 {
                            let elapsed_ms = Utc::now()
                                .timestamp_millis()
                                .saturating_sub(info.manifest_updated_at_ms)
                                .max(0) as u64;
                            let min_ms = self.config.compact_min_interval_secs.saturating_mul(1000);
                            self.last_compact_at = if elapsed_ms >= min_ms {
                                None
                            } else {
                                Instant::now()
                                    .checked_sub(std::time::Duration::from_millis(elapsed_ms))
                            };
                        } else {
                            self.last_compact_at = None;
                        }
                    }
                    self.try_hydrate_from_persisted_position(txid, commit_pages, &init_wal_path);
                    self.try_load_page_hashes(txid, commit_pages);
                }
                Ok(None) | Err(VfsError::S3(S3Error::NotFound(_))) => {}
                Err(VfsError::S3(S3Error::Status {
                    status: 404,
                    ref body,
                    ..
                })) if body.contains("NoSuchBucket") || body.is_empty() => {
                    self.store.ensure_bucket()?;
                }
                Err(e) => return Err(e),
            }
        }

        // Bind the entire local pass (main file identity, stamp, WAL path, and WAL frame count) to
        // ONE canonical database target resolved *after* remote discovery, so a concurrent symlink
        // retarget (B -> A) can never pair database B's WAL with database A's clean-bootstrap state.
        let resolved_db_path =
            std::fs::canonicalize(&self.db_path).unwrap_or_else(|_| self.db_path.clone());
        let resolved_file_id = file_identity(&resolved_db_path);
        let wal_path = wal_path_for(&resolved_db_path);

        // Case 1: Brand-new S3 prefix -> bootstrap cleanly as txid=1 (pin read-mark after!).
        if self.current_txid == 0 {
            let wal_bytes = std::fs::read(&wal_path).ok();
            let parsed_wal = wal_bytes.as_deref().and_then(parse_committed_wal);
            if parsed_wal.is_none() {
                self.warn_if_not_wal_mode();
            }
            return self.upload_full_frame(1, parsed_wal.as_ref(), "bootstrap");
        }

        // If `db_path` (or the target of a symlink at `db_path`) was replaced by a different
        // underlying file while running, enforce the destructive-shrink guard FIRST and keep
        // `synced_file_id` intact until the replacement upload succeeds (so retries and mid-open
        // swaps are ALSO checked against the exact snapshot being published!).
        if let Some(prev_id) = self.synced_file_id
            && (resolved_file_id != Some(prev_id) || file_identity(&self.db_path) != Some(prev_id))
        {
            self.check_destructive_shrink(self.current_txid, self.last_commit_pages, &wal_path)?;
            self.release_read_mark();
            self.read_mark_conn = None;
            self.last_wal_header = None;
            self.synced_wal_frames = 0;
            self.running_wal_cksum = (0, 0);
            self.cleanly_truncated = false;
            self.restarted_wal = None;
            self.last_main_mtime_and_len = None;
            self.last_uploaded_ltx = None;
        }

        let target_still_matches = || {
            resolved_file_id.is_none() || file_identity(&self.db_path) == resolved_file_id
        };

        // Fast 32-byte header + file length probe (O(1) — zero full-WAL allocation!).
        if target_still_matches()
            && let Some((mut hdr, wal_len)) = read_wal_header_and_len(&wal_path)
        {
            let same_salt = self
                .last_wal_header
                .as_ref()
                .map(|prev| prev.salt1 == hdr.salt1 && prev.salt2 == hdr.salt2)
                .unwrap_or(false);

            // Fast path A: Continuing on the exact same WAL salt!
            if same_salt {
                let frame_size = (WAL_FRAME_HEADER_SIZE + hdr.page_size) as u64;
                let synced_bytes = (WAL_HEADER_SIZE as u64)
                    + (self.synced_wal_frames as u64).saturating_mul(frame_size);
                if wal_len < synced_bytes + frame_size {
                    let (checkpointed, tail_pages, tail_bytes) = self.maybe_controlled_checkpoint()?;
                    if checkpointed && !self.cleanly_truncated {
                        return self.upload_full_frame_inner(
                            self.current_txid + 1,
                            None,
                            "wal_reset_sync",
                            false,
                        );
                    }
                    let compacted = if self.deferred_bg_compaction
                        || self.config.compact_min_interval_secs > 0
                        || self.config.compact_max_txids > 0
                    {
                        self.maybe_compact()
                    } else {
                        self.reap_bg_compaction()
                    };
                    return Ok(WalSyncReport {
                        prefix: self.prefix.clone(),
                        mode: if tail_pages > 0 { "incremental_wal" } else { "noop" }.into(),
                        txid: self.current_txid,
                        pages_shipped: tail_pages,
                        commit_pages: self.last_commit_pages,
                        bytes_uploaded: tail_bytes,
                        wal_frames_synced: self.synced_wal_frames,
                        checkpointed,
                        compacted,
                    });
                }

                // An app that starts the WAL over resets the count just before it writes the new header.
                // Wait for that. If it doesn't come, whoever did that is gone, and our place is lost.
                let give_up = Instant::now() + std::time::Duration::from_secs(1);
                let mut counted = committed_wal_frames(&resolved_db_path)?;
                while counted < self.synced_wal_frames
                    && Instant::now() < give_up
                    && read_wal_header_and_len(&wal_path).is_some_and(|(now, _)| now == hdr)
                {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                    counted = committed_wal_frames(&resolved_db_path)?;
                }

                // Seek directly to `synced_wal_frames` and verify ONLY newly appended tail frames!
                if target_still_matches()
                    && let Some((new_frames, new_cksum)) = read_wal_tail_frames(
                        &wal_path,
                        &hdr,
                        self.synced_wal_frames,
                        self.running_wal_cksum,
                        counted,
                    )
                {
                    if new_frames.is_empty() {
                        let (checkpointed, tail_pages, tail_bytes) = self.maybe_controlled_checkpoint()?;
                        if checkpointed && !self.cleanly_truncated {
                            return self.upload_full_frame_inner(
                                self.current_txid + 1,
                                None,
                                "wal_reset_sync",
                                false,
                            );
                        }
                        let compacted = if self.deferred_bg_compaction
                            || self.config.compact_min_interval_secs > 0
                            || self.config.compact_max_txids > 0
                        {
                            self.maybe_compact()
                        } else {
                            self.reap_bg_compaction()
                        };
                        return Ok(WalSyncReport {
                            prefix: self.prefix.clone(),
                            mode: if tail_pages > 0 { "incremental_wal" } else { "noop" }.into(),
                            txid: self.current_txid,
                            pages_shipped: tail_pages,
                            commit_pages: self.last_commit_pages,
                            bytes_uploaded: tail_bytes,
                            wal_frames_synced: self.synced_wal_frames,
                            checkpointed,
                            compacted,
                        });
                    }
                    // The WAL has grown since our last checkpoint. It does so without starting over
                    // while a reader still uses it. Then the new frames need a checkpoint of their
                    // own, and until that one the main file says nothing about them.
                    self.cleanly_truncated = false;
                    self.restarted_wal = None;
                    return self.ship_incremental_frames(
                        &resolved_db_path,
                        resolved_file_id,
                        &hdr,
                        &new_frames,
                        new_cksum,
                    );
                }

                // `read_wal_tail_frames` returned `None`: a concurrent writer rotated the WAL
                // header between our initial 32-byte probe and tail read. Refresh `hdr` so a
                // clean post-checkpoint `salt1 -> salt1 + 1` restart still hits Fast Path B!
                if let Some((fresh_hdr, _)) = read_wal_header_and_len(&wal_path) {
                    hdr = fresh_hdr;
                }
            }

            // Fast path B: First write into a brand-new WAL right after a mathematically
            // verified clean bootstrap, post-restore seed, or write-locked `PASSIVE` checkpoint
            // where the main DB file has NOT changed -> stream incrementally from frame 0 with
            // ZERO full-DB re-upload!
            // Note: SQLite's `walRestartLog` bumps `salt1` by exactly +1 in shared `-shm` across
            // all connections, whereas `checkpoint_seq` is connection-local across multi-writer pools.
            let ckpt_seq_ok = match self.restarted_wal {
                Some((prev_salt1, _, _)) => hdr.salt1 == prev_salt1.wrapping_add(1),
                None => true,
            };
            if self.cleanly_truncated
                && ckpt_seq_ok
                && target_still_matches()
                && file_stamp(&resolved_db_path) == self.last_main_mtime_and_len
                && let Some((new_frames, new_cksum)) = read_wal_tail_frames(
                    &wal_path,
                    &hdr,
                    0,
                    (hdr.cksum1, hdr.cksum2),
                    committed_wal_frames(&resolved_db_path)?,
                )
                && target_still_matches()
            {
                self.cleanly_truncated = false;
                self.restarted_wal = None;
                self.last_wal_header = Some(hdr.clone());
                self.synced_wal_frames = 0;
                self.running_wal_cksum = (hdr.cksum1, hdr.cksum2);
                if new_frames.is_empty() {
                    self.pin_or_advance_read_mark();
                    let compacted = if self.deferred_bg_compaction
                        || self.config.compact_min_interval_secs > 0
                        || self.config.compact_max_txids > 0
                    {
                        self.maybe_compact()
                    } else {
                        self.reap_bg_compaction()
                    };
                    return Ok(WalSyncReport {
                        prefix: self.prefix.clone(),
                        mode: "noop".into(),
                        txid: self.current_txid,
                        pages_shipped: 0,
                        commit_pages: self.last_commit_pages,
                        bytes_uploaded: 0,
                        wal_frames_synced: 0,
                        checkpointed: false,
                        compacted,
                    });
                }
                return self.ship_incremental_frames(
                    &resolved_db_path,
                    resolved_file_id,
                    &hdr,
                    &new_frames,
                    new_cksum,
                );
            }

            // Uncontrolled WAL salt rotation (e.g., external checkpoint or first run resuming
            // an existing S3 prefix): safely upload monotonic full state at current_txid + 1.
            self.cleanly_truncated = false;
            self.restarted_wal = None;
            let wal_bytes = std::fs::read(&wal_path).ok();
            let parsed_wal = wal_bytes.as_deref().and_then(parse_committed_wal);
            let next_txid = self.current_txid + 1;
            return self.upload_full_frame(next_txid, parsed_wal.as_ref(), "wal_reset_sync");
        }

        // Case 3: No active WAL (either cleanly truncated awaiting next write, or DELETE journal mode).
        // Always verify `cur_stamp == self.last_main_mtime_and_len` (and `is_some()`) so neither
        // an external checkpoint nor a non-lossless controlled checkpoint (`last_main_mtime_and_len = None`)
        // can ever be misclassified as a `noop`.
        let cur_stamp = file_stamp(&resolved_db_path);
        if cur_stamp.is_some()
            && target_still_matches()
            && cur_stamp == self.last_main_mtime_and_len
            && (self.cleanly_truncated || self.last_wal_header.is_none())
        {
            let compacted = if self.deferred_bg_compaction
                || self.config.compact_min_interval_secs > 0
                || self.config.compact_max_txids > 0
            {
                self.maybe_compact()
            } else {
                self.reap_bg_compaction()
            };
            return Ok(WalSyncReport {
                prefix: self.prefix.clone(),
                mode: "noop".into(),
                txid: self.current_txid,
                pages_shipped: 0,
                commit_pages: self.last_commit_pages,
                bytes_uploaded: 0,
                wal_frames_synced: 0,
                checkpointed: false,
                compacted,
            });
        }
        self.cleanly_truncated = false;
        self.restarted_wal = None;
        self.warn_if_not_wal_mode();
        let next_txid = self.current_txid + 1;
        self.upload_full_frame(next_txid, None, "wal_reset_sync")
    }

    fn upload_incremental_batch(
        &mut self,
        resolved_db_path: &Path,
        expected_file_id: Option<(u64, u64)>,
        hdr: &WalHeader,
        new_frames: &[WalFrame],
        new_cksum: (u32, u32),
    ) -> Result<(usize, usize), VfsError> {
        // Reject incremental publication if the symlink/file moved to another inode mid-pass.
        if let Some(exp) = expected_file_id
            && (file_identity(&self.db_path) != Some(exp)
                || file_identity(resolved_db_path) != Some(exp))
        {
            return Err(VfsError::S3(S3Error::Config(format!(
                "'{}' was replaced by another file during incremental WAL pass",
                self.db_path.display()
            ))));
        }
        let mut dirty: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut commit_pages = self.last_commit_pages;
        let mut latest_cc = self.last_synced_change_counter;
        for f in new_frames {
            let mut p = f.page.clone();
            if f.pgno == 1 && p.len() >= 28 {
                latest_cc = Some(u32::from_be_bytes([p[24], p[25], p[26], p[27]]));
            }
            normalize_page1_for_vfs(f.pgno, &mut p);
            dirty.insert(f.pgno, p);
            if f.db_size_after_commit > 0 {
                commit_pages = f.db_size_after_commit;
            }
        }
        let entries: Vec<(u32, Vec<u8>)> = dirty.into_iter().collect();
        let next_txid = self.current_txid + 1;
        let now_ms = Utc::now().timestamp_millis();
        let pre_upload_stamp = file_stamp(resolved_db_path);
        let pre_upload_file_id = expected_file_id.or_else(|| file_identity(resolved_db_path));
        if let Some(exp) = expected_file_id
            && file_identity(&self.db_path) != Some(exp)
        {
            return Err(VfsError::S3(S3Error::Config(format!(
                "'{}' was replaced by another file before uploading incremental WAL batch",
                self.db_path.display()
            ))));
        }
        let ltx_bytes = encode_ltx_entries_with_key(
            LTX_FLAG_INCREMENTAL,
            hdr.page_size as u32,
            commit_pages,
            next_txid,
            next_txid,
            now_ms,
            &entries,
            self.encryption_key.as_ref(),
        )?;
        let expected_crc = LtxHeader::decode(&ltx_bytes)?.payload_crc64;
        let key = format!("{}ltx/{:016x}.ltx", prefix_slash(&self.prefix), next_txid);
        let bytes_uploaded = ltx_bytes.len();
        if let Err(e) = self.store.put_if_none_match(&key, ltx_bytes) {
            if !matches!(e, S3Error::PreconditionFailed(_)) {
                let hash_update = self.synced_page_hashes.as_ref().map(|_| {
                    AmbiguousPageHashUpdate::Delta {
                        expected_prev_txid: self.current_txid,
                        page_size: hdr.page_size as u32,
                        commit_pages,
                        dirty: entries
                            .iter()
                            .map(|(pg, data)| (*pg, page_content_hash16(data)))
                            .collect(),
                    }
                });
                self.remember_unanswered_put(PendingAmbiguousPut {
                    txid: next_txid,
                    expected_crc,
                    commit_pages,
                    next_wal_header: self.last_wal_header.clone(),
                    next_synced_wal_frames: self.synced_wal_frames + new_frames.len(),
                    next_running_wal_cksum: new_cksum,
                    next_main_stamp: pre_upload_stamp,
                    next_file_id: pre_upload_file_id,
                    next_cc: latest_cc,
                    next_cleanly_truncated: false,
                    is_full_sync: false,
                    is_delta_reset: false,
                    hash_update,
                });
            }
            return Err(map_put_err(e));
        }

        if let Some(ref mut sp) = self.synced_page_hashes {
            if sp.txid + 1 == next_txid
                && sp.page_size == hdr.page_size as u32
                && (self.config.passive_shadow || commit_pages <= MAX_TRACKED_HASH_PAGES)
            {
                let hashes = Arc::make_mut(&mut sp.hashes);
                let target_len = commit_pages as usize;
                if target_len > hashes.len() {
                    let zero_hash = page_content_hash16(&vec![0u8; hdr.page_size]);
                    hashes.resize(target_len, zero_hash);
                } else if target_len < hashes.len() {
                    hashes.truncate(target_len);
                }
                for (pg, data) in &entries {
                    if *pg >= 1 && (*pg as usize) <= hashes.len() {
                        hashes[(*pg - 1) as usize] = page_content_hash16(data);
                    }
                }
                sp.txid = next_txid;
            } else {
                self.synced_page_hashes = None;
            }
        }

        self.current_txid = next_txid;
        self.last_commit_pages = commit_pages;
        self.synced_wal_frames += new_frames.len();
        self.running_wal_cksum = new_cksum;
        self.last_main_mtime_and_len = pre_upload_stamp;
        self.synced_file_id = pre_upload_file_id;
        self.last_synced_change_counter = latest_cc;
        self.txids_since_compact += 1;
        self.last_uploaded_ltx = Some((next_txid, expected_crc));
        self.save_position();
        Ok((entries.len(), bytes_uploaded))
    }

    fn ship_incremental_frames(
        &mut self,
        resolved_db_path: &Path,
        resolved_file_id: Option<(u64, u64)>,
        hdr: &WalHeader,
        new_frames: &[WalFrame],
        new_cksum: (u32, u32),
    ) -> Result<WalSyncReport, VfsError> {
        let (pages_shipped, bytes_uploaded) = self.upload_incremental_batch(
            resolved_db_path,
            resolved_file_id,
            hdr,
            new_frames,
            new_cksum,
        )?;

        // Advance read-mark to newly synced position, then run controlled checkpoint & compaction.
        let (checkpointed, tail_pages, tail_bytes) = self.maybe_controlled_checkpoint()?;
        if checkpointed && !self.cleanly_truncated {
            // Concurrent writes slipped into the checkpoint (e.g. external bypass or mutant);
            // immediately upload the checkpointed state so even a single final-drain `sync_once()`
            // call can never exit with unsynced committed frames.
            return self.upload_full_frame(self.current_txid + 1, None, "wal_reset_sync");
        }
        if !checkpointed {
            self.pin_or_advance_read_mark();
        }
        let compacted = self.maybe_compact();

        Ok(WalSyncReport {
            prefix: self.prefix.clone(),
            mode: "incremental_wal".into(),
            txid: self.current_txid,
            pages_shipped: pages_shipped + tail_pages,
            commit_pages: self.last_commit_pages,
            bytes_uploaded: bytes_uploaded + tail_bytes,
            wal_frames_synced: self.synced_wal_frames,
            checkpointed,
            compacted,
        })
    }

    fn upload_full_frame(
        &mut self,
        target_txid: u64,
        parsed_wal: Option<&CommittedWal>,
        mode: &str,
    ) -> Result<WalSyncReport, VfsError> {
        self.upload_full_frame_inner(target_txid, parsed_wal, mode, true)
    }

    fn upload_full_frame_inner(
        &mut self,
        target_txid: u64,
        parsed_wal: Option<&CommittedWal>,
        mode: &str,
        allow_post_checkpoint: bool,
    ) -> Result<WalSyncReport, VfsError> {
        let result = self.upload_whole_database(target_txid, parsed_wal, mode, allow_post_checkpoint);
        if result.is_err() {
            // The next try reads everything again anyway. Until then, the app's WAL has to be able to start over, or it
            // grows for as long as the bucket is away.
            self.release_read_mark();
        }
        result
    }

    /// Lets go of `snapshot`, but not of our place in the WAL: it takes a while until the upload is done. Without the
    /// read-mark, the app could start the WAL over meanwhile, or SQLite deletes it when the app closes its last
    /// connection. Then the next pass would have to upload the whole database again.
    fn finish_and_keep_our_place(&mut self, snapshot: LocalSnapshot) -> Result<Option<(u64, u64)>, VfsError> {
        // Without a WAL, an open read transaction would block the app's commits.
        if snapshot.wal_mode {
            self.pin_or_advance_read_mark();
        }
        snapshot.finish()
    }

    fn upload_whole_database(
        &mut self,
        target_txid: u64,
        parsed_wal: Option<&CommittedWal>,
        mode: &str,
        allow_post_checkpoint: bool,
    ) -> Result<WalSyncReport, VfsError> {
        self.release_read_mark();

        let chunk_pages = if self.config.snapshot_chunk_pages >= 4 {
            self.config.snapshot_chunk_pages
        } else {
            std::env::var("LITEBUCKET_SNAPSHOT_CHUNK_PAGES")
                .ok()
                .and_then(|s| s.trim().parse::<u32>().ok())
                .filter(|&n| n >= 4)
                .unwrap_or(DEFAULT_SNAPSHOT_CHUNK_PAGES)
        };

        // For initial txid=1 without an active WAL overlay (and outside passive shadow mode, which
        // must never run `PRAGMA wal_checkpoint(TRUNCATE)`), reuse our streaming chunked pusher so
        // production bootstrap keeps `#226`'s exact `nothing_there` / `put_empty_manifest` /
        // `first_commit_counts` fencing AND full `PRAGMA integrity_check;`, while still collecting
        // per-page digests and LTX CRC64 in the same single pass for zero-egress local compaction!
        if !self.config.passive_shadow
            && !self.config.only_a_new_name
            && target_txid == 1
            && parsed_wal.map(|(_, f, _)| f.is_empty()).unwrap_or(true)
        {
            let pre_upload_stamp = self.settled_stamp();
            let push_out = push_sqlite_file_for_replicator(
                Arc::clone(&self.store),
                &self.prefix,
                &self.db_path,
                self.encryption_key.clone(),
                chunk_pages,
                self.tracks_page_hashes(),
            )?;
            let rep = push_out.report;
            self.current_txid = rep.txid;
            self.last_commit_pages = rep.commit_pages;
            self.last_wal_header = parsed_wal.map(|(h, _, _)| h.clone());
            self.synced_wal_frames = parsed_wal.map(|(_, f, _)| f.len()).unwrap_or(0);
            self.running_wal_cksum = parsed_wal.map(|(_, _, c)| *c).unwrap_or((0, 0));
            self.last_main_mtime_and_len = pre_upload_stamp;
            self.synced_file_id = push_out.snapshot_file_id.or_else(|| file_identity(&self.db_path));
            self.last_synced_change_counter = read_change_counter(&self.db_path);
            let wal_empty_after_push = std::fs::metadata(wal_path_for(&self.db_path))
                .map(|m| m.len() == 0)
                .unwrap_or(true);
            self.cleanly_truncated = self.last_wal_header.is_none()
                && wal_empty_after_push
                && file_stamp(&self.db_path) == pre_upload_stamp;
            self.restarted_wal = None;
            self.full_sync_count += 1;
            self.last_uploaded_ltx = Some((rep.txid, push_out.ltx_payload_crc64));
            if let Some(hashes) = push_out.page_hashes
                && hashes.len() == rep.commit_pages as usize
            {
                self.synced_page_hashes = Some(SyncedPageHashes {
                    txid: rep.txid,
                    page_size: rep.page_size,
                    hashes: Arc::new(hashes),
                    verified_in_session: true,
                });
            }
            if self.last_wal_header.is_some() {
                self.pin_or_advance_read_mark();
            }
            self.save_position();
            return Ok(WalSyncReport {
                prefix: self.prefix.clone(),
                mode: mode.into(),
                txid: rep.txid,
                pages_shipped: rep.commit_pages as usize,
                commit_pages: rep.commit_pages,
                bytes_uploaded: rep.bytes_uploaded,
                wal_frames_synced: self.synced_wal_frames,
                checkpointed: false,
                compacted: false,
            });
        }

        // One consistent state of the database, held until its last page has been read. Checkpoints,
        // restarts of the WAL and writers may all happen meanwhile: see `local_snapshot`.
        let snapshot = LocalSnapshot::open(&self.db_path, self.how_to_stamp())?;
        let pre_snapshot_file_id = snapshot.file_id;
        // Validate destructive-shrink protection directly on the exact opened snapshot whenever
        // we haven't completed a sync yet (`synced_file_id.is_none()`) OR when replacing a
        // different file (closes failed-first-sync, failed-retry, and check-to-open TOCTOU!).
        if self.current_txid > 0
            && (self.synced_file_id.is_none() || pre_snapshot_file_id != self.synced_file_id)
        {
            self.check_destructive_shrink_pages(
                self.current_txid,
                self.last_commit_pages,
                snapshot.commit_pages,
            )?;
        }
        let next_wal_header = snapshot.wal.as_ref().map(|w| w.header.clone());
        let next_synced_frames = snapshot.wal.as_ref().map_or(0, |w| w.frames);
        let next_wal_cksum = snapshot.wal.as_ref().map_or((0, 0), |w| w.cksum);
        let page_size = snapshot.page_size;
        let file_len = snapshot.file_len;
        let commit_pages = snapshot.commit_pages;
        let latest_cc = Some(snapshot.change_counter);
        let now_ms = Utc::now().timestamp_millis();
        let pfx = prefix_slash(&self.prefix);

        // Passive shadow delta fast path: when an external checkpointer (e.g. Litestream)
        // rotates the WAL salt, diff local pages against our exact per-page digests from
        // `current_txid` so we upload ONLY changed pages (or 0 bytes if already synced!)
        // instead of re-uploading the entire database every checkpoint cycle.
        let mut precomputed_hashes: Option<Vec<[u8; 16]>> = None;
        if self.config.passive_shadow
            && mode == "wal_reset_sync"
            && let Some(ref prev_sp) = self.synced_page_hashes
            && prev_sp.txid == self.current_txid
            && prev_sp.page_size == page_size as u32
            && prev_sp.hashes.len() == self.last_commit_pages as usize
        {
            let mut new_hashes = Vec::with_capacity(commit_pages as usize);
            let mut changed_entries: Vec<(u32, Vec<u8>)> = Vec::new();
            let mut too_many_changes = false;
            let delta_page_limit = if commit_pages <= 64 {
                chunk_pages as usize
            } else {
                (chunk_pages as usize).min((commit_pages as usize) / 2)
            };
            const READ_PAGES: u32 = 256;
            for first in (1..=commit_pages).step_by(READ_PAGES as usize) {
                let last = (first + READ_PAGES - 1).min(commit_pages);
                snapshot.visit_pages(first, last, |pg, page| {
                    let h = page_content_hash16(page);
                    new_hashes.push(h);
                    let changed = (pg as usize) > prev_sp.hashes.len()
                        || prev_sp.hashes[(pg - 1) as usize] != h;
                    if changed && !too_many_changes {
                        if changed_entries.len() >= delta_page_limit {
                            too_many_changes = true;
                            changed_entries.clear();
                        } else {
                            changed_entries.push((pg, page.to_vec()));
                        }
                    }
                })?;
            }

            if !too_many_changes {
                let pre_upload_stamp = snapshot.finish()?;

                if changed_entries.is_empty() && commit_pages == self.last_commit_pages {
                    self.last_wal_header = next_wal_header.clone();
                    self.synced_wal_frames = next_synced_frames;
                    self.running_wal_cksum = next_wal_cksum;
                    self.last_main_mtime_and_len = pre_upload_stamp;
                    self.synced_file_id = pre_snapshot_file_id;
                    self.last_synced_change_counter = latest_cc;
                    let wal_empty_after_upload = std::fs::metadata(wal_path_for(&self.db_path))
                        .map(|m| m.len() == 0)
                        .unwrap_or(true);
                    self.cleanly_truncated = self.last_wal_header.is_none()
                        && wal_empty_after_upload
                        && file_stamp(&self.db_path) == pre_upload_stamp;
                    self.restarted_wal = None;
                    self.save_position();
                    self.save_page_hashes();
                    return Ok(WalSyncReport {
                        prefix: self.prefix.clone(),
                        mode: "noop".into(),
                        txid: self.current_txid,
                        pages_shipped: 0,
                        commit_pages: self.last_commit_pages,
                        bytes_uploaded: 0,
                        wal_frames_synced: self.synced_wal_frames,
                        checkpointed: false,
                        compacted: false,
                    });
                }

                let ltx_bytes = encode_ltx_entries_with_key(
                    LTX_FLAG_INCREMENTAL,
                    page_size as u32,
                    commit_pages,
                    target_txid,
                    target_txid,
                    now_ms,
                    &changed_entries,
                    self.encryption_key.as_ref(),
                )?;
                let expected_crc = LtxHeader::decode(&ltx_bytes)?.payload_crc64;
                let key = format!("{pfx}ltx/{target_txid:016x}.ltx");
                let len = ltx_bytes.len();
                if let Err(e) = self.store.put_if_none_match(&key, ltx_bytes) {
                    if !matches!(e, S3Error::PreconditionFailed(_)) {
                        self.remember_unanswered_put(PendingAmbiguousPut {
                            txid: target_txid,
                            expected_crc,
                            commit_pages,
                            next_wal_header: next_wal_header.clone(),
                            next_synced_wal_frames: next_synced_frames,
                            next_running_wal_cksum: next_wal_cksum,
                            next_main_stamp: pre_upload_stamp,
                            next_file_id: pre_snapshot_file_id,
                            next_cc: latest_cc,
                            next_cleanly_truncated: next_wal_header.is_none(),
                            is_full_sync: false,
                            is_delta_reset: true,
                            hash_update: Some(AmbiguousPageHashUpdate::Full(SyncedPageHashes {
                                txid: target_txid,
                                page_size: page_size as u32,
                                hashes: Arc::new(new_hashes),
                                verified_in_session: prev_sp.verified_in_session,
                            })),
                        });
                    }
                    return Err(map_put_err(e));
                }

                let pages_shipped = changed_entries.len();
                self.current_txid = target_txid;
                self.last_commit_pages = commit_pages;
                self.last_wal_header = next_wal_header.clone();
                self.synced_wal_frames = next_synced_frames;
                self.running_wal_cksum = next_wal_cksum;
                self.last_main_mtime_and_len = pre_upload_stamp;
                self.synced_file_id = pre_snapshot_file_id;
                self.last_synced_change_counter = latest_cc;
                let wal_empty_after_upload = std::fs::metadata(wal_path_for(&self.db_path))
                    .map(|m| m.len() == 0)
                    .unwrap_or(true);
                self.cleanly_truncated = self.last_wal_header.is_none()
                    && wal_empty_after_upload
                    && file_stamp(&self.db_path) == pre_upload_stamp;
                self.restarted_wal = None;
                self.delta_reset_sync_count += 1;
                self.txids_since_compact += 1;
                self.last_uploaded_ltx = Some((target_txid, expected_crc));
                let prev_verified = self
                    .synced_page_hashes
                    .as_ref()
                    .is_some_and(|sp| sp.verified_in_session);
                self.synced_page_hashes = Some(SyncedPageHashes {
                    txid: target_txid,
                    page_size: page_size as u32,
                    hashes: Arc::new(new_hashes),
                    verified_in_session: prev_verified,
                });
                self.save_position();
                self.save_page_hashes();
                let compacted = self.maybe_compact();

                return Ok(WalSyncReport {
                    prefix: self.prefix.clone(),
                    mode: "wal_reset_delta".into(),
                    txid: self.current_txid,
                    pages_shipped,
                    commit_pages: self.last_commit_pages,
                    bytes_uploaded: len,
                    wal_frames_synced: self.synced_wal_frames,
                    checkpointed: false,
                    compacted,
                });
            }

            // Too many pages changed (e.g., VACUUM): reuse the hashes we already computed
            // while falling through to the chunked full-snapshot upload.
            precomputed_hashes = Some(new_hashes);
        }

        let compute_hashes_in_full_path = self.tracks_page_hashes()
            && precomputed_hashes.is_none()
            && (self.config.passive_shadow || commit_pages <= MAX_TRACKED_HASH_PAGES);
        let mut built_hashes: Option<Vec<[u8; 16]>> = precomputed_hashes;
        let pre_upload_stamp;
        let (bytes_uploaded, full_expected_crc) = if commit_pages <= chunk_pages {
            let entries = snapshot.read_pages(1, commit_pages)?;
            if compute_hashes_in_full_path {
                built_hashes = Some(
                    entries
                        .iter()
                        .map(|(_, data)| page_content_hash16(data))
                        .collect(),
                );
            }
            pre_upload_stamp = self.finish_and_keep_our_place(snapshot)?;
            let ltx_bytes = encode_ltx_entries_with_key(
                LTX_FLAG_INCREMENTAL,
                page_size as u32,
                commit_pages,
                target_txid,
                target_txid,
                now_ms,
                &entries,
                self.encryption_key.as_ref(),
            )?;
            let ltx_hdr = LtxHeader::decode(&ltx_bytes)?;
            let expected_crc = ltx_hdr.payload_crc64;
            let tag = ltx_hdr.tag();
            let key = format!("{pfx}ltx/{target_txid:016x}.ltx");
            let len = ltx_bytes.len();
            if self.config.only_a_new_name {
                self.check_that_we_are_the_first(&pfx, false)?;
            } else if target_txid == 1 {
                let empty_manifest = nothing_there(self.store.as_ref(), &pfx)?;
                if self.encryption_key.is_some() && empty_manifest.is_none() {
                    put_empty_manifest(self.store.as_ref(), &pfx, page_size as u32, chunk_pages)?;
                }
            }
            if let Err(e) = self.store.put_if_none_match(&key, ltx_bytes) {
                if !matches!(e, S3Error::PreconditionFailed(_)) {
                    let hash_update = built_hashes.map(|hashes| {
                        AmbiguousPageHashUpdate::Full(SyncedPageHashes {
                            txid: target_txid,
                            page_size: page_size as u32,
                            hashes: Arc::new(hashes),
                            verified_in_session: true,
                        })
                    });
                    self.remember_unanswered_put(PendingAmbiguousPut {
                        txid: target_txid,
                        expected_crc,
                        commit_pages,
                        next_wal_header: next_wal_header.clone(),
                        next_synced_wal_frames: next_synced_frames,
                        next_running_wal_cksum: next_wal_cksum,
                        next_main_stamp: pre_upload_stamp,
                        next_file_id: pre_snapshot_file_id,
                        next_cc: latest_cc,
                        next_cleanly_truncated: next_wal_header.is_none(),
                        is_full_sync: true,
                        is_delta_reset: false,
                        hash_update,
                    });
                }
                return Err(map_put_err(e));
            }
            if self.config.only_a_new_name {
                self.check_that_we_are_the_first(&pfx, true)?;
            } else if target_txid == 1 && !first_commit_counts(self.store.as_ref(), &pfx, tag)? {
                return Err(VfsError::Fenced);
            }
            (len, expected_crc)
        } else {
            let mut empty_manifest = if target_txid == 1 && !self.config.only_a_new_name {
                nothing_there(self.store.as_ref(), &pfx)?
            } else {
                None
            };
            // Stream 16 MB chunks (up to 4 parallel HTTP/2 workers when supported, bounded RAM
            // even on multi-GB live DBs!), emit 1-RTT `.lbp` boot_pack + `hot_page_ranges`, then
            // atomically commit `LTX_FLAG_CHUNK_COMMIT` via `If-None-Match: *` (412 fenced!).
            let hotlist_enabled = hotlist_enabled_from_env();
            let total_chunks = commit_pages.div_ceil(chunk_pages);
            let mut chunks = Vec::with_capacity(total_chunks as usize);
            let mut total_uploaded = 0usize;
            let t_upload = Instant::now();
            let completed_chunks = AtomicUsize::new(0);
            let completed_bytes = AtomicUsize::new(0);
            let progress_step = ((total_chunks as usize) / 10).clamp(1, 32);

            type ReplChunkOutput = (
                SnapshotChunk,
                usize,
                Vec<u32>,
                Vec<(u32, Vec<u8>)>,
                Vec<(u32, Vec<u8>)>,
                Vec<[u8; 16]>,
            );

            let upload_repl_chunk = |cidx: u32| -> Result<ReplChunkOutput, VfsError> {
                let start_pg = cidx * chunk_pages + 1;
                let end_pg = ((cidx + 1) * chunk_pages).min(commit_pages);
                let count = (end_pg - start_pg + 1) as u32;
                let entries = snapshot.read_pages(start_pg, end_pg)?;
                let mut structural = Vec::new();
                let mut priority_bp: Vec<(u32, Vec<u8>)> = Vec::new();
                let mut struct_bp: Vec<(u32, Vec<u8>)> = Vec::new();
                let mut chunk_hashes: Vec<[u8; 16]> = if compute_hashes_in_full_path {
                    Vec::with_capacity(entries.len())
                } else {
                    Vec::new()
                };
                let mut chunk_cs = 0u64;
                for (pg, data) in &entries {
                    chunk_cs ^= page_checksum(*pg, data);
                    if compute_hashes_in_full_path {
                        chunk_hashes.push(page_content_hash16(data));
                    }
                    if hotlist_enabled {
                        let is_struct = is_sqlite_btree_structural_page(*pg, data, commit_pages);
                        let is_root = *pg == 1 || snapshot.schema_root_pages.contains(pg);
                        if is_struct || is_root {
                            structural.push(*pg);
                        }
                        if is_root && priority_bp.len() < BOOT_PACK_MAX_PAGES {
                            priority_bp.push((*pg, data.clone()));
                        } else if is_struct && struct_bp.len() < BOOT_PACK_MAX_PAGES {
                            struct_bp.push((*pg, data.clone()));
                        }
                    }
                }
                let snap_bytes = encode_ltx_entries_with_key(
                    LTX_FLAG_SNAPSHOT,
                    page_size as u32,
                    commit_pages,
                    1,
                    target_txid,
                    now_ms,
                    &entries,
                    self.encryption_key.as_ref(),
                )?;
                let snap_hdr = LtxHeader::decode(&snap_bytes)?;
                let uniq = &uuid::Uuid::new_v4().simple().to_string()[..12];
                let snap_key = format!("{pfx}snapshots/c{cidx:08x}-{target_txid:016x}-{uniq}.ltx");
                let sz = snap_bytes.len();
                self.store
                    .put_if_none_match(&snap_key, snap_bytes)
                    .map_err(map_put_err)?;
                let done = completed_chunks.fetch_add(1, Ordering::Relaxed) + 1;
                let bytes_done = completed_bytes.fetch_add(sz, Ordering::Relaxed) + sz;
                if total_chunks >= 4
                    && (done.is_multiple_of(progress_step) || done == total_chunks as usize)
                {
                    let elapsed = t_upload.elapsed().as_secs_f64().max(0.001);
                    let mb_done = bytes_done as f64 / (1024.0 * 1024.0);
                    let total_mb = file_len as f64 / (1024.0 * 1024.0);
                    tracing::info!(
                        prefix = %self.prefix,
                        chunks = format_args!("{done}/{total_chunks}"),
                        uploaded_mb = format_args!("{mb_done:.1}/{total_mb:.1}"),
                        mib_per_s = format_args!("{:.1}", mb_done / elapsed),
                        "litebucket replicate: chunk upload progress"
                    );
                }
                Ok((
                    SnapshotChunk {
                        chunk_idx: cidx,
                        key: snap_key,
                        txid: target_txid,
                        page_count: count,
                        data_offset: snap_hdr.data_start_offset(),
                        encrypted: snap_hdr.is_encrypted(),
                        checksum: Some(chunk_cs),
                    },
                    sz,
                    structural,
                    priority_bp,
                    struct_bp,
                    chunk_hashes,
                ))
            };

            let mut structural_pages: Vec<u32> = Vec::new();
            let mut priority_bp_map: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
            let mut struct_bp_map: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
            let mut all_chunk_hashes: Vec<[u8; 16]> = if compute_hashes_in_full_path {
                Vec::with_capacity(commit_pages as usize)
            } else {
                Vec::new()
            };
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
            if self.store.supports_parallel_io() && total_chunks > 1 {
                let workers = (total_chunks as usize).min(4);
                let next_c = AtomicUsize::new(0);
                type ChunkSlot = Mutex<Option<Result<ReplChunkOutput, VfsError>>>;
                let results: Vec<ChunkSlot> =
                    (0..total_chunks).map(|_| Mutex::new(None)).collect();
                std::thread::scope(|scope| {
                    for _ in 0..workers {
                        let next_c = &next_c;
                        let results = &results;
                        let upload_repl_chunk = &upload_repl_chunk;
                        scope.spawn(move || loop {
                            let c = next_c.fetch_add(1, Ordering::Relaxed) as u32;
                            if c >= total_chunks {
                                break;
                            }
                            *results[c as usize].lock() = Some(upload_repl_chunk(c));
                        });
                    }
                });
                for slot in results {
                    let (ch, sz, st, pri_bp, st_bp, ch_hashes) =
                        slot.into_inner().expect("replicate chunk worker result")?;
                    chunks.push(ch);
                    total_uploaded += sz;
                    structural_pages.extend(st);
                    record_bp(pri_bp, st_bp);
                    if compute_hashes_in_full_path {
                        all_chunk_hashes.extend(ch_hashes);
                    }
                }
            } else {
                for cidx in 0..total_chunks {
                    let (ch, sz, st, pri_bp, st_bp, ch_hashes) = upload_repl_chunk(cidx)?;
                    chunks.push(ch);
                    total_uploaded += sz;
                    structural_pages.extend(st);
                    record_bp(pri_bp, st_bp);
                    if compute_hashes_in_full_path {
                        all_chunk_hashes.extend(ch_hashes);
                    }
                }
            }
            if compute_hashes_in_full_path {
                built_hashes = Some(all_chunk_hashes);
            }
            pre_upload_stamp = self.finish_and_keep_our_place(snapshot)?;

            let snapshot_key = chunks.first().map(|c| c.key.clone()).unwrap_or_default();
            let hot_page_ranges = if hotlist_enabled {
                encode_hot_page_ranges(
                    &structural_pages,
                    &[],
                    commit_pages,
                    DEFAULT_HOTLIST_MAX_PAGES,
                )
            } else {
                Vec::new()
            };
            let boot_pack_key = if hotlist_enabled {
                if let Some((bp_key, _bp_pages, bp_bytes)) = build_and_upload_boot_pack(
                    self.store.as_ref(),
                    &pfx,
                    target_txid,
                    page_size as u32,
                    commit_pages,
                    priority_bp_map,
                    struct_bp_map,
                    self.encryption_key.as_ref(),
                    false,
                ) {
                    total_uploaded += bp_bytes;
                    Some(bp_key)
                } else {
                    None
                }
            } else {
                None
            };
            let db_checksum = Some(
                chunks
                    .iter()
                    .fold(0u64, |acc, c| acc ^ c.checksum.unwrap_or(0)),
            );
            let mut manifest = SnapshotManifest {
                snapshot_txid: target_txid,
                snapshot_key,
                page_size: page_size as u32,
                commit_pages,
                updated_at_ms: now_ms,
                chunk_pages,
                chunks,
                inline_chunk_b64: None,
                hot_page_ranges,
                db_checksum,
                boot_pack_key,
                parent_prefixes: Vec::new(),
                expires_at_ms: None,
                wrapped_dek: None,
                fork_parent_prefix: None,
                fork_txid: None,
                last_ltx: None,
                life: None,
            };
            let manifest_json = serde_json::to_vec(&manifest).unwrap();
            let ltx_bytes = encode_chunk_commit_ltx(
                page_size as u32,
                commit_pages,
                target_txid,
                now_ms,
                &manifest_json,
            );
            let expected_crc = LtxHeader::decode(&ltx_bytes)?.payload_crc64;
            total_uploaded += ltx_bytes.len();
            let ltx_key = format!("{pfx}ltx/{target_txid:016x}.ltx");
            // The pieces may have taken minutes.
            self.check_that_we_are_the_first(&pfx, false)?;
            if target_txid == 1
                && !self.config.only_a_new_name
                && self.encryption_key.is_some()
                && empty_manifest.is_none()
            {
                empty_manifest = Some(put_empty_manifest(
                    self.store.as_ref(),
                    &pfx,
                    page_size as u32,
                    chunk_pages,
                )?);
            }
            if let Err(e) = self.store.put_if_none_match(&ltx_key, ltx_bytes) {
                if !matches!(e, S3Error::PreconditionFailed(_)) {
                    let hash_update = built_hashes.map(|hashes| {
                        AmbiguousPageHashUpdate::Full(SyncedPageHashes {
                            txid: target_txid,
                            page_size: page_size as u32,
                            hashes: Arc::new(hashes),
                            verified_in_session: true,
                        })
                    });
                    self.remember_unanswered_put(PendingAmbiguousPut {
                        txid: target_txid,
                        expected_crc,
                        commit_pages,
                        next_wal_header: next_wal_header.clone(),
                        next_synced_wal_frames: next_synced_frames,
                        next_running_wal_cksum: next_wal_cksum,
                        next_main_stamp: pre_upload_stamp,
                        next_file_id: pre_snapshot_file_id,
                        next_cc: latest_cc,
                        next_cleanly_truncated: next_wal_header.is_none(),
                        is_full_sync: true,
                        is_delta_reset: false,
                        hash_update,
                    });
                }
                return Err(map_put_err(e));
            }
            self.check_that_we_are_the_first(&pfx, true)?;
            // Monotonic CAS update on `manifest.json` so a delayed upload can never regress
            // a newer manifest written by a peer or compactor.
            let mkey = format!("{pfx}manifest.json");
            if target_txid == 1 {
                let put = match empty_manifest {
                    Some(etag) => self.store.put_if_match(&mkey, manifest_json, &etag),
                    None => self.store.put_if_none_match(&mkey, manifest_json),
                };
                match put {
                    Ok(_) => {}
                    Err(S3Error::PreconditionFailed(_)) => return Err(VfsError::Fenced),
                    Err(e) => return Err(VfsError::S3(e)),
                }
            } else {
                match self.store.get_object(&mkey) {
                    Ok(existing) => {
                        let cur = serde_json::from_slice::<SnapshotManifest>(&existing.body).ok();
                        if target_txid > cur.as_ref().map_or(0, |m| m.snapshot_txid) {
                            manifest.life = cur.and_then(|m| m.life);
                            let body = serde_json::to_vec(&manifest).unwrap();
                            let _ = crate::restore_base::keep(self.store.as_ref(), &mkey, &existing)
                                .and_then(|()| self.store.put_if_match(&mkey, body, &existing.etag));
                        }
                    }
                    Err(S3Error::NotFound(_)) => {
                        let _ = self.store.put_if_none_match(&mkey, manifest_json);
                    }
                    Err(_) => {}
                }
            }
            (total_uploaded, expected_crc)
        };

        let pages_shipped = commit_pages as usize;

        self.current_txid = target_txid;
        self.last_commit_pages = commit_pages;
        self.last_wal_header = next_wal_header.clone();
        self.synced_wal_frames = next_synced_frames;
        self.running_wal_cksum = next_wal_cksum;
        self.last_main_mtime_and_len = pre_upload_stamp;
        self.synced_file_id = pre_snapshot_file_id;
        self.last_synced_change_counter = latest_cc;
        let wal_empty_after_upload = std::fs::metadata(wal_path_for(&self.db_path))
            .map(|m| m.len() == 0)
            .unwrap_or(true);
        self.cleanly_truncated = self.last_wal_header.is_none()
            && wal_empty_after_upload
            && file_stamp(&self.db_path) == pre_upload_stamp;
        self.restarted_wal = None;
        self.full_sync_count += 1;
        self.txids_since_compact += 1;
        self.last_uploaded_ltx = Some((target_txid, full_expected_crc));
        if let Some(hashes) = built_hashes
            && hashes.len() == commit_pages as usize
        {
            self.synced_page_hashes = Some(SyncedPageHashes {
                txid: target_txid,
                page_size: page_size as u32,
                hashes: Arc::new(hashes),
                verified_in_session: true,
            });
            self.save_page_hashes();
        } else {
            self.synced_page_hashes = None;
        }
        self.save_position();

        let (checkpointed, tail_pages, tail_bytes) = if allow_post_checkpoint {
            self.maybe_controlled_checkpoint()?
        } else {
            (false, 0, 0)
        };
        if checkpointed && !self.cleanly_truncated {
            return self.upload_full_frame_inner(
                self.current_txid + 1,
                None,
                "wal_reset_sync",
                false,
            );
        }
        if !checkpointed {
            if self.last_wal_header.is_some() {
                self.pin_or_advance_read_mark();
            } else {
                self.release_read_mark();
            }
        }
        let compacted = self.maybe_compact();

        Ok(WalSyncReport {
            prefix: self.prefix.clone(),
            mode: mode.into(),
            txid: self.current_txid,
            pages_shipped: pages_shipped + tail_pages,
            commit_pages: self.last_commit_pages,
            bytes_uploaded: bytes_uploaded + tail_bytes,
            wal_frames_synced: self.synced_wal_frames,
            checkpointed,
            compacted,
        })
    }
}

pub(crate) fn file_stamp(path: &Path) -> Option<(u64, u64)> {
    let m = std::fs::metadata(path).ok()?;
    let mtime = m
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos() as u64;
    Some((on_simulated_clock(mtime), m.len()))
}

pub(crate) fn file_identity(path: &Path) -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let m = std::fs::metadata(path).ok()?;
        Some((m.dev(), m.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

/// The stamp of a file, once the next write is sure to change it.
///
/// Files are stamped with a clock that stands still for 1 to 10 ms at a time (always before Linux
/// 6.13, sometimes since). Two writes in a row can leave the same time, so an equal time only proves
/// that nothing was written if the clock had moved on when we looked. Git calls such entries "racily
/// clean". Whoever compares stamps later must have read the file's content *after* this returns, or
/// keep others from writing until it does.
///
/// `None`, which equals no stamp, if waiting does not help: the filesystem stores whole seconds.
fn settled_file_stamp(path: &Path) -> Option<(u64, u64)> {
    const SECOND: u64 = 1_000_000_000;
    let deadline = Instant::now() + std::time::Duration::from_millis(200);
    loop {
        let stamp = file_stamp(path)?;
        let (mtime, now) = (stamp.0, file_clock_now());
        // FAT counts in steps of two seconds.
        let coarse = mtime.is_multiple_of(SECOND) && now.abs_diff(mtime) <= 2 * SECOND;
        // A time in the future was set by a tool, or the clock was set back since. The next write
        // gets the current time, which is another one.
        if !coarse && (now > mtime || mtime - now > SECOND) {
            return Some(stamp);
        }
        if coarse || Instant::now() >= deadline {
            return None;
        }
        wait_for_the_file_clock();
    }
}

/// The time a file would be stamped with if it was written now, or a little earlier.
fn file_clock_now() -> u64 {
    on_simulated_clock(real_file_clock_now())
}

fn real_file_clock_now() -> u64 {
    #[cfg(target_os = "linux")]
    {
        let mut t = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `t` is a valid place to write the time to.
        if unsafe { libc::clock_gettime(libc::CLOCK_REALTIME_COARSE, &mut t) } == 0 {
            return t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64;
        }
    }
    // We don't know how long this system's clock stands still. 10 ms is the most we know of.
    let since_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    since_epoch.saturating_sub(10_000_000)
}

fn wait_for_the_file_clock() {
    let now = real_file_clock_now();
    std::thread::sleep(std::time::Duration::from_micros(300));
    SIMULATED_TICKS.with_borrow_mut(|ticks| {
        if let Some(ticks) = ticks {
            while real_file_clock_now() <= now {
                std::thread::sleep(std::time::Duration::from_micros(300));
            }
            ticks.push(real_file_clock_now());
        }
    });
}

thread_local! {
    /// When the simulated file clock moved, in order.
    static SIMULATED_TICKS: std::cell::RefCell<Option<Vec<u64>>> = const { std::cell::RefCell::new(None) };
}

/// Make the replicator see file times, on this thread, as if their clock moved only when it waits
/// for that. For tests: whether two writes really leave the same time depends on the kernel and on
/// luck, and this is the worst case.
#[doc(hidden)]
pub fn simulate_a_file_clock_that_stands_still(on: bool) {
    SIMULATED_TICKS.set(on.then(Vec::new));
    if on {
        wait_for_the_file_clock();
    }
}

fn on_simulated_clock(nanos: u64) -> u64 {
    SIMULATED_TICKS.with_borrow(|ticks| match ticks {
        Some(ticks) => ticks[..ticks.partition_point(|&t| t <= nanos)].last().copied().unwrap_or(0),
        None => nanos,
    })
}

/// Fast local SQLite committed page count (main DB pages + any committed WAL size update) used by
/// the cold-start anti-clobber guard.
fn local_db_committed_pages(db_path: &Path, wal_path: &Path) -> Option<u32> {
    if std::fs::metadata(db_path).ok()?.len() < 100 {
        return Some(0);
    }
    let (hdr, len) = read_db_header(db_path)?;
    let ps_raw = u16::from_be_bytes([hdr[16], hdr[17]]);
    let page_size = if ps_raw == 1 { 65536u64 } else { ps_raw as u64 };
    if page_size == 0 {
        return None;
    }
    let mut pages = (len / page_size) as u32;
    if let Ok(wal_bytes) = std::fs::read(wal_path)
        && let Some((whdr, frames, _)) = parse_committed_wal(&wal_bytes)
        && whdr.page_size as u64 == page_size
    {
        for wf in frames {
            if wf.db_size_after_commit > 0 {
                pages = wf.db_size_after_commit;
            }
        }
    }
    Some(pages)
}

/// Exclusive non-blocking OS file lock (`flock(LOCK_EX | LOCK_NB)`) on a shared Docker/Kamal
/// storage volume so a new container's replicator waits cleanly for the old container's replicator
/// to finish its final `SIGTERM` WAL drain before taking over (zero deploy-overlap 412 fencing).
pub struct VolumeLock {
    #[allow(dead_code)]
    file: File,
    path: PathBuf,
}

impl VolumeLock {
    /// Attempt to acquire an exclusive non-blocking lock on `path`.
    /// Returns `Ok(Some(lock))` if acquired, `Ok(None)` if currently held by another process.
    pub fn try_acquire(path: impl Into<PathBuf>) -> std::io::Result<Option<Self>> {
        let path = path.into();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        // raw open: a lock file.
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let mut file = opts.open(&path)?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let meta = file.metadata()?;
            let euid = unsafe { libc::geteuid() };
            if !meta.is_file() || meta.uid() != euid {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "volume lock file must be a regular file owned by the current user",
                ));
            }
            if (meta.mode() & 0o077) != 0 {
                file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            }
            use std::os::unix::io::AsRawFd;
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if rc != 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.raw_os_error() == Some(libc::EWOULDBLOCK)
                    || err.raw_os_error() == Some(libc::EAGAIN)
                {
                    return Ok(None);
                }
                return Err(err);
            }
        }

        let _ = file.set_len(0);
        let _ = file.seek(SeekFrom::Start(0));
        let _ = writeln!(file, "{}", std::process::id());
        let _ = file.flush();
        Ok(Some(Self { file, path }))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for VolumeLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            unsafe {
                libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
            }
        }
    }
}

/// One explicit local SQLite file target for [`WalReplicatorPool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicateDbTarget {
    pub path: PathBuf,
    pub prefix: String,
    #[serde(default)]
    pub tenant_key_id: Option<String>,
}

/// Unified multi-target Gear 1 replication configuration supporting explicit DBs (e.g.
/// `storage/production.sqlite3`) AND a dynamic `tenants_dir` (`storage/tenants/*.sqlite3` or
/// `storage/tenants/<slug>/main.sqlite3`) in one shared parallel pool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicatePoolConfig {
    #[serde(default)]
    pub dbs: Vec<ReplicateDbTarget>,
    #[serde(default)]
    pub tenants_dir: Option<PathBuf>,
    #[serde(default = "default_prefix_root")]
    pub prefix_root: String,
    #[serde(default)]
    pub per_tenant_key: bool,
    #[serde(default = "default_auto_restore")]
    pub auto_restore: bool,
    #[serde(default = "default_max_workers")]
    pub max_workers: usize,
    #[serde(default = "WalReplicatorConfig::production")]
    pub replicator: WalReplicatorConfig,
}

fn default_prefix_root() -> String {
    "tenants".into()
}

fn default_auto_restore() -> bool {
    true
}

fn default_max_workers() -> usize {
    8
}

impl Default for ReplicatePoolConfig {
    fn default() -> Self {
        Self {
            dbs: Vec::new(),
            tenants_dir: None,
            prefix_root: default_prefix_root(),
            per_tenant_key: false,
            auto_restore: default_auto_restore(),
            max_workers: default_max_workers(),
            replicator: WalReplicatorConfig::production(),
        }
    }
}

/// Live telemetry snapshot of a [`WalReplicatorPool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicatePoolSnapshot {
    pub active_databases: usize,
    pub fenced_prefixes: Vec<String>,
    pub total_syncs: u64,
    pub total_checkpoints: u64,
    pub total_compactions: u64,
    pub total_errors: u64,
}

/// A server that has lost its disk starts without its tenants. Restoring them takes a person, so say so.
fn name_tenants_left_in_bucket(store: &dyn BlockingObjectStore, config: &ReplicatePoolConfig, log: &mut dyn Write) {
    let Some(dir) = config.tenants_dir.as_deref().filter(|d| discover_tenant_dbs(d).is_empty()) else { return };
    let root = format!("{}/", config.prefix_root.trim_matches('/')).trim_start_matches('/').to_string();
    let explicit = |tenant: &str| config.dbs.iter().any(|d| d.prefix.trim_matches('/') == format!("{root}{tenant}"));
    let found = store.list_prefix(&root).unwrap_or_default();
    let tenants = found.iter().filter_map(|o| o.key.strip_prefix(&root)?.split_once('/'));
    let names: BTreeSet<&str> = tenants.filter(|(t, file)| file.starts_with("ltx/") && !explicit(t)).map(|(t, _)| t).collect();
    if !names.is_empty() {
        let (n, dir) = (names.len(), dir.display());
        let some = names.into_iter().take(100).collect::<Vec<_>>().join(", ");
        let _ = writeln!(log, "[litebucket] {n} TENANTS ARE IN THE BUCKET, BUT NOT RESTORED TO {dir}: {some}. Before the app \
            opens one, run: litebucket pull --prefix {root}<tenant> -o <its file>");
    }
}

/// Discover per-tenant SQLite databases under `tenants_dir`.
/// Supports both flat files (`tenants/<slug>.sqlite3`, e.g. Rails `activerecord-tenanted`)
/// and nested dirs (`tenants/<slug>/main.sqlite3`, e.g. `laravel-tenanted`).
pub fn discover_tenant_dbs(tenants_dir: &Path) -> Vec<(String, PathBuf)> {
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir(tenants_dir) else {
        return found;
    };
    let is_regular_non_symlink_file = |p: &Path| -> bool {
        std::fs::symlink_metadata(p)
            .map(|m| !m.file_type().is_symlink() && m.is_file())
            .unwrap_or(false)
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            // Never follow symlinks inside `--tenants-dir` (prevents arbitrary host file exfiltration).
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(|s| s.to_string()) else {
            continue;
        };
        if meta.is_dir() {
            let Ok(tid) = sanitize_tenant_id(&name) else {
                continue;
            };
            let candidates = [
                path.join("main.sqlite3"),
                path.join("main.sqlite"),
                path.join("production.sqlite3"),
                path.join(format!("{tid}.sqlite3")),
            ];
            if let Some(db) = candidates.into_iter().find(|p| is_regular_non_symlink_file(p)) {
                found.push((tid, db));
            }
        } else if meta.is_file() {
            let stem = name
                .strip_suffix(".sqlite3")
                .or_else(|| name.strip_suffix(".sqlite"))
                .or_else(|| name.strip_suffix(".db"));
            if let Some(raw_tid) = stem
                && let Ok(tid) = sanitize_tenant_id(raw_tid)
            {
                found.push((tid, path));
            }
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    found
}

/// Multi-target parallel Gear 1 WAL replicator pool managing explicit DB targets (such as a shared
/// `primary` database) AND dynamically discovered per-tenant SQLite databases in one process.
pub struct WalReplicatorPool {
    store: Arc<dyn BlockingObjectStore>,
    base_key: Option<EncryptionKey>,
    config: ReplicatePoolConfig,
    explicit_prefixes: HashSet<String>,
    replicators: BTreeMap<String, WalReplicator>,
    fenced_prefixes: HashSet<String>,
    restored_attempted: HashSet<String>,
    total_syncs: u64,
    total_checkpoints: u64,
    total_compactions: u64,
    total_errors: u64,
    total_bytes_uploaded: u64,
    last_success_unix_secs: u64,
    /// When a pass last uploaded something, or found nothing to upload.
    last_good_pass: Option<Instant>,
    /// The databases whose last sync failed.
    failing: HashSet<String>,
    /// One of them is looking whether its backup can still be restored.
    looking: Arc<AtomicBool>,
}

impl WalReplicatorPool {
    /// Construct a `WalReplicatorPool`, validating all explicit prefixes and rejecting duplicates.
    pub fn try_new(
        store: Arc<dyn BlockingObjectStore>,
        base_key: Option<EncryptionKey>,
        mut config: ReplicatePoolConfig,
    ) -> Result<Self, VfsError> {
        if config.replicator.passive_shadow {
            config.replicator.checkpoint_threshold_pages = 0;
            config.auto_restore = false;
        }
        let mut explicit_prefixes = HashSet::new();
        for d in &config.dbs {
            let norm = S3Config::validate_and_normalize_prefix(&d.prefix).map_err(VfsError::S3)?;
            let clean = norm.trim_matches('/').to_string();
            if clean.is_empty() {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "invalid empty replication prefix {:?}",
                    d.prefix
                ))));
            }
            if !explicit_prefixes.insert(clean.clone()) {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "duplicate replication prefix '{clean}' in WalReplicatorPool config"
                ))));
            }
        }
        if store.supports_parallel_io() && config.auto_restore {
            let (store, config) = (Arc::clone(&store), config.clone());
            std::thread::spawn(move || name_tenants_left_in_bucket(store.as_ref(), &config, &mut std::io::stderr()));
        }
        Ok(Self {
            store,
            base_key,
            config,
            explicit_prefixes,
            replicators: BTreeMap::new(),
            fenced_prefixes: HashSet::new(),
            restored_attempted: HashSet::new(),
            total_syncs: 0,
            total_checkpoints: 0,
            total_compactions: 0,
            total_errors: 0,
            total_bytes_uploaded: 0,
            last_success_unix_secs: 0,
            last_good_pass: None,
            failing: HashSet::new(),
            looking: Arc::default(),
        })
    }

    pub fn new(
        store: Arc<dyn BlockingObjectStore>,
        base_key: Option<EncryptionKey>,
        config: ReplicatePoolConfig,
    ) -> Self {
        Self::try_new(store, base_key, config)
            .expect("invalid WalReplicatorPool configuration (duplicate or invalid prefix)")
    }

    /// Auto-restore any missing explicit `dbs` from S3/R2 on boot (once per target).
    ///
    /// Distinguishes a genuinely empty remote prefix (`txid == 0 && commit_pages == 0`, or
    /// `404 NoSuchBucket` after `ensure_bucket`) from real S3/auth/region/decryption failures
    /// (`403`, wrong encryption key, `301`, `503`), logging and returning any real error instead
    /// of silently swallowing it.
    pub fn restore_missing_explicit_dbs(&mut self) -> Result<Vec<(String, u64, u64)>, VfsError> {
        if !self.config.auto_restore {
            return Ok(Vec::new());
        }
        let mut restored = Vec::new();
        for target in &self.config.dbs {
            let prefix = target.prefix.trim_matches('/').to_string();
            if target.path.exists() || !self.restored_attempted.insert(prefix.clone()) {
                continue;
            }
            let key = match (&self.base_key, target.tenant_key_id.as_deref()) {
                (Some(k), Some(tid)) => match k.derive_for_tenant(tid) {
                    Ok(dk) => Some(dk),
                    Err(e) => {
                        self.total_errors += 1;
                        self.restored_attempted.remove(&prefix);
                        tracing::error!(
                            prefix = %prefix,
                            tenant_key_id = %tid,
                            error = %e,
                            "auto-restore failed: invalid tenant_key_id (refusing plaintext fallback)"
                        );
                        return Err(VfsError::Ltx(crate::ltx::LtxError::Crypto(e)));
                    }
                },
                (Some(k), None) => Some(k.clone()),
                (None, _) => None,
            };
            let remember = self.config.replicator.persist_position;
            match restore_sqlite_file(Arc::clone(&self.store), &prefix, &target.path, key, remember) {
                Ok(rep) if rep.txid == 0 && rep.commit_pages == 0 => {
                    tracing::info!(
                        prefix = %prefix,
                        "remote prefix is empty; skipping boot auto-restore"
                    );
                }
                Ok(rep) => restored.push((prefix, rep.txid, rep.bytes_written)),
                Err(VfsError::S3(S3Error::Status {
                    status: 404,
                    ref body,
                    ..
                })) if body.contains("NoSuchBucket") || body.is_empty() => {
                    self.store.ensure_bucket()?;
                    tracing::info!(
                        prefix = %prefix,
                        "remote bucket did not exist yet (created via ensure_bucket); skipping boot auto-restore"
                    );
                }
                Err(e) => {
                    self.total_errors += 1;
                    self.restored_attempted.remove(&prefix);
                    tracing::error!(
                        prefix = %prefix,
                        path = %target.path.display(),
                        error = %e,
                        "auto-restore from S3/R2 failed"
                    );
                    return Err(e);
                }
            }
        }
        Ok(restored)
    }

    /// Discover new explicit/tenant DBs, prune deleted dynamic tenant DBs, and execute one parallel
    /// replication pass (up to `config.max_workers` concurrent HTTP/2 workers).
    pub fn sync_pass(&mut self) -> Vec<Result<WalSyncReport, (String, VfsError)>> {
        let errors_before = self.total_errors;
        // 1. Register explicit DB targets once their local files exist
        for target in &self.config.dbs {
            if !target.path.exists() {
                continue;
            }
            let prefix = target.prefix.trim_matches('/').to_string();
            if !self.replicators.contains_key(&prefix) {
                let key = match (&self.base_key, target.tenant_key_id.as_deref()) {
                    (Some(k), Some(tid)) => match k.derive_for_tenant(tid) {
                        Ok(dk) => Some(dk),
                        Err(e) => {
                            self.total_errors += 1;
                            tracing::warn!(prefix = %prefix, error = %e, "failed to derive tenant key");
                            continue;
                        }
                    },
                    (Some(k), None) => Some(k.clone()),
                    (None, _) => None,
                };
                let mut rep = WalReplicator::with_config(
                    Arc::clone(&self.store),
                    target.path.clone(),
                    prefix.clone(),
                    key,
                    self.config.replicator.clone(),
                );
                rep.tenant_key_id = target.tenant_key_id.clone();
                rep.looking = Arc::clone(&self.looking);
                self.replicators.insert(prefix, rep);
            }
        }

        // 2. Dynamically discover new per-tenant DBs under `tenants_dir` (zero restart!)
        if let Some(ref tdir) = self.config.tenants_dir {
            let root = self.config.prefix_root.trim_matches('/');
            for (tid, db_path) in discover_tenant_dbs(tdir) {
                let prefix = if root.is_empty() {
                    tid.clone()
                } else {
                    format!("{root}/{tid}")
                };
                if !self.replicators.contains_key(&prefix) {
                    let key = match (&self.base_key, self.config.per_tenant_key) {
                        (Some(k), true) => match k.derive_for_tenant(&tid) {
                            Ok(dk) => Some(dk),
                            Err(e) => {
                                self.total_errors += 1;
                                tracing::warn!(tenant = %tid, error = %e, "failed to derive per-tenant key");
                                continue;
                            }
                        },
                        (Some(k), false) => Some(k.clone()),
                        (None, _) => None,
                    };
                    let mut rep = WalReplicator::with_config(
                        Arc::clone(&self.store),
                        db_path,
                        prefix.clone(),
                        key,
                        self.config.replicator.clone(),
                    );
                    rep.tenant_key_id = self.config.per_tenant_key.then_some(tid);
                    rep.looking = Arc::clone(&self.looking);
                    self.replicators.insert(prefix, rep);
                }
            }
        }

        // 3. Prune deleted dynamic tenant DBs cleanly (prevents leaks & log spam after offboarding)
        let explicit = &self.explicit_prefixes;
        self.replicators
            .retain(|pfx, rep| explicit.contains(pfx) || rep.given_path.exists());

        // 4. Collect unfenced, existing replicators for parallel execution
        let mut active: Vec<(String, WalReplicator)> = Vec::new();
        let mut gone = false;
        let keys: Vec<String> = self.replicators.keys().cloned().collect();
        for k in keys {
            if self.fenced_prefixes.contains(&k) {
                continue;
            }
            if let Some(rep) = self.replicators.get(&k)
                && !rep.given_path.exists()
            {
                // An explicit one, and it was there: step 3 has forgotten the tenants that are gone.
                self.failing.insert(k);
                gone = true;
                continue;
            }
            if let Some(rep) = self.replicators.remove(&k) {
                active.push((k, rep));
            }
        }
        if active.is_empty() {
            // Good only as long as no database has ever been uploaded. Later, all of them are gone or can't be found. One
            // that failed before and is gone is a deleted tenant, unless it is an explicit one.
            if self.last_success_unix_secs == 0 && self.total_errors == errors_before && !gone {
                self.last_good_pass = Some(Instant::now());
            }
            return Vec::new();
        }

        let max_w = self.config.max_workers.clamp(1, 16);
        let workers = active.len().min(max_w);
        let chunk_size = active.len().div_ceil(workers);
        let mut results: Vec<Result<WalSyncReport, (String, VfsError)>> = Vec::new();

        std::thread::scope(|s| {
            let mut handles = Vec::new();
            for chunk in active.chunks_mut(chunk_size) {
                handles.push(s.spawn(move || {
                    let mut local_out = Vec::with_capacity(chunk.len());
                    for (pfx, rep) in chunk.iter_mut() {
                        match rep.sync_once() {
                            Ok(r) => local_out.push(Ok(r)),
                            Err(e) => local_out.push(Err((pfx.clone(), e))),
                        }
                    }
                    local_out
                }));
            }
            for h in handles {
                if let Ok(mut part) = h.join() {
                    results.append(&mut part);
                }
            }
        });

        for (pfx, rep) in active {
            self.replicators.insert(pfx, rep);
        }
        for res in &results {
            match res {
                Ok(r) => self.failing.remove(&r.prefix),
                Err((prefix, _)) => self.failing.insert(prefix.clone()),
            };
            match res {
                Ok(r) => {
                    if r.mode != "noop" {
                        self.total_syncs += 1;
                    }
                    if r.checkpointed {
                        self.total_checkpoints += 1;
                    }
                    if r.compacted {
                        self.total_compactions += 1;
                    }
                    self.total_bytes_uploaded =
                        self.total_bytes_uploaded.saturating_add(r.bytes_uploaded as u64);
                    self.last_success_unix_secs = Utc::now().timestamp().max(0) as u64;
                    if !gone {
                        self.last_good_pass = Some(Instant::now());
                    }
                }
                Err((pfx, VfsError::Fenced)) => {
                    self.fenced_prefixes.insert(pfx.clone());
                    self.total_errors += 1;
                }
                Err(_) => {
                    self.total_errors += 1;
                }
            }
        }
        results
    }

    pub fn fenced_prefixes(&self) -> &HashSet<String> {
        &self.fenced_prefixes
    }

    pub fn snapshot(&self) -> ReplicatePoolSnapshot {
        let mut fenced: Vec<String> = self.fenced_prefixes.iter().cloned().collect();
        fenced.sort();
        ReplicatePoolSnapshot {
            active_databases: self.replicators.len(),
            fenced_prefixes: fenced,
            total_syncs: self.total_syncs,
            total_checkpoints: self.total_checkpoints,
            total_compactions: self.total_compactions,
            total_errors: self.total_errors,
        }
    }

    /// What the pool has reached so far, to be asked while it is busy with the next pass.
    pub fn status(&self) -> ReplicatePoolStatus {
        let sum = |count: fn(&WalReplicator) -> u64| self.replicators.values().map(count).sum();
        ReplicatePoolStatus {
            pool: self.snapshot(),
            total_bytes_uploaded: self.total_bytes_uploaded,
            total_full_syncs: sum(WalReplicator::full_sync_count),
            total_resumed: sum(WalReplicator::resumed_from_position_count),
            total_tail_flushes: sum(WalReplicator::checkpoint_tail_flushes),
            last_success_unix_secs: self.last_success_unix_secs,
            last_good_pass: self.last_good_pass,
            txids: self.replicators.iter().map(|(prefix, rep)| (prefix.clone(), rep.current_txid())).collect(),
            failing: self.failing.clone(),
            broken: self.replicators.iter().filter(|(_, rep)| rep.is_broken()).map(|(prefix, _)| prefix.clone()).collect(),
        }
    }

    /// [`ReplicatePoolStatus::lag_seconds`]
    pub fn lag_seconds(&self) -> u64 {
        self.status().lag_seconds()
    }

    /// [`ReplicatePoolStatus::is_healthy`]
    pub fn is_healthy(&self, max_lag_secs: u64) -> bool {
        self.status().is_healthy(max_lag_secs)
    }

    /// [`ReplicatePoolStatus::prometheus_metrics`]
    pub fn prometheus_metrics(&self) -> String {
        self.status().prometheus_metrics()
    }
}

/// What a [`WalReplicatorPool`] had reached after its last pass. The pool itself is busy for as long as its uploads
/// take, and this can be asked at any time. The lag is worked out when it is asked, so it grows while a pass stands still.
#[derive(Debug, Clone)]
pub struct ReplicatePoolStatus {
    pool: ReplicatePoolSnapshot,
    total_bytes_uploaded: u64,
    total_full_syncs: u64,
    total_resumed: u64,
    total_tail_flushes: u64,
    last_success_unix_secs: u64,
    last_good_pass: Option<Instant>,
    txids: Vec<(String, u64)>,
    failing: HashSet<String>,
    broken: HashSet<String>,
}

impl ReplicatePoolStatus {
    /// Seconds since the last successful replication pass (`0` if no pass has run yet).
    pub fn lag_seconds(&self) -> u64 {
        if self.last_success_unix_secs == 0 {
            return 0;
        }
        let now = Utc::now().timestamp().max(0) as u64;
        now.saturating_sub(self.last_success_unix_secs)
    }

    /// True when zero databases are fenced, and the last pass that uploaded something or found nothing to upload was
    /// at most `max_lag_secs` ago (`0`: however long ago). False as long as there was none. A pass doesn't count if the
    /// file of an explicit database that was there is gone.
    pub fn is_healthy(&self, max_lag_secs: u64) -> bool {
        let in_time = |last: Instant| max_lag_secs == 0 || last.elapsed().as_secs() <= max_lag_secs;
        self.pool.fenced_prefixes.is_empty() && self.last_good_pass.is_some_and(in_time)
    }

    pub fn fenced_prefixes(&self) -> &[String] {
        &self.pool.fenced_prefixes
    }

    /// Render Prometheus metrics (`text/plain; version=0.0.4`) for Gear 1 WAL replication.
    pub fn prometheus_metrics(&self) -> String {
        let mut out = String::with_capacity(2048);
        let Self { total_full_syncs, total_resumed, total_tail_flushes, .. } = self;
        let lag = self.lag_seconds();

        out.push_str("# HELP litebucket_wal_active_databases Number of active SQLite databases tracked by Gear 1 replicator\n");
        out.push_str("# TYPE litebucket_wal_active_databases gauge\n");
        out.push_str(&format!(
            "litebucket_wal_active_databases {}\n",
            self.pool.active_databases
        ));
        out.push_str("# HELP litebucket_wal_fenced_databases Number of split-brain fenced (412) databases\n");
        out.push_str("# TYPE litebucket_wal_fenced_databases gauge\n");
        out.push_str(&format!(
            "litebucket_wal_fenced_databases {}\n",
            self.pool.fenced_prefixes.len()
        ));
        out.push_str("# HELP litebucket_wal_syncs_total Total non-noop WAL sync uploads\n");
        out.push_str("# TYPE litebucket_wal_syncs_total counter\n");
        out.push_str(&format!("litebucket_wal_syncs_total {}\n", self.pool.total_syncs));
        out.push_str("# HELP litebucket_wal_checkpoints_total Total controlled WAL checkpoints\n");
        out.push_str("# TYPE litebucket_wal_checkpoints_total counter\n");
        out.push_str(&format!(
            "litebucket_wal_checkpoints_total {}\n",
            self.pool.total_checkpoints
        ));
        out.push_str("# HELP litebucket_wal_compactions_total Total periodic snapshot compactions\n");
        out.push_str("# TYPE litebucket_wal_compactions_total counter\n");
        out.push_str(&format!(
            "litebucket_wal_compactions_total {}\n",
            self.pool.total_compactions
        ));
        out.push_str("# HELP litebucket_wal_errors_total Total replication errors\n");
        out.push_str("# TYPE litebucket_wal_errors_total counter\n");
        out.push_str(&format!(
            "litebucket_wal_errors_total {}\n",
            self.pool.total_errors
        ));
        out.push_str("# HELP litebucket_wal_bytes_uploaded_total Total bytes uploaded to S3/R2\n");
        out.push_str("# TYPE litebucket_wal_bytes_uploaded_total counter\n");
        out.push_str(&format!(
            "litebucket_wal_bytes_uploaded_total {}\n",
            self.total_bytes_uploaded
        ));
        out.push_str("# HELP litebucket_wal_full_syncs_total Total full-DB snapshot syncs across active replicators\n");
        out.push_str("# TYPE litebucket_wal_full_syncs_total counter\n");
        out.push_str(&format!(
            "litebucket_wal_full_syncs_total {total_full_syncs}\n"
        ));
        out.push_str("# HELP litebucket_wal_resumed_positions_total Total incremental cold restarts hydrated from persisted WAL position\n");
        out.push_str("# TYPE litebucket_wal_resumed_positions_total counter\n");
        out.push_str(&format!(
            "litebucket_wal_resumed_positions_total {total_resumed}\n"
        ));
        out.push_str("# HELP litebucket_wal_checkpoint_tail_flushes_total Total concurrent tail-frame flushes performed under BEGIN IMMEDIATE\n");
        out.push_str("# TYPE litebucket_wal_checkpoint_tail_flushes_total counter\n");
        out.push_str(&format!(
            "litebucket_wal_checkpoint_tail_flushes_total {total_tail_flushes}\n"
        ));
        out.push_str("# HELP litebucket_wal_lag_seconds Seconds since last successful sync pass\n");
        out.push_str("# TYPE litebucket_wal_lag_seconds gauge\n");
        out.push_str(&format!("litebucket_wal_lag_seconds {lag}\n"));
        out.push_str("# HELP litebucket_wal_last_sync_unix_seconds Unix timestamp of last successful sync\n");
        out.push_str("# TYPE litebucket_wal_last_sync_unix_seconds gauge\n");
        out.push_str(&format!(
            "litebucket_wal_last_sync_unix_seconds {}\n",
            self.last_success_unix_secs
        ));

        out.push_str("# HELP litebucket_wal_prefix_txid Current replicated TXID per prefix\n");
        out.push_str("# TYPE litebucket_wal_prefix_txid gauge\n");
        for (pfx, txid) in &self.txids {
            let esc = pfx.replace('\\', "\\\\").replace('"', "\\\"");
            out.push_str(&format!(
                "litebucket_wal_prefix_txid{{prefix=\"{esc}\"}} {txid}\n"
            ));
        }
        out.push_str("# HELP litebucket_wal_prefix_failing 1 if the last sync of this database failed, or its file is gone\n");
        out.push_str("# TYPE litebucket_wal_prefix_failing gauge\n");
        for (pfx, _) in &self.txids {
            let esc = pfx.replace('\\', "\\\\").replace('"', "\\\"");
            let failing = u8::from(self.failing.contains(pfx));
            out.push_str(&format!("litebucket_wal_prefix_failing{{prefix=\"{esc}\"}} {failing}\n"));
        }
        out.push_str("# HELP litebucket_wal_prefix_broken 1 if nobody can restore this backup any more: a part of it is missing in the bucket\n");
        out.push_str("# TYPE litebucket_wal_prefix_broken gauge\n");
        for (pfx, _) in &self.txids {
            let esc = pfx.replace('\\', "\\\\").replace('"', "\\\"");
            let broken = u8::from(self.broken.contains(pfx));
            out.push_str(&format!("litebucket_wal_prefix_broken{{prefix=\"{esc}\"}} {broken}\n"));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_line_comes_every_five_minutes_and_all_three_every_hour() {
        let (start, minute) = (Instant::now(), std::time::Duration::from_secs(60));
        let mut broken = Broken { looks: 1, ..Default::default() };
        assert_eq!(broken.lines_due(start), 0, "one look alone can be wrong");
        broken.looks = 2;
        let lines: Vec<(u32, usize)> = (0..=130).map(|m| (m, broken.lines_due(start + minute * m))).filter(|(_, n)| *n > 0).collect();
        let expected: Vec<(u32, usize)> = (0..=130).step_by(5).map(|m| (m, if m % 60 == 0 { 3 } else { 1 })).collect();
        assert_eq!(lines, expected);
    }

    /// A copy from beside a link would miss everything that is still in the WAL.
    #[cfg(unix)]
    #[test]
    fn the_command_for_a_copy_has_the_real_path() {
        let dir = std::env::temp_dir().canonicalize().unwrap().join(format!("lb-link-{}", uuid::Uuid::new_v4()));
        let (file, link) = (dir.join("real.db"), dir.join("link.db"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&file, "").unwrap();
        std::os::unix::fs::symlink(&file, &link).unwrap();
        let about = AboutBroken { prefix: "app/db".into(), db_path: link, program: Some("/lb".into()), encrypted: false, tenant_key_id: None };
        let command = format!("'/lb' safe-copy --db '{}=app/db-copy-now'", file.display());
        assert!(about.lines("a piece", "now")[1].ends_with(&command));
        std::fs::remove_dir_all(&dir).unwrap();
    }
    use crate::vfs::pull_sqlite_file_with_store_opts;
    use bytes::Bytes;
    use litebucket_cas::{ListedObject, ObjectData, S3MetricsSnapshot};
    use parking_lot::RwLock;
    use rusqlite::Connection;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::vfs::{S3SqliteDb, S3VfsOptions};

    #[derive(Default)]
    struct MemStore {
        objs: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
        seq: AtomicU64,
    }

    impl BlockingObjectStore for MemStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            let g = self.objs.read();
            let (b, e) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            Ok(ObjectData {
                body: Bytes::copy_from_slice(b),
                etag: e.clone(),
            })
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
            let g = self.objs.read();
            let (b, _) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            let s = (start as usize).min(b.len());
            let e = ((end_inclusive as usize) + 1).min(b.len());
            Ok(Bytes::copy_from_slice(&b[s..e]))
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            let etag = format!("\"e{}\"", self.seq.fetch_add(1, Ordering::Relaxed) + 1);
            self.objs.write().insert(key.into(), (body, etag.clone()));
            Ok(etag)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            let mut g = self.objs.write();
            if g.contains_key(key) {
                return Err(S3Error::PreconditionFailed(key.into()));
            }
            let etag = format!("\"e{}\"", self.seq.fetch_add(1, Ordering::Relaxed) + 1);
            g.insert(key.into(), (body, etag.clone()));
            Ok(etag)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, expected: &str) -> Result<String, S3Error> {
            let mut g = self.objs.write();
            match g.get(key) {
                Some((_, cur)) if cur == expected => {}
                _ => return Err(S3Error::PreconditionFailed(key.into())),
            }
            let etag = format!("\"e{}\"", self.seq.fetch_add(1, Ordering::Relaxed) + 1);
            g.insert(key.into(), (body, etag.clone()));
            Ok(etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.objs.write().remove(key);
            Ok(())
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            let g = self.objs.read();
            Ok(g.iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(k, (b, e))| ListedObject {
                    key: k.clone(),
                    size: b.len() as u64,
                    etag: e.clone(),
                })
                .collect())
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            S3MetricsSnapshot {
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
    fn gear1_incremental_wal_interoperates_seamlessly_with_gear2_vfs_and_pitr() {
        let dir = std::env::temp_dir().join(format!("lv-wal-rep-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("acme.sqlite3");

        let store = Arc::new(MemStore::default());
        let master = EncryptionKey::parse(
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        )
        .unwrap();
        let tenant_key = master.derive_for_tenant("acme").unwrap();

        let local = Connection::open(&db_path).unwrap();
        local
            .execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA wal_autocheckpoint=0;
                 CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
            )
            .unwrap();
        let big = "Z".repeat(3000);
        for i in 0..60 {
            local
                .execute("INSERT INTO items (body) VALUES (?1);", [format!("seed-{i}-{big}")])
                .unwrap();
        }

        let mut rep = WalReplicator::new(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            "tenants/acme",
            Some(tenant_key.clone()),
        );
        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.txid, 1);
        assert!(r1.commit_pages >= 45, "expected >=45 pages, got {}", r1.commit_pages);

        let r_noop = rep.sync_once().unwrap();
        assert_eq!(r_noop.mode, "noop");
        assert_eq!(r_noop.bytes_uploaded, 0);

        local
            .execute("INSERT INTO items (body) VALUES ('tiny-incremental-row');", [])
            .unwrap();
        let r2 = rep.sync_once().unwrap();
        assert_eq!(r2.mode, "incremental_wal");
        assert_eq!(r2.txid, 2);
        assert!(r2.pages_shipped <= 4);
        assert!(r2.bytes_uploaded < 20_000);

        local.execute("DELETE FROM items;", []).unwrap();
        let r3 = rep.sync_once().unwrap();
        assert_eq!(r3.mode, "incremental_wal");
        assert_eq!(r3.txid, 3);

        let mut opts_live = S3VfsOptions::new("tenants/acme");
        opts_live.encryption_key = Some(tenant_key.clone());
        let vfs_live = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            opts_live,
        )
        .unwrap();
        assert_eq!(
            vfs_live
                .conn()
                .query_row("PRAGMA integrity_check;", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
        assert_eq!(
            vfs_live
                .conn()
                .query_row("SELECT COUNT(*) FROM items;", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );

        let mut opts_pitr = S3VfsOptions::new("tenants/acme");
        opts_pitr.pin_txid = Some(2);
        opts_pitr.encryption_key = Some(tenant_key);
        let vfs_pitr = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            opts_pitr,
        )
        .unwrap();
        assert_eq!(
            vfs_pitr
                .conn()
                .query_row("SELECT COUNT(*) FROM items;", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            61
        );
        let recovered: String = vfs_pitr
            .conn()
            .query_row("SELECT body FROM items WHERE id = 61;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(recovered, "tiny-incremental-row");

        drop(rep);
        drop(local);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Proves persistent read-mark + tail-seek + lossless controlled checkpointing + built-in
    /// compaction: streams across multiple WAL checkpoints with ZERO full-DB re-uploads after
    /// bootstrap and 100% row integrity in Gear 2 VFS!
    #[test]
    fn controlled_checkpoint_tail_seek_and_periodic_compaction_zero_full_reupload() {
        let dir = std::env::temp_dir().join(format!("lv-wal-ckpt-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");

        let store = Arc::new(MemStore::default());
        let local = Connection::open(&db_path).unwrap();
        local
            .execute_batch(
                "PRAGMA journal_mode=WAL;
                 CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL);",
            )
            .unwrap();
        local
            .execute("INSERT INTO events (payload) VALUES ('seed-0');", [])
            .unwrap();

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 10,
            compact_every_txids: 4,
            retain_txids: 2,
            retain_duration_secs: 0,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            "app/litestream-hardened",
            None,
            cfg,
        );
        let boot = rep.sync_once().unwrap();
        assert_eq!(boot.mode, "bootstrap");
        assert_eq!(rep.full_sync_count(), 1);

        // Stream 12 batches of writes (each ~3 KB payload) triggering multiple controlled
        // checkpoints AND multiple automatic snapshot compactions!
        let pad = "X".repeat(2800);
        let mut expected_rows = 1i64;
        for batch in 1..=12 {
            for j in 0..5 {
                local
                    .execute(
                        "INSERT INTO events (payload) VALUES (?1);",
                        [format!("b{batch}-r{j}-{pad}")],
                    )
                    .unwrap();
                expected_rows += 1;
            }
            let r = rep.sync_once().unwrap();
            assert_eq!(
                r.mode, "incremental_wal",
                "batch {batch} must stream incrementally even across WAL checkpoints (got {})",
                r.mode
            );
        }

        assert_eq!(
            rep.full_sync_count(),
            1,
            "must NEVER trigger a full-DB re-upload after initial bootstrap!"
        );
        assert!(
            rep.checkpoint_count() >= 2,
            "expected >=2 controlled WAL checkpoints, got {}",
            rep.checkpoint_count()
        );
        assert!(
            rep.compaction_count() >= 2,
            "expected >=2 periodic snapshot compactions, got {}",
            rep.compaction_count()
        );

        // Verify 100% row preservation & SQLite integrity_check from a fresh Gear 2 VFS open!
        let vfs = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            S3VfsOptions::new("app/litestream-hardened"),
        )
        .unwrap();
        assert_eq!(
            vfs.conn()
                .query_row("PRAGMA integrity_check;", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
        let got_rows: i64 = vfs
            .conn()
            .query_row("SELECT COUNT(*) FROM events;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(got_rows, expected_rows);

        drop(rep);
        drop(local);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Proves S3 412 Precondition Failed from a concurrent split-brain writer returns
    /// `VfsError::Fenced` explicitly so `litebucket replicate` can halt loudly!
    /// An app and a replicator. The file clock moves only when the replicator waits for it, so all
    /// that the app writes in between leaves the same time.
    struct SameTick {
        dir: PathBuf,
        db: PathBuf,
        app: Option<Connection>,
        store: Arc<dyn BlockingObjectStore>,
        rep: Option<WalReplicator>,
    }

    impl SameTick {
        fn new(journal_mode: &str) -> Self {
            simulate_a_file_clock_that_stands_still(true);
            let dir = std::env::temp_dir().join(format!("lb-tick-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let db = dir.join("app.sqlite3");
            let app = open_local_sqlite(&db).unwrap();
            app.execute_batch(&format!(
                "PRAGMA journal_mode = {journal_mode}; PRAGMA synchronous = OFF; PRAGMA wal_autocheckpoint = 0;
                 CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT NOT NULL);"
            ))
            .unwrap();
            let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
            let mut rig = Self { dir, db, app: Some(app), store, rep: None };
            rig.restart();
            rig.sync();
            rig
        }

        fn restart(&mut self) {
            self.rep = None;
            let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 6, ..Default::default() };
            let rep = WalReplicator::with_config(Arc::clone(&self.store), &self.db, "tick", None, cfg);
            self.rep = Some(rep);
        }

        fn sync(&mut self) -> WalSyncReport {
            self.rep.as_mut().unwrap().sync_once().unwrap()
        }

        fn app(&self, sql: &str) {
            self.app.as_ref().unwrap().execute_batch(sql).unwrap();
        }

        /// Enough for a checkpoint by the replicator.
        fn commits(&self) {
            for _ in 0..7 {
                self.app("INSERT INTO t (body) VALUES (hex(zeroblob(700)));");
            }
        }

        fn checkpoint_by_replicator(&mut self) {
            self.commits();
            assert!(self.sync().checkpointed);
        }

        /// The same while a reader uses the end of the WAL. The checkpoint is complete, but the
        /// WAL cannot start over until the reader is done.
        fn checkpoint_beside_a_reader(&mut self) -> Connection {
            self.commits();
            let reader = open_local_sqlite_ro(&self.db).unwrap();
            reader.execute_batch("BEGIN; SELECT count(*) FROM t;").unwrap();
            assert!(self.sync().checkpointed);
            reader
        }

        fn rows(path: &Path) -> Vec<(i64, String)> {
            let conn = open_local_sqlite(path).unwrap();
            let mut stmt = conn.prepare("SELECT id, body FROM t ORDER BY id").unwrap();
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
            rows.map(Result::unwrap).collect()
        }

        fn assert_nothing_is_missing(&mut self) {
            let copy = self.dir.join("copy.sqlite3");
            let _ = std::fs::remove_file(&copy);
            pull_sqlite_file_with_store_opts(Arc::clone(&self.store), "tick", &copy, None, None).unwrap();
            let (local, restored) = (Self::rows(&self.db), Self::rows(&copy));
            assert_eq!(local.len(), restored.len(), "rows in the database and in the backup");
            assert!(local == restored);
        }
    }

    impl Drop for SameTick {
        fn drop(&mut self) {
            simulate_a_file_clock_that_stands_still(false);
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    const COMMIT_AND_TRUNCATE: &str =
        "INSERT INTO t (body) VALUES ('unseen'); PRAGMA wal_checkpoint(TRUNCATE);";

    #[test]
    fn a_commit_checkpointed_right_after_our_own_checkpoint_is_uploaded() {
        for restarted in [false, true] {
            let mut rig = SameTick::new("WAL");
            rig.checkpoint_by_replicator();
            rig.app(COMMIT_AND_TRUNCATE);
            if restarted {
                rig.restart();
            }
            rig.sync();
            rig.assert_nothing_is_missing();
        }
    }

    #[test]
    fn a_commit_right_before_the_app_closes_is_uploaded() {
        let mut rig = SameTick::new("WAL");
        rig.checkpoint_by_replicator();
        rig.rep = None;
        rig.app("INSERT INTO t (body) VALUES ('unseen');");
        rig.app = None;
        assert!(!wal_path_for(&rig.db).exists(), "the last connection removes the WAL");
        rig.restart();
        rig.sync();
        rig.assert_nothing_is_missing();
    }

    /// Nothing would ever have brought this row back: the WAL starts over exactly once, as it does
    /// after a checkpoint of ours that nothing followed.
    #[test]
    fn a_commit_that_did_not_start_the_wal_over_is_uploaded() {
        let mut rig = SameTick::new("WAL");
        let reader = rig.checkpoint_beside_a_reader();
        // Far from the row below: an upload carries all rows of the pages it has.
        rig.app("UPDATE t SET body = 'unseen' WHERE id = 1;");
        drop(reader);
        rig.app("PRAGMA wal_checkpoint(TRUNCATE);");
        rig.app("INSERT INTO t (body) VALUES ('after');");
        rig.sync();
        rig.assert_nothing_is_missing();
    }

    #[test]
    fn a_rollback_journal_commit_right_after_an_upload_is_uploaded() {
        let mut rig = SameTick::new("DELETE");
        for _ in 0..3 {
            rig.app("INSERT INTO t (body) VALUES ('seen');");
            rig.sync();
            rig.app("INSERT INTO t (body) VALUES ('unseen');");
            rig.sync();
            rig.assert_nothing_is_missing();
        }
    }

    #[test]
    fn waiting_for_the_file_clock_causes_no_extra_full_uploads() {
        let mut rig = SameTick::new("WAL");
        for _ in 0..12 {
            rig.checkpoint_by_replicator();
            rig.app("INSERT INTO t (body) VALUES ('next');");
            rig.sync();
        }
        rig.checkpoint_by_replicator();
        assert_eq!(rig.rep.as_ref().unwrap().full_sync_count(), 1, "the first upload");
        rig.restart();
        rig.sync();
        rig.app("INSERT INTO t (body) VALUES ('after the restart');");
        rig.sync();
        assert_eq!(rig.rep.as_ref().unwrap().full_sync_count(), 0);
        rig.assert_nothing_is_missing();
    }

    /// A commit was missed before the upgrade. The bookmark cannot tell, so it is not believed when
    /// nothing but the time of the file speaks for it.
    #[test]
    fn a_bookmark_of_an_older_release_brings_back_what_it_missed() {
        for wal_is_gone in [true, false] {
            let mut rig = SameTick::new("WAL");
            rig.checkpoint_by_replicator();
            let bookmark = wal_pos_path_for(&rig.db);
            let mut json: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&bookmark).unwrap()).unwrap();
            json.as_object_mut().unwrap().remove("stamp_is_settled").unwrap();
            if wal_is_gone {
                rig.app(COMMIT_AND_TRUNCATE);
                // The older release would have saved the bookmark in the same tick.
                let (mtime, _) = file_stamp(&rig.db).unwrap();
                json["main_mtime_nanos"] = mtime.into();
            }
            std::fs::write(&bookmark, json.to_string()).unwrap();
            rig.restart();
            rig.sync();
            assert_eq!(rig.rep.as_ref().unwrap().full_sync_count(), u64::from(wal_is_gone));
            rig.assert_nothing_is_missing();
        }
    }

    #[test]
    fn a_checkpoint_that_a_reader_kept_from_starting_the_wal_over_is_not_the_last_one() {
        let mut rig = SameTick::new("WAL");
        for _ in 0..3 {
            let reader = rig.checkpoint_beside_a_reader();
            // The WAL goes on behind the frames that the reader still uses.
            rig.app("INSERT INTO t (body) VALUES ('more');");
            rig.sync();
            reader.execute_batch("COMMIT;").unwrap();
            rig.checkpoint_by_replicator();
        }
        assert_eq!(rig.rep.as_ref().unwrap().full_sync_count(), 1);
        rig.assert_nothing_is_missing();
    }

    #[test]
    fn a_settled_stamp_changes_with_the_next_write() {
        let path = std::env::temp_dir().join(format!("lb-stamp-{}", uuid::Uuid::new_v4()));
        for simulated in [false, true] {
            simulate_a_file_clock_that_stands_still(simulated);
            for i in 0..40u8 {
                std::fs::write(&path, [i; 64]).unwrap();
                let settled = settled_file_stamp(&path);
                std::fs::write(&path, [i + 100; 64]).unwrap();
                assert_ne!(settled, file_stamp(&path), "simulated={simulated}, write {i}");
            }
        }
        simulate_a_file_clock_that_stands_still(false);

        let set = |t: std::time::SystemTime| {
            File::options().write(true).open(&path).unwrap().set_modified(t).unwrap();
            let started = Instant::now();
            (settled_file_stamp(&path), started.elapsed())
        };
        let now = std::time::SystemTime::now();
        let whole = now.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
        let whole = std::time::UNIX_EPOCH + std::time::Duration::from_secs(whole);
        let minute = std::time::Duration::from_secs(60);
        assert_eq!(set(whole).0, None, "a filesystem that may store whole seconds only");
        // Times that a tool has set (`cp -p`, a restore) are as good as any, and cost no waiting.
        for t in [whole - minute, now - minute, now + minute] {
            let (stamp, waited) = set(t);
            assert!(stamp.is_some() && waited < std::time::Duration::from_millis(25));
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn split_brain_412_returns_fenced_error() {
        let dir = std::env::temp_dir().join(format!("lv-wal-fence-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");

        let store = Arc::new(MemStore::default());
        let local = Connection::open(&db_path).unwrap();
        local
            .execute_batch(
                "PRAGMA journal_mode=WAL;
                 CREATE TABLE t (id INTEGER PRIMARY KEY);
                 INSERT INTO t VALUES (1);",
            )
            .unwrap();

        let mut rep = WalReplicator::new(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            "app/fenced",
            None,
        );
        assert_eq!(rep.sync_once().unwrap().txid, 1);

        // Simulate a second split-brain host claiming txid=2 in S3 first!
        store
            .put_if_none_match("app/fenced/ltx/0000000000000002.ltx", b"other-host".to_vec())
            .unwrap();

        local.execute("INSERT INTO t VALUES (2);", []).unwrap();
        let err = rep.sync_once().unwrap_err();
        assert!(
            matches!(err, VfsError::Fenced),
            "expected VfsError::Fenced on 412 split-brain, got {err:?}"
        );

        drop(rep);
        drop(local);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn volume_lock_enforces_exclusive_kamal_handoff() {
        let dir = std::env::temp_dir().join(format!("lv-vlock-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let lock_path = dir.join("litebucket.lock");

        let lock_a = VolumeLock::try_acquire(&lock_path)
            .unwrap()
            .expect("first container acquires lock");
        let contender = VolumeLock::try_acquire(&lock_path).unwrap();
        assert!(
            contender.is_none(),
            "second container must wait while first holds flock"
        );

        drop(lock_a);
        let lock_b = VolumeLock::try_acquire(&lock_path)
            .unwrap()
            .expect("second container acquires lock immediately after first drains & drops");
        assert_eq!(lock_b.path(), lock_path.as_path());
        drop(lock_b);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pool_replicates_primary_plus_dynamic_tenants_and_prunes_deleted() {
        let dir = std::env::temp_dir().join(format!("lv-pool-{}", uuid::Uuid::new_v4()));
        let tdir = dir.join("tenants");
        std::fs::create_dir_all(&tdir).unwrap();

        let primary_path = dir.join("production.sqlite3");
        let alpha_path = tdir.join("alpha.sqlite3");
        let beta_path = tdir.join("beta.sqlite3");

        for (p, label) in [
            (&primary_path, "primary"),
            (&alpha_path, "alpha"),
            (&beta_path, "beta"),
        ] {
            let c = Connection::open(p).unwrap();
            c.execute_batch(&format!(
                "PRAGMA journal_mode=WAL; CREATE TABLE info (v TEXT); INSERT INTO info VALUES ('{label}');"
            ))
            .unwrap();
        }

        let store = Arc::new(MemStore::default());
        let cfg = ReplicatePoolConfig {
            dbs: vec![ReplicateDbTarget {
                path: primary_path.clone(),
                prefix: "v2/primary".into(),
                tenant_key_id: None,
            }],
            tenants_dir: Some(tdir.clone()),
            prefix_root: "v2/tenants".into(),
            per_tenant_key: false,
            auto_restore: true,
            max_workers: 4,
            replicator: WalReplicatorConfig::default(),
        };
        let mut pool = WalReplicatorPool::new(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            None,
            cfg,
        );

        // Pass 1: primary + alpha + beta all bootstrap in parallel
        let res1 = pool.sync_pass();
        assert_eq!(res1.len(), 3);
        assert!(res1.iter().all(|r| r.is_ok()));
        assert_eq!(pool.snapshot().active_databases, 3);

        // Dynamically create tenant `gamma` and delete `beta` (zero restart!)
        let gamma_path = tdir.join("gamma.sqlite3");
        {
            let c = Connection::open(&gamma_path).unwrap();
            c.execute_batch(
                "PRAGMA journal_mode=WAL; CREATE TABLE info (v TEXT); INSERT INTO info VALUES ('gamma');",
            )
            .unwrap();
        }
        let _ = std::fs::remove_file(&beta_path);
        let _ = std::fs::remove_file(wal_path_for(&beta_path));

        let res2 = pool.sync_pass();
        assert!(res2.iter().all(|r| r.is_ok()));
        assert_eq!(
            pool.snapshot().active_databases,
            3,
            "primary + alpha + gamma active; beta pruned"
        );

        // Verify Gear 2 VFS reads `v2/primary` and `v2/tenants/gamma` directly!
        let vfs_gamma = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            S3VfsOptions::new("v2/tenants/gamma"),
        )
        .unwrap();
        let val: String = vfs_gamma
            .conn()
            .query_row("SELECT v FROM info", [], |r| r.get(0))
            .unwrap();
        assert_eq!(val, "gamma");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `/ready` may not say yes because there is nothing left to look at.
    #[test]
    fn a_pass_without_a_database_is_only_good_if_there_never_was_one() {
        let dir = std::env::temp_dir().join(format!("lv-pool-good-{}", uuid::Uuid::new_v4()));
        let (a, b, tenants) = (dir.join("a.sqlite3"), dir.join("b.sqlite3"), dir.join("tenants"));
        let (tenant, away) = (tenants.join("t.sqlite3"), dir.join("away"));
        std::fs::create_dir_all(&tenants).unwrap();
        let create = |path: &Path| Connection::open(path).unwrap().execute_batch("CREATE TABLE t (v)").unwrap();
        let db = |path: &Path, prefix: &str, tenant_key_id: Option<&str>| ReplicateDbTarget {
            path: path.to_path_buf(),
            prefix: prefix.into(),
            tenant_key_id: tenant_key_id.map(Into::into),
        };
        let pool = |dbs: Vec<ReplicateDbTarget>, tenants_dir: Option<&PathBuf>| {
            let config = ReplicatePoolConfig { dbs, tenants_dir: tenants_dir.cloned(), ..Default::default() };
            WalReplicatorPool::new(Arc::new(MemStore::default()), Some(EncryptionKey::from_bytes([7; 32])), config)
        };
        let good = |pool: &mut WalReplicatorPool| {
            pool.last_good_pass = None;
            pool.sync_pass();
            pool.status().is_healthy(60)
        };
        let failing = |pool: &WalReplicatorPool, n: u8| {
            pool.prometheus_metrics().contains(&format!("litebucket_wal_prefix_failing{{prefix=\"b\"}} {n}\n"))
        };

        let mut all = pool(vec![db(&a, "a", None), db(&b, "b", None)], Some(&tenants));
        assert!(good(&mut all), "no database yet");
        create(&a);
        create(&tenant);
        assert!(good(&mut all), "b has never been there");
        std::fs::remove_file(&tenant).unwrap();
        assert!(good(&mut all), "a tenant may go");
        create(&b);
        assert!(good(&mut all) && failing(&all, 0));
        std::fs::rename(&b, &away).unwrap();
        assert!(!good(&mut all) && failing(&all, 1), "b is gone, and a doesn't hide that");
        std::fs::rename(&away, &b).unwrap();
        assert!(good(&mut all) && failing(&all, 0), "b is back");
        std::fs::remove_file(&a).unwrap();
        std::fs::remove_file(&b).unwrap();
        assert!(!good(&mut all), "both are gone");

        create(&tenant);
        let mut only_tenants = pool(vec![], Some(&tenants));
        assert!(good(&mut only_tenants));
        std::fs::rename(&tenants, &away).unwrap();
        assert!(!good(&mut only_tenants), "the directory is gone");

        create(&a);
        assert!(!good(&mut pool(vec![db(&a, "a", Some("/"))], None)), "a is there, but its key can't be derived");

        let mut fenced = pool(vec![db(&a, "a", None)], None);
        assert!(good(&mut fenced));
        fenced.fenced_prefixes.insert("a".into());
        assert!(!fenced.status().is_healthy(0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn streaming_chunked_bootstrap_with_active_wal_interoperates_with_vfs_and_pull() {
        let dir = std::env::temp_dir().join(format!("lv-wal-chunked-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("big.sqlite3");

        let local = Connection::open(&db_path).unwrap();
        local
            .execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA wal_autocheckpoint=0;
                 CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
            )
            .unwrap();
        // Write ~24 pages into active WAL (uncheckpointed!) so upload_full_frame takes the
        // streaming chunked path with WAL overlay!
        let pad = "Z".repeat(2000);
        for i in 1..=40 {
            local
                .execute("INSERT INTO blobs (id, body) VALUES (?1, ?2);", (i, &pad))
                .unwrap();
        }

        let store = Arc::new(MemStore::default());
        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 0,
            retain_txids: 32,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 8, // force multi-chunk streaming!
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            "app/chunked",
            None,
            cfg,
        );
        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.mode, "bootstrap");
        assert_eq!(r1.txid, 1);
        assert!(r1.commit_pages > 8, "expected >8 pages, got {}", r1.commit_pages);

        // Confirm chunked snapshot objects + manifest.json were uploaded!
        let snap_objs = store.list_prefix("app/chunked/snapshots/").unwrap();
        assert!(
            snap_objs.len() >= 2,
            "expected >=2 streamed snapshot chunks, got {}",
            snap_objs.len()
        );
        assert!(store.get_object("app/chunked/manifest.json").is_ok());

        // Add one incremental WAL commit on top of the chunked bootstrap!
        local
            .execute("INSERT INTO blobs (id, body) VALUES (41, 'after-chunked');", [])
            .unwrap();
        let r2 = rep.sync_once().unwrap();
        assert_eq!(r2.mode, "incremental_wal");
        assert_eq!(r2.txid, 2);

        // Verify Gear 2 VFS reads all 41 rows directly!
        let vfs = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            S3VfsOptions::new("app/chunked"),
        )
        .unwrap();
        let count: i64 = vfs
            .conn()
            .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
            .unwrap();
        let ic: String = vfs
            .conn()
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 41);
        assert_eq!(ic, "ok");

        // Verify pull_sqlite_file_with_store_opts restores all 41 rows cleanly!
        let out_path = dir.join("pulled.sqlite3");
        let pull_rep = pull_sqlite_file_with_store_opts(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            "app/chunked",
            &out_path,
            None,
            None,
        )
        .unwrap();
        assert_eq!(pull_rep.integrity_check, "ok");

        drop(rep);
        drop(local);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn security_discover_tenant_dbs_and_volume_lock_reject_symlinks() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let dir = std::env::temp_dir().join(format!("lb-sec-wal-{}", uuid::Uuid::new_v4()));
        let tenants = dir.join("tenants");
        let outside = dir.join("outside");
        std::fs::create_dir_all(&tenants).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        // Legitimate flat tenant DB
        std::fs::write(tenants.join("legit.sqlite3"), b"SQLite format 3\0").unwrap();
        // Outside secret file
        let secret_file = outside.join("secret.sqlite3");
        std::fs::write(&secret_file, b"DO-NOT-TOUCH").unwrap();

        // 1. Symlinked flat file, symlinked dir, and nested symlinked main.sqlite3 must ALL be skipped!
        symlink(&secret_file, tenants.join("evil-flat.sqlite3")).unwrap();
        symlink(&outside, tenants.join("evil-dir")).unwrap();
        let nested_dir = tenants.join("evil-nested");
        std::fs::create_dir_all(&nested_dir).unwrap();
        symlink(&secret_file, nested_dir.join("main.sqlite3")).unwrap();

        let discovered = discover_tenant_dbs(&tenants);
        assert_eq!(discovered.len(), 1);
        assert_eq!(discovered[0].0, "legit");

        // 2. VolumeLock::try_acquire must refuse to follow/truncate a symlink!
        let lock_symlink = dir.join("evil.lock");
        symlink(&secret_file, &lock_symlink).unwrap();
        assert!(
            VolumeLock::try_acquire(&lock_symlink).is_err(),
            "VolumeLock must reject symlink targets (O_NOFOLLOW)"
        );
        assert_eq!(
            std::fs::read(&secret_file).unwrap(),
            b"DO-NOT-TOUCH",
            "symlink target must NOT be truncated!"
        );

        // 3. Regular VolumeLock must enforce 0600 permissions
        let real_lock_path = dir.join("real.lock");
        let lock = VolumeLock::try_acquire(&real_lock_path).unwrap().unwrap();
        let mode = std::fs::metadata(&real_lock_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "VolumeLock file must be mode 0600");
        drop(lock);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cleanly_truncated_catches_subsequent_write_and_close_auto_checkpoint() {
        let dir = std::env::temp_dir().join(format!("lb-ckpt-close-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored_path = dir.join("restored.sqlite3");

        let conn = open_local_sqlite(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
        )
        .unwrap();
        let pad = "X".repeat(1600);
        for i in 0..20 {
            conn.execute("INSERT INTO events (body) VALUES (?1)", [format!("init-{i}-{pad}")])
                .unwrap();
        }

        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut cfg = WalReplicatorConfig::production();
        cfg.checkpoint_threshold_pages = 4;
        cfg.compact_every_txids = 0;
        let mut rep =
            WalReplicator::with_config(Arc::clone(&store), db_path.clone(), "ckpt-race", None, cfg);

        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.mode, "bootstrap");

        // Write enough frames to trigger a controlled TRUNCATE checkpoint (`cleanly_truncated = true`)
        for i in 0..20 {
            conn.execute("INSERT INTO events (body) VALUES (?1)", [format!("batch2-{i}-{pad}")])
                .unwrap();
        }
        let r2 = rep.sync_once().unwrap();
        assert_eq!(r2.mode, "incremental_wal");
        assert!(r2.checkpointed, "expected controlled TRUNCATE checkpoint");
        assert!(rep.cleanly_truncated, "expected cleanly_truncated = true");

        // Drop our read_mark_conn to simulate an external close/checkpoint deleting `-wal`
        // right after the writer commits a final sentinel row and closes the last connection.
        rep.read_mark_conn = None;
        rep.read_mark_active = false;
        for i in 0..16 {
            conn.execute(
                "INSERT INTO events (body) VALUES (?1)",
                [format!("final-{i}-{pad}")],
            )
            .unwrap();
        }
        drop(conn); // SQLite auto-checkpoints into main DB and deletes `-wal`!
        assert!(!wal_path_for(&db_path).exists(), "expected -wal deleted on last close");

        // Next sync_once() MUST NOT return `noop` — it must upload the checkpointed final rows!
        let r3 = rep.sync_once().unwrap();
        assert_eq!(
            r3.mode, "wal_reset_sync",
            "expected wal_reset_sync after external close checkpoint, got {:?}",
            r3
        );

        let pulled =
            pull_sqlite_file_with_store_opts(Arc::clone(&store), "ckpt-race", &restored_path, None, None)
                .unwrap();
        assert!(pulled.bytes_written > 0);
        let verify = open_local_sqlite(&restored_path).unwrap();
        let cnt: i64 = verify
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 56, "all 56 rows (including post-checkpoint close rows) must restore");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cold_start_refuses_to_overwrite_populated_remote_db_with_tiny_empty_local_db() {
        let dir = std::env::temp_dir().join(format!("lb-anticlobber-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let prod_path = dir.join("prod.sqlite3");
        let empty_path = dir.join("empty.sqlite3");

        // 1. Seed a populated "production" DB (> 64 pages, txid = 2 in S3)
        let conn = open_local_sqlite(&prod_path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE customers (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL);",
        )
        .unwrap();
        let blob = "P".repeat(2500);
        for i in 0..160 {
            conn.execute(
                "INSERT INTO customers (payload) VALUES (?1)",
                [format!("cust-{i}-{blob}")],
            )
            .unwrap();
        }
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut prod_rep = WalReplicator::with_config(
            Arc::clone(&store),
            prod_path.clone(),
            "prod-db",
            None,
            WalReplicatorConfig::default(),
        );
        assert_eq!(prod_rep.sync_once().unwrap().txid, 1);
        conn.execute("INSERT INTO customers (payload) VALUES ('tx2')", [])
            .unwrap();
        assert_eq!(prod_rep.sync_once().unwrap().txid, 2);
        drop(conn);
        drop(prod_rep);

        // 2. Create a brand-new tiny empty local DB (2 pages) and point a fresh replicator at `prod-db`
        let empty_conn = open_local_sqlite(&empty_path).unwrap();
        empty_conn
            .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE customers (id INTEGER PRIMARY KEY);")
            .unwrap();
        drop(empty_conn);

        let mut rogue = WalReplicator::with_config(
            Arc::clone(&store),
            empty_path.clone(),
            "prod-db",
            None,
            WalReplicatorConfig::default(),
        );
        let err = rogue
            .sync_once()
            .expect_err("must refuse to overwrite populated remote DB with tiny local DB");
        assert!(
            err.to_string().contains("refusing to overwrite populated remote DB"),
            "unexpected error: {err}"
        );
        for part in [
            "only until the local DB has grown, past 64 pages at the latest: then it replaces the backup. So stop the app at once",
            // Not "delete": the app may have written rows that are nowhere else.
            "move the local file away together with its -wal, -shm and -litebucket-pos.json: the next start restores it, \
             unless the app creates it again first",
            "start once with replace_larger_backup: true (start_replicator, startReplicator) or --force-overwrite \
             (command line), then take it out again",
        ] {
            assert!(err.to_string().contains(part), "{err}");
        }
        // Must KEEP refusing on subsequent retries too!
        assert!(rogue.sync_once().is_err());

        // Remote DB must remain untouched at txid=2 with all 161 rows!
        let restored = dir.join("restored.sqlite3");
        let rep = pull_sqlite_file_with_store_opts(Arc::clone(&store), "prod-db", &restored, None, None)
            .unwrap();
        assert_eq!(rep.txid, 2);
        let vconn = open_local_sqlite(&restored).unwrap();
        let count: i64 = vconn
            .query_row("SELECT COUNT(*) FROM customers", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 161);

        // 3. Explicit allow_destructive_shrink=true permits intentional override
        let forced_cfg = WalReplicatorConfig {
            allow_destructive_shrink: true,
            ..WalReplicatorConfig::default()
        };
        let mut forced = WalReplicator::with_config(
            Arc::clone(&store),
            empty_path.clone(),
            "prod-db",
            None,
            forced_cfg,
        );
        assert_eq!(forced.sync_once().unwrap().txid, 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    fn add_row(app: &Connection) {
        app.execute("INSERT INTO t DEFAULT VALUES", []).unwrap();
    }

    fn count_rows(path: &Path) -> i64 {
        Connection::open(path).unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
    }

    /// The app waits for the file, and opens it as soon as it has its name.
    #[test]
    fn a_restored_database_can_be_opened_at_once() {
        let dir = std::env::temp_dir().join(format!("lb-restore-early-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        for round in 0..20 {
            let prefix = format!("shop/{round}");
            let old = dir.join(format!("old-{round}"));
            let app = open_local_sqlite(&old).unwrap();
            app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
            add_row(&app);
            WalReplicator::new(Arc::clone(&store), &old, prefix.as_str(), None).sync_once().unwrap();

            let path = dir.join(format!("new-{round}"));
            let closes_each_time = round % 2 == 0;
            let early = path.clone();
            let app = std::thread::spawn(move || {
                while !early.exists() {
                    std::hint::spin_loop();
                }
                let open = || {
                    let app = open_existing_local_sqlite(&early).unwrap();
                    app.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
                    app
                };
                let mut app = open();
                for _ in 0..10 {
                    add_row(&app);
                    if closes_each_time {
                        drop(app);
                        app = open();
                    }
                }
                // Killed: nothing is closed or written back.
                std::mem::forget(app);
            });
            let target =
                ReplicateDbTarget { path: path.clone(), prefix: prefix.clone(), tenant_key_id: None };
            let config = ReplicatePoolConfig { dbs: vec![target], ..ReplicatePoolConfig::default() };
            let mut pool = WalReplicatorPool::new(Arc::clone(&store), None, config);
            pool.restore_missing_explicit_dbs().unwrap();
            app.join().unwrap();

            let killed = dir.join(format!("killed-{round}"));
            for suffix in ["", "-wal"] {
                let file = |p: &Path| format!("{}{suffix}", p.display());
                let _ = std::fs::copy(file(&path), file(&killed));
            }
            assert_eq!(count_rows(&killed), 11, "round {round}: the app's commits are gone");

            pool.sync_pass().into_iter().for_each(|r| assert!(r.is_ok()));
            let copy = dir.join(format!("copy-{round}"));
            pull_sqlite_file_with_store_opts(Arc::clone(&store), &prefix, &copy, None, None).unwrap();
            assert_eq!(count_rows(&copy), 11, "round {round}: they are not in the backup");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// For those who prepare a file that others can open already.
    #[test]
    fn preparing_a_database_that_is_open_changes_nothing() {
        let dir = std::env::temp_dir().join(format!("lb-prepare-open-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("app.sqlite3");
        let app = open_local_sqlite(&path).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
        add_row(&app);
        prepare_restored_db_for_incremental_sync(&path, "shop/main", 1, 2).unwrap();
        add_row(&app);
        assert_eq!(count_rows(&path), 2);
        assert!(!wal_pos_path_for(&path).exists(), "the backup does not have these rows");
        drop(app);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_server_without_tenants_names_those_in_the_bucket() {
        let dir = std::env::temp_dir().join(format!("lb-left-in-bucket-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = MemStore::default();
        for key in ["app/t/acme/ltx/1.ltx", "app/t/acme/ltx/2.ltx", "app/t/beta/ltx/1.ltx", "app/t/main/ltx/1.ltx", "app/t/x", "app/other/ltx/1.ltx"] {
            store.put_object(key, vec![1]).unwrap();
        }
        let main = ReplicateDbTarget { path: dir.join("main"), prefix: "app/t/main".into(), tenant_key_id: None };
        let config = ReplicatePoolConfig { dbs: vec![main], tenants_dir: Some(dir.clone()), prefix_root: "/app/t/".into(), ..Default::default() };
        let said = || {
            let mut log = Vec::new();
            name_tenants_left_in_bucket(&store, &config, &mut log);
            String::from_utf8(log).unwrap()
        };
        let line = said();
        assert!(line.contains(" 2 TENANTS") && line.contains(": acme, beta. ") && line.contains("--prefix app/t/<tenant> -o"), "{line}");
        // They may have been deleted here on purpose.
        std::fs::write(dir.join("gamma.sqlite3"), "").unwrap();
        assert_eq!(said(), "");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Up to v0.8.0, the newest state of a backup could be damaged.
    #[test]
    fn a_damaged_backup_is_not_restored() {
        let dir = std::env::temp_dir().join(format!("lb-restore-damaged-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let live = dir.join("live.sqlite3");
        let app = open_local_sqlite(&live).unwrap();
        app.execute_batch(
            "PRAGMA journal_mode = WAL; CREATE TABLE a (v); CREATE TABLE b (v); INSERT INTO a VALUES (1);",
        )
        .unwrap();
        let mut rep = WalReplicator::new(Arc::clone(&store), &live, "shop/main", None);
        rep.sync_once().unwrap();
        // Both tables in the same page.
        app.execute_batch(
            "PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET rootpage = (SELECT rootpage FROM sqlite_schema WHERE name = 'a');",
        )
        .unwrap();
        rep.sync_once().unwrap();

        let new_server = dir.join("new-server");
        let path = new_server.join("app.sqlite3");
        let target =
            ReplicateDbTarget { path: path.clone(), prefix: "shop/main".into(), tenant_key_id: None };
        let config = ReplicatePoolConfig { dbs: vec![target], ..ReplicatePoolConfig::default() };
        let mut pool = WalReplicatorPool::new(Arc::clone(&store), None, config);
        // Docker starts us again and again.
        pool.restore_missing_explicit_dbs().expect_err("it is damaged");
        let error = pool.restore_missing_explicit_dbs().expect_err("it is damaged").to_string();
        assert!(error.contains("'shop/main' is damaged"), "{error}");
        let way_out = format!("litebucket pull --prefix shop/main --txid 1 -o {}", path.display());
        assert!(error.contains(&way_out), "{error}");
        let left: Vec<_> = std::fs::read_dir(&new_server).unwrap().map(|e| e.unwrap().path()).collect();
        let kept = new_server.join("app.sqlite3.damaged");
        assert_eq!(left, std::slice::from_ref(&kept), "one copy, not under the name of the database");
        assert!(error.contains(&format!("{}", kept.display())), "{error}");

        // The way out works, and `pull` itself still hands over a damaged copy and says so.
        let sound = pull_sqlite_file_with_store_opts(Arc::clone(&store), "shop/main", &path, Some(1), None);
        assert_eq!(sound.unwrap().integrity_check, "ok");
        let copy = pull_sqlite_file_with_store_opts(Arc::clone(&store), "shop/main", &path, None, None).unwrap();
        assert_ne!(copy.integrity_check, "ok");

        // A compaction since then has taken away what the older points build on.
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("shop/main")).unwrap();
        let live = db.compact().unwrap().snapshot_txid;
        store.delete_object(&format!("shop/main/ltx/{:016x}.ltx", 1)).unwrap();
        let gone = pull_sqlite_file_with_store_opts(store, "shop/main", &path, Some(1), None).unwrap_err().to_string();
        assert!(gone.contains(&format!("The oldest point that can be restored is txid {live}")), "{gone}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn restore_missing_explicit_dbs_propagates_errors_and_handles_empty_prefix() {
        let dir = std::env::temp_dir().join(format!("lb-restore-err-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();

        // 1. Empty remote prefix succeeds cleanly without creating a 0-byte file on disk
        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let missing_path = dir.join("fresh.sqlite3");
        let pool_cfg = ReplicatePoolConfig {
            dbs: vec![ReplicateDbTarget {
                path: missing_path.clone(),
                prefix: "fresh/main".into(),
                tenant_key_id: None,
            }],
            ..ReplicatePoolConfig::default()
        };
        let mut pool = WalReplicatorPool::new(Arc::clone(&store), None, pool_cfg);
        let restored = pool.restore_missing_explicit_dbs().unwrap();
        assert!(restored.is_empty());
        assert!(!missing_path.exists(), "empty prefix must not create a 0-byte file");

        // 2. Wrong encryption key MUST fail loudly instead of being swallowed
        let seeded_path = dir.join("seeded.sqlite3");
        {
            let c = open_local_sqlite(&seeded_path).unwrap();
            c.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE s (v TEXT); INSERT INTO s VALUES ('secret');")
                .unwrap();
        }
        let good_key = EncryptionKey::from_bytes([0x11u8; 32]);
        let wrong_key = EncryptionKey::from_bytes([0x22u8; 32]);
        let mut rep = WalReplicator::new(
            Arc::clone(&store),
            &seeded_path,
            "enc/main",
            Some(good_key),
        );
        rep.sync_once().unwrap();

        let restore_target = dir.join("restored_enc.sqlite3");
        let bad_pool_cfg = ReplicatePoolConfig {
            dbs: vec![ReplicateDbTarget {
                path: restore_target.clone(),
                prefix: "enc/main".into(),
                tenant_key_id: None,
            }],
            ..ReplicatePoolConfig::default()
        };
        let mut bad_pool = WalReplicatorPool::new(Arc::clone(&store), Some(wrong_key), bad_pool_cfg);
        let err = bad_pool
            .restore_missing_explicit_dbs()
            .expect_err("wrong encryption key must propagate error");
        assert!(!restore_target.exists());
        assert_eq!(bad_pool.snapshot().total_errors, 1);
        assert!(
            !err.to_string().is_empty(),
            "expected non-empty decryption/IO error"
        );

        // 3. 403 / 503 S3 error during restore MUST propagate instead of being swallowed
        struct FailingStore {
            status: u16,
        }
        impl BlockingObjectStore for FailingStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> { Ok(()) }
            fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
                Err(S3Error::Status { status: self.status, key: key.into(), body: "AccessDenied".into() })
            }
            fn get_range(&self, key: &str, _: u64, _: u64) -> Result<Bytes, S3Error> {
                Err(S3Error::Status { status: self.status, key: key.into(), body: "AccessDenied".into() })
            }
            fn put_object(&self, key: &str, _: Vec<u8>) -> Result<String, S3Error> {
                Err(S3Error::Status { status: self.status, key: key.into(), body: "AccessDenied".into() })
            }
            fn put_if_none_match(&self, key: &str, _: Vec<u8>) -> Result<String, S3Error> {
                Err(S3Error::Status { status: self.status, key: key.into(), body: "AccessDenied".into() })
            }
            fn put_if_match(&self, key: &str, _: Vec<u8>, _: &str) -> Result<String, S3Error> {
                Err(S3Error::Status { status: self.status, key: key.into(), body: "AccessDenied".into() })
            }
            fn delete_object(&self, key: &str) -> Result<(), S3Error> {
                Err(S3Error::Status { status: self.status, key: key.into(), body: "AccessDenied".into() })
            }
            fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
                Err(S3Error::Status { status: self.status, key: prefix.into(), body: "AccessDenied".into() })
            }
            fn metrics_snapshot(&self) -> S3MetricsSnapshot { S3MetricsSnapshot { bytes_downloaded: 0, bytes_uploaded: 0, get_requests: 0, range_requests: 0, put_requests: 0, delete_requests: 0, retries: 0, precondition_failures: 0 } }
            fn reset_metrics(&self) {}
        }
        let err_pool_cfg = ReplicatePoolConfig {
            dbs: vec![ReplicateDbTarget {
                path: dir.join("denied.sqlite3"),
                prefix: "prod/main".into(),
                tenant_key_id: None,
            }],
            ..ReplicatePoolConfig::default()
        };
        let mut err_pool = WalReplicatorPool::new(Arc::new(FailingStore { status: 403 }), None, err_pool_cfg);
        let err403 = err_pool
            .restore_missing_explicit_dbs()
            .expect_err("403 must propagate");
        assert!(err403.to_string().contains("403"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_replicator_ensures_bucket_on_404_nosuchbucket_and_fences_bootstrap_412() {
        use std::sync::atomic::AtomicBool;

        struct LazyBucketStore {
            bucket_exists: AtomicBool,
            inner: MemStore,
        }
        impl BlockingObjectStore for LazyBucketStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.bucket_exists.store(true, Ordering::SeqCst);
                Ok(())
            }
            fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
                if !self.bucket_exists.load(Ordering::SeqCst) {
                    return Err(S3Error::Status {
                        status: 404,
                        key: key.into(),
                        body: "<Error><Code>NoSuchBucket</Code></Error>".into(),
                    });
                }
                self.inner.get_object(key)
            }
            fn get_range(&self, key: &str, s: u64, e: u64) -> Result<Bytes, S3Error> {
                self.inner.get_range(key, s, e)
            }
            fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                if !self.bucket_exists.load(Ordering::SeqCst) {
                    return Err(S3Error::Status {
                        status: 404,
                        key: key.into(),
                        body: "<Error><Code>NoSuchBucket</Code></Error>".into(),
                    });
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
                if !self.bucket_exists.load(Ordering::SeqCst) {
                    return Err(S3Error::Status {
                        status: 404,
                        key: prefix.into(),
                        body: "<Error><Code>NoSuchBucket</Code></Error>".into(),
                    });
                }
                self.inner.list_prefix(prefix)
            }
            fn metrics_snapshot(&self) -> S3MetricsSnapshot {
                self.inner.metrics_snapshot()
            }
            fn reset_metrics(&self) {
                self.inner.reset_metrics();
            }
        }

        let dir = std::env::temp_dir().join(format!("lb-wal-404-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        {
            let c = open_local_sqlite(&db_path).unwrap();
            c.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE k (id INTEGER PRIMARY KEY); INSERT INTO k VALUES (1);")
                .unwrap();
        }

        let store = Arc::new(LazyBucketStore {
            bucket_exists: AtomicBool::new(false),
            inner: MemStore::default(),
        });
        let mut rep = WalReplicator::new(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            "lazy/db",
            None,
        );
        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.txid, 1);
        assert!(store.bucket_exists.load(Ordering::SeqCst));

        // Simulate split-brain bootstrap 412 race directly in upload_full_frame(1, ...)
        let mut rep2 = WalReplicator::new(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            "lazy/db",
            None,
        );
        let err = rep2
            .upload_full_frame(1, None, "bootstrap")
            .expect_err("concurrent txid=1 bootstrap must fence");
        assert!(
            matches!(err, VfsError::Fenced),
            "expected VfsError::Fenced, got {err:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn crit3_and_med5_and_med7_wal_replicator_regressions() {
        let dir = std::env::temp_dir().join(format!("lb-wal-audit-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored_path = dir.join("restored.sqlite3");

        let conn = open_local_sqlite(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE rows (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL);",
        )
        .unwrap();
        let pad = "A".repeat(1600);
        for i in 0..8 {
            conn.execute("INSERT INTO rows (payload) VALUES (?1);", [format!("init-{i}-{pad}")])
                .unwrap();
        }

        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut cfg = WalReplicatorConfig::production();
        cfg.checkpoint_threshold_pages = 50; // high at first so we control when checkpoint fires
        cfg.compact_every_txids = 0;
        let mut rep = WalReplicator::with_config(
            Arc::clone(&store),
            db_path.clone(),
            "crit3-db",
            None,
            cfg,
        );
        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.txid, 1);

        // Append several frames & sync them incrementally (holding read mark)
        for i in 0..6 {
            conn.execute("INSERT INTO rows (payload) VALUES (?1);", [format!("inc-{i}-{pad}")])
                .unwrap();
        }
        let r2 = rep.sync_once().unwrap();
        assert_eq!(r2.mode, "incremental_wal");
        assert!(rep.synced_wal_frames >= 6);

        // Simulate CRIT-3 race: an external autocheckpoint runs after read-mark release and resets
        // WAL (0 frames) while committing an extra unsynced row BEFORE `maybe_controlled_checkpoint`!
        rep.release_read_mark();
        conn.execute("INSERT INTO rows (payload) VALUES ('raced-autocheckpoint-row');", [])
            .unwrap();
        let _: (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();

        // Lower threshold so `maybe_controlled_checkpoint()` executes now on the idle path
        rep.config.checkpoint_threshold_pages = 1;
        // Write 1 tiny frame under a new salt or keep WAL empty; either way `sync_once()` MUST
        // NOT drop 'raced-autocheckpoint-row'!
        let r3 = rep.sync_once().unwrap();
        assert_eq!(r3.mode, "wal_reset_sync");

        pull_sqlite_file_with_store_opts(Arc::clone(&store), "crit3-db", &restored_path, None, None)
            .unwrap();
        let verify = open_local_sqlite(&restored_path).unwrap();
        let found: i64 = verify
            .query_row(
                "SELECT COUNT(*) FROM rows WHERE payload = 'raced-autocheckpoint-row';",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(found, 1, "CRIT-3: raced autocheckpoint row must never be lost");

        // MED-5: Cold-start anti-clobber MUST also protect a `txid == 1` remote DB (>= 8 pages)
        // from being clobbered by a tiny newly-created local DB!
        let tiny_path = dir.join("tiny.sqlite3");
        {
            let tc = open_local_sqlite(&tiny_path).unwrap();
            tc.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE empty_t (id INT);")
                .unwrap();
        }
        let tx1_store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut prod_rep = WalReplicator::new(Arc::clone(&tx1_store), &db_path, "tx1-prod", None);
        let boot = prod_rep.sync_once().unwrap();
        assert_eq!(boot.txid, 1);
        assert!(boot.commit_pages >= 8);
        let mut clobber_rep = WalReplicator::new(Arc::clone(&tx1_store), &tiny_path, "tx1-prod", None);
        assert!(
            clobber_rep.sync_once().is_err(),
            "MED-5: tiny local DB must not overwrite populated txid=1 remote DB"
        );

        // MED-7: WalReplicatorPool::try_new MUST reject duplicate normalized prefixes!
        let dup_cfg = ReplicatePoolConfig {
            dbs: vec![
                ReplicateDbTarget {
                    path: db_path.clone(),
                    prefix: "app/main".into(),
                    tenant_key_id: None,
                },
                ReplicateDbTarget {
                    path: tiny_path.clone(),
                    prefix: "/app/main/".into(),
                    tenant_key_id: None,
                },
            ],
            ..ReplicatePoolConfig::default()
        };
        assert!(
            WalReplicatorPool::try_new(Arc::clone(&store), None, dup_cfg).is_err(),
            "MED-7: duplicate normalized prefixes must be rejected"
        );

        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ambiguous_503_after_put_landed_recovers_via_crc64_without_false_412_fence() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct AmbiguousPutStore {
            inner: Arc<MemStore>,
            fail_next_put_after_write: AtomicBool,
        }
        impl BlockingObjectStore for AmbiguousPutStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
                self.inner.get_object(key)
            }
            fn get_range(
                &self,
                key: &str,
                start: u64,
                end_inclusive: u64,
            ) -> Result<bytes::Bytes, S3Error> {
                self.inner.get_range(key, start, end_inclusive)
            }
            fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                let etag = self.inner.put_if_none_match(key, body)?;
                if self.fail_next_put_after_write.swap(false, Ordering::SeqCst) {
                    return Err(S3Error::Status {
                        status: 503,
                        key: key.to_string(),
                        body: "simulated ambiguous 503 after write persisted".into(),
                    });
                }
                Ok(etag)
            }
            fn put_if_match(
                &self,
                key: &str,
                body: Vec<u8>,
                etag: &str,
            ) -> Result<String, S3Error> {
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

        let dir = std::env::temp_dir().join(format!("lb-ambig-wal-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");

        let conn = open_local_sqlite(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
             INSERT INTO t VALUES (1, 'boot');",
        )
        .unwrap();

        let inner = Arc::new(MemStore::default());
        let faulty = Arc::new(AmbiguousPutStore {
            inner: Arc::clone(&inner),
            fail_next_put_after_write: AtomicBool::new(false),
        });
        let store: Arc<dyn BlockingObjectStore> = faulty.clone();
        let mut rep = WalReplicator::new(Arc::clone(&store), &db_path, "ambig-wal", None);
        assert_eq!(rep.sync_once().unwrap().txid, 1);

        // Next incremental write lands in S3, then returns a simulated 503!
        conn.execute("INSERT INTO t VALUES (2, 'ambiguous-503-row')", [])
            .unwrap();
        faulty.fail_next_put_after_write.store(true, Ordering::SeqCst);
        let err = rep.sync_once().unwrap_err();
        assert!(!matches!(err, VfsError::Fenced), "expected 503, got {err}");

        // Next write + sync_once() MUST resolve the ambiguous txid=2 via CRC64 header probe
        // and ship txid=3 cleanly instead of falsely self-fencing with 412!
        conn.execute("INSERT INTO t VALUES (3, 'post-recovery-row')", [])
            .unwrap();
        let ok = rep.sync_once().unwrap();
        assert_eq!(ok.txid, 3);

        pull_sqlite_file_with_store_opts(inner, "ambig-wal", &restored, None, None).unwrap();
        let check = open_local_sqlite(&restored).unwrap();
        let cnt: i64 = check.query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(cnt, 3);

        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn chunked_wal_bootstrap_emits_boot_pack_and_hot_page_ranges() {
        let dir = std::env::temp_dir().join(format!("lb-repl-bp-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("live.sqlite3");

        let conn = open_local_sqlite(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE events (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
             CREATE INDEX idx_events_body ON events(body);",
        )
        .unwrap();
        let payload = "E".repeat(1500);
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        for i in 1..=60 {
            conn.execute(
                "INSERT INTO events VALUES (?1, ?2)",
                rusqlite::params![i, format!("{i:04}-{payload}")],
            )
            .unwrap();
        }
        conn.execute_batch("COMMIT;").unwrap();
        // Keep active WAL frames uncheckpointed so WalReplicator takes the live WAL-overlay chunked path.
        assert!(std::fs::metadata(wal_path_for(&db_path)).unwrap().len() > 32);

        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let cfg = WalReplicatorConfig {
            snapshot_chunk_pages: 8,
            ..Default::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&store),
            &db_path,
            "repl-bp",
            None,
            cfg,
        );
        let report = rep.sync_once().unwrap();
        assert_eq!(report.txid, 1);

        let manifest_raw = store.get_object("repl-bp/manifest.json").unwrap().body;
        let manifest: SnapshotManifest = serde_json::from_slice(&manifest_raw).unwrap();
        assert!(manifest.chunks.len() >= 4, "expected chunked bootstrap");
        assert!(
            manifest.boot_pack_key.is_some(),
            "chunked WAL bootstrap must emit 1-RTT boot_pack_key"
        );
        assert!(
            !manifest.hot_page_ranges.is_empty(),
            "chunked WAL bootstrap must emit hot_page_ranges"
        );

        let reader = S3SqliteDb::open_with_store(store, S3VfsOptions::new("repl-bp")).unwrap();
        let cnt: i64 = reader
            .conn()
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 60);

        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persisted_position_resumes_incrementally_across_restart_with_zero_full_sync() {
        let dir = std::env::temp_dir().join(format!("lb-pos-resume-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");

        let conn = open_local_sqlite(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
        )
        .unwrap();
        let pad = "P".repeat(1500);
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        for i in 1..=120 {
            conn.execute(
                "INSERT INTO items VALUES (?1, ?2)",
                rusqlite::params![i, format!("row-{i}-{pad}")],
            )
            .unwrap();
        }
        conn.execute_batch("COMMIT;").unwrap();

        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 500,
            ..Default::default()
        };
        let mut rep1 = WalReplicator::with_config(
            Arc::clone(&store),
            &db_path,
            "pos-resume",
            None,
            cfg.clone(),
        );
        let r1 = rep1.sync_once().unwrap();
        assert_eq!(r1.mode, "bootstrap");
        assert_eq!(r1.txid, 1);
        assert!(wal_pos_path_for(&db_path).exists());

        conn.execute("INSERT INTO items VALUES (121, 'before-restart')", [])
            .unwrap();
        let r2 = rep1.sync_once().unwrap();
        assert_eq!(r2.mode, "incremental_wal");
        assert_eq!(r2.txid, 2);

        // Simulate Kamal rolling deploy / replicator restart while app keeps writing!
        drop(rep1);
        conn.execute("INSERT INTO items VALUES (122, 'during-restart-1')", [])
            .unwrap();
        conn.execute("INSERT INTO items VALUES (123, 'during-restart-2')", [])
            .unwrap();

        let mut rep2 =
            WalReplicator::with_config(Arc::clone(&store), &db_path, "pos-resume", None, cfg);
        let r3 = rep2.sync_once().unwrap();
        assert_eq!(r3.mode, "incremental_wal");
        assert_eq!(r3.txid, 3);
        assert_eq!(rep2.resumed_from_position_count(), 1);
        assert_eq!(
            rep2.full_sync_count(),
            0,
            "restart must resume incrementally with zero full-DB re-upload"
        );
        assert!(
            r3.bytes_uploaded < r1.bytes_uploaded / 10,
            "expected small delta upload ({}), got close to full bootstrap ({})",
            r3.bytes_uploaded,
            r1.bytes_uploaded
        );

        // Idle tick after restart should be noop.
        let r4 = rep2.sync_once().unwrap();
        assert_eq!(r4.mode, "noop");
        assert_eq!(r4.bytes_uploaded, 0);

        pull_sqlite_file_with_store_opts(Arc::clone(&store), "pos-resume", &restored, None, None)
            .unwrap();
        let verify = open_local_sqlite(&restored).unwrap();
        let cnt: i64 = verify
            .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 123);
        let v123: String = verify
            .query_row("SELECT body FROM items WHERE id = 123", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v123, "during-restart-2");

        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persisted_position_rejects_stale_tampered_or_symlink_state_losslessly() {
        let dir = std::env::temp_dir().join(format!("lb-pos-stale-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");

        let conn = open_local_sqlite(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'one')", []).unwrap();

        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut rep1 = WalReplicator::new(Arc::clone(&store), &db_path, "pos-stale", None);
        assert_eq!(rep1.sync_once().unwrap().txid, 1);
        drop(rep1);

        // Case A: Write while replicator is down AND run an external TRUNCATE checkpoint!
        // Main DB mtime/change_counter + WAL state both change -> pos MUST be rejected so row 2
        // is NOT lost!
        conn.execute("INSERT INTO t VALUES (2, 'checkpointed-offline')", [])
            .unwrap();
        let _: (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();

        let mut rep2 = WalReplicator::new(Arc::clone(&store), &db_path, "pos-stale", None);
        let r2 = rep2.sync_once().unwrap();
        assert_eq!(r2.mode, "wal_reset_sync");
        assert_eq!(rep2.resumed_from_position_count(), 0);
        assert_eq!(rep2.full_sync_count(), 1);
        drop(rep2);

        // Case B: Corrupt/truncated pos JSON -> safely ignored, falls back losslessly.
        std::fs::write(wal_pos_path_for(&db_path), b"{not valid json").unwrap();
        conn.execute("INSERT INTO t VALUES (3, 'after-corrupt-pos')", [])
            .unwrap();
        let mut rep3 = WalReplicator::new(Arc::clone(&store), &db_path, "pos-stale", None);
        let r3 = rep3.sync_once().unwrap();
        assert_eq!(r3.mode, "wal_reset_sync");
        assert_eq!(rep3.resumed_from_position_count(), 0);
        drop(rep3);

        // Case C: Symlink pos file -> ignored on Unix for symlink safety.
        #[cfg(unix)]
        {
            let pos_path = wal_pos_path_for(&db_path);
            let target = dir.join("fake-pos.json");
            std::fs::copy(&pos_path, &target).unwrap();
            std::fs::remove_file(&pos_path).unwrap();
            std::os::unix::fs::symlink(&target, &pos_path).unwrap();
            conn.execute("INSERT INTO t VALUES (4, 'after-symlink-pos')", [])
                .unwrap();
            let mut rep4 = WalReplicator::new(Arc::clone(&store), &db_path, "pos-stale", None);
            let r4 = rep4.sync_once().unwrap();
            assert_eq!(r4.mode, "wal_reset_sync");
            assert_eq!(rep4.resumed_from_position_count(), 0);
            drop(rep4);
        }

        pull_sqlite_file_with_store_opts(Arc::clone(&store), "pos-stale", &restored, None, None)
            .unwrap();
        let verify = open_local_sqlite(&restored).unwrap();
        let rows: Vec<(i64, String)> = verify
            .prepare("SELECT id, v FROM t ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            if cfg!(unix) { vec![1, 2, 3, 4] } else { vec![1, 2, 3] }
        );

        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn post_restore_seeded_db_streams_only_delta_on_first_writes() {
        let dir = std::env::temp_dir().join(format!("lb-restore-seed-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let src_db = dir.join("src.sqlite3");
        let restored_db = dir.join("restored_app.sqlite3");
        let verify_db = dir.join("verify.sqlite3");

        let conn = open_local_sqlite(&src_db).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
        )
        .unwrap();
        let pad = "N".repeat(1200);
        for i in 1..=80 {
            conn.execute(
                "INSERT INTO notes VALUES (?1, ?2)",
                rusqlite::params![i, format!("n-{i}-{pad}")],
            )
            .unwrap();
        }
        drop(conn);

        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let mut src_rep = WalReplicator::new(Arc::clone(&store), &src_db, "dr-app", None);
        assert_eq!(src_rep.sync_once().unwrap().txid, 1);
        drop(src_rep);

        // Simulate DR host boot via WalReplicatorPool::restore_missing_explicit_dbs()
        let pool_cfg = ReplicatePoolConfig {
            dbs: vec![ReplicateDbTarget {
                path: restored_db.clone(),
                prefix: "dr-app".into(),
                tenant_key_id: None,
            }],
            auto_restore: true,
            replicator: WalReplicatorConfig::default(),
            ..Default::default()
        };
        let mut pool = WalReplicatorPool::new(Arc::clone(&store), None, pool_cfg);
        let restored = pool.restore_missing_explicit_dbs().unwrap();
        assert_eq!(restored.len(), 1);
        assert!(wal_pos_path_for(&restored_db).exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(wal_pos_path_for(&restored_db))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "WAL position bookmark must be mode 0600");
        }

        // App opens restored DB (already in WAL mode!), executes PRAGMA journal_mode=WAL, and writes 2 rows.
        let app_conn = open_local_sqlite(&restored_db).unwrap();
        let _: String = app_conn
            .query_row("PRAGMA journal_mode = WAL;", [], |r| r.get(0))
            .unwrap();
        app_conn
            .execute("INSERT INTO notes VALUES (81, 'post-dr-1')", [])
            .unwrap();
        app_conn
            .execute("INSERT INTO notes VALUES (82, 'post-dr-2')", [])
            .unwrap();

        let mut dr_rep = WalReplicator::new(Arc::clone(&store), &restored_db, "dr-app", None);
        let rep = dr_rep.sync_once().unwrap();
        assert_eq!(rep.mode, "incremental_wal");
        assert_eq!(rep.txid, 2);
        assert_eq!(dr_rep.resumed_from_position_count(), 1);
        assert_eq!(
            dr_rep.full_sync_count(),
            0,
            "first writes after restore must ship only WAL delta (0 full-DB re-upload)"
        );

        pull_sqlite_file_with_store_opts(Arc::clone(&store), "dr-app", &verify_db, None, None)
            .unwrap();
        let vconn = open_local_sqlite(&verify_db).unwrap();
        let cnt: i64 = vconn
            .query_row("SELECT COUNT(*) FROM notes", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 82);

        drop(app_conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn begin_immediate_checkpoint_is_lossless_under_continuous_concurrent_writers() {
        use std::sync::atomic::AtomicBool;

        let dir = std::env::temp_dir().join(format!("lb-ckpt-conc-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("concurrent.sqlite3");
        let restored = dir.join("restored.sqlite3");

        {
            let init = open_local_sqlite(&db_path).unwrap();
            init.execute_batch(
                "PRAGMA journal_mode = WAL;
                 PRAGMA wal_autocheckpoint = 0;
                 CREATE TABLE log (id INTEGER PRIMARY KEY AUTOINCREMENT, worker INTEGER NOT NULL, seq INTEGER NOT NULL, body TEXT NOT NULL);",
            )
            .unwrap();
        }

        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 8,
            compact_every_txids: 0,
            ..Default::default()
        };
        let mut rep =
            WalReplicator::with_config(Arc::clone(&store), &db_path, "conc-ckpt", None, cfg);
        assert_eq!(rep.sync_once().unwrap().mode, "bootstrap");
        assert_eq!(rep.full_sync_count(), 1);

        // The app stays connected until the last pass, as a running server does. Otherwise the last
        // writer to close can fold unsent commits into the main file and remove the WAL, and the
        // drain below then rightly uploads everything. That case has its own test:
        // `cleanly_truncated_catches_subsequent_write_and_close_auto_checkpoint`.
        let app = open_local_sqlite(&db_path).unwrap();
        app.execute_batch("PRAGMA wal_autocheckpoint = 0; SELECT COUNT(*) FROM log;").unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let committed_total = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for w in 0..4usize {
            let p = db_path.clone();
            let stop = Arc::clone(&stop);
            let committed = Arc::clone(&committed_total);
            handles.push(std::thread::spawn(move || {
                let conn = open_local_sqlite(&p).unwrap();
                let _ = conn.busy_timeout(std::time::Duration::from_millis(250));
                let _ = conn.execute_batch("PRAGMA wal_autocheckpoint = 0;");
                let pad = "C".repeat(1200);
                let mut seq = 0i64;
                while !stop.load(Ordering::Relaxed) {
                    seq += 1;
                    if conn
                        .execute(
                            "INSERT INTO log (worker, seq, body) VALUES (?1, ?2, ?3)",
                            rusqlite::params![w as i64, seq, format!("w{w}-s{seq}-{pad}")],
                        )
                        .is_ok()
                    {
                        committed.fetch_add(1, Ordering::Relaxed);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            }));
        }

        // Drive continuous replicator sync + checkpoints while 4 threads hammer writes, for as long
        // as it takes to see what this test is about: a loaded machine can be 100 times slower.
        let deadline = Instant::now() + std::time::Duration::from_secs(120);
        let mut passes = 0;
        while passes < 45
            || rep.checkpoint_count() < 2
            || committed_total.load(Ordering::Relaxed) < 40
        {
            let _ = rep.sync_once().unwrap();
            passes += 1;
            assert!(
                Instant::now() < deadline,
                "after {passes} passes: {} checkpoints, {} commits",
                rep.checkpoint_count(),
                committed_total.load(Ordering::Relaxed)
            );
            std::thread::sleep(std::time::Duration::from_millis(4));
        }
        let checkpoints_under_load = rep.checkpoint_count();

        stop.store(true, Ordering::Relaxed);
        for h in handles {
            h.join().unwrap();
        }
        // Final drain pass (RPO = 0).
        let _ = rep.sync_once().unwrap();
        let _ = rep.sync_once().unwrap();
        drop(app);

        // The rows first: if a count below is off, we know whether a row was lost.
        let expected = committed_total.load(Ordering::Relaxed) as i64;
        pull_sqlite_file_with_store_opts(Arc::clone(&store), "conc-ckpt", &restored, None, None)
            .unwrap();
        let vconn = open_local_sqlite(&restored).unwrap();
        let actual: i64 = vconn
            .query_row("SELECT COUNT(*) FROM log", [], |r| r.get(0))
            .unwrap();
        assert_eq!(actual, expected, "every committed row must survive S3 replication & checkpoints");

        assert!(checkpoints_under_load >= 2);
        assert_eq!(
            rep.full_sync_count(),
            1,
            "BEGIN IMMEDIATE + PASSIVE checkpointing must keep full_sync_count == 1 (bootstrap only) even under 4 concurrent writers!"
        );
        assert!(expected >= 40, "expected >= 40 concurrent commits, got {expected}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An app that starts the WAL over resets the count in `-shm`, and writes the new header into the
    /// file a moment later. In between, fewer frames count than we have uploaded.
    #[test]
    fn a_wal_that_is_being_started_over_is_not_a_lost_place() {
        for app_died in [false, true] {
            let dir = std::env::temp_dir().join(format!("lb-short-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let db = dir.join("app.sqlite3");
            let app = open_local_sqlite(&db).unwrap();
            app.execute_batch(
                "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;
                 CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT);",
            )
            .unwrap();
            let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
            let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 6, ..Default::default() };
            let mut rep = WalReplicator::with_config(Arc::clone(&store), &db, "short", None, cfg);
            rep.sync_once().unwrap();
            let commit = |app: &rusqlite::Connection| {
                app.execute("INSERT INTO t (body) VALUES (hex(zeroblob(700)))", []).unwrap();
            };
            (0..8).for_each(|_| commit(&app));
            assert!(rep.sync_once().unwrap().checkpointed);

            // The file as it is before the header is written, with old frames behind ours.
            let mut before = std::fs::read(wal_path_for(&db)).unwrap();
            before.extend(vec![0; 5000]);
            if app_died {
                commit(&app); // Only in the main file from here on.
            }
            app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            std::fs::write(wal_path_for(&db), before).unwrap();
            assert_eq!(committed_wal_frames(&db).unwrap(), 0);

            let app = if app_died {
                // This can be the last pass before we stop, so it must not leave the commit out.
                assert_eq!(rep.sync_once().unwrap().mode, "wal_reset_sync");
                assert_eq!(rep.sync_once().unwrap().mode, "noop", "once is enough");
                app
            } else {
                // The connection that reset the count writes the header, together with its commit.
                std::thread::scope(|s| {
                    let app = s.spawn(move || {
                        std::thread::sleep(std::time::Duration::from_millis(100));
                        commit(&app);
                        app
                    });
                    rep.sync_once().unwrap();
                    let app = app.join().unwrap();
                    rep.sync_once().unwrap();
                    app
                })
            };
            assert_eq!(rep.full_sync_count(), 1 + u64::from(app_died), "app_died={app_died}");

            let copy = dir.join("copy.sqlite3");
            pull_sqlite_file_with_store_opts(Arc::clone(&store), "short", &copy, None, None).unwrap();
            let rows = |path: &Path| -> i64 {
                open_local_sqlite(path).unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
            };
            assert_eq!((rows(&copy), rows(&db)), (9, 9), "app_died={app_died}");
            drop(app);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn passive_checkpoint_defers_cleanly_while_external_reader_pins_snapshot() {
        let dir = std::env::temp_dir().join(format!("lb-ckpt-reader-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("reader.sqlite3");
        let restored = dir.join("restored.sqlite3");

        let writer = open_local_sqlite(&db_path).unwrap();
        writer
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 PRAGMA wal_autocheckpoint = 0;
                 CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
            )
            .unwrap();
        let pad = "R".repeat(1500);
        for i in 1..=10 {
            writer
                .execute(
                    "INSERT INTO docs VALUES (?1, ?2)",
                    rusqlite::params![i, format!("init-{i}-{pad}")],
                )
                .unwrap();
        }

        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 4,
            ..Default::default()
        };
        let mut rep =
            WalReplicator::with_config(Arc::clone(&store), &db_path, "reader-pin", None, cfg);
        assert_eq!(rep.sync_once().unwrap().mode, "bootstrap");

        // External reader pins an older snapshot BEFORE more frames are written!
        let ext_reader = open_local_sqlite_ro(&db_path).unwrap();
        ext_reader.execute_batch("BEGIN DEFERRED;").unwrap();
        let old_cnt: i64 = ext_reader
            .query_row("SELECT COUNT(*) FROM docs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(old_cnt, 10);

        for i in 11..=30 {
            writer
                .execute(
                    "INSERT INTO docs VALUES (?1, ?2)",
                    rusqlite::params![i, format!("more-{i}-{pad}")],
                )
                .unwrap();
        }

        // PASSIVE checkpoint cannot backfill past `ext_reader`, so it MUST defer cleanly
        // (checkpointed == false, full_sync_count still == 1) without triggering a full-DB reset!
        let r2 = rep.sync_once().unwrap();
        assert_eq!(r2.mode, "incremental_wal");
        assert!(!r2.checkpointed);
        assert_eq!(rep.full_sync_count(), 1);

        // Release external reader -> next tick completes lossless checkpoint!
        ext_reader.execute_batch("ROLLBACK;").unwrap();
        drop(ext_reader);

        let r3 = rep.sync_once().unwrap();
        assert!(r3.checkpointed);
        assert_eq!(rep.full_sync_count(), 1);

        // Write after lossless checkpoint -> Fast Path B incremental!
        writer
            .execute("INSERT INTO docs VALUES (31, 'after-deferred-ckpt')", [])
            .unwrap();
        let r4 = rep.sync_once().unwrap();
        assert_eq!(r4.mode, "incremental_wal");
        assert_eq!(rep.full_sync_count(), 1);

        pull_sqlite_file_with_store_opts(Arc::clone(&store), "reader-pin", &restored, None, None)
            .unwrap();
        let vconn = open_local_sqlite(&restored).unwrap();
        let cnt: i64 = vconn
            .query_row("SELECT COUNT(*) FROM docs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 31);

        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn passive_shadow_mode_never_pins_read_mark_never_checkpoints_and_survives_external_litestream_truncate() {
        let dir = std::env::temp_dir().join(format!("lb-passive-shadow-{}", uuid::Uuid::new_v4()));
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("tenant.sqlite3");
        let restored = dir.join("restored.sqlite3");

        let writer = open_local_sqlite(&db_path).unwrap();
        writer
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 PRAGMA wal_autocheckpoint = 0;
                 CREATE TABLE events (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);",
            )
            .unwrap();
        for i in 1..=20 {
            writer
                .execute(
                    "INSERT INTO events VALUES (?1, ?2)",
                    rusqlite::params![i, format!("seed-{i}-{}", "X".repeat(200))],
                )
                .unwrap();
        }

        let store = Arc::new(MemStore::default());
        let mut cfg = WalReplicatorConfig::passive_shadow_production();
        cfg.compact_every_txids = 0;
        cfg.position_dir = Some(state_dir.clone());
        let mut rep = WalReplicator::with_config(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            "litebucket-shadow/v1/tenants/19-transport360",
            None,
            cfg.clone(),
        );

        // 1. Bootstrap in passive shadow mode -> must NOT hold a persistent WAL read-mark!
        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.mode, "bootstrap");
        assert!(!rep.read_mark_active, "passive_shadow must never pin a persistent WAL read-mark");
        assert!(!r1.checkpointed);
        // Position file must live exclusively in state_dir, leaving live DB dir clean!
        assert!(
            !wal_pos_path_for(&db_path).exists(),
            "position bookmark must not be written beside live DB when position_dir is configured"
        );
        assert!(rep.position_file_path().exists());

        // 2. Append incremental WAL rows -> streams incrementally and STILL releases read-mark!
        for i in 21..=35 {
            writer
                .execute(
                    "INSERT INTO events VALUES (?1, ?2)",
                    rusqlite::params![i, format!("inc-{i}-{}", "Y".repeat(200))],
                )
                .unwrap();
        }
        let r2 = rep.sync_once().unwrap();
        assert_eq!(r2.mode, "incremental_wal");
        assert!(!rep.read_mark_active);
        assert_eq!(rep.checkpoint_count(), 0);

        // 3. Simulate Litestream running `PRAGMA wal_checkpoint(TRUNCATE)` between ticks!
        // Because passive_shadow holds ZERO read-mark, Litestream MUST get busy == 0!
        let (busy, _log, _ckpt): (i64, i64, i64) = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(
            busy, 0,
            "external Litestream wal_checkpoint(TRUNCATE) must NOT be blocked by passive_shadow replicator!"
        );

        // 4. Write new rows on the post-truncate WAL generation -> replicator detects rotation and stays exact!
        for i in 36..=50 {
            writer
                .execute(
                    "INSERT INTO events VALUES (?1, ?2)",
                    rusqlite::params![i, format!("post-ls-{i}")],
                )
                .unwrap();
        }
        let r3 = rep.sync_once().unwrap();
        assert!(r3.txid > r2.txid);
        assert!(!rep.read_mark_active);
        assert_eq!(rep.checkpoint_count(), 0);

        // 5. Pool with passive_shadow MUST disable auto_restore (never overwrite/create missing local files).
        let missing_path = dir.join("missing.sqlite3");
        let pool_cfg = ReplicatePoolConfig {
            dbs: vec![ReplicateDbTarget {
                path: missing_path.clone(),
                prefix: "litebucket-shadow/v1/tenants/19-transport360".into(),
                tenant_key_id: None,
            }],
            tenants_dir: None,
            prefix_root: "tenants".into(),
            per_tenant_key: false,
            auto_restore: true, // intentionally true; try_new must force false in passive_shadow!
            max_workers: 2,
            replicator: cfg,
        };
        let mut pool = WalReplicatorPool::try_new(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            None,
            pool_cfg,
        )
        .unwrap();
        let restored_boot = pool.restore_missing_explicit_dbs().unwrap();
        assert!(restored_boot.is_empty());
        assert!(!missing_path.exists());

        // 6. Verify pulled DB has 100% of rows across bootstrap + incremental + external truncate.
        pull_sqlite_file_with_store_opts(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            "litebucket-shadow/v1/tenants/19-transport360",
            &restored,
            None,
            None,
        )
        .unwrap();
        let vconn = open_local_sqlite(&restored).unwrap();
        let cnt: i64 = vconn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 50);

        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn passive_shadow_external_checkpoints_emit_delta_or_noop_and_survive_restart_and_corrupt_hashes() {
        let dir = std::env::temp_dir().join(format!("lb-passive-delta-{}", uuid::Uuid::new_v4()));
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("big-tenant.sqlite3");
        let restored = dir.join("restored.sqlite3");

        let writer = open_local_sqlite(&db_path).unwrap();
        writer
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 PRAGMA wal_autocheckpoint = 0;
                 CREATE TABLE events (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);",
            )
            .unwrap();
        // Seed > 100 pages (~500 KB) so delta vs full upload is dramatically distinct!
        let big_pad = "Z".repeat(3000);
        writer.execute_batch("BEGIN;").unwrap();
        for i in 1..=150 {
            writer
                .execute(
                    "INSERT INTO events VALUES (?1, ?2)",
                    rusqlite::params![i, format!("seed-{i}-{big_pad}")],
                )
                .unwrap();
        }
        writer.execute_batch("COMMIT;").unwrap();

        let store = Arc::new(MemStore::default());
        let mut cfg = WalReplicatorConfig::passive_shadow_production();
        cfg.compact_every_txids = 0;
        cfg.snapshot_chunk_pages = 32; // multi-chunk bootstrap (> 32 pages)
        cfg.position_dir = Some(state_dir.clone());
        let prefix = "litebucket-shadow/v1/continuous/tenants/19-transport360";

        let mut rep = WalReplicator::with_config(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg.clone(),
        );

        // 1. Multi-chunk bootstrap populates synced_page_hashes + persists `.hashes`.
        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.mode, "bootstrap");
        assert_eq!(rep.full_sync_count(), 1);
        assert!(r1.commit_pages > 80);
        assert!(rep.page_hashes_file_path().exists());

        // 2. Incremental write -> updates in-memory hashes cleanly.
        writer
            .execute("INSERT INTO events VALUES (151, 'inc-151')", [])
            .unwrap();
        let r2 = rep.sync_once().unwrap();
        assert_eq!(r2.mode, "incremental_wal");

        // 3. External Litestream TRUNCATE checkpoint with ZERO new writes -> MUST be 0-byte `noop`!
        let (busy, _, _): (i64, i64, i64) = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(busy, 0);
        let r3 = rep.sync_once().unwrap();
        assert_eq!(r3.mode, "noop", "clean external checkpoint must upload 0 bytes, got {:?}", r3);
        assert_eq!(r3.bytes_uploaded, 0);
        assert_eq!(rep.full_sync_count(), 1);

        // 4. Write 2 rows AND run external Litestream TRUNCATE checkpoint + 1 post-checkpoint row ->
        //    MUST upload ONLY changed pages (`wal_reset_delta`), NOT a full DB snapshot!
        writer
            .execute("INSERT INTO events VALUES (152, 'pre-ckpt-152')", [])
            .unwrap();
        let (busy, _, _): (i64, i64, i64) = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(busy, 0);
        writer
            .execute("INSERT INTO events VALUES (153, 'post-ckpt-153')", [])
            .unwrap();
        let r4 = rep.sync_once().unwrap();
        assert_eq!(r4.mode, "wal_reset_delta", "expected wal_reset_delta, got {:?}", r4);
        assert!(
            r4.pages_shipped < 16 && r4.bytes_uploaded < r1.bytes_uploaded / 5,
            "delta should ship only dirty pages, got pages={} bytes={} (bootstrap bytes={})",
            r4.pages_shipped,
            r4.bytes_uploaded,
            r1.bytes_uploaded
        );
        assert_eq!(rep.full_sync_count(), 1);
        assert_eq!(rep.delta_reset_sync_count(), 1);

        // 5. Graceful restart (Drop persists `.hashes`), external checkpoint + write while down ->
        //    new replicator hydrates `.hashes` and STILL emits `wal_reset_delta` with 0 full syncs!
        let hashes_path = rep.page_hashes_file_path();
        drop(rep);
        writer
            .execute("INSERT INTO events VALUES (154, 'during-deploy-154')", [])
            .unwrap();
        let (busy, _, _): (i64, i64, i64) = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(busy, 0);

        let mut rep2 = WalReplicator::with_config(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg.clone(),
        );
        let r5 = rep2.sync_once().unwrap();
        assert_eq!(r5.mode, "wal_reset_delta", "restart after deploy must use persisted hashes, got {:?}", r5);
        assert_eq!(rep2.full_sync_count(), 0);
        drop(rep2);

        // 6. Corrupt `.hashes` file -> fails closed to full `wal_reset_sync` and rebuilds hashes!
        std::fs::write(&hashes_path, b"corrupt-hashes").unwrap();
        writer
            .execute("INSERT INTO events VALUES (155, 'after-corrupt-hashes-155')", [])
            .unwrap();
        let (busy, _, _): (i64, i64, i64) = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(busy, 0);

        let mut rep3 = WalReplicator::with_config(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg,
        );
        let r6 = rep3.sync_once().unwrap();
        assert_eq!(r6.mode, "wal_reset_sync");
        assert_eq!(rep3.full_sync_count(), 1);

        // 7. Subsequent DB shrink (DELETE + VACUUM) still restores 100% cleanly!
        writer
            .execute("DELETE FROM events WHERE id <= 120", [])
            .unwrap();
        writer.execute_batch("VACUUM;").unwrap();
        let r7 = rep3.sync_once().unwrap();
        assert!(r7.txid > r6.txid);

        pull_sqlite_file_with_store_opts(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            None,
        )
        .unwrap();
        let vconn = open_local_sqlite(&restored).unwrap();
        let integrity: String = vconn
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(integrity, "ok");
        let cnt: i64 = vconn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 35);
        let last_payload: String = vconn
            .query_row("SELECT payload FROM events WHERE id = 155", [], |r| r.get(0))
            .unwrap();
        assert_eq!(last_payload, "after-corrupt-hashes-155");

        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn passive_shadow_preserves_page_hashes_across_transient_put_errors_both_404_and_landed() {
        use std::sync::atomic::AtomicU8;

        struct FaultyPutStore {
            inner: Arc<MemStore>,
            /// 0 = normal, 1 = fail PUT without writing (404 on recovery),
            /// 2 = write to inner THEN return transient error (landed on recovery).
            next_put_fault: AtomicU8,
        }
        impl BlockingObjectStore for FaultyPutStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
                self.inner.get_object(key)
            }
            fn get_range(
                &self,
                key: &str,
                start: u64,
                end_inclusive: u64,
            ) -> Result<bytes::Bytes, S3Error> {
                self.inner.get_range(key, start, end_inclusive)
            }
            fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                match self.next_put_fault.swap(0, Ordering::SeqCst) {
                    1 => Err(S3Error::Config("simulated stale keep-alive drop (404)".into())),
                    2 => {
                        let _ = self.inner.put_if_none_match(key, body)?;
                        Err(S3Error::Config(
                            "simulated response read timeout after S3 persisted PUT".into(),
                        ))
                    }
                    _ => self.inner.put_if_none_match(key, body),
                }
            }
            fn put_if_match(
                &self,
                key: &str,
                body: Vec<u8>,
                etag: &str,
            ) -> Result<String, S3Error> {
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

        let dir = std::env::temp_dir().join(format!(
            "lb_passive_ambig_hashes_{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let db_path = dir.join("active.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "shadow/ambig-hashes";

        let writer = open_local_sqlite(&db_path).unwrap();
        writer
            .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE ticks (id INTEGER PRIMARY KEY, body TEXT);")
            .unwrap();
        for i in 1..=40 {
            writer
                .execute(
                    "INSERT INTO ticks VALUES (?1, ?2)",
                    rusqlite::params![i, format!("seed-{i:04}-{}", "x".repeat(400))],
                )
                .unwrap();
        }

        let inner = Arc::new(MemStore::default());
        let faulty = Arc::new(FaultyPutStore {
            inner: Arc::clone(&inner),
            next_put_fault: AtomicU8::new(0),
        });
        let mut cfg = WalReplicatorConfig::passive_shadow_production();
        cfg.compact_every_txids = 0;
        cfg.position_dir = Some(state_dir);

        let mut rep = WalReplicator::with_config(
            Arc::clone(&faulty) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg,
        );

        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.mode, "bootstrap");
        assert_eq!(rep.full_sync_count(), 1);

        // Case A: transient PUT error where object NEVER reached S3 (404 on recovery).
        writer
            .execute("INSERT INTO ticks VALUES (41, 'after-404-drop')", [])
            .unwrap();
        faulty.next_put_fault.store(1, Ordering::SeqCst);
        assert!(rep.sync_once().is_err());

        // Recovery tick sees 404 and retries incremental WAL cleanly.
        let r2 = rep.sync_once().unwrap();
        assert_eq!(r2.mode, "incremental_wal");

        // External Litestream checkpoint rotates WAL salt -> MUST still use wal_reset_delta/noop,
        // NOT a full wal_reset_sync!
        writer
            .execute("INSERT INTO ticks VALUES (42, 'after-ckpt-1')", [])
            .unwrap();
        let (busy, _, _): (i64, i64, i64) = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(busy, 0);
        let r3 = rep.sync_once().unwrap();
        assert_eq!(
            r3.mode, "wal_reset_delta",
            "transient 404 PUT must NOT wipe synced_page_hashes (got {:?})",
            r3
        );
        assert_eq!(rep.full_sync_count(), 1);

        // Case B: transient PUT error AFTER S3 persisted the LTX object (ambiguous landed PUT).
        writer
            .execute("INSERT INTO ticks VALUES (43, 'after-landed-ambig')", [])
            .unwrap();
        faulty.next_put_fault.store(2, Ordering::SeqCst);
        assert!(rep.sync_once().is_err());

        // Next tick resolves pending_ambiguous_put with matching CRC and updates synced_page_hashes!
        let r4 = rep.sync_once().unwrap();
        assert_eq!(r4.mode, "noop");

        // External Litestream checkpoint rotates WAL salt -> MUST STILL use wal_reset_delta/noop!
        writer
            .execute("INSERT INTO ticks VALUES (44, 'after-ckpt-2')", [])
            .unwrap();
        let (busy2, _, _): (i64, i64, i64) = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(busy2, 0);
        let r5 = rep.sync_once().unwrap();
        assert_eq!(
            r5.mode, "wal_reset_delta",
            "landed ambiguous PUT must advance synced_page_hashes instead of wiping them (got {:?})",
            r5
        );
        assert_eq!(rep.full_sync_count(), 1, "zero extra full syncs allowed");

        // Verify pulled SQLite DB matches all committed rows 100%!
        pull_sqlite_file_with_store_opts(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            None,
        )
        .unwrap();
        let vconn = open_local_sqlite(&restored).unwrap();
        let integrity: String = vconn
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(integrity, "ok");
        let cnt: i64 = vconn
            .query_row("SELECT COUNT(*) FROM ticks", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 44);
        let last: String = vconn
            .query_row("SELECT body FROM ticks WHERE id = 44", [], |r| r.get(0))
            .unwrap();
        assert_eq!(last, "after-ckpt-2");

        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn async_compact_never_blocks_wal_shipping_and_reaps_cleanly() {
        use std::sync::Condvar;
        use std::sync::atomic::AtomicUsize;
        use std::time::Duration;

        struct GatedSnapshotStore {
            inner: Arc<MemStore>,
            gate: Arc<(std::sync::Mutex<(bool, bool)>, Condvar)>, // (entered, released)
            snap_puts: AtomicUsize,
        }

        impl BlockingObjectStore for GatedSnapshotStore {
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
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                if key.contains("/snapshots/") {
                    self.snap_puts.fetch_add(1, Ordering::Relaxed);
                    let (lock, cv) = &*self.gate;
                    let mut st = lock.lock().unwrap();
                    st.0 = true;
                    cv.notify_all();
                    while !st.1 {
                        st = cv.wait(st).unwrap();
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
            fn list_prefix(&self, prefix: &str) -> Result<Vec<litebucket_cas::ListedObject>, S3Error> {
                self.inner.list_prefix(prefix)
            }
            fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
                self.inner.metrics_snapshot()
            }
            fn reset_metrics(&self) {
                self.inner.reset_metrics();
            }
            fn supports_parallel_io(&self) -> bool {
                true
            }
        }

        let dir = std::env::temp_dir().join(format!("lb-async-compact-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "async-compact-test";

        let writer = open_local_sqlite(&db_path).unwrap();
        writer
            .execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA wal_autocheckpoint=0;
                 CREATE TABLE events (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
            )
            .unwrap();
        writer
            .execute("INSERT INTO events VALUES (1, 'seed')", [])
            .unwrap();

        let inner = Arc::new(MemStore::default());
        let gate = Arc::new((std::sync::Mutex::new((false, false)), Condvar::new()));
        let gated = Arc::new(GatedSnapshotStore {
            inner: Arc::clone(&inner),
            gate: Arc::clone(&gate),
            snap_puts: AtomicUsize::new(0),
        });

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 3,
            retain_txids: 2,
            retain_duration_secs: 0,
            passive_shadow: true,
            async_compact: true,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&gated) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg,
        );
        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.txid, 1);

        // Two more writes hit `compact_every_txids = 3` and spawn background compaction.
        // Because `async_compact = true`, `sync_once()` MUST return immediately even while
        // the background compaction thread is completely blocked on the snapshot PUT gate!
        writer
            .execute("INSERT INTO events VALUES (2, 'two')", [])
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 2);

        writer
            .execute("INSERT INTO events VALUES (3, 'three')", [])
            .unwrap();
        let r3 = rep.sync_once().unwrap();
        assert_eq!(r3.txid, 3);
        assert!(rep.is_compacting(), "background compaction should be in flight");

        // Wait until background compaction actually blocks inside the snapshot PUT gate.
        {
            let (lock, cv) = &*gate;
            let mut st = lock.lock().unwrap();
            let (st_after, timeout) = cv
                .wait_timeout_while(st, Duration::from_secs(5), |s| !s.0)
                .unwrap();
            st = st_after;
            assert!(!timeout.timed_out(), "background compaction never reached snapshot PUT");
            assert!(st.0 && !st.1);
        }

        // Continue shipping new WAL commits WHILE background compaction is STILL blocked!
        for id in 4..=6 {
            writer
                .execute(
                    "INSERT INTO events VALUES (?1, ?2)",
                    rusqlite::params![id, format!("v-{id}")],
                )
                .unwrap();
            let r = rep.sync_once().unwrap();
            assert_eq!(r.txid, id as u64);
            assert!(rep.is_compacting(), "compaction should still be blocked on gate during tick {id}");
        }

        // Release the gate and confirm the background compaction finishes and is reaped cleanly!
        {
            let (lock, cv) = &*gate;
            let mut st = lock.lock().unwrap();
            st.1 = true;
            cv.notify_all();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut saw_compacted = false;
        while Instant::now() < deadline {
            let r = rep.sync_once().unwrap();
            if r.compacted {
                saw_compacted = true;
                break;
            }
            if rep.compaction_count() >= 1 && !rep.is_compacting() {
                saw_compacted = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(saw_compacted, "expected background compaction to complete and be reaped");
        assert_eq!(rep.compaction_count(), 1);
        assert!(gated.snap_puts.load(Ordering::Relaxed) >= 1);

        // Fresh restore from S3 must pass integrity_check and contain all 6 committed rows!
        pull_sqlite_file_with_store_opts(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            None,
        )
        .unwrap();
        let vconn = open_local_sqlite(&restored).unwrap();
        let ic: String = vconn
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ic, "ok");
        let cnt: i64 = vconn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 6);

        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The database is moved away while a checkpoint is due. SQLite would create an empty one in its
    /// place and delete the WAL, and the checkpoint would report success.
    #[test]
    fn checkpoint_never_creates_a_database_that_was_moved_away() {
        for in_window in [false, true] {
            let dir = std::env::temp_dir().join(format!("lb-ckpt-gone-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let db_path = dir.join("app.sqlite3");
            let writer = open_local_sqlite(&db_path).unwrap();
            writer
                .execute_batch(
                    "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
                     CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a');",
                )
                .unwrap();
            let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
            let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 1000, ..Default::default() };
            let mut rep = WalReplicator::with_config(store, &db_path, "moved-away", None, cfg);
            rep.sync_once().unwrap();
            writer.execute("INSERT INTO t VALUES (2, 'b')", []).unwrap();
            rep.sync_once().unwrap();

            fn move_away(db: &Path) {
                std::fs::rename(db, db.with_extension("moved")).unwrap();
            }
            rep.config.checkpoint_threshold_pages = 1; // due now
            if in_window {
                rep.mutants.in_checkpoint_window = Some(move_away);
            } else {
                move_away(&db_path);
            }
            let wal = std::fs::read(wal_path_for(&db_path)).unwrap();
            let (checkpointed, ..) = rep.maybe_controlled_checkpoint().unwrap();
            assert!(!checkpointed, "in_window={in_window}");
            assert!(!db_path.exists(), "in_window={in_window}: an empty database was created");
            assert_eq!(std::fs::read(wal_path_for(&db_path)).unwrap(), wal, "the WAL must survive");
            drop(rep);
            drop(writer);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// `BlockingObjectStore` wrapper that counts exact bytes downloaded from `snapshots/` vs `ltx/`
    /// via both `get_object` and `get_range`, so compaction-egress tests prove 0 S3 chunk downloads.
    struct CountingCompactionStore {
        inner: Arc<MemStore>,
        parallel_io: bool,
        snapshot_get_bytes: AtomicU64,
        snapshot_get_calls: AtomicU64,
        ltx_get_bytes: AtomicU64,
        ltx_get_calls: AtomicU64,
    }

    impl CountingCompactionStore {
        fn new(inner: Arc<MemStore>, parallel_io: bool) -> Self {
            Self {
                inner,
                parallel_io,
                snapshot_get_bytes: AtomicU64::new(0),
                snapshot_get_calls: AtomicU64::new(0),
                ltx_get_bytes: AtomicU64::new(0),
                ltx_get_calls: AtomicU64::new(0),
            }
        }

        fn reset_counts(&self) {
            self.snapshot_get_bytes.store(0, Ordering::SeqCst);
            self.snapshot_get_calls.store(0, Ordering::SeqCst);
            self.ltx_get_bytes.store(0, Ordering::SeqCst);
            self.ltx_get_calls.store(0, Ordering::SeqCst);
        }

        fn record_read(&self, key: &str, len: usize) {
            if (key.contains("/snapshots/") || key.starts_with("snapshots/"))
                && !key.ends_with(".manifest")
            {
                self.snapshot_get_bytes.fetch_add(len as u64, Ordering::SeqCst);
                self.snapshot_get_calls.fetch_add(1, Ordering::SeqCst);
            } else if key.contains("/ltx/") || key.starts_with("ltx/") {
                self.ltx_get_bytes.fetch_add(len as u64, Ordering::SeqCst);
                self.ltx_get_calls.fetch_add(1, Ordering::SeqCst);
            }
        }

        fn snapshot_get_bytes(&self) -> u64 {
            self.snapshot_get_bytes.load(Ordering::SeqCst)
        }

        fn snapshot_get_calls(&self) -> u64 {
            self.snapshot_get_calls.load(Ordering::SeqCst)
        }

        fn ltx_get_bytes(&self) -> u64 {
            self.ltx_get_bytes.load(Ordering::SeqCst)
        }
    }

    impl BlockingObjectStore for CountingCompactionStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            self.inner.ensure_bucket()
        }
        fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
            let res = self.inner.get_object(key)?;
            self.record_read(key, res.body.len());
            Ok(res)
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<bytes::Bytes, S3Error> {
            let res = self.inner.get_range(key, start, end_inclusive)?;
            // Exclude #227's 1-byte `get_range(key, 0, 0)` backup-health existence probe so the
            // counter measures actual snapshot/LTX payload egress.
            if !(start == 0 && end_inclusive == 0) {
                self.record_read(key, res.len());
            }
            Ok(res)
        }
        fn get_object_if_none_match(
            &self,
            key: &str,
            etag: &str,
        ) -> Result<Option<litebucket_cas::ObjectData>, S3Error> {
            let res = self.inner.get_object_if_none_match(key, etag)?;
            if let Some(ref payload) = res {
                self.record_read(key, payload.body.len());
            }
            Ok(res)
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
            self.inner.reset_metrics();
        }
        fn supports_parallel_io(&self) -> bool {
            self.parallel_io
        }
    }

    fn seed_multi_chunk_wal_db(db_path: &Path, row_count: i64) -> Connection {
        let writer = open_local_sqlite(db_path).unwrap();
        writer
            .execute_batch(
                "PRAGMA page_size=4096;
                 PRAGMA journal_mode=WAL;
                 PRAGMA wal_autocheckpoint=0;
                 CREATE TABLE items (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);",
            )
            .unwrap();
        let tx = writer.unchecked_transaction().unwrap();
        for i in 1..=row_count {
            let body = format!("row-{i:04}-{}", "x".repeat(2048));
            tx.execute("INSERT INTO items VALUES (?1, ?2)", rusqlite::params![i, body])
                .unwrap();
        }
        tx.commit().unwrap();
        writer
    }

    fn assert_restored_items_match(
        store: Arc<dyn BlockingObjectStore>,
        prefix: &str,
        restored: &Path,
        enc: Option<EncryptionKey>,
        live: &Connection,
    ) {
        let _ = std::fs::remove_file(restored);
        pull_sqlite_file_with_store_opts(store, prefix, restored, None, enc).unwrap();
        let vconn = open_local_sqlite(restored).unwrap();
        let ic: String = vconn
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ic, "ok");
        let fetch = |conn: &Connection| -> Vec<(i64, String)> {
            let mut stmt = conn
                .prepare("SELECT id, payload FROM items ORDER BY id")
                .unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        };
        assert_eq!(fetch(&vconn), fetch(live));
    }

    #[test]
    fn zero_egress_local_compaction_avoids_s3_chunk_downloads_and_restores_identically() {
        let dir = std::env::temp_dir().join(format!("lb-local-compact-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "local-compact-plain";

        let writer = seed_multi_chunk_wal_db(&db_path, 120);
        let inner = Arc::new(MemStore::default());
        let counting = Arc::new(CountingCompactionStore::new(Arc::clone(&inner), false));

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 4,
            compact_min_interval_secs: 0,
            compact_max_txids: 0,
            retain_txids: 2,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 16,
            async_compact: false,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg,
        );
        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.txid, 1);
        assert!(r1.commit_pages > 48, "expected multi-chunk DB (>3 chunks), got {} pages", r1.commit_pages);

        counting.reset_counts();
        for step in 1i64..=3 {
            let target_id = step * 35;
            writer
                .execute(
                    "UPDATE items SET payload = ?1 WHERE id = ?2",
                    rusqlite::params![format!("updated-{step}-{}", "y".repeat(2048)), target_id],
                )
                .unwrap();
            let r = rep.sync_once().unwrap();
            assert_eq!(r.txid, (step + 1) as u64);
        }

        assert_eq!(rep.compaction_count(), 1, "should have compacted on txid 4");
        assert_eq!(rep.local_compaction_count(), 1, "compaction should have used LocalSnapshot");
        assert_eq!(
            counting.snapshot_get_bytes(),
            0,
            "zero-egress local compaction must download 0 bytes from snapshots/"
        );
        assert_eq!(
            counting.snapshot_get_calls(),
            0,
            "zero-egress local compaction must make 0 GET calls to snapshots/"
        );
        // 3 uncompacted incremental LTX files fetch only their 4 KB header+index window (3 × 4096 B)
        // plus the 64 B `LtxHeader` CRC verification GET — zero snapshot chunk or page body downloads.
        assert!(
            counting.ltx_get_bytes() <= 16_384,
            "expected only small LTX header/index GETs, got {} bytes",
            counting.ltx_get_bytes()
        );

        assert_restored_items_match(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            &writer,
        );

        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn zero_egress_local_compaction_works_with_aes256_gcm_encryption() {
        let dir = std::env::temp_dir().join(format!("lb-local-compact-enc-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "local-compact-enc";
        let key = EncryptionKey::from_bytes([0x5a; 32]);

        let writer = seed_multi_chunk_wal_db(&db_path, 120);
        let inner = Arc::new(MemStore::default());
        let counting = Arc::new(CountingCompactionStore::new(Arc::clone(&inner), false));

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 3,
            compact_min_interval_secs: 0,
            compact_max_txids: 0,
            retain_txids: 2,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 16,
            async_compact: false,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            Some(key.clone()),
            cfg,
        );
        assert_eq!(rep.sync_once().unwrap().txid, 1);

        counting.reset_counts();
        for step in 1i64..=2 {
            writer
                .execute(
                    "UPDATE items SET payload = ?1 WHERE id = ?2",
                    rusqlite::params![format!("enc-updated-{step}-{}", "z".repeat(2048)), step * 40],
                )
                .unwrap();
            assert_eq!(rep.sync_once().unwrap().txid, (step + 1) as u64);
        }

        assert_eq!(rep.compaction_count(), 1);
        assert_eq!(rep.local_compaction_count(), 1);
        assert!(
            counting.snapshot_get_bytes() <= (4096 + crate::crypto::AES_GCM_OVERHEAD) as u64,
            "encrypted local compaction must download at most 1 page (4124 B) for key-continuity verification, got {}",
            counting.snapshot_get_bytes()
        );

        assert_restored_items_match(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            Some(key),
            &writer,
        );

        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn local_compaction_with_concurrent_newer_txid_reads_unchanged_from_disk_and_newer_from_s3() {
        let dir = std::env::temp_dir().join(format!("lb-local-compact-newer-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "local-compact-newer";

        let writer = seed_multi_chunk_wal_db(&db_path, 120);
        let inner = Arc::new(MemStore::default());
        let counting = Arc::new(CountingCompactionStore::new(Arc::clone(&inner), false));

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 100,
            retain_txids: 2,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 16,
            async_compact: false,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg,
        );
        assert_eq!(rep.sync_once().unwrap().txid, 1);

        // txid = 2: update row 10, then build a verified LocalCompactionSource at txid = 2.
        writer
            .execute(
                "UPDATE items SET payload = ?1 WHERE id = 10",
                rusqlite::params![format!("at-tx2-{}", "a".repeat(2048))],
            )
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 2);
        let local_at_t2 = rep
            .build_local_compaction_source()
            .expect("must build verified LocalCompactionSource at txid=2");
        assert_eq!(local_at_t2.expected_txid, 2);

        // txid = 3: concurrent write arrives AFTER local_at_t2 was captured, touching row 10 and
        // adding row 121. Compaction opens S3 at txid=3 while holding local_at_t2.
        writer
            .execute(
                "UPDATE items SET payload = ?1 WHERE id = 10",
                rusqlite::params![format!("at-tx3-{}", "b".repeat(2048))],
            )
            .unwrap();
        writer
            .execute(
                "INSERT INTO items VALUES (121, ?1)",
                rusqlite::params![format!("new-tx3-{}", "c".repeat(2048))],
            )
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 3);

        counting.reset_counts();
        let mut opts = S3VfsOptions::new(prefix);
        opts.snapshot_chunk_pages = 16;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 0;
        let (report, used_local) = S3SqliteDb::compact_prefix_with_local_source(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            opts,
            Some(local_at_t2),
        )
        .unwrap();
        assert!(used_local, "compaction at txid=3 must still use local_at_t2 for clean pages");
        assert_eq!(report.manifest.snapshot_txid, 3);
        assert_eq!(
            counting.snapshot_get_bytes(),
            0,
            "unchanged pages must come from local_at_t2 with 0 bytes downloaded from snapshots/"
        );

        assert_restored_items_match(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            &writer,
        );

        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn local_compaction_fails_closed_to_s3_on_crc_mismatch() {
        let dir = std::env::temp_dir().join(format!("lb-local-compact-crc-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "local-compact-crc";

        let writer = seed_multi_chunk_wal_db(&db_path, 120);
        let inner = Arc::new(MemStore::default());
        let counting = Arc::new(CountingCompactionStore::new(Arc::clone(&inner), false));

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 100,
            retain_txids: 2,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 16,
            async_compact: false,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg,
        );
        assert_eq!(rep.sync_once().unwrap().txid, 1);

        writer
            .execute(
                "UPDATE items SET payload = ?1 WHERE id = 20",
                rusqlite::params![format!("crc-test-{}", "d".repeat(2048))],
            )
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 2);

        let mut bad_local = rep
            .build_local_compaction_source()
            .expect("must build valid local source before tampering");
        bad_local.expected_ltx_crc ^= 1;

        counting.reset_counts();
        let mut opts = S3VfsOptions::new(prefix);
        opts.snapshot_chunk_pages = 16;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 0;
        let (report, used_local) = S3SqliteDb::compact_prefix_with_local_source(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            opts,
            Some(bad_local),
        )
        .unwrap();
        assert!(!used_local, "CRC mismatch must fail closed to S3 compaction");
        assert_eq!(report.manifest.snapshot_txid, 2);
        assert!(
            counting.snapshot_get_bytes() > 0,
            "S3 fallback must download dirty snapshot chunk from snapshots/"
        );

        assert_restored_items_match(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            &writer,
        );

        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn local_compaction_detects_local_bitflip_and_preserves_good_s3_page() {
        use std::io::{Read, Seek, SeekFrom, Write};

        let dir = std::env::temp_dir().join(format!("lb-local-compact-bitflip-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "local-compact-bitflip";

        let writer = seed_multi_chunk_wal_db(&db_path, 120);
        // Checkpoint all seeded rows into the main file so untouched rows live directly on disk.
        let _: (i64, i64, i64) = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        let inner = Arc::new(MemStore::default());
        let counting = Arc::new(CountingCompactionStore::new(Arc::clone(&inner), false));

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 100,
            retain_txids: 2,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 16,
            async_compact: false,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg,
        );
        assert_eq!(rep.sync_once().unwrap().txid, 1);

        // Touch row 1 (in chunk 0) so chunk 0 becomes dirty, while other pages in chunk 0 remain
        // untouched in the main SQLite file.
        let expected_row1 = format!("clean-update-{}", "u".repeat(2048));
        writer
            .execute("UPDATE items SET payload = ?1 WHERE id = 1", rusqlite::params![&expected_row1])
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 2);

        // Capture expected clean rows before corrupting the local disk file.
        let expected_rows: Vec<(i64, String)> = {
            let mut stmt = writer
                .prepare("SELECT id, payload FROM items ORDER BY id")
                .unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        };

        let local = rep
            .build_local_compaction_source()
            .expect("must build verified local compaction source");

        // Simulate silent local SSD bit-rot on an untouched page inside dirty chunk 0 (page 15,
        // byte offset 14 * 4096 + 512 — far from row 1's leftmost B-tree leaf). Must NOT be
        // promoted into the compacted S3 snapshot!
        {
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&db_path)
                .unwrap();
            let offset = 14 * 4096 + 512;
            f.seek(SeekFrom::Start(offset)).unwrap();
            let mut b = [0u8; 1];
            f.read_exact(&mut b).unwrap();
            b[0] ^= 0xff;
            f.seek(SeekFrom::Start(offset)).unwrap();
            f.write_all(&b).unwrap();
            f.sync_all().unwrap();
        }

        counting.reset_counts();
        let mut opts = S3VfsOptions::new(prefix);
        opts.snapshot_chunk_pages = 16;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 0;
        let (report, used_local) = S3SqliteDb::compact_prefix_with_local_source(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            opts,
            Some(local),
        )
        .unwrap();
        assert!(used_local, "uncorrupted pages in chunk 0 should still use local disk");
        assert_eq!(report.manifest.snapshot_txid, 2);
        assert!(
            counting.snapshot_get_bytes() > 0 && counting.snapshot_get_bytes() <= 8192,
            "only the single corrupted page should fall back to S3, got {} bytes",
            counting.snapshot_get_bytes()
        );

        // Restored backup from S3 must be 100% intact and contain the UNDAMAGED rows!
        pull_sqlite_file_with_store_opts(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            None,
        )
        .unwrap();
        let vconn = open_local_sqlite(&restored).unwrap();
        let ic: String = vconn
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ic, "ok");
        let restored_rows: Vec<(i64, String)> = {
            let mut stmt = vconn
                .prepare("SELECT id, payload FROM items ORDER BY id")
                .unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        };
        assert_eq!(restored_rows, expected_rows);

        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn async_passive_shadow_compaction_never_blocks_wal_checkpoint_during_s3_upload() {
        use std::sync::Condvar;
        use std::time::Duration;

        struct GatedCountingStore {
            inner: Arc<MemStore>,
            gate: Arc<(std::sync::Mutex<(bool, bool)>, Condvar)>,
            snapshot_get_bytes: AtomicU64,
        }

        impl BlockingObjectStore for GatedCountingStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<litebucket_cas::ObjectData, S3Error> {
                let res = self.inner.get_object(key)?;
                if key.contains("/snapshots/") && !key.ends_with(".manifest") {
                    self.snapshot_get_bytes
                        .fetch_add(res.body.len() as u64, Ordering::SeqCst);
                }
                Ok(res)
            }
            fn get_range(
                &self,
                key: &str,
                start: u64,
                end_inclusive: u64,
            ) -> Result<bytes::Bytes, S3Error> {
                let res = self.inner.get_range(key, start, end_inclusive)?;
                // Exclude #227's 1-byte `get_range(key, 0, 0)` backup-health existence probe.
                if key.contains("/snapshots/")
                    && !key.ends_with(".manifest")
                    && !(start == 0 && end_inclusive == 0)
                {
                    self.snapshot_get_bytes
                        .fetch_add(res.len() as u64, Ordering::SeqCst);
                }
                Ok(res)
            }
            fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                if key.contains("/snapshots/c") {
                    let (lock, cv) = &*self.gate;
                    let mut st = lock.lock().unwrap();
                    if !st.1 {
                        st.0 = true;
                        cv.notify_all();
                        while !st.1 {
                            st = cv.wait(st).unwrap();
                        }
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
            fn list_prefix(&self, prefix: &str) -> Result<Vec<litebucket_cas::ListedObject>, S3Error> {
                self.inner.list_prefix(prefix)
            }
            fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
                self.inner.metrics_snapshot()
            }
            fn reset_metrics(&self) {
                self.inner.reset_metrics();
            }
            fn supports_parallel_io(&self) -> bool {
                true
            }
        }

        let dir = std::env::temp_dir().join(format!("lb-shadow-no-pin-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "shadow-no-pin";

        let writer = seed_multi_chunk_wal_db(&db_path, 120);
        let inner = Arc::new(MemStore::default());
        let gate = Arc::new((std::sync::Mutex::new((false, true)), Condvar::new()));
        let store = Arc::new(GatedCountingStore {
            inner: Arc::clone(&inner),
            gate: Arc::clone(&gate),
            snapshot_get_bytes: AtomicU64::new(0),
        });

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 3,
            compact_min_interval_secs: 0,
            compact_max_txids: 0,
            retain_txids: 2,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 16,
            passive_shadow: true,
            async_compact: true,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg,
        );
        assert_eq!(rep.sync_once().unwrap().txid, 1);

        // Arm the gate so the compaction thread blocks right inside the S3 chunk upload.
        {
            let (lock, _) = &*gate;
            let mut st = lock.lock().unwrap();
            st.0 = false;
            st.1 = false;
        }
        store.snapshot_get_bytes.store(0, Ordering::SeqCst);

        for step in 1i64..=2 {
            writer
                .execute(
                    "UPDATE items SET payload = ?1 WHERE id = ?2",
                    rusqlite::params![format!("shadow-{step}-{}", "s".repeat(2048)), step * 30],
                )
                .unwrap();
            assert_eq!(rep.sync_once().unwrap().txid, (step + 1) as u64);
        }

        // Wait until the background compaction thread is blocked inside the S3 chunk PUT.
        {
            let (lock, cv) = &*gate;
            let st = lock.lock().unwrap();
            let (st_after, timeout) = cv
                .wait_timeout_while(st, Duration::from_secs(5), |s| !s.0)
                .unwrap();
            assert!(!timeout.timed_out(), "compaction never reached S3 snapshot PUT");
            assert!(st_after.0 && !st_after.1);
        }

        // While the S3 chunk upload is blocked, an external TRUNCATE checkpoint (e.g. Litestream)
        // MUST succeed with busy == 0 because `LocalSnapshot::finish()` already released its read-mark!
        let (busy, _log, _ckpt): (i64, i64, i64) = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(
            busy, 0,
            "passive-shadow async compaction must NOT hold a WAL read-mark during S3 network uploads"
        );

        // Release the gate and confirm compaction finishes with 0 S3 snapshot GET bytes.
        {
            let (lock, cv) = &*gate;
            let mut st = lock.lock().unwrap();
            st.1 = true;
            cv.notify_all();
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            let r = rep.sync_once().unwrap();
            if r.compacted || (rep.compaction_count() >= 1 && !rep.is_compacting()) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(rep.compaction_count(), 1);
        assert_eq!(rep.local_compaction_count(), 1);
        assert_eq!(store.snapshot_get_bytes.load(Ordering::SeqCst), 0);

        assert_restored_items_match(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            &writer,
        );

        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn restart_preserves_remote_compaction_backlog_and_idle_tick_triggers_compaction() {
        let dir = std::env::temp_dir().join(format!("lb-restart-compact-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let writer = seed_multi_chunk_wal_db(&db_path, 60);
        let inner = Arc::new(MemStore::default());
        let prefix = "restart-compact-test";

        // First replicator uploads chunked manifest at txid=1 and 3 incremental txids (2..=4)
        // without compacting (min interval = 3600s, burst cap = 100).
        {
            let cfg = WalReplicatorConfig {
                checkpoint_threshold_pages: 0,
                compact_every_txids: 3,
                compact_min_interval_secs: 3_600,
                compact_max_txids: 100,
                retain_txids: 2,
                retain_duration_secs: 0,
                snapshot_chunk_pages: 16,
                async_compact: false,
                ..WalReplicatorConfig::default()
            };
            let mut rep1 = WalReplicator::with_config(
                Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
                &db_path,
                prefix,
                None,
                cfg,
            );
            assert_eq!(rep1.sync_once().unwrap().txid, 1);
            for step in 2i64..=4 {
                writer
                    .execute(
                        "UPDATE items SET payload = ?1 WHERE id = ?2",
                        rusqlite::params![format!("r1-{step}-{}", "k".repeat(2048)), step],
                    )
                    .unwrap();
                assert_eq!(rep1.sync_once().unwrap().txid, step as u64);
            }
            assert_eq!(rep1.compaction_count(), 0);
        }

        // Backdate `manifest.json` updated_at_ms by 2 hours so the restarted replicator sees an
        // expired cooldown alongside the 3 uncompacted remote txids (4 - 1 = 3 >= compact_every=3).
        {
            let mkey = format!("{prefix}/manifest.json");
            let obj = inner.get_object(&mkey).unwrap();
            let mut m: SnapshotManifest = serde_json::from_slice(&obj.body).unwrap();
            m.updated_at_ms -= 7_200_000;
            inner
                .put_object(&mkey, serde_json::to_vec(&m).unwrap())
                .unwrap();
        }

        // Second replicator (fresh restart) does an IDLE sync tick (zero new writes!).
        // It must seed `txids_since_compact = 3` and elapsed cooldown from remote `manifest.json`
        // and compact immediately on the idle tick!
        let cfg2 = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 3,
            compact_min_interval_secs: 3_600,
            compact_max_txids: 100,
            retain_txids: 2,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 16,
            async_compact: false,
            ..WalReplicatorConfig::default()
        };
        let mut rep2 = WalReplicator::with_config(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg2,
        );
        let idle = rep2.sync_once().unwrap();
        assert_eq!(idle.mode, "noop");
        assert!(
            idle.compacted,
            "idle sync tick after restart must trigger overdue compaction seeded from remote manifest"
        );
        assert_eq!(rep2.compaction_count(), 1);

        drop(rep2);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn time_gated_and_burst_capped_compaction_schedule() {
        let prod = WalReplicatorConfig::production();
        assert_eq!(prod.compact_every_txids, 64);
        assert_eq!(prod.compact_min_interval_secs, 0);
        assert_eq!(prod.compact_max_txids, 0);

        let shadow = WalReplicatorConfig::passive_shadow_production();
        assert_eq!(shadow.compact_every_txids, 64);
        assert_eq!(shadow.compact_min_interval_secs, 0);
        assert_eq!(shadow.compact_max_txids, 0);

        let dir = std::env::temp_dir().join(format!("lb-time-compact-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let writer = seed_multi_chunk_wal_db(&db_path, 20);
        let inner = Arc::new(MemStore::default());

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 3,
            compact_min_interval_secs: 3_600,
            compact_max_txids: 6,
            retain_txids: 2,
            retain_duration_secs: 0,
            async_compact: false,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            &db_path,
            "time-gate-test",
            None,
            cfg,
        );

        // Initial full sync counts as txids_since_compact = 1.
        assert_eq!(rep.sync_once().unwrap().txid, 1);
        assert_eq!(rep.compaction_count(), 0);

        // 4 more writes reach txids_since_compact = 5 (> compact_every_txids=3, < compact_max_txids=6).
        // Must stay suppressed because compact_min_interval_secs=3600 has not elapsed.
        for step in 2..=5 {
            writer
                .execute(
                    "UPDATE items SET payload = ?1 WHERE id = 1",
                    rusqlite::params![format!("step-{step}")],
                )
                .unwrap();
            assert_eq!(rep.sync_once().unwrap().txid, step as u64);
            assert_eq!(
                rep.compaction_count(),
                0,
                "must hold off compaction at txid {step} while under min interval & burst cap"
            );
        }

        // 6th txid hits compact_max_txids = 6 -> burst cap overrides min interval!
        writer
            .execute("UPDATE items SET payload = 'step-6' WHERE id = 1", [])
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 6);
        assert_eq!(
            rep.compaction_count(),
            1,
            "burst cap compact_max_txids=6 must trigger compaction"
        );

        // Once min interval elapses, hitting compact_every_txids=3 triggers compaction immediately.
        rep.last_compact_at = Some(Instant::now() - std::time::Duration::from_secs(3_601));
        for step in 7..=9 {
            writer
                .execute(
                    "UPDATE items SET payload = ?1 WHERE id = 2",
                    rusqlite::params![format!("step-{step}")],
                )
                .unwrap();
            assert_eq!(rep.sync_once().unwrap().txid, step as u64);
        }
        assert_eq!(
            rep.compaction_count(),
            2,
            "elapsed min interval + compact_every_txids=3 must trigger 2nd compaction"
        );

        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn async_background_compaction_uses_local_source_with_zero_snapshot_egress() {
        let dir = std::env::temp_dir().join(format!("lb-async-local-compact-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "async-local-compact";

        let writer = seed_multi_chunk_wal_db(&db_path, 120);
        let inner = Arc::new(MemStore::default());
        let counting = Arc::new(CountingCompactionStore::new(Arc::clone(&inner), true));

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 3,
            compact_min_interval_secs: 0,
            compact_max_txids: 0,
            retain_txids: 2,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 16,
            passive_shadow: true,
            async_compact: true,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg,
        );
        assert_eq!(rep.sync_once().unwrap().txid, 1);

        counting.reset_counts();
        for step in 1i64..=2 {
            writer
                .execute(
                    "UPDATE items SET payload = ?1 WHERE id = ?2",
                    rusqlite::params![format!("async-{step}-{}", "w".repeat(2048)), step * 30],
                )
                .unwrap();
            assert_eq!(rep.sync_once().unwrap().txid, (step + 1) as u64);
        }

        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        while Instant::now() < deadline {
            let r = rep.sync_once().unwrap();
            if r.compacted || (rep.compaction_count() >= 1 && !rep.is_compacting()) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }

        assert_eq!(rep.compaction_count(), 1);
        assert_eq!(
            rep.local_compaction_count(),
            1,
            "async background compaction must use LocalSnapshot"
        );
        assert_eq!(
            counting.snapshot_get_bytes(),
            0,
            "async local compaction must download 0 bytes from snapshots/"
        );

        assert_restored_items_match(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            &writer,
        );

        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn local_compaction_rejects_symlink_retarget_to_cloned_file() {
        let dir = std::env::temp_dir().join(format!(
            "lb-local-compact-sym-retarget-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let file_a = dir.join("file_a.sqlite3");
        let file_b = dir.join("file_b.sqlite3");
        let link = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "local-compact-sym-retarget";

        let writer_a = seed_multi_chunk_wal_db(&file_a, 120);
        let _: (i64, i64, i64) = writer_a
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        std::os::unix::fs::symlink(&file_a, &link).unwrap();

        let inner = Arc::new(MemStore::default());
        let counting = Arc::new(CountingCompactionStore::new(Arc::clone(&inner), false));

        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 100,
            retain_txids: 2,
            retain_duration_secs: 0,
            snapshot_chunk_pages: 16,
            async_compact: false,
            ..WalReplicatorConfig::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            &link,
            prefix,
            None,
            cfg,
        );
        assert_eq!(rep.sync_once().unwrap().txid, 1);

        writer_a
            .execute(
                "UPDATE items SET payload = ?1 WHERE id = 5",
                rusqlite::params![format!("sym-a-v2-{}", "q".repeat(2048))],
            )
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 2);

        // Build local compaction source while symlink still points to `file_a`.
        let local_src = rep
            .build_local_compaction_source()
            .expect("must build LocalCompactionSource for file_a");
        assert!(local_src.expected_file_id.is_some());

        // Clone `file_a` byte-for-byte into `file_b` (different inode, identical pages so even
        // content hashes would match!) and retarget the symlink `link -> file_b`.
        let _: (i64, i64, i64) = writer_a
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        std::fs::copy(&file_a, &file_b).unwrap();
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(&file_b, &link).unwrap();

        counting.reset_counts();
        let mut opts = S3VfsOptions::new(prefix);
        opts.snapshot_chunk_pages = 16;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 0;
        let (report, used_local) = S3SqliteDb::compact_prefix_with_local_source(
            Arc::clone(&counting) as Arc<dyn BlockingObjectStore>,
            opts,
            Some(local_src),
        )
        .unwrap();
        assert!(
            !used_local,
            "retargeted symlink must NEVER supply local compaction pages from another file (even an identical clone)"
        );
        assert_eq!(report.manifest.snapshot_txid, 2);
        assert!(
            counting.snapshot_get_bytes() > 0,
            "compaction must fall back to S3 when symlink inode changed"
        );

        assert_restored_items_match(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            &writer_a,
        );

        drop(rep);
        drop(writer_a);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// P2-1 regression: if a concurrent compactor advances `manifest.json` to `M` where
    /// `expected_txid < M < txid` and GCs older LTX files in the window between initial index load
    /// and chunk upload, `#166`'s 404 reindex moves `base_snapshot_txid` to `M`. On retry, the
    /// local source from `expected_txid` MUST be dropped so a byte-identical local revert of a
    /// page changed in `(expected_txid, M]` can NEVER overwrite `M`'s authoritative page!
    #[test]
    fn local_source_is_dropped_after_404_reindex_past_expected_txid() {
        use std::sync::atomic::AtomicBool;

        struct ReindexRaceStore {
            inner: Arc<MemStore>,
            trigger_key: String,
            fired: AtomicBool,
            saw_404: AtomicBool,
            on_trigger: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
        }

        impl BlockingObjectStore for ReindexRaceStore {
            fn ensure_bucket(&self) -> Result<(), S3Error> {
                self.inner.ensure_bucket()
            }
            fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
                self.inner.get_object(key)
            }
            fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
                // Fire once when `compact_and_gc_detached` verifies `expected_txid`'s 64-byte LTX
                // header (after `load_initial_index` finished with `base_snapshot_txid == 0`,
                // right before `build_chunked_manifest_and_upload` reads the GC'd `ltx/0001`).
                if key == self.trigger_key
                    && start == 0
                    && end == (LTX_HEADER_SIZE - 1) as u64
                    && !self.fired.swap(true, Ordering::AcqRel)
                {
                    let res = self.inner.get_range(key, start, end);
                    if let Some(cb) = self.on_trigger.lock().take() {
                        cb();
                    }
                    return res;
                }
                let res = self.inner.get_range(key, start, end);
                if matches!(res, Err(S3Error::NotFound(_))) {
                    self.saw_404.store(true, Ordering::Release);
                }
                res
            }
            fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                self.inner.put_object(key, body)
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
                self.inner.put_if_none_match(key, body)
            }
            fn put_if_match(
                &self,
                key: &str,
                body: Vec<u8>,
                etag: &str,
            ) -> Result<String, S3Error> {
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

        let dir = std::env::temp_dir().join(format!("lb-p2-1-race-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("app.sqlite3");
        let restored = dir.join("restored.sqlite3");
        let prefix = "race/p2-1";

        let writer = open_local_sqlite(&db_path).unwrap();
        writer
            .execute_batch(
                "PRAGMA page_size = 4096;
                 PRAGMA journal_mode = WAL;
                 PRAGMA wal_autocheckpoint = 0;
                 CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT);
                 CREATE TABLE untouched (id INTEGER PRIMARY KEY, val TEXT);",
            )
            .unwrap();
        // Spread rows across distinct pages in chunk 0 (chunk_pages=64). `untouched` is written
        // only in txid=1 so its B-tree page lives exclusively in `ltx/0001`.
        let x_val = format!("X-{}", "x".repeat(3000));
        let y_val = format!("Y-{}", "y".repeat(3000));
        let init_other = format!("O-{}", "o".repeat(3000));
        writer
            .execute("INSERT INTO items VALUES (1, ?1)", [&x_val])
            .unwrap();
        writer
            .execute("INSERT INTO items VALUES (2, ?1)", [&init_other])
            .unwrap();
        writer
            .execute("INSERT INTO untouched VALUES (1, ?1)", [&init_other])
            .unwrap();

        let inner = Arc::new(MemStore::default());
        let cfg = WalReplicatorConfig {
            checkpoint_threshold_pages: 0,
            compact_every_txids: 64,
            async_compact: false,
            snapshot_chunk_pages: 64,
            retain_txids: 1,
            retain_duration_secs: 0,
            ..Default::default()
        };
        let mut rep = WalReplicator::with_config(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            &db_path,
            prefix,
            None,
            cfg,
        );

        // txid=1: bootstrap (row 1 = X, row 2 = init, row 3 = init).
        assert_eq!(rep.sync_once().unwrap().txid, 1);

        // txid=2: touch row 2 only; row 1 stays X. Capture local_source at expected_txid=2.
        writer
            .execute("UPDATE items SET val = 'other-v2' WHERE id = 2", [])
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 2);
        let local_src = rep
            .build_local_compaction_source()
            .expect("must capture LocalCompactionSource at txid=2");
        assert_eq!(local_src.expected_txid, 2);

        // txid=3: change row 1 from X -> Y.
        writer
            .execute("UPDATE items SET val = ?1 WHERE id = 1", [&y_val])
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 3);

        // Build peer VFS handle at txid=3 BEFORE txid=4 arrives so peer creates base-3 first.
        let mut peer_opts3 = S3VfsOptions::new(prefix);
        peer_opts3.snapshot_chunk_pages = 64;
        peer_opts3.retain_txids = 1;
        peer_opts3.retain_duration_secs = 0;
        let peer_at_m3 = S3SqliteDb::open_with_store(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            peer_opts3,
        )
        .unwrap();

        // txid=4: touch row 2 again (row 1 stays Y). Open peer handle at txid=4 BEFORE txid=5.
        writer
            .execute("UPDATE items SET val = 'other-v4' WHERE id = 2", [])
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 4);
        let mut peer_opts4 = S3VfsOptions::new(prefix);
        peer_opts4.snapshot_chunk_pages = 64;
        peer_opts4.retain_txids = 1;
        peer_opts4.retain_duration_secs = 0;
        let peer_at_m4 = S3SqliteDb::open_with_store(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            peer_opts4,
        )
        .unwrap();

        // txid=5: touch row 2 again (row 1 stays Y at txid=5!).
        writer
            .execute("UPDATE items SET val = 'other-v5' WHERE id = 2", [])
            .unwrap();
        assert_eq!(rep.sync_once().unwrap().txid, 5);

        // Now revert local disk row 1 back to EXACT bytes X AND mutate `untouched` locally (so its
        // page mismatches local disk, forcing pass 1 to fetch it from GC'd `ltx/0001` -> 404!).
        writer
            .execute("UPDATE items SET val = ?1 WHERE id = 1", [&x_val])
            .unwrap();
        writer
            .execute(
                "UPDATE untouched SET val = ?1 WHERE id = 1",
                [format!("LOCAL-MISS-{}", "m".repeat(3000))],
            )
            .unwrap();

        // When our compactor at txid=5 verifies `expected_txid=2`, fire peer compactions at M=3
        // (creates base-3) then M=4 (retain_txids=1 -> cutoff=3, floor=base-3 -> GCs `ltx/0001`!),
        // forcing a 404 on `untouched`'s page so `#166`'s `reindex_for_compaction(5)` runs with
        // `expected_txid (2) < M (4) < txid (5)`.
        let inner_check = Arc::clone(&inner);
        let ltx1_key = format!("{prefix}/ltx/0000000000000001.ltx");
        let race_store = Arc::new(ReindexRaceStore {
            inner: Arc::clone(&inner),
            trigger_key: format!("{prefix}/ltx/0000000000000002.ltx"),
            fired: AtomicBool::new(false),
            saw_404: AtomicBool::new(false),
            on_trigger: parking_lot::Mutex::new(Some(Box::new(move || {
                assert_eq!(peer_at_m3.compact_and_gc().unwrap().manifest.snapshot_txid, 3);
                assert_eq!(peer_at_m4.compact_and_gc().unwrap().manifest.snapshot_txid, 4);
                assert!(
                    !inner_check.objs.read().contains_key(&ltx1_key),
                    "peer compaction at M=4 (after base-3) must have deleted ltx/0001"
                );
            }))),
        });

        let mut opts = S3VfsOptions::new(prefix);
        opts.snapshot_chunk_pages = 64;
        opts.retain_txids = 2;
        opts.retain_duration_secs = 0;
        let (report, used_local) = S3SqliteDb::compact_prefix_with_local_source(
            Arc::clone(&race_store) as Arc<dyn BlockingObjectStore>,
            opts,
            Some(local_src),
        )
        .unwrap();
        assert!(race_store.fired.load(Ordering::Acquire), "race hook must have fired");
        assert!(
            race_store.saw_404.load(Ordering::Acquire),
            "pass 1 must have hit 404 on GC'd ltx/0001 so #166 reindex actually ran"
        );
        assert_eq!(report.manifest.snapshot_txid, 5);
        assert!(
            !used_local,
            "after 404 reindex moves base_snapshot_txid to M=4 > expected_txid=2, local source MUST be dropped"
        );

        // Verify txid=5 restored from S3 has authoritative row 1 = Y (NEVER reverted to X!).
        restore_sqlite_file(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &restored,
            None,
            false,
        )
        .unwrap();
        let rc = open_local_sqlite(&restored).unwrap();
        let got_row1: String = rc
            .query_row("SELECT val FROM items WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        let got_row2: String = rc
            .query_row("SELECT val FROM items WHERE id = 2", [], |r| r.get(0))
            .unwrap();
        assert_eq!(got_row1, y_val, "row 1 at txid=5 must remain Y, never overwritten with local X");
        assert_eq!(got_row2, "other-v5");

        drop(rc);
        drop(rep);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
