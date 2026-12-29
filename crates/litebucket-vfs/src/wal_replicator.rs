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

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, TryRecvError, channel};
use std::time::{Duration, Instant};

use aes_gcm::aead::OsRng;
use aes_gcm::aead::rand_core::RngCore;
use chrono::Utc;
use litebucket_cas::fork::PerProcess;
use litebucket_cas::threads::beside;
use litebucket_cas::{BlockingObjectStore, S3Config, S3Error};
use serde::{Deserialize, Serialize};

use crate::crypto::{EncryptionKey, sanitize_tenant_id};
use crate::local_snapshot::{
    Contents, LocalSnapshot, UNREADABLE, change_counter_of, committed_wal_frames, contents_of, page_size_of, read_change_counter, read_db_header,
    read_up_to, read_wal_up_to, somebody_has_it_open,
};
use crate::ltx::{
    BOOT_PACK_MAX_PAGES, LTX_FLAG_INCREMENTAL, LTX_FLAG_SNAPSHOT, LTX_HEADER_SIZE, LtxHeader,
    decode_ltx_pages_with_key, encode_chunk_commit_ltx, encode_ltx_entries_with_key, page_checksum,
};
use crate::ops::{RemoteHead, discover_remote_head_with_store, in_quotes, list_own_files_after, nobody_can_read};
use crate::own_commit::{Found, OwnCommit};
use crate::page_index::{DEFAULT_SNAPSHOT_CHUNK_PAGES, SnapshotChunk};
use crate::side_files::{SideFiles, exchanged_line, has_another_shm};
use crate::sync::Mutex;
use crate::vfs::{
    DEFAULT_HOTLIST_MAX_PAGES, GrowingBucket, S3SqliteDb, S3VfsOptions, SnapshotManifest, VfsError,
    build_and_upload_boot_pack, encode_hot_page_ranges, hotlist_enabled_from_env,
    is_sqlite_btree_structural_page, open_existing_local_sqlite, open_local_sqlite_ro, open_own_sqlite,
    is_truthy_flag, parse_txid_from_key_pub, push_sqlite_file_with_store_opts, restore_sqlite_file, say_on_stderr,
    key_is_empty, say_that_it_is_in_clear_text,
};

/// How much of an older commit a start fetches at first.
const BEGINNING: u64 = 256 * 1024;

const WAL_MAGIC_LE: u32 = 0x377f_0682;
const WAL_MAGIC_BE: u32 = 0x377f_0683;
pub(crate) const WAL_HEADER_SIZE: usize = 32;
pub(crate) const WAL_FRAME_HEADER_SIZE: usize = 24;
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
    /// Older releases went on with SQLite's page numbers after a restore, also where the bucket counts in other pages.
    #[serde(default)]
    counts_our_pages: bool,
    /// Which file this is about, see [`which_file`]. Up to v0.8.1, a position didn't say that. Then it counts as the same one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    file: Option<(u64, u64)>,
    /// The same for its `-wal`, if there was one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wal_file: Option<(u64, u64)>,
    /// The database with its folder. In a `position_dir`, two files that differ only in capitals or in their ending have the same position.
    #[serde(default)]
    whose: Option<String>,
}

/// Time and length of a database's own file, and the mark of its `-wal`.
type Moment = (Option<(u64, u64)>, Option<(u32, u32)>);

/// Its number on the disk, and when it was created: a new file often gets the number of one that was just deleted.
fn which_file(path: &Path) -> Option<(u64, u64)> {
    #[cfg(test)]
    if let Some((every, looks)) = tests::UNSTEADY.get() {
        tests::UNSTEADY.set(Some((every, looks + 1)));
        return path.exists().then_some((looks / every, 0));
    }
    let m = std::fs::metadata(path).ok()?;
    let created = m.created().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok());
    #[cfg(unix)]
    let number = std::os::unix::fs::MetadataExt::ino(&m);
    #[cfg(not(unix))]
    let number = 0;
    Some((number, created.map_or(0, |t| t.as_nanos() as u64)))
}

/// Somebody stands there with a stopped app. If the new file is a backup, the old `-wal` would damage it, also without us. If it's only a copy of the same database, the newest rows can
/// be in there. So never tell anybody to delete it. `fetches`: an app already uses both together, and with this command, the old database can be fetched. If it isn't sure that it's another
/// database, the way that costs no rows comes first.
fn old_wal_line(db_path: &Path, fetches: Option<&str>, is_sure: bool) -> String {
    let quoted = |suffix: &str| in_quotes(&beside_real_file(db_path, suffix).display().to_string());
    let db = quoted("");
    let moves = format!("mv {} {}; mv {} {}", quoted("-wal"), quoted("-wal.old"), quoted("-shm"), quoted("-shm.old"));
    if let Some(fetches) = fetches {
        return format!(
            "NOTHING IS UPLOADED of {db}: another file has taken its place, and an app uses it together with the old one's -wal. That way, SQLite mixes both databases. Stop the app, and let \
             PRAGMA integrity_check look at the file: often it finds the damage, but not always. If you know that everything is right, restart the replicator. The backup still has the old \
             database, and this fetches it: {fetches}"
        );
    }
    if !is_sure {
        return format!(
            "NOTHING IS UPLOADED of {db}: it was changed without SQLite, and nobody has it open. If only its time was changed, for example by touch or a backup tool, just start the app, and the \
             backup goes on. The newest rows can be only in the -wal beside it, so don't move that away. Only if somebody has copied another database into it: move the two old files away \
             before you start the app: {moves}"
        );
    }
    format!(
        "NOTHING IS UPLOADED of {db}: another file has taken its place, but the -wal beside it is still the old one's. DON'T START THE APP YET, or SQLite writes the old pages into it. Move \
         the two old files away first: {moves}. (Only if the new file is a copy of the very same database: start the app, then restart the replicator.)"
    )
}

/// The mark of everything that `replicate` uploads for this file, see [`LtxHeader::is_the_same_upload`]. It's the same after a restart, and another
/// one on another server, although the app there can make the same change. Only a disk that was cloned has the same files.
///
/// `None`: the disk doesn't say when the file was created. Its number alone can be the same on two servers.
fn mark_of(file: Option<(u64, u64)>, prefix: &str) -> Option<u32> {
    let (number, created) = file.filter(|(_, created)| *created != 0)?;
    let all = [&number.to_be_bytes()[..], &created.to_be_bytes(), prefix.trim_matches('/').as_bytes()].concat();
    let sum = crate::ltx::checksum(&all);
    Some(((sum >> 32) as u32 ^ sum as u32).max(1))
}

/// It stays the same if the folders above it are mounted elsewhere.
fn file_and_folder(path: &Path) -> Option<String> {
    let real = real_path(path);
    let name = |part: Option<&std::ffi::OsStr>| part.unwrap_or_default().to_string_lossy().into_owned();
    Some(format!("{}/{}", name(real.parent().and_then(Path::file_name)), name(real.file_name())))
}

pub(crate) fn quoted_path(path: &Path) -> String {
    in_quotes(&std::path::absolute(path).unwrap_or(path.into()).display().to_string())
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
    /// Called with the database path if our checkpoint hasn't copied everything, before the read-mark is taken again.
    pub after_a_part: Option<fn(&Path)>,
    /// Called with the database path right after our connection has opened the `-wal` and the `-shm`, before we look which ones they were.
    pub after_opening: Option<fn(&Path)>,
    /// Called with the database path after we have looked at the time of its own file, and before we look what it contains.
    pub in_a_look: Option<fn(&Path)>,
    /// Called with the database path before each piece that the comparison with the last upload reads.
    pub while_comparing: Option<fn(&Path)>,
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
    /// For the command of a refusal, which somebody may paste hours later: if the database isn't refused (any more), it uploads nothing.
    /// Its upload would fence the replicator that has it by then.
    #[doc(hidden)]
    pub only_if_refused: bool,
    /// How long to wait at least between two looks at the backup (default: a minute). For tests.
    #[doc(hidden)]
    pub look_every: Option<std::time::Duration>,
}

impl Default for WalReplicatorConfig {
    fn default() -> Self {
        Self {
            checkpoint_threshold_pages: 1000,
            compact_every_txids: 0,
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
            only_if_refused: false,
            look_every: None,
        }
    }
}

impl WalReplicatorConfig {
    /// Production defaults for `litebucket replicate`: controlled checkpointing every 1,000 WAL
    /// pages (~4 MB), automatic non-blocking background snapshot compaction + wall-clock L1/L2
    /// rollup every 64 synced transactions, and 7-day (`168h`) time-based PITR retention.
    pub fn production() -> Self {
        Self {
            checkpoint_threshold_pages: 1000,
            compact_every_txids: 64,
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
            only_if_refused: false,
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

pub(crate) fn parse_wal_header(buf: &[u8]) -> Option<WalHeader> {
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

/// The page number of a frame, the size of the database if it ends a commit, and the checksum the next frame goes on from. `None` if it
/// doesn't belong behind `running`: SQLite starts a WAL over, and the file keeps what was in it.
fn check_frame(hdr: &WalHeader, frame: &[u8], running: (u32, u32)) -> Option<(u32, u32, (u32, u32))> {
    let field = |at: usize| u32::from_be_bytes([frame[at], frame[at + 1], frame[at + 2], frame[at + 3]]);
    let (pgno, db_size) = (field(0), field(4));
    if (field(8), field(12)) != (hdr.salt1, hdr.salt2) || pgno == 0 {
        return None;
    }
    let running = wal_checksum(&frame[0..8], running, hdr.big_endian);
    let running = wal_checksum(&frame[WAL_FRAME_HEADER_SIZE..], running, hdr.big_endian);
    (running == (field(16), field(20))).then_some((pgno, db_size, running))
}

/// Is there a complete commit behind the first `counted` frames, with one of these `texts` in its pages? See
/// [`crate::local_snapshot::committed_wal_frames`]. One without is somebody else's, who may be writing it right now.
/// It reads up to the first frame that doesn't belong there, and not to the end of the file.
pub(crate) fn has_uncounted_commit(wal_path: &Path, counted: usize, texts: &[Vec<u8>]) -> std::io::Result<bool> {
    let look = || -> std::io::Result<bool> {
        let mut wal = std::io::BufReader::new(File::open(wal_path)?);
        let mut header = [0u8; WAL_HEADER_SIZE];
        wal.read_exact(&mut header)?;
        let Some(hdr) = parse_wal_header(&header) else { return Ok(false) };
        let mut frame = vec![0u8; WAL_FRAME_HEADER_SIZE + hdr.page_size];
        let mut running = (hdr.cksum1, hdr.cksum2);
        if counted > 0 {
            wal.seek(SeekFrom::Start((WAL_HEADER_SIZE + (counted - 1) * frame.len()) as u64))?;
            wal.read_exact(&mut frame)?;
            let field = |at: usize| u32::from_be_bytes([frame[at], frame[at + 1], frame[at + 2], frame[at + 3]]);
            running = (field(16), field(20));
        }
        let mut ours = false;
        loop {
            wal.read_exact(&mut frame)?;
            let Some((_, db_size, next)) = check_frame(&hdr, &frame, running) else { return Ok(false) };
            running = next;
            ours |= texts.iter().any(|text| contains(&frame[WAL_FRAME_HEADER_SIZE..], text));
            if ours && db_size > 0 {
                return Ok(true);
            }
        }
    };
    match look() {
        // No WAL, or its end.
        Err(e) if matches!(e.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::UnexpectedEof) => Ok(false),
        answer => answer,
    }
}

fn contains(page: &[u8], text: &[u8]) -> bool {
    text.split_first().is_some_and(|(first, rest)| page.iter().enumerate().any(|(at, byte)| byte == first && page[at + 1..].starts_with(rest)))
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
        let frame = &tail[offset..offset + frame_size];
        let Some((pgno, db_size, next)) = check_frame(hdr, frame, running) else { break };
        running = next;
        frames.push(WalFrame {
            pgno,
            db_size_after_commit: db_size,
            page: frame[WAL_FRAME_HEADER_SIZE..].to_vec(),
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

/// Parse the valid, checksum-verified, committed frames from a SQLite `-wal` byte slice, `counted` at most: see [`committed_wal_frames`].
pub(crate) fn parse_committed_wal_up_to(raw: &[u8], counted: usize) -> Option<CommittedWal> {
    let hdr = parse_wal_header(raw)?;
    let (frames, end_cksum) =
        parse_wal_tail(&hdr, &raw[WAL_HEADER_SIZE..], (hdr.cksum1, hdr.cksum2), counted);
    Some((hdr, frames, end_cksum))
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
    // Not up to the end of the file: see `read_wal_up_to`.
    let mut tail = Vec::new();
    f.take((new_frames as u64).saturating_mul(frame_size)).read_to_end(&mut tail).ok()?;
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

pub(crate) fn beside_real_file(db_path: &Path, suffix: &str) -> PathBuf {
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

/// How many frames the WAL has, and how many of them are in the main file, after this `PRAGMA wal_checkpoint`. SQLite says -1 for both if somebody
/// else is at a checkpoint.
fn frames_and_copied(conn: &rusqlite::Connection, checkpoint: &str) -> Option<(i64, i64)> {
    conn.query_row(checkpoint, [], |r| Ok((r.get(1)?, r.get(2)?))).ok()
}

/// Whether the app has gone on in the WAL of this position, although our place in it is lost: it has copied everything into the database, or
/// started the WAL over. Then it is the same database. The frames that were uploaded last are still in it, or SQLite has added 1 to its first
/// salt each time that it started over.
///
/// The salt alone proves nothing: if somebody puts an older copy back with its WAL, that counts on from the older number and can get past
/// ours. But the copy is another `-wal` file. Beside an app that is still open, it stays the same one.
fn is_the_same_wal(pos: &PersistedWalPosition, wal_path: &Path) -> bool {
    let has_ours = |wal| pos.synced_wal_frames > 0 && verify_wal_synced_boundary(wal_path, wal, pos.synced_wal_frames, pos.running_wal_cksum);
    let before = pos.restarted_wal.map(|wal| wal.0).or(pos.wal_header.as_ref().map(|wal| wal.salt1));
    let now = read_wal_header_and_len(wal_path).map(|(wal, _)| wal.salt1);
    pos.wal_header.as_ref().is_some_and(has_ours)
        || (pos.wal_file.is_some()
            && pos.wal_file == which_file(wal_path)
            && before.zip(now).is_some_and(|(before, now)| (1..1 << 16).contains(&now.wrapping_sub(before))))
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
    hashes: Vec<[u8; 16]>,
}

fn page_content_hash16(data: &[u8]) -> [u8; 16] {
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
    for h in &sp.hashes {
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
    let hashes = chunks.to_vec();
    Some(SyncedPageHashes {
        txid,
        page_size,
        hashes,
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

/// On a full disk, or in a folder that nobody may write to, there is no place for a new file, but the old one has its own. An old position
/// would look like an older state of the database at the next start. If this is cut off halfway, there is none: it doesn't parse.
fn overwrite_persisted_position(pos_path: &Path, pos: &PersistedWalPosition) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(pos)?;
    // raw open: our own state file.
    let mut opts = OpenOptions::new();
    opts.write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::custom_flags(&mut opts, libc::O_NOFOLLOW);
    let mut f = opts.open(pos_path)?;
    f.write_all(&bytes)?;
    f.set_len(bytes.len() as u64)?;
    f.sync_all()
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
        let conn = open_own_sqlite(file)?;
        let _ = conn.busy_timeout(std::time::Duration::from_millis(250));
        let _: String = conn.query_row("PRAGMA journal_mode=WAL;", [], |r| r.get(0))?;
    }
    // The bucket counts in other pages than SQLite if the app that made this database there has chosen their size. We
    // upload SQLite's pages, and they can't follow the others. Without a position, the first sync uploads everything.
    let same_pages = |(header, len): ([u8; 100], u64)| u64::from(commit_pages) * u64::from(page_size_of(&header)) == len;
    if !read_db_header(file).is_some_and(same_pages) {
        return Ok(());
    }
    let stamp = settled_file_stamp(file);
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
        counts_our_pages: true,
        file: which_file(file),
        wal_file: None,
        whose: file_and_folder(db_path),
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
    /// The database's own file that it came from.
    file: Option<(u64, u64)>,
    sent: LtxHeader,
    commit_pages: u32,
    next_wal_header: Option<WalHeader>,
    next_synced_wal_frames: usize,
    next_running_wal_cksum: (u32, u32),
    next_main_stamp: Option<(u64, u64)>,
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
        let commits = list_own_files_after(store, &format!("{ps}ltx/"), Some(&commit(self.txid)))?.into_iter();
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
        // SQLite keeps the newest rows beside the real file, not beside a link to it.
        let path = self.db_path.canonicalize().or_else(|_| std::path::absolute(&self.db_path)).unwrap_or(self.db_path.clone());
        let prefix = self.prefix.trim_matches('/');
        let path = path.display().to_string();
        // `safe-copy` takes everything after the last `=` for the name.
        let copy = match self.program.as_ref().filter(|_| !prefix.contains('=')) {
            Some(program) => {
                let encrypted = if self.encrypted { " --encrypted" } else { "" };
                let key_id = self.tenant_key_id.as_ref().map(|id| format!(" --tenant-key-id {}", in_quotes(id))).unwrap_or_default();
                format!(
                    "make a safe copy now, everything can keep running: {} safe-copy{encrypted}{key_id} --db {}",
                    in_quotes(&program.display().to_string()),
                    in_quotes(&format!("{path}={prefix}-copy-{now}")),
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

/// What a pass has to have uploaded, and hasn't, although it says that all is well. Whatever the reason is, it's a fault of ours, and
/// without this nobody would notice.
#[derive(Default)]
struct Standstill {
    looked: Option<Instant>,
    /// Looks in a row that found one.
    looks: u32,
    /// How often the whole database was uploaded because of it, when the last time was, and how long that took.
    whole_uploads: u64,
    last: Option<(Instant, std::time::Duration)>,
    said: Option<Instant>,
    /// Why the last whole upload was refused, how the WAL began, and when that was.
    refused: Option<(String, Vec<u8>, Instant)>,
}

impl Standstill {
    const LOOK_EVERY: std::time::Duration = std::time::Duration::from_secs(10);
    /// So many looks in a row are no coincidence.
    const LOOKS: u32 = 3;
    /// If it comes back again and again, whole uploads take a tenth of the time at most.
    const PAUSE: u32 = 10;
    /// As long as it's the same WAL, a refused upload is only tried again after this time. That reads all of the WAL.
    const TRY_AGAIN: std::time::Duration = std::time::Duration::from_secs(60);
    /// Why a whole upload was refused. `None` if it failed for another reason, such as the bucket.
    fn refusal(e: &VfsError) -> Option<&str> {
        match e {
            VfsError::S3(S3Error::Config(why)) if why.contains(UNREADABLE) => Some(why),
            _ => None,
        }
    }

    /// It begins with what not to do. Whoever only reads the start of it must not lose the newest rows. The copy goes next to the database: in
    /// a container, other folders are gone with it. Without an ending, nobody takes it for a database of the app, and each one has its own name.
    /// If the disk is too small, SQLite leaves half a copy there, and the app can't write any more until somebody deletes it.
    ///
    /// If the `-wal` or `-shm` is another one, a new process only sees what can be read there. The app's process still has the old ones.
    fn line(prefix: &str, db_path: &Path, why: &str, were_exchanged: bool) -> String {
        const README: &str = "https://github.com/cole-robertson/litebucket#a-backup-that-stands-still";
        if were_exchanged {
            return format!(
                "{prefix}: DON'T STOP OR RESTART ANYTHING YET, and don't open the database with another program, such as sqlite3. Somebody has \
                 deleted or replaced its -wal or -shm file, so only the running app still sees the newest rows. Let the app itself make a copy, \
                 in the process that is running now, and read this before you stop anything: {README}. The reason: {why}"
            );
        }
        let quoted = |s: std::path::Display| s.to_string().replace('\'', r"'\''");
        let folder = quoted(db_path.parent().unwrap_or(Path::new("/")).display());
        let file = quoted(Path::new(db_path.file_name().unwrap_or_default()).display());
        format!(
            "{prefix}: DON'T STOP OR RESTART ANYTHING YET, the newest rows are only on this server. Copy them first. That needs clearly \
             more free space than the database has, and the app can keep running: cd '{folder}' && c=copy-$(date +%s) && {{ sqlite3 './{file}' \
             \"VACUUM INTO '$c'\" || {{ rm -f $c $c-journal; false; }}; }}. It's only good if it has the newest row that the app shows. \
             Then, or if there's no sqlite3, read this before you stop anything: {README}. The reason: {why}"
        )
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
    /// The file that was uploaded last (`None`: this start doesn't know), and the one that this pass has found.
    file: Option<(u64, u64)>,
    found: Option<(u64, u64)>,
    /// The `-wal` that lay beside that one.
    found_wal: Option<(u64, u64)>,
    /// Time and length of the database's own file at the last look, whether the next write was sure to change them, and what it looked like then.
    main: Option<((u64, u64), bool, Option<Contents>)>,
    /// Since when another database lies there with the old `-wal`, what both looked like then, and whether that's sure: somebody can also have changed only the time of the file.
    waits: Option<(Instant, Moment, bool)>,
    /// The number of the file at the last pass, and its time and length.
    last_seen: Option<[Option<(u64, u64)>; 2]>,
    /// When it last had another number although nothing else had changed.
    renumbered: Option<Instant>,
    /// This file system gives the same file another number again and again. So numbers say nothing here, and only the contents count.
    is_unsteady: bool,
    /// Another database has taken the place of the old one. All of it goes up once, and a line says so.
    is_replaced: bool,
    /// All of it goes up, but nobody can tell yet whose `-wal` lies there. Until then, no checkpoint of ours may write it into the file. This is its time and length when that began, and
    /// the mark of the `-wal`. If it's still the same file, also how many frames that one had.
    undecided_since: Option<(Moment, Option<u32>)>,
    /// This start has found no position that fits the file. So the file may be another database than the one in the backup.
    maybe_another: bool,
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
    /// SQLite Page 1 File Change Counter (bytes 24..28) from our last durably synced state.
    last_synced_change_counter: Option<u32>,
    /// Uploads of the next transaction that got no answer, oldest first. Any of them may still
    /// arrive, at any time, until that transaction is there. Then we must know our own one from a
    /// competing writer's.
    unanswered_puts: Vec<PendingAmbiguousPut>,
    /// For a file without a [`mark_of`] its own: until the next start.
    random_mark: u32,
    txids_since_compact: u64,
    /// So many more were there before this start, and from when on they count, see [`OLD_COMMITS_COUNT_AFTER`].
    from_before: u64,
    /// So many cleanups in a row have got no thread.
    refused_cleanups: u32,
    from_before_count_from: Instant,
    /// All databases of a pool share this.
    cleanups: Arc<Cleanups>,
    /// Whoever had to wait in line only gets its cleanup while this is there. By then, its file or the whole pool can be gone, or another server has the place in the bucket.
    wants_its_cleanup: Arc<()>,
    /// Shared per-prefix singleflight guard ensuring at most one detached background compaction
    /// runs, or waits for its turn, at a time when `config.async_compact` is enabled.
    compacting_in_flight: Arc<AtomicBool>,
    bg_compaction_count: Arc<AtomicU64>,
    bg_compacted_txid: Arc<AtomicU64>,
    bg_compact_last_err_secs: Arc<AtomicU64>,
    growing: Arc<Mutex<GrowingBucket>>,
    last_reported_bg_compactions: u64,
    last_bg_compacted_txid: u64,
    /// Persistent read-only SQLite connection holding an open read-mark (`BEGIN DEFERRED; SELECT 1`)
    /// so SQLite's auto-checkpoint cannot wrap/overwrite unsynced WAL frames between sync ticks.
    read_mark_conn: Option<rusqlite::Connection>,
    read_mark_active: bool,
    /// Where our mark was taken while nobody could write, see [`Self::mark_this_place`].
    marked: Option<(WalHeader, usize)>,
    /// When a whole upload was named on stderr for the last time.
    said_whole: Option<Instant>,
    /// Commits up to this one can't be used, see [`Self::begin_anew`].
    begin_anew_after: Option<u64>,
    /// What lay beside the database when `read_mark_conn` began to use it, see [`crate::side_files`].
    side_files: Option<SideFiles>,
    said_exchanged: bool,
    /// For the line about a broken backup: the key of this database was made for this id.
    tenant_key_id: Option<String>,
    /// The look that is under way, when the last one began and at which txid, and what they have found.
    look: Option<Receiver<Broken>>,
    looked: Option<(Instant, u64)>,
    broken: Broken,
    /// Our last commit, if this process has uploaded it.
    own: Option<OwnCommit>,
    /// The commit below our last few pages, until the bucket has said whether it's ours.
    below: Option<OwnCommit>,
    /// Since when that question gets no answer.
    no_answer: Option<Instant>,
    standstill: Standstill,
    /// All databases of a pool share this, and look one after the other: the passes come first.
    looking: Arc<AtomicBool>,
    /// Telemetry counters for testing & observability.
    full_sync_count: u64,
    /// The commit of the backup that this database was too small for, the last one that a smaller database has replaced, and how often
    /// that was.
    refused_at: u64,
    replaced: u64,
    /// Of the snapshot that was there when we started. Ours can have taken its place since.
    first_piece: Option<String>,
    takeovers: u64,
    /// This start has found the position of an earlier commit than the last one in the backup.
    behind: Option<u64>,
    delta_reset_sync_count: u64,
    checkpoint_count: u64,
    compaction_count: u64,
    resumed_from_position_count: u64,
    checkpoint_tail_flushes: u64,
    /// Per-page 128-bit content digests matching the exact normalized pages committed at
    /// `current_txid`. With them, a database whose WAL is gone needs no whole upload. Only in memory, except in `passive_shadow` mode,
    /// and only until we have a place in a WAL again.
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

/// An app that is deployed often never uploads enough for a cleanup in one process. So the commits of earlier ones count, too, but not right
/// after a start: a container that is killed every few minutes would begin a cleanup each time, for nothing.
const OLD_COMMITS_COUNT_AFTER: Duration = Duration::from_secs(600);

/// So many databases of a pool are cleaned up at the same time. Each takes a dozen threads or more, and all of them can be due at the same moment.
const CLEANUPS_AT_ONCE: usize = 8;

/// The line for the cleanups of a pool. Who came first is first, and each database is in it only once. Never let somebody who finds no place come back later instead: the
/// same databases would always be too late.
#[derive(Default)]
struct Cleanups(Mutex<InLine>);

#[derive(Default)]
struct InLine {
    waiting: VecDeque<Cleanup>,
    threads: usize,
    /// So many of those that are running have failed the last time.
    failed_before: usize,
}

struct Cleanup {
    /// The last one of this database has failed. Its folder may not answer, and that takes minutes each time.
    has_failed: bool,
    /// Not if nobody was in line and a new thread takes it at once.
    has_to_wait: bool,
    /// It gets whether it had to wait.
    run: Box<dyn FnOnce(bool) + Send>,
}

impl Cleanups {
    /// An error if the system gives us no thread, and nobody else is there who gets to it.
    fn get_in_line(self: &Arc<Self>, cleanup: Cleanup) -> std::io::Result<()> {
        self.get_in_line_with(cleanup, |work| std::thread::Builder::new().name("litebucket-wal-compact".into()).spawn(work).map(drop))
    }

    /// `start` gives the work a thread, or says why not.
    fn get_in_line_with(self: &Arc<Self>, cleanup: Cleanup, start: impl FnOnce(Box<dyn FnOnce() + Send>) -> std::io::Result<()>) -> std::io::Result<()> {
        let mut line = self.0.lock();
        let nobody_waits = line.waiting.is_empty();
        line.waiting.push_back(cleanup);
        if line.threads == CLEANUPS_AT_ONCE {
            return Ok(());
        }
        // Counted only once it's there: somebody else who is refused at the same moment would rely on it.
        let its = Arc::clone(self);
        match start(Box::new(move || its.take_turns())) {
            Ok(()) => {
                line.threads += 1;
                if nobody_waits && let Some(ours) = line.waiting.back_mut() {
                    ours.has_to_wait = false;
                }
            }
            Err(_) if line.threads > 0 => {}
            Err(e) => {
                let ours = line.waiting.pop_back();
                drop((line, ours));
                return Err(e);
            }
        }
        Ok(())
    }

    fn take_turns(&self) {
        let mut before = None;
        while let Some(cleanup) = self.next(before) {
            before = Some(cleanup.has_failed);
            // The others still want their turn.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (cleanup.run)(cleanup.has_to_wait)));
        }
    }

    /// If this thread gets nothing, it isn't counted any more.
    fn next(&self, before: Option<bool>) -> Option<Cleanup> {
        let mut line = self.0.lock();
        line.failed_before -= usize::from(before == Some(true));
        // One place is always left for those that haven't failed.
        let may_one_that_failed = line.failed_before + 1 < CLEANUPS_AT_ONCE;
        let next = line.waiting.iter().position(|cleanup| !cleanup.has_failed || may_one_that_failed).and_then(|at| line.waiting.remove(at));
        match &next {
            Some(cleanup) => line.failed_before += usize::from(cleanup.has_failed),
            None => line.threads -= 1,
        }
        next
    }
}

impl Drop for WalReplicator {
    fn drop(&mut self) {
        if self.config.passive_shadow && self.config.persist_position {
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
        Self {
            store,
            db_path: real_path(&given_path),
            given_path,
            prefix: crate::ops::real_prefix(&prefix.into()),
            encryption_key,
            config,
            current_txid: 0,
            last_commit_pages: 0,
            file: None,
            found: None,
            found_wal: None,
            main: None,
            waits: None,
            last_seen: None,
            renumbered: None,
            is_unsteady: false,
            is_replaced: false,
            undecided_since: None,
            maybe_another: false,
            last_wal_header: None,
            synced_wal_frames: 0,
            running_wal_cksum: (0, 0),
            cleanly_truncated: false,
            restarted_wal: None,
            last_main_mtime_and_len: None,
            last_synced_change_counter: None,
            unanswered_puts: Vec::new(),
            random_mark: OsRng.next_u32().max(1),
            txids_since_compact: 0,
            from_before: 0,
            refused_cleanups: 0,
            from_before_count_from: Instant::now() + OLD_COMMITS_COUNT_AFTER,
            cleanups: Arc::default(),
            wants_its_cleanup: Arc::default(),
            compacting_in_flight: Arc::new(AtomicBool::new(false)),
            bg_compaction_count: Arc::new(AtomicU64::new(0)),
            bg_compacted_txid: Arc::new(AtomicU64::new(0)),
            bg_compact_last_err_secs: Arc::new(AtomicU64::new(0)),
            growing: Arc::default(),
            last_reported_bg_compactions: 0,
            last_bg_compacted_txid: 0,
            read_mark_conn: None,
            read_mark_active: false,
            marked: None,
            said_whole: None,
            begin_anew_after: None,
            side_files: None,
            said_exchanged: false,
            tenant_key_id: None,
            look: None,
            looked: None,
            broken: Broken::default(),
            own: None,
            below: None,
            no_answer: None,
            // After a start, one look is enough. With `--once`, there is no second one.
            standstill: Standstill { looks: Standstill::LOOKS - 1, ..Default::default() },
            looking: Arc::default(),
            full_sync_count: 0,
            refused_at: 0,
            replaced: 0,
            first_piece: None,
            takeovers: 0,
            behind: None,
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

    /// How often a smaller or older database, or one that had been refused, has taken the place of the backup.
    pub fn takeovers(&self) -> u64 {
        self.takeovers
    }

    /// What to do if the refused database is the right one, for this one only. `--force-overwrite` for a whole start counts for all databases
    /// of the process, and after a lost disk several are refused at once.
    fn how_to_keep_the_local_one(&self) -> String {
        // `replicate` takes everything after the first `=` for the name.
        let Some(program) = self.config.program.as_ref().filter(|_| !self.db_path.display().to_string().contains('=')) else {
            return "upload only this one with the `litebucket` program: the README has the command".into();
        };
        let mut options = self.tenant_key_id.as_ref().map(|id| format!(" --tenant-key-id {}", in_quotes(id))).unwrap_or_default();
        // Its own line says until when the old state stays, but the running one deletes it.
        options += &format!(" --retain-hours {}", self.config.retain_duration_secs / 3600);
        if self.config.passive_shadow {
            options += " --passive";
        }
        // Otherwise the running one doesn't find the new position.
        if let Some(dir) = &self.config.position_dir {
            options += &format!(" --state-dir {}", quoted_path(dir));
        }
        format!(
            "this uploads only this one, and everything can keep running: {} replicate --once --force-overwrite --only-if-refused{options} --db {}",
            in_quotes(&program.display().to_string()),
            in_quotes(&format!("{}={}", self.db_path.display(), self.prefix.trim_matches('/')))
        )
    }

    fn is_not_refused(&self) -> VfsError {
        VfsError::S3(S3Error::Config(format!(
            "'{}' isn't refused any more, so nothing was uploaded. A `replicate` that is running goes on with it by itself",
            self.prefix
        )))
    }

    /// A smaller or older database takes the place of the backup, or one that had been refused before. It can be the right one, or the empty
    /// one of a new server, or the one of a server that was put back to the state of yesterday. Nobody asks for what they don't know, so this says it on stderr, with the finished command for the old state. It does so
    /// before the upload: whoever is killed right after that can't say it any more, and the next start sees nothing special.
    ///
    /// The file that was uploaded last is its own, also if a VACUUM has made it a little smaller.
    fn say_if_it_takes_over(&mut self, pages: u32, same_file: bool) {
        let (old, old_pages, is_replaced) = (self.current_txid, self.last_commit_pages, std::mem::take(&mut self.is_replaced) && self.current_txid > 0);
        let is_smaller = pages < if same_file { old_pages / 2 } else { old_pages };
        // Both are 0 without a backup. And nobody can fetch one that can't be restored.
        if self.begin_anew_after.is_some() || old == self.replaced || !(is_smaller || is_replaced || old == self.refused_at || self.behind.is_some()) {
            return;
        }
        (self.replaced, self.takeovers) = (old, self.takeovers + 1);
        say_on_stderr(&self.about_the_takeover(pages, is_replaced), Instant::now() + std::time::Duration::from_secs(1));
    }

    /// The command that fetches the state that was uploaded last, into a file of its own.
    fn fetches_the_old_one(&self) -> String {
        let (old, prefix) = (self.current_txid, self.prefix.trim_matches('/'));
        let program = self.config.program.as_ref().map_or("litebucket".into(), |program| in_quotes(&program.display().to_string()));
        let key_id = self.tenant_key_id.as_ref().map(|id| format!(" --tenant-key-id {}", in_quotes(id))).unwrap_or_default();
        let copy = in_quotes(&format!("{}.txid-{old}", self.db_path.display()));
        format!("{program} pull --prefix {}{key_id} --txid {old} -o {copy}", in_quotes(prefix))
    }

    /// The rest of the line is the same for each of them: until when the old state can be fetched, and how. The date counts from now, because what is
    /// uploaded now takes its place now.
    fn line_about_the_takeover(&self) -> impl Fn(&str, &str, &str) -> String + Send + use<> {
        let (prefix, command) = (self.prefix.trim_matches('/').to_string(), self.fetches_the_old_one());
        let kept = chrono::TimeDelta::try_seconds(self.config.retain_duration_secs as i64).filter(|kept| kept.num_seconds() > 0);
        let until = kept.map(|kept| (Utc::now() + kept).format("%Y-%m-%d %H:%M UTC").to_string());
        move |what, if_wrong, one| match &until {
            Some(until) => format!(
                "{prefix}: {what}. {if_wrong}, stop the app. Until {until}, this fetches the {one} one as it was at its last commit, and \
                 everything can keep running: {command}"
            ),
            None => format!("{prefix}: FETCH THE {} ONE NOW if you need it, the next cleanup deletes it: {command}. {what}", one.to_uppercase()),
        }
    }

    fn about_the_takeover(&self, pages: u32, is_replaced: bool) -> String {
        let (old, old_pages) = (self.current_txid, self.last_commit_pages);
        let prefix = self.prefix.trim_matches('/');
        let page_size = read_db_header(&self.db_path).map_or(4096, |(header, _)| page_size_of(&header));
        let kb = |pages: u32| u64::from(pages) * u64::from(page_size) / 1024;
        let path = quoted_path(&self.db_path);
        let (what, if_wrong, one) = match self.behind {
            Some(at) => {
                let header = self.store.get_range(&format!("{}ltx/{old:016x}.ltx", prefix_slash(prefix)), 0, LTX_HEADER_SIZE as u64 - 1);
                let time = header.ok().and_then(|raw| chrono::DateTime::from_timestamp_millis(LtxHeader::decode(&raw).ok()?.timestamp_ms));
                (
                    format!(
                        "THIS BACKUP IS BEING REPLACED by an older state of the same database: {path} stands at number {at}, the backup at {old}{}",
                        time.map(|time| time.format(", from %Y-%m-%d %H:%M UTC").to_string()).unwrap_or_default()
                    ),
                    format!(
                        "If this server was put back to an older state on purpose, or {} couldn't be written, that's fine. If not",
                        quoted_path(&self.position_file_path())
                    ),
                    "newer",
                )
            }
            None if is_replaced => (
                format!(
                    "{path} was replaced, or changed without SQLite, so all of it is uploaded once. If an app opened it while the old -wal was still there, SQLite has mixed both databases. \
                     PRAGMA integrity_check often finds that, but not always"
                ),
                "If that has happened, or if it's the wrong file".into(),
                "old",
            ),
            None => (
                format!("THIS BACKUP IS BEING REPLACED by a smaller or new database: {path}. It has {} KB, the old one had {} KB", kb(pages), kb(old_pages)),
                "If that is wrong".into(),
                "old",
            ),
        };
        self.line_about_the_takeover()(&what, &if_wrong, one)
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
                "failed to persist passive shadow page hashes"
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

    fn save_position(&mut self) {
        self.file = self.found;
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
            counts_our_pages: true,
            file: self.file,
            wal_file: which_file(&wal_path_for(&self.db_path)),
            whose: file_and_folder(&self.db_path),
        };
        if let Err(e) = write_persisted_position_atomic(&pos_path, &pos).or_else(|e| overwrite_persisted_position(&pos_path, &pos).map_err(|_| e)) {
            tracing::warn!(
                prefix = %self.prefix,
                path = %self.db_path.display(),
                error = %e,
                "failed to persist WAL position bookmark"
            );
        }
    }

    /// Whether a few pages may go on top of this commit. If nobody can read it, they would help nobody. After a start, `--passive` still has its
    /// hashes, and only knows the number.
    ///
    /// Without an answer, this is an error, and the next pass asks again. But there are servers that never give one for a damaged file. So after a
    /// minute, nobody can read it.
    fn is_ours(&mut self, own: Option<OwnCommit>) -> Result<bool, VfsError> {
        let Some(own) = own else { return Ok(true) };
        let found = own.look(self.store.as_ref(), &prefix_slash(&self.prefix));
        if found.as_ref().is_err_and(|e| !nobody_can_read(e))
            && self.no_answer.get_or_insert_with(Instant::now).elapsed() < Duration::from_secs(60)
        {
            return found.map(|_| false);
        }
        self.no_answer = None;
        Ok(matches!(found, Ok(Found::Ours)))
    }

    /// Somebody can have made another database between our look and our upload, or while that one had no answer. `false`: then everything has to go up.
    fn is_ours_below(&mut self) -> Result<bool, VfsError> {
        let is_ours = self.is_ours(self.below)?;
        self.below = None;
        if !is_ours {
            self.forget_what_is_uploaded();
        }
        Ok(is_ours)
    }

    /// Then the next upload is a whole one, and the next pass makes it, also if the app doesn't write.
    fn forget_what_is_uploaded(&mut self) {
        self.synced_page_hashes = None;
        self.last_wal_header = None;
        self.cleanly_truncated = false;
        self.last_main_mtime_and_len = None;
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

    /// Whether nothing at all has happened to the database since this position.
    fn stands_at(&self, pos: &PersistedWalPosition, wal_path: &Path) -> bool {
        file_stamp(&self.db_path) == pos.main_mtime_nanos.zip(pos.main_len)
            && read_wal_header_and_len(wal_path).is_none_or(|(now, _)| {
                pos.wal_header.as_ref() == Some(&now) && committed_wal_frames(&self.db_path).is_ok_and(|frames| frames == pos.synced_wal_frames)
            })
    }

    fn try_hydrate_from_persisted_position(
        &mut self,
        remote_txid: u64,
        remote_commit_pages: u32,
        wal_path: &Path,
        header: Option<[u8; 100]>,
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
            if pos.change_counter.is_some()
                && header.map(|h| change_counter_of(&h)) != pos.change_counter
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
            // The position looks the same if all is well, but nearly every bucket counts in 4096 bytes.
            if !pos.counts_our_pages && !header.is_some_and(|h| page_size_of(&h) == 4096) {
                tracing::info!(
                    prefix = %self.prefix,
                    path = %self.db_path.display(),
                    "an older release wrote this bookmark, and may have damaged the backup, as this database has another page size than 4096; uploading once more"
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
        if self.read_mark_active && self.marked.is_some() && self.marked == self.place() {
            return;
        }
        if self.config.passive_shadow {
            // Passive shadow mode must NEVER hold a long-lived WAL read-mark between ticks so
            // Litestream (or SQLite auto-checkpoint) can freely checkpoint and truncate the WAL.
            self.release_read_mark();
            return;
        }
        self.release_read_mark();
        let thresh = self.config.checkpoint_threshold_pages;
        if self.undecided_since.is_some() && thresh > 0 && self.synced_wal_frames >= thresh {
            // A checkpoint is due, and ours has to wait. Then it's the app's turn, and until the next pass we're not in its way. Otherwise the `-wal` would grow without end.
            return;
        }
        if self.read_mark_conn.is_none() {
            self.read_mark_conn = open_local_sqlite_ro(&self.db_path).ok();
            self.side_files = None;
        }
        let Some(ref conn) = self.read_mark_conn else {
            return;
        };
        let before = SideFiles::of(&self.db_path);
        if conn.execute_batch("BEGIN DEFERRED;").is_err() {
            // Connection became stale (e.g. file replaced); drop so next tick re-opens cleanly.
            self.read_mark_conn = None;
            return;
        }
        // Touching `sqlite_master` acquires the SHARED WAL read-mark immediately.
        if conn.execute_batch("SELECT 1 FROM sqlite_master LIMIT 1;").is_err() {
            // Too few files, for example. Then we have none, and the next pass tries again.
            let _ = conn.execute_batch("ROLLBACK;");
            return;
        }
        if let Some(hook) = self.mutants.after_opening {
            hook(&self.db_path);
        }
        // From now on, SQLite keeps these two. Before, there may have been no WAL.
        if !self.side_files.is_some_and(|files| files.are_both_there()) {
            if before.were_exchanged(&self.db_path) {
                self.read_mark_conn = None;
                return;
            }
            self.side_files = Some(SideFiles::of(&self.db_path));
        }
        self.read_mark_active = true;
    }

    /// Whether somebody has deleted or replaced the `-wal` or the `-shm` since our connection opened them. All of our connections go on with
    /// the old ones then, and a program that opens the database now doesn't: see [`crate::side_files`]. Without such a connection, `false`.
    fn side_files_were_exchanged(&self) -> bool {
        self.read_mark_conn.is_some() && self.side_files.is_some_and(|files| files.were_exchanged(&self.db_path))
    }

    /// The connection stays open, although that costs six files for each database (see [`crate::open_files`]). As long as we have
    /// one, an app that closes its database isn't the last to do so. Otherwise SQLite deletes the WAL then, and the next pass has to upload
    /// the whole database instead of one row. If there are too few files for all databases, [`WalReplicatorPool::sync_pass`] closes it.
    fn release_read_mark(&mut self) {
        if self.read_mark_active {
            if let Some(ref conn) = self.read_mark_conn {
                let _ = conn.execute_batch("ROLLBACK;");
            }
            self.read_mark_active = false;
        }
        self.marked = None;
    }

    /// How far everything is uploaded.
    fn place(&self) -> Option<(WalHeader, usize)> {
        self.last_wal_header.clone().map(|wal| (wal, self.synced_wal_frames))
    }

    /// Only while we hold the write lock and have uploaded everything: takes the read-mark at exactly this place. If something isn't copied into
    /// the main file yet, nobody can start the WAL over from now on, so nothing that comes after it can be thrown away. If everything is copied,
    /// SQLite gives us mark 0, and that one doesn't keep the WAL.
    ///
    /// So as long as nothing new is uploaded, it must not be given away and taken again without that lock: if a checkpoint ends in between, it
    /// would be mark 0, and we wouldn't know.
    fn mark_this_place(&mut self) {
        self.release_read_mark();
        self.pin_or_advance_read_mark();
        self.marked = self.place().filter(|_| self.read_mark_active);
    }

    /// A database with more pages goes up in pieces.
    fn chunk_pages(&self) -> u32 {
        if self.config.snapshot_chunk_pages >= 4 {
            self.config.snapshot_chunk_pages
        } else {
            std::env::var("LITEBUCKET_SNAPSHOT_CHUNK_PAGES")
                .ok()
                .and_then(|s| s.trim().parse::<u32>().ok())
                .filter(|&n| n >= 4)
                .unwrap_or(DEFAULT_SNAPSHOT_CHUNK_PAGES)
        }
    }

    /// The backup is right each time, but with a large database this takes long, and a stop has to wait for it. So nobody should have to guess why
    /// it happens. Not at a start, not for one that goes up in one piece, not if its pages can be compared, where often only the changed ones go
    /// up, and at most once an hour.
    fn say_whole_upload(&mut self, why: &str) {
        let is_first = self.full_sync_count + self.resumed_from_position_count == 0;
        let is_small = self.last_commit_pages <= self.chunk_pages();
        if is_first || is_small || self.synced_page_hashes.is_some() || self.said_whole.is_some_and(|at| at.elapsed() < Duration::from_secs(3600)) {
            return;
        }
        self.said_whole = Some(Instant::now());
        let size = std::fs::metadata(&self.db_path).map_or(0, |file| file.len() / 1024);
        let line = format!("{}: all of {} is uploaded again ({size} KB), because {why}", self.prefix.trim_matches('/'), self.db_path.display());
        say_on_stderr(&line, Instant::now() + Duration::from_secs(1));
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
        if self.undecided_since.is_some() {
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
                let (tp, tb) =
                    self.upload_incremental_batch(&last_hdr, &tail_frames, tail_cksum)?;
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

        // Programs that were started since use another `-shm`. They don't see our lock, and we don't see their newer pages: we would write
        // old ones over them.
        // Also what SQLite really has open counts, not only what we have noted: with too few files, we have no note. With the write lock, a connection of ours has both files
        // open for certain.
        if self.side_files_were_exchanged() || has_another_shm(&self.db_path) == Some(true) {
            if !self.said_exchanged {
                let line = format!("{}: {}", self.prefix.trim_matches('/'), exchanged_line(&self.db_path, ". The backup can stand still from now on"));
                self.said_exchanged = say_on_stderr(&line, Instant::now() + std::time::Duration::from_secs(1));
            }
            return Ok((false, tail_pages_shipped, tail_bytes_uploaded));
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
        let everything = (synced_before, synced_before);
        let (mut copied, mut ckpt_conn) = (None, None);
        if let Ok(conn) = open_existing_local_sqlite(&self.db_path) {
            // Only now, once it's open.
            if self.is_another_database() {
                return Ok((false, tail_pages_shipped, tail_bytes_uploaded));
            }
            let _ = conn.busy_timeout(std::time::Duration::from_millis(50));
            copied = frames_and_copied(&conn, "PRAGMA wal_checkpoint(PASSIVE);");
            ckpt_conn = Some(conn);
        }
        if copied != Some(everything) {
            // Somebody still reads an older state. Or the app is at a checkpoint of its own: then SQLite does nothing and gives no numbers. That one
            // can end at any moment. So first take our mark, while nobody can write, and then look how far it is. (NOOP came with SQLite 3.51, and the
            // replicator always runs on our own. An older one would make another PASSIVE one, which is as good here.)
            if let Some(hook) = self.mutants.after_a_part {
                hook(&self.db_path);
            }
            self.mark_this_place();
            copied = ckpt_conn.as_ref().and_then(|conn| frames_and_copied(conn, "PRAGMA wal_checkpoint(NOOP);"));
            // If everything is copied, it can be mark 0. Never hold that one, least of all during an upload: nobody can copy anything then, and from
            // 1,000 pages on, SQLite in the app lists the whole WAL after each commit before it notices. With 5 pages a commit, 4,100 commits a
            // second became 1,000 within five seconds. Any later mark costs the app nothing.
            if copied.is_none_or(|(frames, copied)| copied >= frames) {
                self.release_read_mark();
            }
        }
        // Nobody can start the WAL over while we have the write lock, not even with RESTART or TRUNCATE. But somebody could exchange the files.
        let salt_after_ok = read_wal_header_and_len(&wal_path).is_some_and(|(h, _)| {
            h.salt1 == expected_salt.0 && h.salt2 == expected_salt.1 && h.checkpoint_seq == expected_ckpt_seq
        });
        let ckpt_res = match copied {
            Some(copied) if pre_ckpt_salt_ok && salt_after_ok && synced_before > 0 && copied == everything => CkptResult::Lossless,
            // WAL is intact on the same salt with zero unsynced frames -> defer checkpoint, no full sync!
            Some((frames, _)) if pre_ckpt_salt_ok && salt_after_ok && frames == synced_before => CkptResult::DeferredBusy,
            // Unexpected WAL rotation or unsynced frames checkpointed (e.g. mutant_skip_checkpoint_write_lock) -> safe full sync!
            Some(_) => CkptResult::NeedsResetSync,
            None => CkptResult::DeferredBusy,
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
                self.say_whole_upload(&format!("a checkpoint found something else in its WAL than was uploaded ({copied:?} instead of {synced_before} frames)"));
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
        let snap_txid = self.bg_compacted_txid.load(Ordering::Acquire);
        if snap_txid > self.last_bg_compacted_txid {
            self.last_bg_compacted_txid = snap_txid;
            self.txids_since_compact = self.current_txid.saturating_sub(snap_txid);
        } else {
            self.txids_since_compact = 0;
        }
        self.from_before = 0;
        true
    }

    fn maybe_compact(&mut self) -> bool {
        const BG_COMPACT_RETRY_BACKOFF_SECS: u64 = 30;
        const REFUSED_CLEANUPS: u32 = 20;
        static SAID: AtomicBool = AtomicBool::new(false);
        let bg_completed = self.reap_bg_compaction();
        let every = self.config.compact_every_txids;
        let is_due = self.txids_since_compact >= every;
        let is_due_with_old_ones =
            || self.config.async_compact && Instant::now() >= self.from_before_count_from && self.txids_since_compact + self.from_before >= every;
        if every == 0 || !(is_due || is_due_with_old_ones()) {
            return bg_completed;
        }

        if self.config.async_compact && self.store.supports_parallel_io() {
            let now_secs = Utc::now().timestamp().max(0) as u64;
            let last_err = self.bg_compact_last_err_secs.load(Ordering::Acquire);
            if last_err > 0 && now_secs.saturating_sub(last_err) < BG_COMPACT_RETRY_BACKOFF_SECS || !self.growing.lock().may_try() {
                return bg_completed;
            }
            if self
                .compacting_in_flight
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return bg_completed;
            }

            let store = Arc::clone(&self.store);
            let prefix = self.prefix.clone();
            let encryption_key = self.encryption_key.clone();
            let retain_txids = self.config.retain_txids;
            let retain_duration_secs = self.config.retain_duration_secs;
            /// Also if this one never gets its turn.
            struct ClearInFlight(Arc<AtomicBool>);
            impl Drop for ClearInFlight {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }
            let guard = ClearInFlight(Arc::clone(&self.compacting_in_flight));
            let is_wanted = Arc::downgrade(&self.wants_its_cleanup);
            let bg_count = Arc::clone(&self.bg_compaction_count);
            let bg_txid = Arc::clone(&self.bg_compacted_txid);
            let bg_err_secs = Arc::clone(&self.bg_compact_last_err_secs);
            let growing = Arc::clone(&self.growing);

            let spawn_res = self.cleanups.get_in_line(Cleanup {
                has_failed: last_err > 0,
                has_to_wait: true,
                run: Box::new(move |has_waited| {
                    let _guard = guard;
                    if has_waited && is_wanted.strong_count() == 0 {
                        return;
                    }
                    let started = Instant::now();
                    let mut opts = S3VfsOptions::new(&prefix);
                    opts.encryption_key = encryption_key;
                    opts.retain_txids = retain_txids;
                    opts.retain_duration_secs = retain_duration_secs;
                    let compaction = S3SqliteDb::open_with_store(store, opts).and_then(|db| db.compact_and_gc());
                    growing.lock().after(&prefix, &compaction);
                    match compaction {
                        Ok(report) => {
                            bg_err_secs.store(0, Ordering::Release);
                            bg_txid.fetch_max(report.manifest.snapshot_txid, Ordering::AcqRel);
                            bg_count.fetch_add(1, Ordering::AcqRel);
                            tracing::info!(
                                prefix = %prefix,
                                snapshot_txid = report.manifest.snapshot_txid,
                                chunks = report.manifest.chunks.len(),
                                deleted_ltx = report.deleted_ltx_files,
                                rolled_up_ltx = report.rolled_up_ltx_files,
                                deleted_snapshots = report.deleted_snapshot_files,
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
                }),
            });
            if let Err(e) = spawn_res {
                tracing::warn!(
                    prefix = %self.prefix,
                    error = %e,
                    "failed to spawn background compaction thread; will retry"
                );
                self.refused_cleanups += 1;
            } else {
                self.refused_cleanups = 0;
            }
            // Mostly others need the threads just now, and the next upload tries again. But if there is never one left, the backup would only grow. Then this pass takes longer.
            if self.refused_cleanups < REFUSED_CLEANUPS {
                return bg_completed;
            }
            self.refused_cleanups = 0;
            if !SAID.swap(true, Ordering::Relaxed) {
                let line = "the system gives litebucket no more threads. So it cleans up its backups while the next uploads wait, and those can take a minute longer. More threads help: \
                            TasksMax= in systemd, pids_limit in Docker Compose, ulimit -u";
                say_on_stderr(line, Instant::now() + std::time::Duration::from_secs(1));
            }
        }

        let mut opts = S3VfsOptions::new(&self.prefix);
        opts.encryption_key = self.encryption_key.clone();
        opts.retain_txids = self.config.retain_txids;
        opts.retain_duration_secs = self.config.retain_duration_secs;
        let compaction = S3SqliteDb::open_with_store(Arc::clone(&self.store), opts).and_then(|db| db.compact_and_gc());
        self.growing.lock().after(&self.prefix, &compaction);
        match compaction {
            Ok(_) => {
                self.txids_since_compact = 0;
                self.compaction_count += 1;
                true
            }
            Err(e) => {
                tracing::warn!(prefix = %self.prefix, error = %e, "WalReplicator periodic compaction failed; will retry");
                bg_completed
            }
        }
    }

    /// Writes our mark into the header, and returns it.
    fn mark_as_ours(&self, ltx: &mut [u8]) -> Result<LtxHeader, VfsError> {
        let mark = mark_of(which_file(&self.db_path), &self.prefix).unwrap_or(self.random_mark);
        let header = LtxHeader { mark, ..LtxHeader::decode(ltx)? };
        ltx[..LTX_HEADER_SIZE].copy_from_slice(&header.encode());
        Ok(header)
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
            .filter(|put| header.is_the_same_upload(&put.sent));
        // Attempts with the same content are the same transaction. The newest knows most.
        match ours.next_back() {
            Some(landed) => {
                self.below = self.own.replace(OwnCommit(header)).filter(|_| landed.is_delta_reset);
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
                    if sp.txid == expected_prev_txid && sp.page_size == page_size {
                        let target_len = commit_pages as usize;
                        if target_len > sp.hashes.len() {
                            let zero_hash =
                                page_content_hash16(&vec![0u8; page_size as usize]);
                            sp.hashes.resize(target_len, zero_hash);
                        } else if target_len < sp.hashes.len() {
                            sp.hashes.truncate(target_len);
                        }
                        for (pg, h) in dirty {
                            if pg >= 1 && (pg as usize) <= sp.hashes.len() {
                                sp.hashes[(pg - 1) as usize] = h;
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
        self.last_synced_change_counter = landed.next_cc;
        let wal_empty_now = std::fs::metadata(wal_path_for(&self.db_path))
            .map(|m| m.len() == 0)
            .unwrap_or(true);
        self.cleanly_truncated = landed.next_cleanly_truncated
            && wal_empty_now
            && file_stamp(&self.db_path) == landed.next_main_stamp;
        self.restarted_wal = None;
        self.behind = None;
        self.txids_since_compact += 1;
        if landed.is_full_sync {
            self.full_sync_count += 1;
        }
        if landed.is_delta_reset {
            self.delta_reset_sync_count += 1;
        }
        if self.last_wal_header.is_some() {
            self.pin_or_advance_read_mark();
        }
        // Another file can have taken its place since. A position with that one would say that it is this database.
        let now = std::mem::replace(&mut self.found, landed.file);
        self.save_position();
        self.found = now;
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
    /// Looks now and then whether the backup can still be restored, see [`Self::is_broken`]. That never changes what is uploaded. And
    /// whether it still goes on: if it doesn't, although each pass says so, the whole database is uploaded once. If that doesn't help, each
    /// pass fails until it goes on.
    pub fn sync_once(&mut self) -> Result<WalSyncReport, VfsError> {
        if !self.given_path.exists() {
            return Err(VfsError::S3(S3Error::Config(format!(
                "local sqlite file not found: {}",
                self.given_path.display()
            ))));
        }
        self.follow_link();
        if self.side_files.is_some_and(|files| files.are_of_another_database(&self.db_path)) {
            // Our connection still has the old one, and holds nothing in the new one.
            self.read_mark_conn = None;
            self.read_mark_active = false;
            self.side_files = None;
        }
        self.waits_for_an_old_wal_to_go()?;
        if let Some((why, wal, at)) = &self.standstill.refused
            && at.elapsed() < Standstill::TRY_AGAIN
            && *wal == self.start_of_the_wal()
        {
            return Err(VfsError::S3(S3Error::Config(why.clone())));
        }
        let before = self.look_before_a_pass();
        let mut result = self.sync_until_settled();
        if let (Some((hdr, counted)), Ok(report)) = (before, &result) {
            let report = report.clone();
            result = self.look_after_a_pass(&hdr, counted, report);
        }
        match &result {
            Ok(_) => self.look_if_due(),
            // Also without a standstill, for example the very first upload. In the packages, nobody would see the error.
            Err(e) => {
                if matches!(e, VfsError::Fenced) {
                    self.wants_its_cleanup = Arc::default();
                }
                if let Some(why) = Standstill::refusal(e) {
                    self.standstill.refused = Some((why.to_string(), self.start_of_the_wal(), Instant::now()));
                    self.warn(why);
                }
            }
        }
        result
    }

    /// The line on stderr, every few minutes.
    fn warn(&mut self, why: &str) {
        if self.standstill.said.is_none_or(|at| at.elapsed() >= Broken::AGAIN) {
            self.standstill.said = Some(Instant::now());
            let line = Standstill::line(&self.prefix, &self.db_path, why, self.side_files_were_exchanged());
            say_on_stderr(&line, Instant::now() + std::time::Duration::from_secs(1));
        }
    }

    /// The header of the WAL, also if it's damaged. Nothing if there is no WAL.
    fn start_of_the_wal(&self) -> Vec<u8> {
        read_up_to(&wal_path_for(&self.db_path), WAL_HEADER_SIZE as u64).unwrap_or_default()
    }

    /// How many frames of this WAL are in the bucket.
    fn uploaded_of(&self, hdr: &WalHeader) -> usize {
        let is_ours = self.last_wal_header.as_ref().is_some_and(|ours| (ours.salt1, ours.salt2) == (hdr.salt1, hdr.salt2));
        if is_ours { self.synced_wal_frames } else { 0 }
    }

    /// What SQLite counts in the WAL. Only every few seconds, and only if there is room for more than we have uploaded.
    fn look_before_a_pass(&mut self) -> Option<(WalHeader, usize)> {
        let every = self.config.look_every.unwrap_or(Standstill::LOOK_EVERY);
        let is_due = self.standstill.looks >= Standstill::LOOKS || self.standstill.looked.is_none_or(|at| at.elapsed() >= every);
        if !is_due {
            return None;
        }
        self.standstill.looked = Some(Instant::now());
        let has_room = |(hdr, len): &(WalHeader, u64)| {
            *len >= (WAL_HEADER_SIZE + (self.uploaded_of(hdr) + 1) * (WAL_FRAME_HEADER_SIZE + hdr.page_size)) as u64
        };
        let Some((hdr, _)) = read_wal_header_and_len(&wal_path_for(&self.db_path)).filter(has_room) else {
            self.standstill.looks = 0;
            return None;
        };
        let counted = committed_wal_frames(&self.db_path).ok()?;
        Some((hdr, counted))
    }

    /// After a pass that says that all is well, whatever SQLite counted before it has to be in the bucket. A commit that came since doesn't
    /// matter, and if the WAL has started over since, all of it is in the main file, or the number belongs to another WAL.
    fn look_after_a_pass(&mut self, hdr: &WalHeader, counted: usize, report: WalSyncReport) -> Result<WalSyncReport, VfsError> {
        let is_the_same = read_wal_header_and_len(&wal_path_for(&self.db_path)).is_some_and(|(now, _)| now == *hdr);
        if !is_the_same || self.uploaded_of(hdr) >= counted {
            self.standstill.looks = 0;
            return Ok(report);
        }
        self.standstill.looks += 1;
        if self.standstill.looks < Standstill::LOOKS {
            return Ok(report);
        }
        let uploaded = self.uploaded_of(hdr);
        let start = Instant::now();
        if self.standstill.last.is_none_or(|(at, took)| at.elapsed() >= took * Standstill::PAUSE) {
            tracing::warn!(prefix = %self.prefix, counted, uploaded, "the backup has stood still, although each pass found nothing new; uploading the whole database");
            // Without a place in the WAL, an ordinary pass does that. It also knows what to do if an earlier upload of ours arrives only now.
            let place = self.last_wal_header.take();
            let result = self.sync_until_settled();
            if result.is_ok() {
                let last = Some((Instant::now(), start.elapsed()));
                self.standstill = Standstill { whole_uploads: self.standstill.whole_uploads + 1, last, ..Default::default() };
            } else {
                self.last_wal_header = place;
            }
            return result;
        }
        let what = format!("the backup stands still: SQLite counts {counted} committed frames in the WAL, and only {uploaded} of them are in the bucket");
        self.warn(&format!("{what}. Uploading the whole database has only helped for a while, and is tried again later"));
        Err(VfsError::S3(S3Error::Config(what)))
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
            Some(Ok(broken)) => {
                self.broken = broken;
                // Only a few pages went up last, and the app may not write again for long. For a large database, a whole upload repairs it.
                let is_large = self.last_commit_pages > self.chunk_pages();
                let is_ours = |own: OwnCommit| matches!(own.look(self.store.as_ref(), &prefix_slash(&self.prefix)), Ok(Found::Ours));
                if self.is_broken() && is_large && self.last_wal_header.is_none() && self.own.is_some_and(|own| !own.0.is_chunk_commit() && is_ours(own)) {
                    self.forget_what_is_uploaded();
                }
            }
            // It got no answer. That says nothing, neither good nor bad. So the next one is due in a minute, also if nobody writes until then.
            Some(Err(TryRecvError::Disconnected)) => self.looked = self.looked.map(|(at, _)| (at, 0)),
            None => {}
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
            if self.encryption_key.is_none() && result.as_ref().is_ok_and(|done| done.bytes_uploaded > 0) {
                let envelope = std::env::var("LITEBUCKET_ENCRYPTION_ENVELOPE").is_ok_and(|on| is_truthy_flag(&on));
                let bucket = self.store.bucket_scope().unwrap_or_default();
                say_that_it_is_in_clear_text(&bucket, &self.prefix, self.tenant_key_id.as_deref(), envelope, key_is_empty(), false);
            }
            return result;
        }
    }

    fn is_another_file(&self) -> bool {
        let file = which_file(&self.db_path);
        !self.is_unsteady && self.found.is_some() && file != self.found && file == which_file(&self.db_path)
    }

    /// Some network drives give a file another number each time, or every now and then. Without this, all of it would go up each time.
    fn look_if_the_numbers_are_steady(&mut self) {
        let now = [which_file(&self.db_path), file_stamp(&self.db_path)];
        let only_the_number = self.last_seen.replace(now).is_some_and(|last| last[0] != now[0] && last[1] == now[1]);
        if !self.is_unsteady && only_the_number && self.renumbered.replace(Instant::now()).is_some_and(|then| then.elapsed().as_secs() < 30) {
            // If it waits already, that was for nothing. If somebody has put something there after all, the contents show it.
            (self.is_unsteady, self.waits) = (true, None);
            let db = in_quotes(&self.db_path.display().to_string());
            let line = format!("{db} gets another file number again and again, although it's the same file. So if you put another file in its place, stop the replicator first: it might not notice");
            say_on_stderr(&line, Instant::now() + std::time::Duration::from_secs(1));
        }
    }

    /// Whether another database lies there since the last look: another file, or somebody has written into the same one, for example with `cp`. Whoever has just opened it, and hears
    /// `false`, has opened the right one, and that stays so whatever takes its place later. Only a `cp` into the same file would still meet them.
    ///
    /// Another file always counts as another database. Nobody can prove that it's only a copy: an app can have copied the old `-wal` into it already, or it can be a backup from just
    /// before. As long as it's the same one, only a checkpoint writes into it in WAL mode. So it has what the last checkpoints have copied. If there is nothing to compare, it must not have
    /// changed at all: SQLite notes how far a checkpoint wants to get before it writes the first page.
    ///
    /// Costs nothing as long as the file is as it was and the WAL hasn't started over. But two writes in a row can leave the same time, see [`settled_file_stamp`].
    fn is_another_database(&mut self) -> bool {
        if self.main.is_some() && self.is_another_file() {
            return true;
        }
        let (stamp, wal_path) = (file_stamp(&self.db_path), wal_path_for(&self.db_path));
        let Some(stamp) = stamp else { return false };
        let has_the_same_time = self.main.is_some_and(|(then, ..)| then == stamp);
        let is_settled = is_settled(stamp);
        // Without a WAL, or with another one, nothing old can get into it. And with `--passive`, there is none of our checkpoints that could do any harm.
        let old_wal = read_wal_header_and_len(&wal_path).filter(|_| self.is_unsteady || self.found_wal.is_none() || which_file(&wal_path) == self.found_wal);
        let Some((wal, _)) = old_wal.filter(|_| !self.config.passive_shadow) else {
            self.main = Some((stamp, is_settled, None));
            return false;
        };
        let checkpoints = |of: Option<Contents>| of.and_then(|of| of.checkpoints);
        let (was_settled, then) = self.main.map_or((false, None), |(_, was_settled, then)| (was_settled, then));
        if has_the_same_time && was_settled && checkpoints(then).is_some_and(|then| then.salt == (wal.salt1, wal.salt2)) {
            return false;
        }
        if let Some(hook) = self.mutants.in_a_look {
            hook(&self.db_path);
        }
        let now = contents_of(&self.db_path);
        let is_another = match now.and_then(|now| now.has_what_was_copied) {
            _ if self.main.is_none() => false,
            Some(is_right) => !is_right,
            None => !has_the_same_time && checkpoints(now).is_some() && checkpoints(then) == checkpoints(now),
        };
        if !is_another {
            // If a checkpoint has ended since we looked at the time, the two don't belong together, and its last pages would look like somebody else's.
            let is_one_moment = file_stamp(&self.db_path) == Some(stamp);
            self.main = Some((stamp, is_settled, now.map(|now| Contents { checkpoints: now.checkpoints.filter(|_| is_one_moment), ..now })));
        }
        is_another
    }

    /// If somebody puts another database in the place of this one, for example a backup, the `-wal` of the old one can still lie there for a while. SQLite would take it for the one
    /// of the new file, and our next checkpoint would write the old pages into it. So nothing happens until that one is gone, or a checkpoint of somebody else has copied pages from there
    /// into the new file: then an app uses both together, and the backup has what it sees.
    ///
    /// If somebody has another file open, all of it goes up at once, as they see it. But it can also be somebody who only looks at a file that is about to get its own `-wal`. So we write
    /// nothing into it before that. That somebody writes into the `-wal` says nothing: it can be an app that still runs with the old file, and is about to be started again.
    ///
    /// The same if it's still the same file, and nobody can tell whether somebody has copied another one over it or has only set its time (`touch`). There, the next commit shows that an app
    /// uses this file with this `-wal`.
    fn waits_for_an_old_wal_to_go(&mut self) -> Result<(), VfsError> {
        self.look_if_the_numbers_are_steady();
        let (wal_path, file, is_another_file) = (wal_path_for(&self.db_path), which_file(&self.db_path), self.is_another_file());
        let wal = which_file(&wal_path);
        let is_the_old_one = (self.is_unsteady || wal == self.found_wal) && file_stamp(&wal_path).is_some_and(|(_, len)| len > 0);
        let moment = |db: &Path| (file_stamp(db), read_wal_header_and_len(&wal_path).map(|(wal, _)| (wal.salt1, wal.salt2)));
        let is_decided = |db: &Path, then: Moment| !is_the_old_one || moment(db).0 != then.0 && contents_of(db).and_then(|now| now.has_what_was_copied) == Some(true);
        // If an app always changes the same pages, there is never anything to compare. But the `-wal` only starts over once all of it was copied, and somebody has the new file open.
        self.undecided_since = self.undecided_since.filter(|(then, frames)| {
            let has_written = frames.is_some_and(|frames| contents_of(&self.db_path).is_some_and(|now| now.frames > frames));
            !has_written && moment(&self.db_path).1 == then.1 && !is_decided(&self.db_path, *then)
        });
        if self.waits.is_none() && is_the_old_one && self.is_another_database() {
            let is_sure = is_another_file || contents_of(&self.db_path).is_some_and(|now| now.has_what_was_copied.is_some());
            self.waits = Some((Instant::now(), moment(&self.db_path), is_sure));
        }
        if self.waits.is_some() || is_another_file {
            // The app couldn't turn on WAL mode in the new one as long as we have it open.
            self.read_mark_conn = None;
            self.read_mark_active = false;
            self.side_files = None;
        }
        if let Some((since, then, is_sure)) = self.waits.filter(|(_, then, _)| !is_decided(&self.db_path, *then)) {
            let is_open = somebody_has_it_open(&self.db_path) == Some(true);
            let look = contents_of(&self.db_path);
            let can_tell = !is_another_file && look.is_none_or(|now| now.has_what_was_copied.is_some());
            if can_tell || !is_open {
                // Mostly it's over in a moment. Nobody has to read a warning for that.
                let is_new = since.elapsed() < std::time::Duration::from_secs(5);
                let fetches = self.fetches_the_old_one();
                return Err(VfsError::S3(S3Error::Config(match is_new {
                    true => format!("another file has just taken the place of {}, so nothing is uploaded for a moment", in_quotes(&self.db_path.display().to_string())),
                    false => old_wal_line(&self.db_path, (is_open && self.current_txid > 0).then_some(&*fetches), is_sure),
                })));
            }
            self.undecided_since = Some((then, look.filter(|_| !is_another_file).map(|now| now.frames)));
        }
        if self.waits.take().is_some() || is_another_file {
            // Not only what comes from now on: the backup has the old one.
            (self.is_replaced, self.file, self.main) = (true, None, None);
            self.forget_the_place();
        }
        let is_new = !self.is_unsteady && (self.found, self.found_wal) != (file, wal);
        (self.found, self.found_wal) = (file, wal);
        if is_new || self.main.is_none() {
            // The first look at these two only notes what they look like.
            self.main = None;
            self.is_another_database();
        }
        Ok(())
    }

    fn forget_the_place(&mut self) {
        self.last_wal_header = None;
        self.cleanly_truncated = false;
        self.last_main_mtime_and_len = None;
        for put in &mut self.unanswered_puts {
            put.next_wal_header = None;
            put.next_cleanly_truncated = false;
            put.next_main_stamp = None;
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
        self.side_files = None;
        (self.found, self.found_wal, self.main, self.waits) = (None, None, None, None);
        (self.is_replaced, self.undecided_since, self.last_seen) = (false, None, None);
        self.forget_the_place();
    }

    fn sync_once_inner(&mut self) -> Result<WalSyncReport, VfsError> {
        let wal_path = wal_path_for(&self.db_path);

        // An upload without an answer may have arrived since. Look before we upload the same frames
        // again. If there is nothing yet, it can still arrive.
        if self.settle_unanswered_puts()? == NextTransaction::SomebodyElses {
            return Err(VfsError::Fenced);
        }
        self.is_ours_below()?;

        // Discover existing remote head in O(1) S3 calls if we haven't bootstrapped yet (NEVER
        // swallow S3 errors here or a transient network blip could attempt to bootstrap at txid=1!)
        if self.current_txid == 0 {
            match discover_remote_head_with_store(&self.store, &self.prefix, self.encryption_key.as_ref()) {
                Ok(Some(_)) if self.config.only_a_new_name => return Err(VfsError::Fenced),
                Ok(Some(RemoteHead { txid, commit_pages, compacted, cannot_be_restored, first_piece })) => {
                    let last = read_persisted_position(&self.position_file_path()).filter(|pos| pos.prefix == self.prefix.trim_matches('/'));
                    let commit_pages = match (commit_pages, &last) {
                        (Ok(pages), _) => pages,
                        // Nobody can read our last commit any more, but it was of this very file. So everything goes up once more.
                        (Err(_), Some(pos)) if pos.txid == txid && pos.file.is_some() && pos.file == self.found => pos.commit_pages,
                        // Otherwise, nobody knows what that would replace.
                        (Err(e), _) => return Err(e),
                    };
                    // Too many open files, or half a file. The next pass has to compare, not to go on.
                    let Some(local_pages) = local_db_committed_pages(&self.db_path) else {
                        return Err(VfsError::S3(S3Error::Config(format!(
                            "'{}' can't be read now, so nothing of it is uploaded. The next pass looks again",
                            self.db_path.display()
                        ))));
                    };
                    // Cold-start anti-clobber guard: refuse to silently overwrite a populated
                    // remote production DB with a brand-new tiny/empty local SQLite file (e.g.
                    // fresh migrations before restore, or accidental dev laptop run).
                    let fresh_vs_populated = local_pages <= 64 && local_pages.saturating_mul(4) < commit_pages;
                    let tx1_tiny_vs_populated = txid == 1 && local_pages <= 16 && local_pages < commit_pages;
                    let is_refused = txid >= 1 && commit_pages >= 8 && (fresh_vs_populated || tx1_tiny_vs_populated);
                    if self.config.only_if_refused && !is_refused {
                        return Err(self.is_not_refused());
                    }
                    if is_refused && !self.config.allow_destructive_shrink {
                        self.refused_at = txid;
                        return Err(VfsError::S3(S3Error::Config(format!(
                            "refusing to overwrite populated remote DB '{}' (txid={txid}, {commit_pages} pages) with tiny/empty local DB \
                             ({local_pages} pages). That lasts only until the local DB has grown, past 64 pages at the latest: then it \
                             replaces the backup. So stop the app at once. To get the backup back, stop the replicator, too, move the local \
                             file away together with its -wal, -shm and -litebucket-pos.json, and start again (in tenants_dir or with \
                             --passive, pull it yourself). If the local DB is the right one, {}",
                            self.prefix,
                            self.how_to_keep_the_local_one()
                        ))));
                    }
                    // It can't be opened right now, for example because too many files are open. That says nothing about the position, but
                    // it would look wrong, and the whole database would go up. The next pass looks again.
                    let header = read_db_header(&self.db_path).map(|(header, _)| header);
                    if header.is_none() && file_stamp(&self.db_path).is_some_and(|(_, len)| len > 0) {
                        return Err(VfsError::S3(S3Error::Config(format!("can't read {} right now", self.db_path.display()))));
                    }
                    self.current_txid = txid;
                    self.first_piece = first_piece;
                    self.from_before = txid.saturating_sub(compacted);
                    self.last_commit_pages = commit_pages;
                    // Whoever is killed right after an upload is behind by one as well. But then the file has that commit.
                    let is_behind = |pos: &PersistedWalPosition| pos.txid + 1 < txid || (pos.txid < txid && self.stands_at(pos, &wal_path));
                    self.behind = last.as_ref().filter(|pos| is_behind(pos)).map(|pos| pos.txid);
                    // If this start is killed after its upload as well, the next one is behind by two. So note that this commit was ours, but
                    // no place in the file, and not which file: nobody has compared that.
                    if let Some(pos) = last.as_ref().filter(|pos| pos.txid < txid && self.behind.is_none() && self.config.persist_position) {
                        let ours = PersistedWalPosition { txid, main_mtime_nanos: None, file: Some((0, 0)), ..pos.clone() };
                        let _ = write_persisted_position_atomic(&self.position_file_path(), &ours);
                    }
                    let last = last.filter(|pos| pos.txid == txid);
                    let same_wal = last.as_ref().is_some_and(|pos| is_the_same_wal(pos, &wal_path));
                    self.file = last.and_then(|pos| pos.file.or(self.found));
                    self.maybe_another = !self.try_hydrate_from_persisted_position(txid, commit_pages, &wal_path, header) && !same_wal;
                    self.try_load_page_hashes(txid, commit_pages);
                    self.begin_anew_after = cannot_be_restored.then_some(txid);
                }
                Ok(None) | Err(VfsError::S3(S3Error::NotFound(_))) if self.config.only_if_refused => return Err(self.is_not_refused()),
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

        // Case 1: Brand-new S3 prefix -> bootstrap cleanly as txid=1 (pin read-mark after!).
        if self.current_txid == 0 {
            let parsed_wal = committed_wal(&self.db_path);
            if parsed_wal.is_none() {
                self.warn_if_not_wal_mode();
            }
            let before = self.unanswered_puts.clone();
            return match self.upload_full_frame(1, parsed_wal.as_ref(), "bootstrap") {
                // Until a commit of ours is confirmed, nobody can tell whose name this is. Somebody else can have begun at the same moment, and the
                // next pass would take their backup for an older one of its own, and replace it. So a 409 ends it here, like a 412.
                //
                // Like after a 412, this upload isn't remembered: otherwise we'd look for it now, and if that look fails, its error would let the next
                // pass begin. An earlier one that heard a 503 or nothing stays remembered. It can have landed, and then the backup is ours.
                Err(VfsError::S3(e)) if self.current_txid == 0 && e.is_refused_for_now() => {
                    self.unanswered_puts = before;
                    Err(VfsError::Fenced)
                }
                done => done,
            };
        }
        if let Some(unusable) = self.begin_anew_after {
            return self.begin_anew(unusable);
        }

        // Fast 32-byte header + file length probe (O(1) — zero full-WAL allocation!).
        if let Some((mut hdr, wal_len)) = read_wal_header_and_len(&wal_path) {
            let same_salt = self
                .last_wal_header
                .as_ref()
                .map(|prev| prev.salt1 == hdr.salt1 && prev.salt2 == hdr.salt2)
                .unwrap_or(false);

            // Fast path A: Continuing on the exact same WAL salt!
            if same_salt {
                if self.synced_wal_frames == 0 {
                    // If the first transaction in this WAL is taken back, the next connection writes the header again, with the same salts.
                    self.last_wal_header = Some(hdr.clone());
                    self.running_wal_cksum = (hdr.cksum1, hdr.cksum2);
                }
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
                    let compacted = self.reap_bg_compaction();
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
                let mut counted = committed_wal_frames(&self.db_path)?;
                while counted < self.synced_wal_frames
                    && Instant::now() < give_up
                    && read_wal_header_and_len(&wal_path).is_some_and(|(now, _)| now == hdr)
                {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                    counted = committed_wal_frames(&self.db_path)?;
                }

                // Seek directly to `synced_wal_frames` and verify ONLY newly appended tail frames!
                if let Some((new_frames, new_cksum)) = read_wal_tail_frames(
                    &wal_path,
                    &hdr,
                    self.synced_wal_frames,
                    self.running_wal_cksum,
                    counted,
                ) {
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
                        let compacted = self.reap_bg_compaction();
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
                    return self.ship_incremental_frames(&hdr, &new_frames, new_cksum);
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
                && file_stamp(&self.db_path) == self.last_main_mtime_and_len
                && let Some((new_frames, new_cksum)) = read_wal_tail_frames(
                    &wal_path,
                    &hdr,
                    0,
                    (hdr.cksum1, hdr.cksum2),
                    committed_wal_frames(&self.db_path)?,
                )
            {
                self.cleanly_truncated = false;
                self.restarted_wal = None;
                self.last_wal_header = Some(hdr.clone());
                self.synced_wal_frames = 0;
                self.running_wal_cksum = (hdr.cksum1, hdr.cksum2);
                if new_frames.is_empty() {
                    self.pin_or_advance_read_mark();
                    let compacted = self.reap_bg_compaction();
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
                return self.ship_incremental_frames(&hdr, &new_frames, new_cksum);
            }

            // Uncontrolled WAL salt rotation (e.g., external checkpoint or first run resuming
            // an existing S3 prefix): safely upload monotonic full state at current_txid + 1.
            let is_known = self.last_wal_header.is_some();
            self.say_whole_upload(if is_known { "somebody else has started its WAL over since the last upload" } else { "the place in its WAL is lost" });
            self.cleanly_truncated = false;
            self.restarted_wal = None;
            let parsed_wal = committed_wal(&self.db_path);
            let next_txid = self.current_txid + 1;
            return self.upload_full_frame(next_txid, parsed_wal.as_ref(), "wal_reset_sync");
        }

        // Case 3: No active WAL (either cleanly truncated awaiting next write, or DELETE journal mode).
        // Always verify `cur_stamp == self.last_main_mtime_and_len` (and `is_some()`) so neither
        // an external checkpoint nor a non-lossless controlled checkpoint (`last_main_mtime_and_len = None`)
        // can ever be misclassified as a `noop`.
        let cur_stamp = file_stamp(&self.db_path);
        if cur_stamp.is_some()
            && cur_stamp == self.last_main_mtime_and_len
            && (self.cleanly_truncated || self.last_wal_header.is_none())
        {
            let compacted = self.reap_bg_compaction();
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
        self.say_whole_upload("it has changed, and it has no WAL that says where");
        self.cleanly_truncated = false;
        self.restarted_wal = None;
        self.warn_if_not_wal_mode();
        let next_txid = self.current_txid + 1;
        self.upload_full_frame(next_txid, None, "wal_reset_sync")
    }

    fn upload_incremental_batch(
        &mut self,
        hdr: &WalHeader,
        new_frames: &[WalFrame],
        new_cksum: (u32, u32),
    ) -> Result<(usize, usize), VfsError> {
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
        let pre_upload_stamp = file_stamp(&self.db_path);
        let mut ltx_bytes = encode_ltx_entries_with_key(
            LTX_FLAG_INCREMENTAL,
            hdr.page_size as u32,
            commit_pages,
            next_txid,
            next_txid,
            now_ms,
            &entries,
            self.encryption_key.as_ref(),
        )?;
        let sent = self.mark_as_ours(&mut ltx_bytes)?;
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
                    file: self.found,
                    sent,
                    commit_pages,
                    next_wal_header: self.last_wal_header.clone(),
                    next_synced_wal_frames: self.synced_wal_frames + new_frames.len(),
                    next_running_wal_cksum: new_cksum,
                    next_main_stamp: pre_upload_stamp,
                    next_cc: latest_cc,
                    next_cleanly_truncated: false,
                    is_full_sync: false,
                    is_delta_reset: false,
                    hash_update,
                });
            }
            return Err(map_put_err(e));
        }

        // From here on we keep our place in the WAL.
        if !self.config.passive_shadow {
            self.synced_page_hashes = None;
        }
        if let Some(ref mut sp) = self.synced_page_hashes {
            if sp.txid + 1 == next_txid && sp.page_size == hdr.page_size as u32 {
                let target_len = commit_pages as usize;
                if target_len > sp.hashes.len() {
                    let zero_hash = page_content_hash16(&vec![0u8; hdr.page_size]);
                    sp.hashes.resize(target_len, zero_hash);
                } else if target_len < sp.hashes.len() {
                    sp.hashes.truncate(target_len);
                }
                for (pg, data) in &entries {
                    if *pg >= 1 && (*pg as usize) <= sp.hashes.len() {
                        sp.hashes[(*pg - 1) as usize] = page_content_hash16(data);
                    }
                }
                sp.txid = next_txid;
            } else {
                self.synced_page_hashes = None;
            }
        }

        self.current_txid = next_txid;
        self.own = Some(OwnCommit(sent));
        self.last_commit_pages = commit_pages;
        self.synced_wal_frames += new_frames.len();
        self.running_wal_cksum = new_cksum;
        self.last_main_mtime_and_len = pre_upload_stamp;
        self.last_synced_change_counter = latest_cc;
        self.txids_since_compact += 1;
        self.save_position();
        Ok((entries.len(), bytes_uploaded))
    }

    fn ship_incremental_frames(
        &mut self,
        hdr: &WalHeader,
        new_frames: &[WalFrame],
        new_cksum: (u32, u32),
    ) -> Result<WalSyncReport, VfsError> {
        let (pages_shipped, bytes_uploaded) =
            self.upload_incremental_batch(hdr, new_frames, new_cksum)?;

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

    /// Up to v0.8.1, `replicate` took the commits of a database below its `ltx/` for its own and went on counting after them. In the
    /// bucket that looks like a database with the rows of both, so nobody can restore it. We have the right file: it is uploaded
    /// once more, as a version that needs no commit before it. That takes a manifest.
    fn begin_anew(&mut self, unusable: u64) -> Result<WalSyncReport, VfsError> {
        tracing::warn!(prefix = %self.prefix, "nobody can restore the backup that is in the bucket; uploading the whole database once more");
        let report = self.upload_full_frame(self.current_txid + 1, None, "bootstrap")?;
        if Newest::read(self.store.as_ref(), &prefix_slash(&self.prefix))?.txid <= unusable {
            let why = format!("nobody can restore the backup '{}' yet: its new manifest didn't arrive. The next pass tries again", self.prefix);
            return Err(VfsError::S3(S3Error::Config(why)));
        }
        self.begin_anew_after = None;
        Ok(report)
    }

    fn upload_full_frame(
        &mut self,
        target_txid: u64,
        parsed_wal: Option<&CommittedWal>,
        mode: &str,
    ) -> Result<WalSyncReport, VfsError> {
        self.upload_full_frame_inner(target_txid, parsed_wal, mode, true)
    }

    /// Somebody may have copied another database into the same file while nobody looked, for example an older copy of this one. Then most of
    /// the pages that were uploaded last are others. But if the last two uploads were whole ones, and as different, that is usual here.
    fn has_the_last_pages_of_the_backup(&self, now: &[(u32, Vec<u8>)]) -> Result<bool, VfsError> {
        self.last_commits().are_mostly_in(&|pgno, page| now.binary_search_by_key(&pgno, |now| now.0).is_ok_and(|at| now[at].1 == page))
    }

    fn last_commits(&self) -> LastCommits {
        LastCommits { store: Arc::clone(&self.store), folder: format!("{}ltx/", prefix_slash(&self.prefix)), txid: self.current_txid, first_piece: self.first_piece.clone(), key: self.encryption_key.clone() }
    }

    /// The same for a file that `replicate` doesn't know: it has no position, and can be a restored copy of this backup or another database. That isn't
    /// needed for the upload, so nobody waits for the answer. If the bucket gives none, nothing is said. `now`: a hash of each page.
    fn say_if_it_looks_like_another(&mut self, now: Option<&Vec<[u8; 16]>>) {
        let old = self.current_txid;
        let Some(now) = now.filter(|_| old > 0 && old != self.replaced && self.begin_anew_after.is_none()) else { return };
        self.replaced = old;
        let (last, line, path, now) = (self.last_commits(), self.line_about_the_takeover(), quoted_path(&self.db_path), now.clone());
        let mark = mark_of(which_file(&self.db_path), &self.prefix);
        one_after_the_other(Box::new(move || {
            // With our mark, it's from this very file, and only the position is gone. Another mark says nothing: a restored copy has one, too.
            let Some(newest) = last.newest().filter(|newest| Some(newest.mark) != mark) else { return };
            let is_there = |pgno: u32, page: &[u8]| now.get(pgno as usize - 1).is_some_and(|hash| *hash == page_content_hash16(page));
            // An app that writes the same few pages all the time has changed all of these since. So the quiet pages have to be others, too.
            if !matches!(last.are_mostly_in(&is_there), Ok(false)) || !matches!(last.has_nothing_of_the_base(&is_there), Ok(true)) {
                return;
            }
            let Some(at) = chrono::DateTime::from_timestamp_millis(newest.timestamp_ms) else { return };
            let at = at.format("%Y-%m-%d %H:%M UTC");
            let what = format!(
                "THIS BACKUP IS BEING REPLACED by {path}, which looks like another database: most pages that the backup's last commits wrote (the \
                 newest at {at}) are different in it"
            );
            say_on_stderr(&line(&what, "If that is wrong", "old"), Instant::now() + std::time::Duration::from_secs(1));
        }));
    }
    fn upload_full_frame_inner(
        &mut self,
        target_txid: u64,
        parsed_wal: Option<&CommittedWal>,
        mode: &str,
        allow_post_checkpoint: bool,
    ) -> Result<WalSyncReport, VfsError> {
        // For initial txid=1 without an active WAL overlay, reuse our streaming chunked pusher
        // (supports multi-GB files with 4-worker parallel upload!).
        // Never use this shortcut in `passive_shadow` mode because `push_sqlite_file_with_store_opts`
        // issues `PRAGMA wal_checkpoint(TRUNCATE)`; fall through to the 100% read-only `BEGIN DEFERRED`
        // streaming snapshot uploader instead.
        if !self.config.passive_shadow
            && target_txid == 1
            && parsed_wal.map(|(_, f, _)| f.is_empty()).unwrap_or(true)
        {
            self.release_read_mark();
            let pre_upload_stamp = self.settled_stamp();
            let rep = push_sqlite_file_with_store_opts(
                Arc::clone(&self.store),
                &self.prefix,
                &self.db_path,
                false,
                self.encryption_key.clone(),
            )?;
            self.current_txid = rep.txid;
            self.last_commit_pages = rep.commit_pages;
            self.last_wal_header = parsed_wal.map(|(h, _, _)| h.clone());
            self.synced_wal_frames = parsed_wal.map(|(_, f, _)| f.len()).unwrap_or(0);
            self.running_wal_cksum = parsed_wal.map(|(_, _, c)| *c).unwrap_or((0, 0));
            self.last_main_mtime_and_len = pre_upload_stamp;
            self.last_synced_change_counter = read_change_counter(&self.db_path);
            let wal_empty_after_push = std::fs::metadata(wal_path_for(&self.db_path))
                .map(|m| m.len() == 0)
                .unwrap_or(true);
            self.cleanly_truncated = self.last_wal_header.is_none()
                && wal_empty_after_push
                && file_stamp(&self.db_path) == pre_upload_stamp;
            self.restarted_wal = None;
            self.full_sync_count += 1;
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
        let snapshot = LocalSnapshot::open(&self.db_path, self.how_to_stamp());
        // If it's refused, nothing changes for the app: SQLite must not copy frames now that nobody can read after a crash.
        if !snapshot.as_ref().is_err_and(|e| Standstill::refusal(e).is_some()) {
            self.release_read_mark();
        }
        let snapshot = snapshot?;
        if self.is_another_database() {
            let why = format!("another file has taken the place of {} during the upload, so nothing of it was uploaded. The next pass looks at the new one", in_quotes(&self.db_path.display().to_string()));
            return Err(VfsError::S3(S3Error::Config(why)));
        }
        let next_wal_header = snapshot.wal.as_ref().map(|w| w.header.clone());
        let next_synced_frames = snapshot.wal.as_ref().map_or(0, |w| w.frames);
        let next_wal_cksum = snapshot.wal.as_ref().map_or((0, 0), |w| w.cksum);
        let page_size = snapshot.page_size;
        let file_len = snapshot.file_len;
        let commit_pages = snapshot.commit_pages;
        let latest_cc = Some(snapshot.change_counter);
        let chunk_pages = self.chunk_pages();
        let now_ms = Utc::now().timestamp_millis();
        let pfx = prefix_slash(&self.prefix);

        // Our place in the WAL is gone. An app that closes its database after each write takes the WAL along (PHP does that for each
        // request), and with `--passive`, somebody else makes the checkpoints (Litestream). So compare each page with what was uploaded
        // last, and upload only those that have changed.
        let same_file = self.file == which_file(&self.db_path);
        let mut precomputed_hashes: Option<Vec<[u8; 16]>> = None;
        if mode == "wal_reset_sync"
            // Another file can be another database, and a backup with a part missing only gets whole again with all pages.
            && same_file
            && !self.is_broken()
            && self.synced_page_hashes.is_some()
            && self.is_ours(self.own)?
            && let Some(ref prev_sp) = self.synced_page_hashes
            && prev_sp.page_size == page_size as u32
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
                if let Some(hook) = self.mutants.while_comparing {
                    hook(&self.db_path);
                }
                let last = (first + READ_PAGES - 1).min(commit_pages);
                for (pg, page) in snapshot.read_pages(first, last)? {
                    let h = page_content_hash16(&page);
                    new_hashes.push(h);
                    let changed = (pg as usize) > prev_sp.hashes.len()
                        || prev_sp.hashes[(pg - 1) as usize] != h;
                    if changed && !too_many_changes {
                        if changed_entries.len() >= delta_page_limit {
                            too_many_changes = true;
                            changed_entries.clear();
                        } else {
                            changed_entries.push((pg, page));
                        }
                    }
                }
            }

            if !too_many_changes {
                let pre_upload_stamp = snapshot.finish()?;

                if changed_entries.is_empty() && commit_pages == self.last_commit_pages {
                    self.last_wal_header = next_wal_header.clone();
                    self.synced_wal_frames = next_synced_frames;
                    self.running_wal_cksum = next_wal_cksum;
                    self.last_main_mtime_and_len = pre_upload_stamp;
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

                let mut ltx_bytes = encode_ltx_entries_with_key(
                    LTX_FLAG_INCREMENTAL,
                    page_size as u32,
                    commit_pages,
                    target_txid,
                    target_txid,
                    now_ms,
                    &changed_entries,
                    self.encryption_key.as_ref(),
                )?;
                let sent = self.mark_as_ours(&mut ltx_bytes)?;
                let key = format!("{pfx}ltx/{target_txid:016x}.ltx");
                let len = ltx_bytes.len();
                if let Err(e) = self.store.put_if_none_match(&key, ltx_bytes) {
                    if !matches!(e, S3Error::PreconditionFailed(_)) {
                        self.remember_unanswered_put(PendingAmbiguousPut {
                            txid: target_txid,
                            file: self.found,
                            sent,
                            commit_pages,
                            next_wal_header: next_wal_header.clone(),
                            next_synced_wal_frames: next_synced_frames,
                            next_running_wal_cksum: next_wal_cksum,
                            next_main_stamp: pre_upload_stamp,
                            next_cc: latest_cc,
                            next_cleanly_truncated: next_wal_header.is_none(),
                            is_full_sync: false,
                            is_delta_reset: true,
                            hash_update: Some(AmbiguousPageHashUpdate::Full(SyncedPageHashes {
                                txid: target_txid,
                                page_size: page_size as u32,
                                hashes: new_hashes,
                            })),
                        });
                    }
                    return Err(map_put_err(e));
                }

                let pages_shipped = changed_entries.len();
                self.below = self.own.replace(OwnCommit(sent));
                self.current_txid = target_txid;
                self.last_commit_pages = commit_pages;
                self.last_wal_header = next_wal_header.clone();
                self.synced_wal_frames = next_synced_frames;
                self.running_wal_cksum = next_wal_cksum;
                self.last_main_mtime_and_len = pre_upload_stamp;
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
                self.synced_page_hashes = Some(SyncedPageHashes {
                    txid: target_txid,
                    page_size: page_size as u32,
                    hashes: new_hashes,
                });
                self.save_position();
                self.save_page_hashes();
                if !self.is_ours_below()? {
                    return self.upload_full_frame(self.current_txid + 1, None, "wal_reset_sync");
                }
                if self.last_wal_header.is_some() {
                    self.pin_or_advance_read_mark();
                }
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

            // Too many pages have changed (`VACUUM`). So everything goes up, and the hashes are the same.
            precomputed_hashes = Some(new_hashes);
        }

        // Most apps keep their database open after the first upload, and then nobody needs them.
        let compute_hashes_in_full_path = (self.config.passive_shadow || self.current_txid > 0) && precomputed_hashes.is_none();
        let mut built_hashes: Option<Vec<[u8; 16]>> = precomputed_hashes;
        let pre_upload_stamp;
        let (bytes_uploaded, sent) = if commit_pages <= chunk_pages && self.begin_anew_after.is_none() {
            let entries = snapshot.read_pages(1, commit_pages)?;
            if compute_hashes_in_full_path {
                built_hashes = Some(
                    entries
                        .iter()
                        .map(|(_, data)| page_content_hash16(data))
                        .collect(),
                );
            }
            pre_upload_stamp = snapshot.finish()?;
            // If this isn't the file that was uploaded last, it can be another database, which takes the place of the backup. Cleanup never
            // merges anything with a snapshot, so the state before it can be restored for as long as the retention says. A large database
            // goes up in pieces anyway, and nothing is merged with those either.
            let goes_on = || same_file && (!self.maybe_another || self.has_the_last_pages_of_the_backup(&entries).unwrap_or(false));
            let replaces = self.current_txid > 0 && !goes_on();
            // Only then does the old state stay, and the line can say until when.
            if replaces {
                self.say_if_it_takes_over(commit_pages, same_file);
            }
            if !same_file {
                self.say_if_it_looks_like_another(built_hashes.as_ref());
            }
            let mut ltx_bytes = encode_ltx_entries_with_key(
                if replaces && self.config.retain_duration_secs > 0 { LTX_FLAG_SNAPSHOT } else { LTX_FLAG_INCREMENTAL },
                page_size as u32,
                commit_pages,
                target_txid,
                target_txid,
                now_ms,
                &entries,
                self.encryption_key.as_ref(),
            )?;
            let sent = self.mark_as_ours(&mut ltx_bytes)?;
            let key = format!("{pfx}ltx/{target_txid:016x}.ltx");
            let len = ltx_bytes.len();
            if let Err(e) = self.store.put_if_none_match(&key, ltx_bytes) {
                if !matches!(e, S3Error::PreconditionFailed(_)) {
                    let hash_update = built_hashes.map(|hashes| {
                        AmbiguousPageHashUpdate::Full(SyncedPageHashes {
                            txid: target_txid,
                            page_size: page_size as u32,
                            hashes,
                        })
                    });
                    self.remember_unanswered_put(PendingAmbiguousPut {
                        txid: target_txid,
                        file: self.found,
                        sent,
                        commit_pages,
                        next_wal_header: next_wal_header.clone(),
                        next_synced_wal_frames: next_synced_frames,
                        next_running_wal_cksum: next_wal_cksum,
                        next_main_stamp: pre_upload_stamp,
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
            (len, sent)
        } else {
            // Stream 16 MB chunks (up to 4 parallel HTTP/2 workers when supported, bounded RAM
            // even on multi-GB live DBs!), emit 1-RTT `.lbp` boot_pack + `hot_page_ranges`, then
            // atomically commit `LTX_FLAG_CHUNK_COMMIT` via `If-None-Match: *` (412 fenced!).
            let hotlist_enabled = hotlist_enabled_from_env();
            // Here the old state stays anyway.
            if !same_file || self.maybe_another {
                self.say_if_it_takes_over(commit_pages, same_file);
            }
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
                let count = end_pg - start_pg + 1;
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
                let mut results: Vec<ChunkSlot> =
                    (0..total_chunks).map(|_| Mutex::new(None)).collect();
                let first_failed = std::sync::OnceLock::new();
                std::thread::scope(|scope| {
                    for _ in 0..workers {
                        let first_failed = &first_failed;
                        let next_c = &next_c;
                        let results = &results;
                        let upload_repl_chunk = &upload_repl_chunk;
                        // Without all its chunks a pass is useless: after an error no new upload starts.
                        beside(scope, move || while first_failed.get().is_none() {
                            let c = next_c.fetch_add(1, Ordering::Relaxed) as u32;
                            if c >= total_chunks {
                                break;
                            }
                            let res = upload_repl_chunk(c);
                            if res.is_err() {
                                let _ = first_failed.set(c as usize);
                            }
                            *results[c as usize].lock() = Some(res);
                        });
                    }
                });
                if let Some(&c) = first_failed.get() {
                    results.swap(0, c); // the error to report, and before all that never started
                }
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
            pre_upload_stamp = snapshot.finish()?;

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
            let mut ltx_bytes = encode_chunk_commit_ltx(
                page_size as u32,
                commit_pages,
                target_txid,
                now_ms,
                &manifest_json,
            );
            let sent = self.mark_as_ours(&mut ltx_bytes)?;
            total_uploaded += ltx_bytes.len();
            let ltx_key = format!("{pfx}ltx/{target_txid:016x}.ltx");
            // The pieces may have taken minutes.
            self.check_that_we_are_the_first(&pfx, false)?;
            if !same_file {
                self.say_if_it_looks_like_another(built_hashes.as_ref());
            }
            if let Err(e) = self.store.put_if_none_match(&ltx_key, ltx_bytes) {
                if !matches!(e, S3Error::PreconditionFailed(_)) {
                    let hash_update = built_hashes.map(|hashes| {
                        AmbiguousPageHashUpdate::Full(SyncedPageHashes {
                            txid: target_txid,
                            page_size: page_size as u32,
                            hashes,
                        })
                    });
                    self.remember_unanswered_put(PendingAmbiguousPut {
                        txid: target_txid,
                        file: self.found,
                        sent,
                        commit_pages,
                        next_wal_header: next_wal_header.clone(),
                        next_synced_wal_frames: next_synced_frames,
                        next_running_wal_cksum: next_wal_cksum,
                        next_main_stamp: pre_upload_stamp,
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
            match self.store.get_object(&mkey) {
                Ok(existing) => {
                    let cur = serde_json::from_slice::<SnapshotManifest>(&existing.body).ok();
                    if target_txid > cur.as_ref().map_or(0, |m| m.snapshot_txid) {
                        if let Some(cur) = &cur {
                            manifest.keep_from(cur);
                        }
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
            // Whatever was missing, nobody needs it any more. And a look that is still running has begun before.
            (self.broken, self.look) = (Broken::default(), None);
            (total_uploaded, sent)
        };

        let pages_shipped = commit_pages as usize;

        self.current_txid = target_txid;
        (self.own, self.no_answer) = (Some(OwnCommit(sent)), None);
        self.last_commit_pages = commit_pages;
        self.last_wal_header = next_wal_header.clone();
        self.synced_wal_frames = next_synced_frames;
        self.running_wal_cksum = next_wal_cksum;
        self.last_main_mtime_and_len = pre_upload_stamp;
        self.last_synced_change_counter = latest_cc;
        let wal_empty_after_upload = std::fs::metadata(wal_path_for(&self.db_path))
            .map(|m| m.len() == 0)
            .unwrap_or(true);
        self.cleanly_truncated = self.last_wal_header.is_none()
            && wal_empty_after_upload
            && file_stamp(&self.db_path) == pre_upload_stamp;
        self.restarted_wal = None;
        self.maybe_another = false;
        self.behind = None;
        self.full_sync_count += 1;
        self.txids_since_compact += 1;
        self.synced_page_hashes = built_hashes.filter(|hashes| hashes.len() == commit_pages as usize).map(|hashes| SyncedPageHashes {
            txid: target_txid,
            page_size: page_size as u32,
            hashes,
        });
        self.save_page_hashes();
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
        if !checkpointed && self.last_wal_header.is_some() {
            self.pin_or_advance_read_mark();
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

/// The last commits of a backup, up to 16 of them, to compare them with a file.
struct LastCommits {
    store: Arc<dyn BlockingObjectStore>,
    folder: String,
    txid: u64,
    first_piece: Option<String>,
    key: Option<EncryptionKey>,
}

/// Whether the file has this page, with this content.
type IsThere<'a> = &'a dyn Fn(u32, &[u8]) -> bool;

/// How many of these pages are there, and of how many. Empty tables look the same in every database, so equal pages count once.
fn in_common(old: &[(u32, Vec<u8>)], is_there: IsThere) -> (usize, usize) {
    let mut contents = HashSet::new();
    let once = old.iter().filter(|(_, page)| contents.insert(page));
    let same = once.filter(|(pgno, page)| is_there(*pgno, page)).count();
    (same, contents.len())
}

fn mostly_the_same(old: &[(u32, Vec<u8>)], is_there: IsThere) -> bool {
    let (same, all) = in_common(old, is_there);
    same * 2 > all
}

impl LastCommits {
    /// Reads the first piece of the snapshot, or the first commit if there's none yet. Up to 16 MB.
    ///
    /// A restored copy that an app has written to soon has more new pages than old ones, but some old ones are left. Another database of the same app
    /// has nearly none. A small one says nothing: there, a few writes change every page.
    fn has_nothing_of_the_base(&self, is_there: IsThere) -> Result<bool, VfsError> {
        let base = self.first_piece.clone().unwrap_or_else(|| format!("{}{:016x}.ltx", self.folder, 1));
        let (_, pages) = decode_ltx_pages_with_key(&self.store.get_object(&base)?.body, self.key.as_ref())?;
        let (same, all) = in_common(&pages, is_there);
        Ok(all >= 64 && same * 16 <= all)
    }

    fn newest(&self) -> Option<LtxHeader> {
        LtxHeader::decode(&self.store.get_range(&format!("{}{:016x}.ltx", self.folder, self.txid), 0, LTX_HEADER_SIZE as u64 - 1).ok()?).ok()
    }

    fn are_mostly_in(&self, is_there: IsThere) -> Result<bool, VfsError> {
        let key = |txid| format!("{}{txid:016x}.ltx", self.folder);
        let first = self.txid.saturating_sub(16);
        match self.are_these_mostly_in(((first + 1)..=self.txid).map(key).collect(), is_there) {
            // Some have been merged, and have other names since. Without the right to list everything, Amazon S3 says 403 for a missing one.
            Err(VfsError::S3(S3Error::NotFound(_) | S3Error::Status { status: 403, .. })) => {
                // Not our own, which may have landed meanwhile.
                let commits = list_own_files_after(self.store.as_ref(), &self.folder, Some(&key(first)))?.into_iter().map(|commit| commit.key);
                self.are_these_mostly_in(commits.filter(|commit| *commit <= key(self.txid)).collect(), is_there)
            }
            known => known,
        }
    }

    /// The beginning of each of these commits, side by side. Most commits are small, so that is all of it.
    fn beginnings(&self, commits: &[String]) -> Vec<Result<bytes::Bytes, S3Error>> {
        let store = &self.store;
        let read = |commit: &String| store.get_range(commit, 0, BEGINNING - 1);
        if commits.len() < 2 || !self.store.supports_parallel_io() {
            return commits.iter().map(read).collect();
        }
        std::thread::scope(|scope| {
            let reads: Vec<_> = commits.iter().map(|commit| beside(scope, move || read(commit))).collect();
            reads.into_iter().map(|read| read.join().unwrap_or_else(|_| Err(S3Error::Config("a download has crashed".into())))).collect()
        })
    }

    /// Mostly the last commit is enough. If not, it takes a few round trips for all the others together: with many databases, each counts.
    ///
    /// One that can't be read only matters if the comparison gets there. And of a large one, up to 16 MB, only the beginning is fetched until then.
    fn are_these_mostly_in(&self, mut commits: Vec<String>, is_there: IsThere) -> Result<bool, VfsError> {
        // The last one is needed in any case, so all of it.
        let last = commits.pop().map(|last| (self.store.get_object(&last).map(|commit| commit.body), last));
        let (mut fetched, mut at_once) = (VecDeque::from_iter(last), 2);
        /// Whether it has the whole database, and its pages.
        type Commit = (bool, Vec<(u32, Vec<u8>)>);
        let mut next = || -> Result<Option<Commit>, VfsError> {
            if fetched.is_empty() {
                let batch: Vec<_> = commits.drain(commits.len().saturating_sub(at_once)..).rev().collect();
                fetched.extend(self.beginnings(&batch).into_iter().zip(batch));
                at_once = 4;
            }
            let Some((beginning, commit)) = fetched.pop_front() else { return Ok(None) };
            let mut body = beginning?;
            if body.len() as u64 == BEGINNING {
                body = self.store.get_object(&commit)?.body;
            }
            let (header, pages) = decode_ltx_pages_with_key(&body, self.key.as_ref())?;
            Ok(Some((pages.len() == header.commit_pages as usize, pages)))
        };
        let (mut last, mut numbers, mut is_whole) = (Vec::new(), HashSet::new(), false);
        while last.len() < 16
            && !is_whole
            && let Some(commit) = next()?
        {
            is_whole = commit.0;
            last.extend(commit.1.into_iter().filter(|(pgno, _)| numbers.insert(*pgno)));
        }
        last.sort_unstable_by_key(|(pgno, _)| *pgno);
        if mostly_the_same(&last, is_there) {
            return Ok(true);
        }
        let earlier = if is_whole { next()? } else { None };
        Ok(earlier.is_some_and(|(is_whole, pages)| is_whole && !mostly_the_same(&pages, &|pgno, page| last.binary_search_by_key(&pgno, |last| last.0).is_ok_and(|at| last[at].1 == page))))
    }
}

type Comparison = Box<dyn FnOnce() + Send>;

/// The one that is under way, and those that wait for it.
fn comparisons() -> &'static Mutex<VecDeque<Comparison>> {
    static ALL: PerProcess<Mutex<VecDeque<Comparison>>> = PerProcess::new();
    ALL.get_or_init(Mutex::default)
}

/// For `replicate --once`: the uploads are through, and nobody else would say what a comparison finds.
pub fn wait_for_comparisons(at_most: Duration) {
    let until = Instant::now() + at_most;
    while Instant::now() < until && !comparisons().lock().is_empty() {
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// In a thread of its own, but only one for the whole process: each of these fetches up to 16 MB, and there can be thousands of databases at a start.
/// Without a thread, nothing happens.
fn one_after_the_other(job: Comparison) {
    let waiting = comparisons();
    let is_first = {
        let mut waiting = waiting.lock();
        waiting.push_back(job);
        waiting.len() == 1
    };
    // The one that runs leaves its place taken until it's done. So whoever comes meanwhile starts no second thread.
    let run = move || {
        loop {
            let job = std::mem::replace(&mut waiting.lock()[0], Box::new(|| ()));
            // If it crashes, the others still have their turn.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
            let mut waiting = waiting.lock();
            waiting.pop_front();
            if waiting.is_empty() {
                return;
            }
        }
    };
    if is_first && std::thread::Builder::new().name("litebucket-compares".into()).spawn(run).is_err() {
        waiting.lock().clear();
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

/// The stamp of a file, once the next write is sure to change it.
///
/// Files are stamped with a clock that stands still for 1 to 10 ms at a time (always before Linux
/// 6.13, sometimes since). Two writes in a row can leave the same time, so an equal time only proves
/// that nothing was written if the clock had moved on when we looked. Git calls such entries "racily
/// clean". Whoever compares stamps later must have read the file's content *after* this returns, or
/// keep others from writing until it does.
///
/// `None`, which equals no stamp, if waiting does not help: the filesystem stores whole seconds.
pub(crate) fn settled_file_stamp(path: &Path) -> Option<(u64, u64)> {
    const SECOND: u64 = 1_000_000_000;
    let deadline = Instant::now() + std::time::Duration::from_millis(200);
    loop {
        let stamp = file_stamp(path)?;
        let (mtime, now) = (stamp.0, file_clock_now());
        // FAT counts in steps of two seconds.
        let coarse = mtime.is_multiple_of(SECOND) && now.abs_diff(mtime) <= 2 * SECOND;
        if !coarse && is_over(mtime, now) {
            return Some(stamp);
        }
        if coarse || Instant::now() >= deadline {
            return None;
        }
        wait_for_the_file_clock();
    }
}

/// A time in the future was set by a tool, or the clock was set back since. The next write gets the current time, which is another one.
fn is_over(mtime: u64, now: u64) -> bool {
    now > mtime || mtime - now > 1_000_000_000
}

/// Whether the next write is sure to change this stamp. As in [`settled_file_stamp`], but nobody waits for it. With whole seconds, it takes two of them.
fn is_settled((mtime, _): (u64, u64)) -> bool {
    let now = file_clock_now();
    is_over(mtime, now) && (!mtime.is_multiple_of(1_000_000_000) || now.abs_diff(mtime) > 2_000_000_000)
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
/// The committed frames of the WAL.
fn committed_wal(db_path: &Path) -> Option<CommittedWal> {
    let wal_path = wal_path_for(db_path);
    let counted = committed_wal_frames(db_path).unwrap_or(usize::MAX);
    parse_committed_wal_up_to(&read_wal_up_to(&wal_path, counted).ok()?, counted)
}

fn local_db_committed_pages(db_path: &Path) -> Option<u32> {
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
    if let Some((whdr, frames, _)) = committed_wal(db_path)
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
    /// Files in `tenants_dir` without a backup, because they have no place in the bucket.
    #[serde(default)]
    pub databases_left_out: usize,
    pub fenced_prefixes: Vec<String>,
    pub total_syncs: u64,
    pub total_checkpoints: u64,
    pub total_compactions: u64,
    pub total_errors: u64,
    /// How often a whole database was uploaded, also the first time.
    #[serde(default)]
    pub total_full_syncs: u64,
}

/// A server that has lost its disk starts without its tenants. Restoring them takes a person, so say so.
fn name_tenants_left_in_bucket(store: &dyn BlockingObjectStore, config: &ReplicatePoolConfig, log: &mut dyn Write) {
    let Some(folder) = config.tenants_dir.as_deref() else { return };
    let here = look_for_tenants(folder, false);
    // Each pass looks at a folder that can't be read, and has a line for it.
    if !here.found.is_empty() || !here.closed.is_empty() {
        return;
    }
    let root = format!("{}/", config.prefix_root.trim_matches('/')).trim_start_matches('/').to_string();
    let explicit = |tenant: &str| config.dbs.iter().any(|d| d.prefix.trim_matches('/') == format!("{root}{tenant}"));
    let found = store.list_prefix(&root).unwrap_or_default();
    let tenants = found.iter().filter_map(|o| o.key.strip_prefix(&root)?.split_once('/'));
    let names: BTreeSet<&str> = tenants.filter(|(t, file)| file.starts_with("ltx/") && !explicit(t)).map(|(t, _)| t).collect();
    if names.is_empty() {
        return;
    }
    let (n, dir) = (names.len(), folder.display());
    let given: Vec<PathBuf> = config.dbs.iter().map(|db| real_path(&db.path)).collect();
    if let Some(path) = could_be_a_database(folder, &given) {
        let _ = writeln!(log, "[litebucket] {n} TENANTS ARE IN THE BUCKET, BUT NO DATABASE WAS FOUND FOR THEM IN {dir}. Don't restore \
            them before you have looked at {}: that could be a database, and newer than its backup", path.display());
        return;
    }
    let some = names.into_iter().take(100).collect::<Vec<_>>().join(", ");
    let _ = writeln!(log, "[litebucket] {n} TENANTS ARE IN THE BUCKET, BUT NOT RESTORED TO {dir}: {some}. First check that this is the \
        right folder, that its volume is mounted, and which files are missing: `pull` replaces a file that is there, also a newer \
        one. Only for a tenant whose file is missing, and before the app opens it, run: \
        [ -s <its file> ] || litebucket pull --prefix {root}<tenant> -o <its file>");
}

/// Something in `dir` or below, except for `given` (real paths), that could be a database, also one that we don't take, or that can't be
/// looked at. `None`: surely nothing.
///
/// It opens nothing. Closing a file drops every lock that this process has on it, also those of an app that has the database open.
fn could_be_a_database(dir: &Path, given: &[PathBuf]) -> Option<PathBuf> {
    let is_none = |path: &Path| {
        let has_beside = |end: &str| {
            let mut name = path.as_os_str().to_owned();
            name.push(end);
            Path::new(&name).symlink_metadata().is_ok()
        };
        // SQLite writes whole pages, and the smallest one has 512 bytes.
        let has_no_pages = path.symlink_metadata().is_ok_and(|file| file.len() == 0 || file.len() % 512 != 0);
        has_no_pages && database_stem(path).is_none() && !["-wal", "-shm", "-journal"].into_iter().any(has_beside)
    };
    let is_given = |path: &Path| {
        let real = real_path(path).into_os_string();
        let after = |db: &PathBuf| real.as_encoded_bytes().strip_prefix(db.as_os_str().as_encoded_bytes()).map(<[u8]>::to_vec);
        let is_its = |end: Vec<u8>| [&b""[..], b"-wal", b"-shm", b"-journal"].contains(&&end[..]) || end.starts_with(b"-litebucket-");
        given.iter().filter_map(after).any(is_its)
    };
    let entries = match std::fs::read_dir(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        entries => entries.ok(),
    };
    let Some(entries) = entries else { return Some(dir.to_path_buf()) };
    entries.into_iter().find_map(|entry| {
        let Ok(entry) = entry else { return Some(dir.to_path_buf()) };
        let path = entry.path();
        match entry.file_type() {
            Ok(kind) if kind.is_dir() && is_the_systems(&path) => None,
            Ok(kind) if kind.is_dir() => could_be_a_database(&path, given),
            Ok(kind) if kind.is_file() && is_none(&path) => None,
            _ => Some(path).filter(|path| !is_given(path)),
        }
    })
}

/// A folder that a volume or a desktop has by itself, often only for root.
fn is_the_systems(folder: &Path) -> bool {
    folder.file_name().is_some_and(|name| name == "lost+found" || name.as_encoded_bytes().starts_with(b"."))
}

/// The name without its ending, if it ends like that of a database.
pub(crate) fn database_stem(path: &Path) -> Option<String> {
    let name = path.file_name()?.to_string_lossy().into_owned();
    let without = |end: &str| name.split_at_checked(name.len().checked_sub(end.len())?).filter(|(_, last)| last.eq_ignore_ascii_case(end));
    let (stem, _) = [".sqlite3", ".sqlite", ".db"].into_iter().find_map(without)?;
    Some(stem.to_string())
}

/// Discover per-tenant SQLite databases under `tenants_dir`.
/// Supports both flat files (`tenants/<slug>.sqlite3`, e.g. Rails `activerecord-tenanted`)
/// and nested dirs (`tenants/<slug>/main.sqlite3`, e.g. `laravel-tenanted`).
pub fn discover_tenant_dbs(tenants_dir: &Path) -> Vec<(String, PathBuf)> {
    look_for_tenants(tenants_dir, false).found
}

/// What [`look_for_tenants`] has found in `tenants_dir`.
#[derive(Default)]
struct Tenants {
    /// Each database with the name of its place in the bucket.
    found: Vec<(String, PathBuf)>,
    /// Those that can't have one, with the reason.
    left_out: Vec<(PathBuf, String)>,
    /// Other databases in the folder of a tenant, next to the one that is backed up. An app may want it like that.
    beside: Vec<PathBuf>,
    /// Folders that can't be read, with the reason: `tenants_dir` itself, or that of a tenant.
    closed: Vec<(PathBuf, std::io::Error)>,
}

/// `beside` only if somebody wants to know: a folder can have thousands of uploads.
fn look_for_tenants(tenants_dir: &Path, wants_beside: bool) -> Tenants {
    const A_LINK: &str = "it is a link, and in this folder links aren't followed";
    const A_NAME: &str = "a name in the bucket can only have small letters, digits, `-` and `_`, 63 at most, and begins with a letter or a digit";
    const IN_A_FOLDER: &str = "in the folder of a tenant, the database has to be called main.sqlite3, main.sqlite, production.sqlite3 or like the folder";
    let Tenants { mut found, mut left_out, mut beside, mut closed } = Tenants::default();
    let is_link = |path: &Path| std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink());
    // An empty one is just being created.
    let has_data = |path: &Path| std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() > 0);
    let is_gone = |e: &std::io::Error| e.kind() == std::io::ErrorKind::NotFound;
    let files = |dir: &Path| -> std::io::Result<Vec<PathBuf>> {
        let mut files: Vec<_> = match std::fs::read_dir(dir) {
            Err(e) if is_gone(&e) => return Ok(Vec::new()),
            entries => entries?.map(|entry| Ok(entry?.path())).collect::<std::io::Result<_>>()?,
        };
        files.sort();
        // Who may only read the folder sees the names in it, and nothing else.
        match files.first().map(std::fs::symlink_metadata) {
            Some(Err(e)) if !is_gone(&e) => Err(e),
            _ => Ok(files),
        }
    };
    let here = files(tenants_dir).unwrap_or_else(|e| {
        closed.push((tenants_dir.to_path_buf(), e));
        Vec::new()
    });
    for path in here {
        if path.is_dir() {
            let name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
            let tid = sanitize_tenant_id(&name);
            let own = format!("{}.sqlite3", tid.as_ref().unwrap_or(&name));
            let as_written = format!("{name}.sqlite3");
            let candidates = ["main.sqlite3", "main.sqlite", "production.sqlite3", &own, &as_written].map(|file| path.join(file));
            let db = candidates.iter().find(|file| !is_link(file) && file.is_file());
            match (tid, db) {
                // Never follow symlinks inside `--tenants-dir` (prevents arbitrary host file exfiltration).
                (_, Some(db)) if is_link(&path) => left_out.push((db.clone(), A_LINK.to_string())),
                (Ok(tid), Some(db)) => {
                    if wants_beside {
                        beside.extend(files(&path).into_iter().flatten().filter(|file| file != db && database_stem(file).is_some() && has_data(file)));
                    }
                    found.push((tid, db.clone()));
                }
                (Err(_), Some(db)) => left_out.push((db.clone(), A_NAME.to_string())),
                (_, None) => match files(&path) {
                    Ok(files) => {
                        if let Some(db) = files.into_iter().find(|file| database_stem(file).is_some() && has_data(file)) {
                            let why = if is_link(&path) || is_link(&db) { A_LINK } else { IN_A_FOLDER };
                            left_out.push((db, why.to_string()));
                        }
                    }
                    Err(_) if is_the_systems(&path) => {}
                    Err(e) => closed.push((path, e)),
                },
            }
        } else if let Some(name) = database_stem(&path) {
            match sanitize_tenant_id(&name) {
                _ if is_link(&path) => left_out.push((path, A_LINK.to_string())),
                Ok(tid) if path.is_file() => found.push((tid, path)),
                _ => left_out.push((path, A_NAME.to_string())),
            }
        }
    }
    left_out.retain(|(path, _)| has_data(path));
    found.sort_by(|a, b| a.0.cmp(&b.0));
    Tenants { found, left_out, beside, closed }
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
    cleanups: Arc<Cleanups>,
    /// How many databases may keep a connection between two passes.
    connections: usize,
    /// It has been said that there are too few files for all.
    said_too_few: bool,
    /// That a worker has crashed.
    said_crashed: Option<Instant>,
    /// How many files in `tenants_dir` have no backup because they have no place in the bucket, or folders because they can't be
    /// read, and those that were named.
    left_out: usize,
    said_left_out: HashSet<PathBuf>,
    said_closed: HashSet<PathBuf>,
    /// When we last looked for other databases in the folders of the tenants.
    looked_beside: Option<Instant>,
    /// Files whose place is another one's, with that place. Each has a note of it, for the next start.
    lost: BTreeMap<PathBuf, String>,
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
        config.prefix_root = crate::ops::real_prefix(&config.prefix_root);
        for d in &mut config.dbs {
            S3Config::validate_and_normalize_prefix(&d.prefix).map_err(VfsError::S3)?;
            d.prefix = crate::ops::real_prefix(&d.prefix);
            let clean = d.prefix.trim_matches('/').to_string();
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
            // Without a thread, nobody names them this time. That's no reason to have no backup.
            let _ = std::thread::Builder::new().spawn(move || name_tenants_left_in_bucket(store.as_ref(), &config, &mut std::io::stderr()));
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
            cleanups: Arc::default(),
            connections: crate::open_files::connections(),
            said_too_few: false,
            said_crashed: None,
            left_out: 0,
            said_left_out: HashSet::new(),
            said_closed: HashSet::new(),
            looked_beside: None,
            lost: BTreeMap::new(),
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

    /// Where the database of a tenant is in the bucket.
    fn place_of(&self, tenant: &str) -> String {
        match self.config.prefix_root.trim_matches('/') {
            "" => tenant.to_string(),
            root => format!("{root}/{tenant}"),
        }
    }

    /// Beside a file that has the same place as another one, or in the `position_dir`: it never gets that place by itself, also if the
    /// other one is gone.
    fn note_of(&self, path: &Path) -> PathBuf {
        use sha2::{Digest, Sha256};
        match &self.config.replicator.position_dir {
            Some(dir) => dir.join(format!("left-out-{}", hex::encode(&Sha256::digest(real_path(path).as_os_str().as_encoded_bytes())[..16]))),
            None => beside_real_file(path, "-litebucket-left-out"),
        }
    }

    fn has_lost(&self, path: &Path, prefix: &str) -> bool {
        // raw open: our own file.
        self.lost.get(path).is_some_and(|lost| lost == prefix) || std::fs::read_to_string(self.note_of(path)).is_ok_and(|lost| lost == prefix)
    }

    fn loses(&mut self, path: &Path, prefix: &str) {
        if self.lost.get(path).is_some_and(|lost| lost == prefix) {
            return;
        }
        let note = self.note_of(path);
        // raw open: our own file.
        if let Err(e) = std::fs::read_to_string(&note).and_then(|was| if was == prefix { Ok(()) } else { Err(std::io::ErrorKind::NotFound.into()) })
            .or_else(|_: std::io::Error| std::fs::create_dir_all(note.with_file_name("")).and_then(|()| std::fs::write(&note, prefix)))
        {
            tracing::warn!(note = %note.display(), error = %e, "couldn't note that this database has no backup; it counts until the replicator ends");
        }
        self.lost.insert(path.to_path_buf(), prefix.to_string());
    }

    /// Which of the files with the same place has it: the one that is backed up there now, or else the one that was, as the position file
    /// says, or else the one an older release would take, or else the one with exactly that name. Never one that has lost it before.
    /// `None` if there is no other.
    fn who_keeps(&self, prefix: &str, files: &[(String, PathBuf)], explicit: &HashSet<&Path>) -> Option<PathBuf> {
        if let Some(rep) = self.replicators.get(prefix) && files.iter().any(|(_, path)| rep.given_path == *path) {
            return Some(rep.given_path.clone());
        }
        let claim = |path: &Path| {
            let rep = WalReplicator::with_config(Arc::clone(&self.store), path, prefix, None, self.config.replicator.clone());
            let pos = read_persisted_position(&rep.position_file_path()).filter(|pos| pos.prefix == prefix);
            // Older releases didn't note the file.
            let is_its = pos.as_ref().is_some_and(|pos| match &pos.whose {
                Some(_) => pos.whose == file_and_folder(path),
                None => file_stamp(path).is_some_and(|stamp| pos.main_mtime_nanos.zip(pos.main_len) == Some(stamp)),
            });
            // They took the first one in the folder's own order.
            let as_before = pos.as_ref().filter(|pos| pos.whose.is_none()).and_then(|_| {
                let mut listed = std::fs::read_dir(self.config.tenants_dir.as_ref()?).ok()?.flatten();
                listed.position(|entry| path.starts_with(entry.path())).map(std::cmp::Reverse)
            });
            let is_called_so = [path.file_stem(), path.parent().and_then(Path::file_name)].contains(&Some(std::ffi::OsStr::new(&files[0].0)));
            (!explicit.contains(path), is_its, pos.map(|pos| pos.txid), as_before, is_called_so)
        };
        let mut may = files.iter().map(|(_, path)| path).filter(|path| !self.has_lost(path, prefix));
        let first = may.next()?;
        let mut rest = may.peekable();
        if rest.peek().is_none() {
            return Some(first.clone());
        }
        let mut best = (claim(first), first);
        for path in rest {
            let claim = claim(path);
            if claim > best.0 {
                best = (claim, path);
            }
        }
        Some(best.1.clone())
    }

    /// A line for each file that has had none yet. `places` are those that are taken.
    fn what_is_left_out(&self, left_out: &[(PathBuf, String)], mut places: HashSet<String>) -> Vec<(PathBuf, String)> {
        let mut lines = Vec::new();
        for (path, why) in left_out.iter().filter(|(path, _)| !self.said_left_out.contains(path)) {
            // Only an example, but one that works.
            let in_a_folder = path.parent().map(Path::to_path_buf) != self.config.tenants_dir;
            let name = if in_a_folder { path.parent().and_then(Path::file_name) } else { path.file_stem() };
            let name = name.unwrap_or_default().to_string_lossy().to_ascii_lowercase();
            let name: String = name.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '-' }).take(50).collect();
            let name = Some(name.trim_start_matches(['-', '_'])).filter(|name| !name.is_empty()).unwrap_or("tenant");
            let numbered = (2..).map(|n| self.place_of(&format!("{name}-{n}")));
            let place = std::iter::once(self.place_of(name)).chain(numbered).find(|place| !places.contains(place)).unwrap_or_default();
            let shown = path.display().to_string();
            // `--db` ends the path at the first `=`, and the variable the entry at a comma.
            let how = if shown.contains(|c: char| c == '=' || c == ',' || c.is_control()) {
                format!("give it a place of its own in `dbs` in your code, for example {place}, or another name.")
            } else {
                format!(
                    "give it a place of its own, for example {shown}={place}: with --db, in LITEBUCKET_REPLICATE_DBS, or in `dbs` in your code. \
                     With the first two, the folder and all other databases have to be named as well, or they lose their backup: see \
                     \"Customers without a backup\" in the README."
                )
            };
            let shown: String = shown.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
            lines.push((path.clone(), format!("NO BACKUP of {shown}: {why}. To back it up, {how}")));
            places.insert(place);
        }
        lines
    }

    /// One line for all of them, and once for each folder: temporary files come and go there.
    fn what_is_beside(&self, beside: &[PathBuf]) -> Option<String> {
        let some = beside.iter().take(100).map(|path| path.display().to_string()).collect::<Vec<_>>().join(", ");
        let more = beside.len().checked_sub(100).filter(|n| *n > 0).map(|n| format!(" and {n} more")).unwrap_or_default();
        (!beside.is_empty()).then(|| {
            format!(
                "In the folder of a tenant, only one database is backed up. These are not: {some}{more}. If that's meant to be so, there is \
                 nothing to do."
            )
        })
    }

    /// Says what has no backup. What stderr doesn't take right now comes with the next pass.
    fn say_what_has_no_backup(
        &mut self, mut left_out: Vec<(PathBuf, String)>, mut beside: Vec<PathBuf>, closed: Vec<(PathBuf, std::io::Error)>, places: HashSet<String>,
    ) {
        let given: HashSet<PathBuf> = self.config.dbs.iter().map(|db| db.path.clone()).collect();
        left_out.retain(|(path, _)| !given.contains(path));
        beside.retain(|path| !given.contains(path) && path.parent().is_some_and(|folder| !self.said_left_out.contains(folder)));
        if !left_out.is_empty() || !beside.is_empty() {
            let given: HashSet<PathBuf> = given.iter().map(|path| real_path(path)).collect();
            let folder = self.config.tenants_dir.as_deref().map(real_path).unwrap_or_default();
            left_out.retain(|(path, _)| {
                let real = real_path(path);
                // A link to a file in this folder: that one is backed up or named itself.
                let is_a_second_name = std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink()) && real.starts_with(&folder);
                !given.contains(&real) && !is_a_second_name && (self.said_left_out.contains(path) || read_db_header(path).is_some())
            });
            beside.retain(|path| !given.contains(&real_path(path)));
        }
        self.left_out = left_out.len() + closed.len();
        let until = Instant::now() + Duration::from_secs(1);
        self.said_closed.retain(|said| closed.iter().any(|(path, _)| path == said));
        for (path, why) in closed.into_iter().filter(|(path, _)| !self.said_closed.contains(path)).collect::<Vec<_>>() {
            let line = format!(
                "NO BACKUP of what is in {}: this folder can't be read: {why}. The backup begins by itself once the user who runs this program \
                 may read and open it. Don't restore anything into it before: a database in there can be newer than its backup",
                path.display()
            );
            if !say_on_stderr(&line, until) {
                return;
            }
            self.said_closed.insert(path);
        }
        for (path, line) in self.what_is_left_out(&left_out, places) {
            if !say_on_stderr(&line, until) {
                return;
            }
            self.said_left_out.insert(path);
        }
        if let Some(line) = self.what_is_beside(&beside) && say_on_stderr(&line, until) {
            self.said_left_out.extend(beside.iter().filter_map(|path| path.parent().map(Path::to_path_buf)));
        }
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
                rep.cleanups = Arc::clone(&self.cleanups);
                self.replicators.insert(prefix, rep);
            }
        }

        // What was named and can't be backed up: a database whose file is gone, or the whole folder of the tenants.
        let mut gone = false;
        // 2. Dynamically discover new per-tenant DBs under `tenants_dir` (zero restart!)
        if let Some(ref tdir) = self.config.tenants_dir {
            let wants_beside = self.looked_beside.is_none_or(|at| at.elapsed() >= Duration::from_secs(60));
            if wants_beside {
                self.looked_beside = Some(Instant::now());
            }
            let Tenants { found, mut left_out, beside, closed } = look_for_tenants(tdir, wants_beside);
            gone = closed.iter().any(|(path, _)| path == tdir);
            let mut places = self.explicit_prefixes.clone();
            for same_place in found.chunk_by(|a, b| a.0 == b.0) {
                let tid = same_place[0].0.clone();
                let prefix = self.place_of(&tid);
                places.insert(prefix.clone());
                let explicit = self.config.dbs.iter().map(|db| db.path.as_path());
                let explicit: HashSet<&Path> = if same_place.len() > 1 { explicit.collect() } else { HashSet::new() };
                let keeps = self.who_keeps(&prefix, same_place, &explicit);
                let losers: Vec<_> = same_place.iter().map(|(_, path)| path).filter(|path| keeps.as_ref() != Some(path) && !explicit.contains(path.as_path())).cloned().collect();
                for path in losers {
                    let (whose, way_out) = match &keeps {
                        Some(path) => (path.display().to_string(), String::new()),
                        None => ("another file, which is gone".into(), format!(
                            ". If nobody needs that one's backup any more, this file can have the place: stop the replicator, delete {}, and \
                             start it again", self.note_of(&path).display()
                        )),
                    };
                    let why = format!(
                        "in the bucket, it has the same place as {whose}: {prefix}. Up to v0.8.1, either of them can have been backed up there, so \
                         check that backup with a restore before you rely on it{way_out}"
                    );
                    self.loses(&path, &prefix);
                    left_out.push((path, why));
                }
                let Some(db_path) = keeps else { continue };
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
                    rep.cleanups = Arc::clone(&self.cleanups);
                    self.replicators.insert(prefix, rep);
                }
            }
            self.say_what_has_no_backup(left_out, beside, closed, places);
        }

        // 3. Prune deleted dynamic tenant DBs cleanly (prevents leaks & log spam after offboarding)
        let explicit = &self.explicit_prefixes;
        self.replicators
            .retain(|pfx, rep| explicit.contains(pfx) || rep.given_path.exists());

        // 4. Collect unfenced, existing replicators for parallel execution
        let mut active: Vec<(String, WalReplicator)> = Vec::new();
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
        // If there are too few files for all, only a database with a WAL keeps its connection, and only while there is room. Nothing is
        // lost without one: at worst, the next upload is the whole database, as after a restart.
        let (room, too_few) = (self.connections, active.len() > self.connections);
        // In passive mode, it keeps none anyway.
        if too_few && !self.said_too_few && !self.config.replicator.passive_shadow && self.store.supports_parallel_io() {
            self.said_too_few = true;
            say_on_stderr(&crate::open_files::too_few_for(active.len()), Instant::now() + std::time::Duration::from_secs(1));
        }
        let open = &AtomicUsize::new(active.iter().filter(|(_, rep)| rep.read_mark_conn.is_some()).count());

        let mut crashed = (0, None);
        std::thread::scope(|s| {
            let mut handles = Vec::new();
            for chunk in active.chunks_mut(chunk_size) {
                let theirs: Vec<String> = chunk.iter().map(|(prefix, _)| prefix.clone()).collect();
                handles.push((theirs, beside(s, move || {
                    let mut local_out = Vec::with_capacity(chunk.len());
                    for (pfx, rep) in chunk.iter_mut() {
                        let new = usize::from(rep.read_mark_conn.is_none());
                        let result = rep.sync_once();
                        if too_few && rep.read_mark_conn.is_some() {
                            let now = open.fetch_add(new, Ordering::AcqRel) + new;
                            // If an upload is refused, nothing changes for the app: then the connection from before stays.
                            let stays = new == 0 && result.as_ref().is_err_and(|e| Standstill::refusal(e).is_some());
                            if !stays && (rep.last_wal_header.is_none() || now > room) {
                                rep.release_read_mark();
                                rep.read_mark_conn = None;
                                open.fetch_sub(1, Ordering::AcqRel);
                            }
                        }
                        match result {
                            Ok(r) => local_out.push(Ok(r)),
                            Err(e) => local_out.push(Err((pfx.clone(), e))),
                        }
                    }
                    local_out
                })));
            }
            for (theirs, worker) in handles {
                match worker.join() {
                    Ok(mut part) => results.append(&mut part),
                    // Nobody knows how far it got. If none of them counted, the last pass before a stop could end well with rows that aren't uploaded.
                    Err(why) => {
                        crashed.0 += theirs.len();
                        crashed.1 = why.downcast_ref::<String>().cloned().or_else(|| why.downcast_ref::<&str>().map(|why| why.to_string()));
                        results.extend(theirs.into_iter().map(|prefix| Err((prefix, VfsError::S3(S3Error::Config("the pass over this database has crashed".into()))))));
                    }
                }
            }
        });

        for (pfx, rep) in active {
            self.replicators.insert(pfx, rep);
        }
        // In the packages, nobody would see it otherwise.
        if crashed.0 > 0 && self.said_crashed.is_none_or(|at| at.elapsed() >= Broken::AGAIN) {
            self.said_crashed = Some(Instant::now());
            let line = format!(
                "litebucket has crashed at {} of its databases, so their newest rows may not be uploaded: {}. The next pass tries again. If this line comes back after five \
                 minutes, those rows are only on this server. Please report it: https://github.com/cole-robertson/litebucket/issues",
                crashed.0,
                crashed.1.as_deref().unwrap_or("no reason given")
            );
            say_on_stderr(&line, Instant::now() + std::time::Duration::from_secs(1));
        }
        // Whoever has nothing to upload doesn't ask the bucket, so that says nothing about it. If one fails, only a real upload shows that the bucket
        // works. And a database that is named may never fail, just as it may not be gone.
        let one_fails = results.iter().any(Result::is_err);
        let is_named = |prefix: &String| self.explicit_prefixes.contains(prefix);
        let is_good = !gone && !results.iter().any(|res| res.as_ref().is_err_and(|(prefix, _)| is_named(prefix)));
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
                    if is_good && (!one_fails || r.mode != "noop") {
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
            databases_left_out: self.left_out,
            fenced_prefixes: fenced,
            total_syncs: self.total_syncs,
            total_checkpoints: self.total_checkpoints,
            total_compactions: self.total_compactions,
            total_errors: self.total_errors,
            total_full_syncs: self.replicators.values().map(WalReplicator::full_sync_count).sum(),
        }
    }

    /// What the pool has reached so far, to be asked while it is busy with the next pass.
    pub fn status(&self) -> ReplicatePoolStatus {
        let sum = |count: fn(&WalReplicator) -> u64| self.replicators.values().map(count).sum();
        ReplicatePoolStatus {
            pool: self.snapshot(),
            total_bytes_uploaded: self.total_bytes_uploaded,
            total_takeovers: sum(WalReplicator::takeovers),
            total_resumed: sum(WalReplicator::resumed_from_position_count),
            total_tail_flushes: sum(WalReplicator::checkpoint_tail_flushes),
            total_standstills: sum(|rep| rep.standstill.whole_uploads),
            last_success_unix_secs: self.last_success_unix_secs,
            last_good_pass: self.last_good_pass,
            txids: self.replicators.iter().map(|(prefix, rep)| (prefix.clone(), rep.current_txid())).collect(),
            failing: self.failing.clone(),
            broken: self.replicators.iter().filter(|(_, rep)| rep.is_broken()).map(|(prefix, _)| prefix.clone()).collect(),
            a_named_one_is_broken: self.replicators.iter().any(|(prefix, rep)| rep.is_broken() && self.explicit_prefixes.contains(prefix)),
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
    total_takeovers: u64,
    total_resumed: u64,
    total_tail_flushes: u64,
    total_standstills: u64,
    last_success_unix_secs: u64,
    last_good_pass: Option<Instant>,
    txids: Vec<(String, u64)>,
    failing: HashSet<String>,
    broken: HashSet<String>,
    a_named_one_is_broken: bool,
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
    /// at most `max_lag_secs` ago (`0`: however long ago). False as long as there was none. A pass doesn't count if an explicit
    /// database failed or its file is gone, or if any other one failed and nothing was uploaded: whoever finds nothing to upload hasn't asked the
    /// bucket. False as well if nobody can restore the backup of an explicit one.
    pub fn is_healthy(&self, max_lag_secs: u64) -> bool {
        let in_time = |last: Instant| max_lag_secs == 0 || last.elapsed().as_secs() <= max_lag_secs;
        self.pool.fenced_prefixes.is_empty() && !self.a_named_one_is_broken && self.last_good_pass.is_some_and(in_time)
    }

    pub fn fenced_prefixes(&self) -> &[String] {
        &self.pool.fenced_prefixes
    }

    /// What `/metrics`, `/healthz` and `/ready` answer: the HTTP status, the type of the text, and the text. `None`: there is no such path.
    pub fn answer(&self, path: &str, max_lag_secs: u64, is_draining: bool) -> Option<(u16, &'static str, String)> {
        let either = |is_well, yes: &str, no: &str| (if is_well { 200 } else { 503 }, "text/plain; charset=utf-8", if is_well { yes } else { no }.to_string());
        Some(match path {
            "/metrics" => (200, "text/plain; version=0.0.4; charset=utf-8", self.prometheus_metrics()),
            "/healthz" => either(self.fenced_prefixes().is_empty(), "ok\n", "fenced\n"),
            "/ready" if is_draining => either(false, "", "draining\n"),
            "/ready" => either(self.is_healthy(max_lag_secs), "ready\n", "unhealthy\n"),
            _ => return None,
        })
    }

    /// Render Prometheus metrics (`text/plain; version=0.0.4`) for Gear 1 WAL replication.
    pub fn prometheus_metrics(&self) -> String {
        let mut out = String::with_capacity(2048);
        let Self { pool: ReplicatePoolSnapshot { total_full_syncs, .. }, total_takeovers, total_resumed, total_tail_flushes, total_standstills, .. } = self;
        let lag = self.lag_seconds();

        out.push_str("# HELP litebucket_wal_active_databases Number of active SQLite databases tracked by Gear 1 replicator\n");
        out.push_str("# TYPE litebucket_wal_active_databases gauge\n");
        out.push_str(&format!(
            "litebucket_wal_active_databases {}\n",
            self.pool.active_databases
        ));
        out.push_str("# HELP litebucket_wal_databases_left_out Number of files in the tenants folder without a backup, or of folders that can't be read, named on stderr\n");
        out.push_str("# TYPE litebucket_wal_databases_left_out gauge\n");
        out.push_str(&format!("litebucket_wal_databases_left_out {}\n", self.pool.databases_left_out));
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
        out.push_str("# HELP litebucket_wal_takeovers_total How often a smaller, new or older database has replaced a backup. stderr says which one, and how to fetch the old state\n");
        out.push_str("# TYPE litebucket_wal_takeovers_total counter\n");
        out.push_str(&format!("litebucket_wal_takeovers_total {total_takeovers}\n"));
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
        out.push_str("# HELP litebucket_wal_standstills_total Times that a backup stood still although each pass found nothing new, so the whole database was uploaded\n");
        out.push_str("# TYPE litebucket_wal_standstills_total counter\n");
        out.push_str(&format!("litebucket_wal_standstills_total {total_standstills}\n"));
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
    fn after_a_comparison_that_crashes_the_next_one_has_its_turn() {
        let was_there = Arc::new(AtomicBool::new(false));
        let its = Arc::clone(&was_there);
        one_after_the_other(Box::new(|| panic!("on purpose")));
        one_after_the_other(Box::new(move || its.store(true, Ordering::Relaxed)));
        wait_for_comparisons(Duration::from_secs(60));
        assert!(was_there.load(Ordering::Relaxed));
    }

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

    /// What an app leaves that is killed in its COMMIT: frames that are complete, and that don't count.
    #[test]
    fn a_commit_behind_the_frames_that_count() {
        let dir = std::env::temp_dir().join(format!("lb-uncounted-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (db, wal) = (dir.join("app.db"), dir.join("app.db-wal"));
        let c = Connection::open(&db).unwrap();
        c.execute_batch("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (id INTEGER PRIMARY KEY, x)").unwrap();
        let has_uncounted_commit = |wal: &Path, counted: usize| super::has_uncounted_commit(wal, counted, &[b"another name".to_vec(), b"ours".to_vec()]);
        assert!(!has_uncounted_commit(&dir.join("none"), 0).unwrap());
        let mut ends = vec![committed_wal_frames(&db).unwrap()];
        // The second one has several pages, and only the last of them ends it. Our name is in the first of them.
        for x in ["'ours'", "'ours' || hex(randomblob(15000))", "'ours'"] {
            c.execute_batch(&format!("INSERT INTO t (x) VALUES ({x})")).unwrap();
            ends.push(committed_wal_frames(&db).unwrap());
        }
        let last = ends[3];
        assert!(ends[2] - ends[1] > 5, "{ends:?}");
        for counted in 0..=last {
            assert_eq!(has_uncounted_commit(&wal, counted).unwrap(), counted < last, "{counted} of {last}");
        }
        assert!(!has_uncounted_commit(&wal, last + 9).unwrap());
        // Somebody else's commit isn't ours, however long it stays like that.
        assert!(!super::has_uncounted_commit(&wal, 0, &[b"theirs".to_vec()]).unwrap() && !super::has_uncounted_commit(&wal, 0, &[]).unwrap());

        let whole = std::fs::read(&wal).unwrap();
        let frame = (whole.len() - WAL_HEADER_SIZE) / last;
        let copy = dir.join("copy");
        let ask = |raw: &[u8], counted: usize| {
            std::fs::write(&copy, raw).unwrap();
            has_uncounted_commit(&copy, counted).unwrap()
        };
        // Cut off before its last frame, or one page is another one: it isn't complete.
        assert!(!ask(&whole[..WAL_HEADER_SIZE + (ends[2] - 1) * frame], ends[1]));
        let mut torn = whole.clone();
        torn[WAL_HEADER_SIZE + (ends[1] + 2) * frame + WAL_FRAME_HEADER_SIZE + 99] ^= 1;
        assert!(!ask(&torn, ends[1]) && ask(&torn, ends[0]));

        // SQLite starts over, and the file keeps the old frames behind the new ones.
        c.execute_batch("PRAGMA wal_checkpoint(RESTART); INSERT INTO t (x) VALUES (4)").unwrap();
        let now = committed_wal_frames(&db).unwrap();
        assert!(now < last && std::fs::metadata(&wal).unwrap().len() as usize == whole.len());
        assert!(!has_uncounted_commit(&wal, now).unwrap() && has_uncounted_commit(&wal, 0).unwrap());
        drop(c);
        std::fs::remove_dir_all(&dir).unwrap();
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
    use crate::vfs::{open_local_sqlite, pull_sqlite_file_with_store_opts};
    use bytes::Bytes;
    use litebucket_cas::{ListedObject, ObjectData, S3MetricsSnapshot};
    use crate::sync::RwLock;
    use rusqlite::Connection;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::vfs::{S3SqliteDb, S3VfsOptions};

    type Objects = BTreeMap<String, (Vec<u8>, String)>;

    thread_local! {
        /// As on a network drive that gives a file another number after so many looks. And how many there were.
        pub(super) static UNSTEADY: std::cell::Cell<Option<(u64, u64)>> = const { std::cell::Cell::new(None) };
    }

    type Instead = (String, usize, Box<dyn Fn(usize, &mut Vec<u8>) -> Result<(), u16> + Send + Sync>);

    #[derive(Default)]
    struct MemStore {
        objs: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
        seq: AtomicU64,
        /// What somebody else makes of it, right before the next part of an object is read.
        before_a_range: RwLock<Option<Objects>>,
        /// An upload on its way: its sender gets no answer. It arrives when the next one for the same name does.
        on_its_way: RwLock<Objects>,
        no_answer: AtomicBool,
        no_credentials: AtomicBool,
        takes_no_commits: AtomicBool,
        /// The same for one database only.
        takes_none_of: RwLock<Option<String>>,
        /// So many looks for something missing get no answer.
        unanswered_looks: AtomicU64,
        /// What somebody else does whenever we ask for an object.
        meanwhile: RwLock<Option<Box<dyn Fn() + Send + Sync>>>,
        /// What somebody else makes of it, right before the next commit arrives.
        before_a_commit: RwLock<Option<Objects>>,
        /// What arrives instead of this object: a status, or other bytes. It gets how often somebody has asked before.
        instead: RwLock<Option<Instead>>,
        /// What the app does while the next commit is on its way.
        during_an_upload: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl MemStore {
        /// What is on its way, although its sender has given up.
        fn arrives(&self) {
            assert!(!self.on_its_way.read().is_empty());
            self.objs.write().append(&mut self.on_its_way.write());
        }
    }

    impl BlockingObjectStore for MemStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.meanwhile.read().iter().for_each(|act| act());
            // There is only one look at a time.
            if std::thread::current().name() == Some("litebucket-wal-look") && self.unanswered_looks.load(Ordering::SeqCst) > 0 {
                self.unanswered_looks.fetch_sub(1, Ordering::SeqCst);
                return Err(S3Error::Status { status: 503, key: key.into(), body: String::new() });
            }
            let g = self.objs.read();
            let (b, e) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            Ok(ObjectData {
                body: Bytes::copy_from_slice(b),
                etag: e.clone(),
            })
        }
        fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
            if let Some(objs) = self.before_a_range.write().take() {
                *self.objs.write() = objs;
            }
            let g = self.objs.read();
            let (b, _) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            let s = (start as usize).min(b.len());
            let e = ((end_inclusive as usize) + 1).min(b.len());
            let mut there = b[s..e].to_vec();
            if let Some((_, asked, instead)) = self.instead.write().as_mut().filter(|(name, ..)| name == key) {
                *asked += 1;
                instead(*asked - 1, &mut there).map_err(|status| S3Error::Status { status, key: key.into(), body: String::new() })?;
            }
            Ok(there.into())
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            let etag = format!("\"e{}\"", self.seq.fetch_add(1, Ordering::Relaxed) + 1);
            self.objs.write().insert(key.into(), (body, etag.clone()));
            Ok(etag)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            if self.no_credentials.load(Ordering::Relaxed) {
                return Err(S3Error::Config("credential fetch failed".into()));
            }
            let during = self.during_an_upload.lock().unwrap().take_if(|_| key.contains("/ltx/"));
            during.into_iter().for_each(|app| app());
            if key.contains("/ltx/") && self.no_answer.swap(false, Ordering::Relaxed) {
                self.on_its_way.write().insert(key.into(), (body, "\"late\"".into()));
                return Err(S3Error::Config("no answer".into()));
            }
            if key.contains("/ltx/") && let Some(objs) = self.before_a_commit.write().take() {
                *self.objs.write() = objs;
            }
            let refuses_this_one = self.takes_none_of.read().as_ref().is_some_and(|prefix| key.starts_with(prefix));
            if (self.takes_no_commits.load(Ordering::Relaxed) || refuses_this_one) && key.contains("/ltx/") {
                return Err(S3Error::Config("no answer".into()));
            }
            let mut g = self.objs.write();
            if self.on_its_way.read().contains_key(key) {
                g.append(&mut self.on_its_way.write());
            }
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

    /// A server with one database. Each start is a new replicator, and the app has written something before.
    struct Server {
        dir: PathBuf,
        app: Connection,
    }

    impl Server {
        fn new(rows: i64) -> Self {
            let dir = std::env::temp_dir().join(format!("lb-backup-key-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let app = Connection::open(dir.join("app.db")).unwrap();
            app.execute_batch(&format!(
                "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows})
                 INSERT INTO t (v) SELECT 'a secret' || hex(randomblob(500)) FROM n;"
            ))
            .unwrap();
            Self { dir, app }
        }

        fn starts(&self, store: &Arc<MemStore>, key: Option<EncryptionKey>, force: bool) -> Result<WalSyncReport, VfsError> {
            self.app.execute("INSERT INTO t (v) VALUES ('a secret')", []).unwrap();
            self.replicator("app.db", store, key, force).sync_once()
        }

        fn replicator(&self, file: &str, store: &Arc<MemStore>, key: Option<EncryptionKey>, force: bool) -> WalReplicator {
            let config = WalReplicatorConfig {
                persist_position: true,
                position_dir: Some(self.dir.join(format!("{:p}", Arc::as_ptr(store)))),
                snapshot_chunk_pages: 16,
                allow_destructive_shrink: force,
                ..WalReplicatorConfig::default()
            };
            std::fs::create_dir_all(config.position_dir.as_ref().unwrap()).unwrap();
            WalReplicator::with_config(Arc::clone(store) as _, self.dir.join(file), "app", key, config)
        }

        /// Whether a restore with this key brings back what the app has now.
        fn is_restored_with(&self, store: &Arc<MemStore>, key: Option<EncryptionKey>) -> bool {
            let count = |db: &Connection| db.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
            let file = self.dir.join(format!("{}.db", uuid::Uuid::new_v4()));
            pull_sqlite_file_with_store_opts(Arc::clone(store) as _, "app", &file, None, key).is_ok()
                && count(&Connection::open(&file).unwrap()) == count(&self.app)
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn key_no(n: u8) -> EncryptionKey {
        EncryptionKey::from_bytes([n; 32])
    }

    fn all(store: &MemStore) -> BTreeMap<String, Vec<u8>> {
        store.objs.read().iter().map(|(key, (body, _))| (key.clone(), body.clone())).collect()
    }

    /// Says that it uploads nothing, and does so. Not as somebody else's database: that would end the program with the app.
    fn refuses(server: &Server, store: &Arc<MemStore>, key: Option<EncryptionKey>, why: &str) {
        for force in [false, true] {
            let before = all(store);
            let said = server.starts(store, key.clone(), force).unwrap_err();
            assert!(!matches!(said, VfsError::Fenced), "{why}");
            assert!(said.to_string().contains("NOTHING IS UPLOADED for 'app'") && said.to_string().contains(why), "{said}");
            assert_eq!(all(store), before, "{why}, forced: {force}");
        }
    }

    #[test]
    fn an_encrypted_backup_takes_nothing_without_its_key() {
        // One commit with everything, or a snapshot in pieces, and as many commits after it.
        for (rows, commits) in [(5, 0), (5, 2), (100, 0), (100, 2)] {
            let (server, store) = (Server::new(rows), Arc::new(MemStore::default()));
            for _ in 0..=commits {
                server.starts(&store, Some(key_no(1)), false).unwrap();
            }
            assert_eq!(all(&store).keys().any(|key| key.contains("/snapshots/")), rows == 100);
            refuses(&server, &store, None, "no key is set here");
            refuses(&server, &store, Some(key_no(2)), "the key that is set here doesn't open it");
            server.starts(&store, Some(key_no(1)), false).unwrap();
            assert!(server.is_restored_with(&store, Some(key_no(1))), "{rows} rows, {commits} commits");
            // A new key, and the old one as the previous one.
            server.starts(&store, Some(key_no(2).with_previous(key_no(1))), false).unwrap();
            assert!(server.is_restored_with(&store, Some(key_no(2).with_previous(key_no(1)))), "{rows} rows, {commits} commits");
        }
    }

    /// For example because too many files are open. Its position would look wrong, and the whole database would go up.
    #[cfg(unix)]
    #[test]
    fn a_database_that_cant_be_opened_right_now_keeps_its_position() {
        use std::os::unix::fs::PermissionsExt;
        for noted_by_an_older_release in [false, true] {
            let (server, store) = (Server::new(100), Arc::new(MemStore::default()));
            server.starts(&store, None, false).unwrap();
            server.app.execute("INSERT INTO t (v) VALUES ('one more')", []).unwrap();
            // A copy, because SQLite takes a file again that this process still has open.
            let (file, copy) = (server.dir.join("app.db"), server.dir.join("copy.db"));
            std::fs::copy(&file, &copy).unwrap();
            std::fs::copy(wal_path_for(&file), wal_path_for(&copy)).unwrap();
            let time = std::fs::metadata(&file).unwrap().modified().unwrap();
            std::fs::File::options().write(true).open(&copy).unwrap().set_modified(time).unwrap();
            let mut replicator = server.replicator("copy.db", &store, None, false);
            let noted = std::fs::read(server.replicator("app.db", &store, None, false).position_file_path()).unwrap();
            let mut position: serde_json::Value = serde_json::from_slice(&noted).unwrap();
            if noted_by_an_older_release {
                position.as_object_mut().unwrap().remove("counts_our_pages").unwrap();
            }
            std::fs::write(replicator.position_file_path(), position.to_string()).unwrap();

            let (before, may) = (all(&store), |mode| std::fs::set_permissions(&copy, std::fs::Permissions::from_mode(mode)).unwrap());
            may(0o000);
            if std::fs::File::open(&copy).is_ok() {
                return; // root may open everything
            }
            replicator.sync_once().unwrap_err();
            assert_eq!(all(&store), before);
            may(0o600);
            let next = replicator.sync_once().unwrap();
            assert!(next.pages_shipped < next.commit_pages as usize / 2, "{} of {}", next.pages_shipped, next.commit_pages);
            assert!(server.is_restored_with(&store, None));
        }
    }

    /// In passive mode, a database that only gets shorter makes a commit without a page. There is nothing to try the key on.
    #[test]
    fn a_commit_without_pages_says_nothing_about_the_key() {
        for (rows, key) in [(5, None), (5, Some(key_no(1))), (100, None), (100, Some(key_no(1)))] {
            for shorter in [1, 2] {
                let (server, store) = (Server::new(rows), Arc::new(MemStore::default()));
                let mut done = server.starts(&store, key.clone(), false).unwrap();
                if shorter == 2 {
                    done = server.starts(&store, key.clone(), false).unwrap();
                }
                for txid in done.txid + 1..=done.txid + shorter {
                    let none = BTreeMap::new();
                    let flags = LTX_FLAG_INCREMENTAL;
                    let commit = crate::ltx::encode_ltx_with_key(flags, 4096, done.commit_pages, txid, txid, 0, &none, key.as_ref()).unwrap();
                    store.objs.write().insert(format!("app/ltx/{txid:016x}.ltx"), (commit, format!("shorter-{txid}")));
                }
                let other = if key.is_some() { "doesn't open it" } else { "Start the replicator under a new name, with the key" };
                refuses(&server, &store, Some(key_no(2)), other);
                server.starts(&store, key.clone(), false).unwrap();
                assert!(server.is_restored_with(&store, key.clone()), "{rows} rows, {shorter} of them");
            }
        }
    }

    /// The manifest of a large upload got lost. The commit has it as well.
    #[test]
    fn an_encrypted_snapshot_without_its_manifest_counts() {
        let (server, store) = (Server::new(100), Arc::new(MemStore::default()));
        server.starts(&store, Some(key_no(1)), false).unwrap();
        store.objs.write().remove("app/manifest.json").expect("there is no snapshot");
        refuses(&server, &store, None, "no key is set here");
        refuses(&server, &store, Some(key_no(2)), "the key that is set here doesn't open it");
    }

    /// What an older version left behind: it went on without the key.
    #[test]
    fn a_backup_with_commits_that_are_not_encrypted_takes_nothing() {
        for rows in [5, 100] {
            let (server, plain, store) = (Server::new(rows), Arc::new(MemStore::default()), Arc::new(MemStore::default()));
            for n in 0..5 {
                server.starts(&plain, None, false).unwrap();
                if n < 3 {
                    server.starts(&store, Some(key_no(1)), false).unwrap();
                }
            }
            let one_page = |commit: &Vec<u8>| LtxHeader::decode(commit).is_ok_and(|hdr| hdr.is_encrypted() && hdr.page_count == 1);
            assert!(all(&store).values().any(one_page), "that's the shortest one that the list can show");
            for txid in [4, 5] {
                let commit = format!("app/ltx/{txid:016x}.ltx");
                let without_the_key = plain.objs.read()[&commit].clone();
                assert!(store.objs.write().insert(commit, without_the_key).is_none());
                refuses(&server, &store, None, "no key is set here");
                refuses(&server, &store, Some(key_no(1)), "Start the replicator under a new name, with the key");
                refuses(&server, &store, Some(key_no(2)), "the key that is set here doesn't open it");
            }
        }
    }

    #[test]
    fn a_backup_with_a_key_of_its_own_takes_nothing() {
        for rows in [5, 100] {
            let (server, store) = (Server::new(rows), Arc::new(MemStore::default()));
            server.starts(&store, Some(key_no(1)), false).unwrap();
            crate::ops::rekey_envelope_with_store(Arc::clone(&store) as _, "app", key_no(1), key_no(1), None).unwrap();
            refuses(&server, &store, Some(key_no(1)), "a key of its own");
            refuses(&server, &store, None, "a key of its own");
            // An older replicator has gone on with the main key.
            let other = Arc::new(MemStore::default());
            for _ in 0..3 {
                server.starts(&other, Some(key_no(1)), false).unwrap();
            }
            let commit = format!("app/ltx/{:016x}.ltx", 3);
            let under_the_main_key = other.objs.read()[&commit].clone();
            assert!(store.objs.write().insert(commit, under_the_main_key).is_none());
            refuses(&server, &store, Some(key_no(1)), "a key of its own");
        }
    }

    /// The old number 1 is cleaned up after a while. A new backup must not begin there, least of all with a small new file.
    #[test]
    fn a_damaged_backup_is_not_taken_for_none() {
        let (server, new, store) = (Server::new(100), Server::new(1), Arc::new(MemStore::default()));
        server.starts(&store, Some(key_no(1)), false).unwrap();
        store.objs.write().retain(|key, _| key == "app/manifest.json");
        for server in [&server, &new] {
            refuses(server, &store, Some(key_no(1)), "is missing in the bucket");
            refuses(server, &store, None, "is missing in the bucket");
        }
    }

    /// The old server is still running, and compacts between our list and our look at the newest commit.
    #[test]
    fn a_commit_that_is_cleaned_up_meanwhile_is_looked_for_again() {
        for key in [None, Some(key_no(1))] {
            let (server, store, after) = (Server::new(5), Arc::new(MemStore::default()), Arc::new(MemStore::default()));
            for _ in 0..3 {
                server.starts(&store, key.clone(), false).unwrap();
            }
            *after.objs.write() = store.objs.read().clone();
            let mut opts = S3VfsOptions::new("app");
            opts.encryption_key = key.clone();
            S3SqliteDb::open_with_store(Arc::clone(&after) as _, opts).unwrap().compact_and_gc().unwrap();
            after.objs.write().retain(|key, _| !key.contains("/ltx/")); // nobody needs them any more

            *store.before_a_range.write() = Some(std::mem::take(&mut *after.objs.write()));
            let config = WalReplicatorConfig::default();
            let mut r = WalReplicator::with_config(Arc::clone(&store) as _, server.dir.join("app.db"), "app", key.clone(), config);
            let said = r.sync_once().unwrap_err();
            assert!(!matches!(said, VfsError::Fenced) && said.to_string().contains("is missing in the bucket"), "{said}");
            assert_eq!(r.sync_once().unwrap().txid, 4, "the next pass goes on");
            assert!(server.is_restored_with(&store, key));
        }
    }

    /// Somebody switches encryption on. The key needs a new name, where everything is uploaded with it.
    #[test]
    fn a_backup_without_encryption_takes_nothing_with_a_key() {
        for (rows, commits) in [(5, 0), (5, 2), (100, 0), (100, 2)] {
            let (server, store) = (Server::new(rows), Arc::new(MemStore::default()));
            for _ in 0..=commits {
                server.starts(&store, None, false).unwrap();
            }
            refuses(&server, &store, Some(key_no(1)), "Start the replicator under a new name, with the key");
            server.starts(&store, None, false).unwrap();
            assert!(server.is_restored_with(&store, None), "{rows} rows, {commits} commits: without a key, it goes on");
            let new_name = Arc::new(MemStore::default());
            server.starts(&new_name, Some(key_no(1)), false).unwrap();
            assert!(server.is_restored_with(&new_name, Some(key_no(1))), "{rows} rows, {commits} commits: the new name");
        }
    }

    /// With an older version, the snapshot stayed as it was, and the commits after it were encrypted.
    #[test]
    fn encrypted_commits_after_a_snapshot_in_plain_text_take_no_more() {
        let (server, plain, store) = (Server::new(100), Arc::new(MemStore::default()), Arc::new(MemStore::default()));
        for _ in 0..2 {
            server.starts(&plain, None, false).unwrap();
            server.starts(&store, Some(key_no(1)), false).unwrap();
        }
        let of_the_snapshot = |key: &String, _: &mut (Vec<u8>, String)| key == "app/manifest.json" || key.contains("/snapshots/");
        plain.objs.write().retain(of_the_snapshot);
        store.objs.write().retain(|key, object| !of_the_snapshot(key, object));
        store.objs.write().append(&mut plain.objs.write());
        assert!(!server.is_restored_with(&store, Some(key_no(1))));
        refuses(&server, &store, Some(key_no(1)), "Start the replicator under a new name, with the key");
    }

    /// One key for each customer. The others go on, and the one that is refused counts as failing.
    #[test]
    fn a_customer_without_the_right_key_does_not_stop_the_others() {
        let (server, store) = (Server::new(5), Arc::new(MemStore::default()));
        let tenants = server.dir.join("tenants");
        std::fs::create_dir_all(&tenants).unwrap();
        for name in ["acme", "globex"] {
            server.app.execute("VACUUM INTO ?1", [tenants.join(format!("{name}.sqlite3")).to_str().unwrap()]).unwrap();
        }
        let pass = |key: Option<EncryptionKey>, per_tenant_key: bool| {
            let config = ReplicatePoolConfig {
                tenants_dir: Some(tenants.clone()),
                prefix_root: "t".into(),
                per_tenant_key,
                ..ReplicatePoolConfig::default()
            };
            let mut pool = WalReplicatorPool::new(Arc::clone(&store) as _, key, config);
            let results = pool.sync_pass();
            (results.iter().filter(|r| r.is_ok()).count(), pool.status())
        };
        assert_eq!(pass(Some(key_no(1)), true).0, 2);
        store.objs.write().retain(|key, _| !key.starts_with("t/globex/")); // a new customer
        for (key, per_tenant_key) in [(None, true), (Some(key_no(2)), true), (Some(key_no(1)), false)] {
            let before = all(&store);
            let (ok, status) = pass(key, per_tenant_key);
            assert_eq!((ok, status.failing.iter().cloned().collect::<Vec<_>>()), (1, vec!["t/acme".to_string()]));
            assert!(status.prometheus_metrics().contains("litebucket_wal_prefix_failing{prefix=\"t/acme\"} 1\n"));
            let acme = |all: BTreeMap<String, Vec<u8>>| all.into_iter().filter(|(key, _)| key.starts_with("t/acme/")).collect::<Vec<_>>();
            assert_eq!(acme(all(&store)), acme(before));
            store.objs.write().retain(|key, _| !key.starts_with("t/globex/"));
        }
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

    /// The commits of earlier processes count, but not right after a start, and only if few others are at it.
    #[test]
    fn old_commits_lead_to_a_cleanup_only_after_a_while() {
        let (server, store) = (Server::new(5), Arc::new(MemStore::default()));
        let start = |in_background| {
            let mut replicator = server.replicator("app.db", &store, None, false);
            (replicator.config.compact_every_txids, replicator.config.async_compact) = (8, in_background);
            replicator
        };
        // Uploads a commit, and says whether that has led to a cleanup.
        let cleans_up = |replicator: &mut WalReplicator| {
            let cleanups = |r: &WalReplicator| r.compaction_count + r.bg_compaction_count.load(Ordering::Acquire);
            let before = cleanups(replicator);
            server.app.execute("INSERT INTO t (v) VALUES ('new')", []).unwrap();
            replicator.sync_once().unwrap();
            while replicator.is_compacting() {
                std::thread::sleep(Duration::from_millis(1));
            }
            cleanups(replicator) > before
        };
        let ten_minutes_pass = |replicator: &mut WalReplicator| replicator.from_before_count_from -= Duration::from_secs(600);
        for n in 1..=20 {
            assert!(!cleans_up(&mut start(true)), "a process that ends soon begins a cleanup, commit {n}");
        }
        let mut once = start(false);
        ten_minutes_pass(&mut once);
        assert!(!cleans_up(&mut once), "with `--once`, only its own uploads count");
        // Those count at once.
        let mut busy = start(true);
        let cleaned: Vec<i32> = (1..=10).filter(|_| cleans_up(&mut busy)).collect();
        assert_eq!(cleaned, [8]);
        for _ in 0..6 {
            assert!(!cleans_up(&mut start(true)));
        }
        let mut lives_on = start(true);
        assert!(!cleans_up(&mut lives_on));
        ten_minutes_pass(&mut lives_on);
        assert!(cleans_up(&mut lives_on), "10 commits since the last cleanup, and only 2 of its own");
        assert!(!cleans_up(&mut lives_on), "they count twice");
        let mut next = start(true);
        ten_minutes_pass(&mut next);
        assert!(!cleans_up(&mut next), "2 commits since the last cleanup, although there are many more");
        assert!(server.is_restored_with(&store, None));
    }

    /// All of them are due with the same upload, those with commits of an earlier process as well. Eight at a time are cleaned up, and the others wait in line.
    #[test]
    fn a_hundred_databases_all_get_their_cleanup_eight_at_a_time() {
        let dir = std::env::temp_dir().join(format!("lb-hundred-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(MemStore::default());
        let (mut apps, mut dbs) = (Vec::new(), Vec::new());
        for n in 0..100 {
            let path = dir.join(format!("{n}.db"));
            let app = Connection::open(&path).unwrap();
            app.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
            apps.push(app);
            dbs.push(ReplicateDbTarget { path, prefix: format!("app-{n}"), tenant_key_id: None });
        }
        let start = || {
            let replicator = WalReplicatorConfig { compact_every_txids: 4, async_compact: true, ..WalReplicatorConfig::default() };
            let config = ReplicatePoolConfig { dbs: dbs.clone(), replicator, ..ReplicatePoolConfig::default() };
            WalReplicatorPool::new(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, None, config)
        };
        let (held, now, most) = (Arc::new(AtomicBool::new(true)), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (is_held, at_it, at_most) = (Arc::clone(&held), Arc::clone(&now), Arc::clone(&most));
        *store.meanwhile.write() = Some(Box::new(move || {
            if std::thread::current().name() == Some("litebucket-wal-compact") {
                at_most.fetch_max(at_it.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                let begin = Instant::now();
                while is_held.load(Ordering::SeqCst) && begin.elapsed() < Duration::from_secs(60) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                at_it.fetch_sub(1, Ordering::SeqCst);
            }
        }));
        // Each of them uploads a commit. How many are in line then?
        let upload = |pool: &mut WalReplicatorPool| {
            for app in &apps {
                app.execute("INSERT INTO t DEFAULT VALUES", []).unwrap();
            }
            assert!(pool.sync_pass().iter().all(Result::is_ok));
            pool.replicators.values().filter(|r| r.is_compacting()).count()
        };
        let until = |what: &str, so: &dyn Fn() -> bool| {
            let begin = Instant::now();
            while !so() {
                assert!(begin.elapsed() < Duration::from_secs(60), "not within a minute: {what}");
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        let mut earlier = start();
        assert_eq!([(); 3].map(|()| upload(&mut earlier)), [0; 3]);
        drop(earlier);
        let mut pool = start();
        assert_eq!(upload(&mut pool), 0);
        pool.replicators.values_mut().for_each(|replicator| replicator.from_before_count_from = Instant::now());
        assert_eq!([(); 5].map(|()| upload(&mut pool)), [100; 5], "the uploads go on, and nobody is in line twice");
        until("eight are at it", &|| now.load(Ordering::SeqCst) == CLEANUPS_AT_ONCE);
        assert_eq!(pool.cleanups.0.lock().waiting.len(), 100 - CLEANUPS_AT_ONCE);
        held.store(false, Ordering::SeqCst);
        until("all are through", &|| !pool.replicators.values().any(WalReplicator::is_compacting));
        assert!(pool.replicators.values().all(|r| r.bg_compaction_count.load(Ordering::Acquire) == 1), "a cleanup each");
        // At the end, whoever only waits is forgotten.
        held.store(true, Ordering::SeqCst);
        while upload(&mut pool) < 100 {}
        until("eight are at it again", &|| now.load(Ordering::SeqCst) == CLEANUPS_AT_ONCE);
        let (line, counts) = (Arc::clone(&pool.cleanups), pool.replicators.values().map(|r| Arc::clone(&r.bg_compaction_count)).collect::<Vec<_>>());
        drop(pool);
        held.store(false, Ordering::SeqCst);
        until("the line is empty", &|| line.0.lock().threads == 0);
        assert_eq!(counts.iter().map(|count| count.load(Ordering::Acquire)).sum::<u64>(), 100 + CLEANUPS_AT_ONCE as u64);
        assert_eq!(most.load(Ordering::SeqCst), CLEANUPS_AT_ONCE);
        drop(apps);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// If the system had no thread for a while, some are in line already when the next one gets a new thread. That thread takes the first one, and that one has waited.
    #[test]
    fn a_new_thread_takes_somebody_who_has_waited() {
        let (line, waited) = (Arc::new(Cleanups::default()), Arc::new(Mutex::new(Vec::new())));
        let cleanup = |name: &'static str| {
            let its_waited = Arc::clone(&waited);
            Cleanup { has_failed: false, has_to_wait: true, run: Box::new(move |has_waited| its_waited.lock().push((name, has_waited))) }
        };
        line.0.lock().waiting.push_back(cleanup("somebody"));
        line.get_in_line(cleanup("the next one")).unwrap();
        let until_all_are_through = || {
            let begin = Instant::now();
            while line.0.lock().threads > 0 {
                assert!(begin.elapsed() < Duration::from_secs(30));
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        until_all_are_through();
        line.get_in_line(cleanup("one alone")).unwrap();
        until_all_are_through();
        assert_eq!(*waited.lock(), [("somebody", true), ("the next one", true), ("one alone", false)]);
    }

    /// The system gives us no new thread. As long as another one is there, nobody is turned away.
    #[test]
    fn whoever_gets_no_thread_stays_in_line_if_somebody_is_there() {
        let (line, ran, may_go) = (Arc::new(Cleanups::default()), Arc::new(Mutex::new(Vec::new())), Arc::new(AtomicBool::new(false)));
        let cleanup = |name: &'static str| {
            let (its_ran, its_go) = (Arc::clone(&ran), Arc::clone(&may_go));
            let run = move |_| {
                let begin = Instant::now();
                while !its_go.load(Ordering::SeqCst) && begin.elapsed() < Duration::from_secs(60) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                its_ran.lock().push(name);
            };
            Cleanup { has_failed: false, has_to_wait: true, run: Box::new(run) }
        };
        let without_a_thread = |name| line.get_in_line_with(cleanup(name), |_| Err(std::io::ErrorKind::WouldBlock.into()));
        assert!(without_a_thread("nobody is there").is_err());
        line.get_in_line(cleanup("somebody")).unwrap();
        assert!(without_a_thread("the next one").is_ok());
        may_go.store(true, Ordering::SeqCst);
        let begin = Instant::now();
        while line.0.lock().threads > 0 {
            assert!(begin.elapsed() < Duration::from_secs(30));
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(*ran.lock(), ["somebody", "the next one"]);
    }

    /// While it waits for its turn, its file can go, or another server can take its place in the bucket. But a program that opens a replicator for one pass only gets
    /// its cleanup: that one doesn't have to wait.
    #[test]
    fn whoever_is_gone_or_has_lost_its_place_gets_no_cleanup_any_more() {
        for what in ["waits", "is gone", "has lost its place", "is gone, but didn't have to wait"] {
            let (server, store) = (Server::new(5), Arc::new(MemStore::default()));
            let mut replicator = server.replicator("app.db", &store, None, false);
            (replicator.config.compact_every_txids, replicator.config.async_compact) = (2, true);
            let line = Arc::clone(&replicator.cleanups);
            let (held, asked) = (Arc::new(AtomicBool::new(true)), Arc::new(AtomicUsize::new(0)));
            for _ in 0..CLEANUPS_AT_ONCE {
                let held = Arc::clone(&held);
                let run = move |_| {
                    let begin = Instant::now();
                    while held.load(Ordering::SeqCst) && begin.elapsed() < Duration::from_secs(60) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                };
                line.get_in_line(Cleanup { has_failed: false, has_to_wait: true, run: Box::new(run) }).unwrap();
            }
            let its_asked = Arc::clone(&asked);
            *store.meanwhile.write() = Some(Box::new(move || _ = its_asked.fetch_add(1, Ordering::SeqCst)));
            let upload = |replicator: &mut WalReplicator| {
                server.app.execute("INSERT INTO t (v) VALUES ('new')", []).unwrap();
                replicator.sync_once()
            };
            let has_failed = what == "waits";
            replicator.bg_compact_last_err_secs.store(u64::from(has_failed), Ordering::SeqCst);
            while !replicator.is_compacting() {
                upload(&mut replicator).unwrap();
            }
            assert_eq!(line.0.lock().waiting.iter().map(|cleanup| cleanup.has_failed).collect::<Vec<_>>(), [has_failed]);
            let mut replicator = Some(replicator);
            match what {
                "is gone" | "is gone, but didn't have to wait" => replicator = None,
                "has lost its place" => {
                    let next = format!("app/ltx/{:016x}.ltx", replicator.as_ref().unwrap().current_txid() + 1);
                    store.put_if_none_match(&next, b"another server's".to_vec()).unwrap();
                    assert!(matches!(upload(replicator.as_mut().unwrap()), Err(VfsError::Fenced)));
                }
                _ => {}
            }
            // From now on, only a cleanup asks for something.
            asked.store(0, Ordering::SeqCst);
            if what.ends_with("wait") {
                let cleanup = line.0.lock().waiting.pop_back().unwrap();
                (cleanup.run)(false);
            }
            held.store(false, Ordering::SeqCst);
            let begin = Instant::now();
            while line.0.lock().threads > 0 {
                assert!(begin.elapsed() < Duration::from_secs(30));
                std::thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(asked.load(Ordering::SeqCst) > 0, what.contains("wait"), "{what}");
            assert!(replicator.is_none_or(|replicator| !replicator.is_compacting()), "{what}");
        }
    }

    /// With many folders that don't answer, the cleanups of the others go on.
    #[test]
    fn one_place_in_the_line_is_not_for_those_that_have_failed() {
        let (line, ran) = (Arc::new(Cleanups::default()), Arc::new(Mutex::new(Vec::new())));
        let (may_go, first_may_go) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
        let add = |name: &'static str, has_failed: bool| {
            let (its_ran, its_go) = (Arc::clone(&ran), Arc::clone(if name == "first" { &first_may_go } else { &may_go }));
            let run = move |_| {
                its_ran.lock().push(name);
                let begin = Instant::now();
                while (has_failed || name == "first") && !its_go.load(Ordering::SeqCst) && begin.elapsed() < Duration::from_secs(60) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert!(name != "panics", "on purpose");
            };
            line.get_in_line(Cleanup { has_failed, has_to_wait: true, run: Box::new(run) }).unwrap();
        };
        let count = |name: &str| ran.lock().iter().filter(|other| **other == name).count();
        let until = |so: &dyn Fn() -> bool| {
            let begin = Instant::now();
            while !so() {
                assert!(begin.elapsed() < Duration::from_secs(30), "{:?}", ran.lock());
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        (0..20).for_each(|_| add("silent", true));
        until(&|| count("silent") == CLEANUPS_AT_ONCE - 1);
        // The others share the last place, one after the other.
        ["first", "panics", "second", "third"].into_iter().for_each(|name| add(name, false));
        first_may_go.store(true, Ordering::SeqCst);
        until(&|| count("third") == 1);
        assert_eq!(ran.lock()[CLEANUPS_AT_ONCE - 1..], ["first", "panics", "second", "third"]);
        may_go.store(true, Ordering::SeqCst);
        until(&|| count("silent") == 20 && line.0.lock().threads == 0);
        let left = line.0.lock();
        assert_eq!((left.waiting.len(), left.failed_before), (0, 0));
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

    fn tenants_with(files: &[&str]) -> (PathBuf, Arc<MemStore>) {
        let dir = std::env::temp_dir().join(format!("lb-tenants-{}", uuid::Uuid::new_v4()));
        files.iter().for_each(|file| add_tenant(&dir, file));
        (dir, Arc::default())
    }

    /// Each database says which file it is.
    fn add_tenant(dir: &Path, file: &str) {
        let path = dir.join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let make = format!("PRAGMA journal_mode = WAL; CREATE TABLE who (file TEXT); INSERT INTO who VALUES ('{file}')");
        Connection::open(&path).unwrap().execute_batch(&make).unwrap();
    }

    fn pool_for(dir: &Path, store: &Arc<MemStore>, dbs: Vec<ReplicateDbTarget>) -> WalReplicatorPool {
        let config = ReplicatePoolConfig { dbs, tenants_dir: Some(dir.to_path_buf()), prefix_root: "app/t".into(), ..Default::default() };
        WalReplicatorPool::new(Arc::clone(store) as Arc<dyn BlockingObjectStore>, None, config)
    }

    /// Which file is backed up in each place.
    fn backed_up(dir: &Path, store: &Arc<MemStore>) -> Vec<(String, String)> {
        let keys = store.list_prefix("").unwrap();
        let places: BTreeSet<String> = keys.iter().filter_map(|o| Some(o.key.split_once("/ltx/")?.0.to_string())).collect();
        let restored = dir.with_extension("restored");
        let file = |place: &str| -> String {
            let _ = std::fs::remove_file(&restored);
            restore_sqlite_file(Arc::clone(store) as Arc<dyn BlockingObjectStore>, place, &restored, None, false).unwrap();
            Connection::open(&restored).unwrap().query_row("SELECT file FROM who", [], |row| row.get(0)).unwrap()
        };
        places.into_iter().map(|place| (place.clone(), file(&place))).collect()
    }

    fn lines(pool: &WalReplicatorPool, dir: &Path) -> Vec<String> {
        pool.what_is_left_out(&look_for_tenants(dir, false).left_out, HashSet::new()).into_iter().map(|(_, line)| line).collect()
    }

    /// They had no backup, and nobody heard about it.
    #[test]
    fn a_file_without_a_place_in_the_bucket_is_named_and_the_advice_works() {
        let long = format!("{}.sqlite3", "a".repeat(64));
        let left_out = ["_internal.sqlite3", &long, "delta/database.sqlite3", "müller.sqlite3", "shop.example.com.sqlite3", "two words/main.sqlite3"];
        let (dir, store) = tenants_with(&[&left_out[..], &["beta.sqlite3", "Gamma/main.sqlite3"]].concat());
        std::fs::create_dir(dir.join("uploads of nobody")).unwrap();
        std::fs::write(dir.join("just being created.sqlite3"), "").unwrap();
        let mut pool = pool_for(&dir, &store, vec![]);
        assert!(pool.sync_pass().iter().all(Result::is_ok));
        assert_eq!((pool.snapshot().active_databases, pool.snapshot().databases_left_out), (2, left_out.len()));
        assert!(pool.prometheus_metrics().contains(&format!("\nlitebucket_wal_databases_left_out {}\n", left_out.len())));
        assert!(lines(&pool, &dir).is_empty(), "each of them was named already");

        // What each line says, typed in.
        let said = lines(&pool_for(&dir, &store, vec![]), &dir);
        assert_eq!(said.len(), left_out.len(), "{said:#?}");
        let dbs: Vec<_> = left_out.iter().map(|file| {
            let path = dir.join(file);
            let line = said.iter().find(|line| line.starts_with(&format!("NO BACKUP of {}: ", path.display()))).unwrap();
            let example = line.split_once("for example ").unwrap().1.split_once(": with --db").unwrap().0;
            let (example, prefix) = example.rsplit_once('=').unwrap();
            assert_eq!(Path::new(example), path);
            ReplicateDbTarget { path, prefix: prefix.into(), tenant_key_id: None }
        }).collect();
        let mut pool = pool_for(&dir, &store, dbs);
        assert!(pool.sync_pass().iter().all(Result::is_ok));
        assert_eq!(pool.snapshot().databases_left_out, 0);
        let names = ["a".repeat(50), "beta".into(), "delta".into(), "gamma".into(), "internal".into(), "m-ller".into(), "shop-example-com".into(), "two-words".into()];
        let files = [long.as_str(), "beta.sqlite3", "delta/database.sqlite3", "Gamma/main.sqlite3", "_internal.sqlite3", "müller.sqlite3", "shop.example.com.sqlite3", "two words/main.sqlite3"];
        let expected: Vec<_> = names.iter().zip(files).map(|(name, file)| (format!("app/t/{name}"), file.to_string())).collect();
        assert_eq!(backed_up(&dir, &store), expected);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Before, whichever was listed first had the place, and that could change with each start.
    #[test]
    fn of_two_files_with_one_place_the_one_that_has_it_keeps_it() {
        for [first, second] in [["Acme.sqlite3", "acme.sqlite3"], ["acme.sqlite3", "Acme.sqlite3"], ["gamma.db", "gamma.sqlite3"], ["gamma/main.sqlite3", "gamma.db"]] {
            let (dir, store) = tenants_with(&[first]);
            let mut running = pool_for(&dir, &store, vec![]);
            running.sync_pass();
            add_tenant(&dir, second);
            let place = format!("app/t/{}", first.to_ascii_lowercase().split(['.', '/']).next().unwrap());
            for (pool, when) in [(&mut running, "goes on"), (&mut pool_for(&dir, &store, vec![]), "starts again")] {
                assert!(pool.sync_pass().iter().all(Result::is_ok), "{first}, {when}");
                assert_eq!(pool.snapshot().databases_left_out, 1, "{first}, {when}");
                assert_eq!(backed_up(&dir, &store), [(place.clone(), first.to_string())], "{when}");
                assert!(pool.said_left_out.contains(&dir.join(second)), "{first}, {when}");
            }
            // The second one gets a place of its own, and the first one keeps its own.
            let own = ReplicateDbTarget { path: dir.join(second), prefix: "app/t/second".into(), tenant_key_id: None };
            let mut pool = pool_for(&dir, &store, vec![own]);
            pool.sync_pass();
            assert_eq!(pool.snapshot().databases_left_out, 0);
            assert_eq!(backed_up(&dir, &store), [(place, first.to_string()), ("app/t/second".into(), second.to_string())]);
            let _ = std::fs::remove_dir_all(&dir);
        }
        // Nobody knows on a new server. Then it is the one with exactly that name, or the one without a place of its own.
        for own in [None, Some("acme.sqlite3")] {
            let (dir, store) = tenants_with(&["Acme.sqlite3", "acme.sqlite3"]);
            let own: Vec<_> = own.iter().map(|file| ReplicateDbTarget { path: dir.join(file), prefix: "app/t/second".into(), tenant_key_id: None }).collect();
            let file = if own.is_empty() { "acme.sqlite3" } else { "Acme.sqlite3" };
            pool_for(&dir, &store, own).sync_pass();
            assert!(backed_up(&dir, &store).contains(&("app/t/acme".to_string(), file.to_string())), "{file}");
            let _ = std::fs::remove_dir_all(&dir);
        }
        // Nothing is noted, but it's running.
        let (dir, store) = tenants_with(&["Acme.sqlite3"]);
        let mut config = pool_for(&dir, &store, vec![]).config;
        config.replicator.persist_position = false;
        let mut running = WalReplicatorPool::new(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, None, config);
        running.sync_pass();
        add_tenant(&dir, "acme.sqlite3");
        running.sync_pass();
        assert_eq!((running.left_out, backed_up(&dir, &store)), (1, vec![("app/t/acme".to_string(), "Acme.sqlite3".to_string())]));
        let _ = std::fs::remove_dir_all(&dir);
        // Older releases changed from one to the other. The one with the newer position was the last.
        let (dir, store) = tenants_with(&["acme.sqlite3"]);
        pool_for(&dir, &store, vec![]).sync_pass();
        add_tenant(&dir, "Acme.sqlite");
        let [first, second] = ["acme.sqlite3", "Acme.sqlite"].map(|file| dir.join(file));
        let mut position: serde_json::Value = serde_json::from_slice(&std::fs::read(wal_pos_path_for(&first)).unwrap()).unwrap();
        position["txid"] = (position["txid"].as_u64().unwrap() + 1).into();
        position["whose"] = file_and_folder(&second).into();
        std::fs::write(wal_pos_path_for(&second), position.to_string()).unwrap();
        let both = [("acme".to_string(), first), ("acme".to_string(), second.clone())];
        assert_eq!(pool_for(&dir, &store, vec![]).who_keeps("app/t/acme", &both, &HashSet::new()), Some(second));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The first customer's file is deleted, or the server starts again, or both. Two people's rows would be mixed up in one backup.
    #[test]
    fn a_second_file_never_gets_the_place_of_the_first_one_by_itself() {
        let pairs = [["Acme.sqlite", "acme.sqlite3"], ["acme.db", "ACME.sqlite"], ["acme/main.sqlite3", "ACME.sqlite"]];
        for ([first, second], in_a_state_dir) in pairs.into_iter().flat_map(|pair| [(pair, false), (pair, true)]) {
            let (dir, store) = tenants_with(&[first]);
            let pool = |dbs| {
                let mut config = pool_for(&dir, &store, dbs).config;
                config.replicator.position_dir = in_a_state_dir.then(|| dir.with_extension("state"));
                WalReplicatorPool::new(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, None, config)
            };
            let what = format!("{first}, {second}, state dir: {in_a_state_dir}");
            let firsts = [("app/t/acme".to_string(), first.to_string())];
            let mut running = pool(vec![]);
            running.sync_pass();
            add_tenant(&dir, second);
            running.sync_pass();
            // Both write, so the times and sizes of the files say nothing any more. The next start only has its notes.
            for file in [first, second] {
                Connection::open(dir.join(file)).unwrap().execute_batch("CREATE TABLE more (v); PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            }
            for mut pool in [pool(vec![]), pool(vec![])] {
                assert!(pool.sync_pass().iter().all(Result::is_ok), "{what}");
                assert_eq!((pool.left_out, backed_up(&dir, &store)), (1, firsts.to_vec()), "{what}");
            }
            std::fs::remove_file(dir.join(first)).unwrap();
            for (mut pool, passes) in [(running, 3), (pool(vec![]), 2)] {
                (0..passes).for_each(|_| drop(pool.sync_pass()));
                assert_eq!((pool.left_out, pool.replicators.len(), backed_up(&dir, &store)), (1, 0, firsts.to_vec()), "{what}");
            }
            let why = pool(vec![]).who_keeps("app/t/acme", &[("acme".into(), dir.join(second))], &HashSet::new());
            assert_eq!(why, None, "{what}");
            assert_eq!(beside_real_file(&dir.join(second), "-litebucket-left-out").exists(), !in_a_state_dir, "{what}");
            // The note is about this place, and not about any other.
            let mut elsewhere = pool(vec![]);
            elsewhere.config.prefix_root = "another".into();
            elsewhere.sync_pass();
            assert_eq!((elsewhere.left_out, elsewhere.replicators.len()), (0, 1), "{what}");
            store.list_prefix("another/").unwrap().iter().for_each(|object| store.delete_object(&object.key).unwrap());
            // A place of its own, as the line says. And the first one may come back.
            let own = ReplicateDbTarget { path: dir.join(second), prefix: "app/t/second".into(), tenant_key_id: None };
            add_tenant(&dir, first);
            let mut both = pool(vec![own]);
            assert!(both.sync_pass().iter().all(Result::is_ok), "{what}");
            assert_eq!((both.left_out, backed_up(&dir, &store).len()), (0, 2), "{what}");
            let _ = std::fs::remove_dir_all(&dir);
            let _ = std::fs::remove_dir_all(dir.with_extension("state"));
        }
    }

    /// A folder that can't be written to. As long as the replicator runs, it knows by itself.
    #[test]
    fn a_second_file_never_gets_the_place_although_that_could_not_be_noted() {
        let (dir, store) = tenants_with(&["Acme.sqlite"]);
        let no_folder = dir.with_extension("file");
        std::fs::write(&no_folder, "").unwrap();
        let mut config = pool_for(&dir, &store, vec![]).config;
        config.replicator.position_dir = Some(no_folder.clone());
        let mut running = WalReplicatorPool::new(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, None, config);
        running.sync_pass();
        add_tenant(&dir, "acme.sqlite3");
        running.sync_pass();
        std::fs::remove_file(dir.join("Acme.sqlite")).unwrap();
        (0..3).for_each(|_| drop(running.sync_pass()));
        assert_eq!((running.left_out, backed_up(&dir, &store)), (1, vec![("app/t/acme".to_string(), "Acme.sqlite".to_string())]));
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_file(&no_folder);
    }

    /// In a state dir, both files have the same position. Older releases didn't note whose it is, but its size and time say so.
    #[test]
    fn a_position_in_a_state_dir_says_whose_it_is() {
        for (first, second) in [("Acme.sqlite", "acme.sqlite3"), ("acme.sqlite3", "Acme.sqlite")] {
            for noted_by_an_older_release in [false, true] {
                let (dir, store) = tenants_with(&[first]);
                let state = dir.with_extension("state");
                let start = || {
                    let mut config = pool_for(&dir, &store, vec![]).config;
                    config.replicator.position_dir = Some(state.clone());
                    WalReplicatorPool::new(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, None, config)
                };
                let mut before = start();
                before.sync_pass();
                let noted = before.replicators["app/t/acme"].position_file_path();
                drop(before);
                if noted_by_an_older_release {
                    let mut position: serde_json::Value = serde_json::from_slice(&std::fs::read(&noted).unwrap()).unwrap();
                    position.as_object_mut().unwrap().remove("whose").unwrap();
                    std::fs::write(&noted, position.to_string()).unwrap();
                }
                add_tenant(&dir, second);
                start().sync_pass();
                assert_eq!(backed_up(&dir, &store), [("app/t/acme".to_string(), first.to_string())], "older: {noted_by_an_older_release}");
                let _ = std::fs::remove_dir_all(&dir);
                let _ = std::fs::remove_dir_all(&state);
            }
        }
    }

    /// An older release took the first one in the folder's own order. If the app has written since, nothing else says whose position it is.
    #[test]
    fn an_older_releases_position_in_a_state_dir_stays_with_the_same_file() {
        for pair in [["Acme.sqlite3", "acme.sqlite3"], ["acme.db", "acme.sqlite3"], ["acme.sqlite3", "ACME.sqlite"], ["Acme.db", "ACME.sqlite3"], ["acme/main.sqlite3", "acme.sqlite3"]] {
            let (dir, store) = tenants_with(&pair);
            let state = dir.with_extension("state");
            let listed = std::fs::read_dir(&dir).unwrap().flatten().map(|entry| entry.path()).next().unwrap();
            let had_it = *pair.iter().find(|file| dir.join(file).starts_with(&listed)).unwrap();
            let start = |dbs: Vec<ReplicateDbTarget>, tenants_dir: Option<PathBuf>| {
                let mut config = pool_for(&dir, &store, dbs).config;
                config.tenants_dir = tenants_dir;
                config.replicator.position_dir = Some(state.clone());
                WalReplicatorPool::new(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, None, config)
            };
            let mut before = start(vec![ReplicateDbTarget { path: dir.join(had_it), prefix: "app/t/acme".into(), tenant_key_id: None }], None);
            before.sync_pass();
            let noted = before.replicators["app/t/acme"].position_file_path();
            drop(before);
            let mut position: serde_json::Value = serde_json::from_slice(&std::fs::read(&noted).unwrap()).unwrap();
            position.as_object_mut().unwrap().remove("whose").unwrap();
            std::fs::write(&noted, position.to_string()).unwrap();
            for file in pair {
                Connection::open(dir.join(file)).unwrap().execute_batch("CREATE TABLE more (v); PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            }
            start(vec![], Some(dir.clone())).sync_pass();
            assert_eq!(backed_up(&dir, &store), [("app/t/acme".to_string(), had_it.to_string())], "{pair:?}");
            let _ = std::fs::remove_dir_all(&dir);
            let _ = std::fs::remove_dir_all(&state);
        }
    }

    /// `--db` ends a path at the first `=`, so an example with one wouldn't work. A line break must not begin a new line.
    #[test]
    fn a_line_for_an_odd_name_gives_advice_that_works() {
        let files = ["a=b c.sqlite3", "a,b.sqlite3", "a\nb.sqlite3", "Acme7/Acme7.sqlite3", "BETA.SQLITE3"];
        let (dir, store) = tenants_with(&files);
        let mut pool = pool_for(&dir, &store, vec![]);
        pool.sync_pass();
        assert_eq!((pool.left_out, pool.replicators.len()), (3, 2), "a folder may have a database of the same name");
        assert!(["acme7", "beta"].iter().all(|name| pool.replicators.contains_key(&format!("app/t/{name}"))));
        for line in lines(&pool_for(&dir, &store, vec![]), &dir) {
            assert!(line.contains("place of its own in `dbs` in your code, for example app/t/a-b") && !line.contains(['\n']) && !line.contains("--db"), "{line}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Whoever leaves out a cache on purpose reads one line, and `--once` still ends with 0.
    #[test]
    fn other_databases_in_the_folder_of_a_tenant_are_named_in_one_line() {
        let (dir, store) = tenants_with(&["acme/main.sqlite3", "acme/queue.sqlite3", "acme/cache.db", "beta/main.sqlite3", "beta/x/deeper.sqlite3"]);
        std::fs::write(dir.join("beta/empty.sqlite3"), "").unwrap();
        let mut pool = pool_for(&dir, &store, vec![]);
        pool.sync_pass();
        assert_eq!((pool.snapshot().active_databases, pool.snapshot().databases_left_out), (2, 0));
        assert_eq!(pool.said_left_out, HashSet::from([dir.join("acme")]));
        // It only looks once a minute, because a folder can have thousands of uploads.
        add_tenant(&dir, "beta/later.sqlite3");
        pool.sync_pass();
        assert_eq!(pool.said_left_out.len(), 1);
        pool.looked_beside = Instant::now().checked_sub(Duration::from_secs(60));
        pool.sync_pass();
        assert_eq!(pool.said_left_out.len(), 2);
        std::fs::remove_file(dir.join("beta/later.sqlite3")).unwrap();
        let beside = look_for_tenants(&dir, true).beside;
        let line = pool_for(&dir, &store, vec![]).what_is_beside(&beside).unwrap();
        let both = format!("These are not: {}, {}. If", dir.join("acme/cache.db").display(), dir.join("acme/queue.sqlite3").display());
        assert!(line.contains(&both), "{line}");
        assert_eq!(pool.what_is_beside(&[]), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn a_link_in_the_folder_is_named() {
        let (dir, store) = tenants_with(&["beta.sqlite3"]);
        let elsewhere = dir.with_extension("elsewhere");
        ["epsilon.sqlite3", "zeta/main.sqlite3"].iter().for_each(|file| add_tenant(&elsewhere, file));
        for link in ["epsilon.sqlite3", "zeta"] {
            std::os::unix::fs::symlink(elsewhere.join(link), dir.join(link)).unwrap();
        }
        std::os::unix::fs::symlink(elsewhere.join("nothing"), dir.join("nowhere.sqlite3")).unwrap();
        // Whoever followed a line for this one would have two backups of the same file.
        std::os::unix::fs::symlink("beta.sqlite3", dir.join("theta.sqlite3")).unwrap();
        std::fs::write(dir.join("Not A Database.db"), "something else").unwrap();
        let mut pool = pool_for(&dir, &store, vec![]);
        pool.sync_pass();
        assert_eq!((pool.snapshot().active_databases, pool.snapshot().databases_left_out), (1, 2));
        assert_eq!(pool.said_left_out, HashSet::from(["epsilon.sqlite3", "zeta/main.sqlite3"].map(|file| dir.join(file))));
        let said = lines(&pool_for(&dir, &store, vec![]), &dir);
        let said: Vec<_> = said.iter().filter(|line| line.contains("epsilon") || line.contains("zeta")).collect();
        // The same two with places of their own, named by a path that leads through another link.
        let by_a_link = dir.with_extension("link");
        std::os::unix::fs::symlink(&dir, &by_a_link).unwrap();
        let dbs = ["epsilon.sqlite3", "zeta/main.sqlite3"].iter().enumerate().map(|(n, file)| {
            ReplicateDbTarget { path: by_a_link.join(file), prefix: format!("app/t/own-{n}"), tenant_key_id: None }
        });
        let mut own = pool_for(&dir, &store, dbs.collect());
        own.sync_pass();
        assert_eq!((own.left_out, own.replicators.len()), (0, 3));
        std::fs::remove_file(&by_a_link).unwrap();
        assert!(said.len() == 2 && said.iter().all(|line| line.contains(": it is a link, and in this folder links aren't followed.")), "{said:#?}");
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&elsewhere);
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

    /// Four databases as in Rails, and the app writes to only one. The others find nothing to upload, so they never notice that the bucket is gone.
    #[test]
    fn a_quiet_database_does_not_hide_that_another_one_fails() {
        let dir = std::env::temp_dir().join(format!("lb-ready-{}", uuid::Uuid::new_v4()));
        let tenants = dir.join("tenants");
        std::fs::create_dir_all(&tenants).unwrap();
        for named in [true, false] {
            let file = |name: &str| if named { dir.join(format!("{name}.sqlite3")) } else { tenants.join(format!("{name}.sqlite3")) };
            let apps = ["a", "b", "c"].map(|name| rows(&file(name), 1));
            let dbs = ["a", "b", "c"].map(|name| ReplicateDbTarget { path: file(name), prefix: format!("t/{name}"), tenant_key_id: None });
            let config = ReplicatePoolConfig {
                dbs: if named { dbs.to_vec() } else { vec![] },
                tenants_dir: (!named).then(|| tenants.clone()),
                prefix_root: "t".into(),
                ..Default::default()
            };
            let store = Arc::new(MemStore::default());
            let mut pool = WalReplicatorPool::new(store.clone(), None, config);
            let mut is_good = |writes: &[usize], bucket_is_gone: bool| {
                for app in writes {
                    apps[*app].execute("INSERT INTO t VALUES (1)", []).unwrap();
                }
                store.takes_no_commits.store(bucket_is_gone, Ordering::Relaxed);
                pool.last_good_pass = None;
                pool.sync_pass();
                (pool.status().is_healthy(60), pool.status().failing.len())
            };
            assert_eq!(is_good(&[], false), (true, 0), "the first pass, named: {named}");
            assert_eq!(is_good(&[], true), (true, 0), "nobody has anything to upload, named: {named}");
            assert_eq!(is_good(&[0], true), (false, 1), "one can't, and the others don't ask, named: {named}");
            assert_eq!(is_good(&[], true), (false, 1), "it still can't, named: {named}");
            assert_eq!(is_good(&[], false), (true, 0), "it is over, named: {named}");
            // Only one can't be uploaded, and another one shows that the bucket works.
            *store.takes_none_of.write() = Some("t/a/".into());
            assert_eq!(is_good(&[0], false), (false, 1), "named: {named}");
            assert_eq!(is_good(&[1], false), (!named, 1), "only for a customer, others count, named: {named}");
            *store.takes_none_of.write() = None;
            assert_eq!(is_good(&[], false), (true, 0), "named: {named}");
            // Nobody can restore it any more.
            pool.replicators.get_mut("t/b").unwrap().broken.looks = 2;
            assert_eq!(pool.status().is_healthy(60), !named, "named: {named}");
        }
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
            // Not "delete": the app may have written rows that are nowhere else. A start restores nothing in the last two.
            "stop the replicator, too, move the local file away together with its -wal, -shm and -litebucket-pos.json, and start again \
             (in tenants_dir or with --passive, pull it yourself)",
            "If the local DB is the right one, upload only this one with the `litebucket` program: the README has the command",
        ] {
            assert!(err.to_string().contains(part), "{err}");
        }
        // They count for all databases of the process.
        assert!(!err.to_string().contains("force-overwrite") && !err.to_string().contains("replace_larger_backup"), "{err}");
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

    /// With 1,024 open files and 1,000 databases, most backups stood still.
    #[test]
    fn databases_share_the_connections_that_there_is_room_for() {
        let dir = std::env::temp_dir().join(format!("lb-wal-share-{}", uuid::Uuid::new_v4()));
        let (tenants, store) = (dir.join("tenants"), Arc::new(MemStore::default()));
        std::fs::create_dir_all(&tenants).unwrap();
        let config = ReplicatePoolConfig { tenants_dir: Some(tenants.clone()), replicator: WalReplicatorConfig::default(), ..Default::default() };
        let mut pool = WalReplicatorPool::new(store.clone(), None, config);
        pool.connections = 3;
        // An app that opens database `n` and writes a row.
        let write = |n: usize| {
            let app = open_local_sqlite(&tenants.join(format!("t{n}.sqlite3"))).unwrap();
            app.busy_timeout(std::time::Duration::from_millis(20)).unwrap();
            app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t (x); INSERT INTO t VALUES (1)").unwrap();
            app
        };
        let pass = |pool: &mut WalReplicatorPool| {
            let modes: Vec<_> = pool.sync_pass().into_iter().map(|r| r.unwrap().mode).collect();
            (modes, pool.replicators.values().filter(|r| r.read_mark_conn.is_some()).count())
        };
        // If an app closes its database, SQLite deletes the WAL, and we keep no connection. The first time costs a whole upload, and from then on
        // the pages are compared.
        for expected in ["bootstrap", "wal_reset_sync", "wal_reset_delta"] {
            (0..3).for_each(|n| drop(write(n)));
            assert_eq!(pass(&mut pool), (vec![expected.to_string(); 3], 0));
        }
        // These apps keep theirs open, and they all fit. So each pass only uploads the new rows, and each database has its connection.
        let mut apps: Vec<_> = (0..3).map(write).collect();
        for _ in 0..3 {
            assert_eq!(pass(&mut pool), (vec!["incremental_wal".to_string(); 3], 3));
            apps.iter().for_each(|app| app.execute_batch("INSERT INTO t VALUES (4)").unwrap());
        }
        // Too many: those without a WAL keep nothing.
        for expected in ["bootstrap", "wal_reset_sync", "wal_reset_delta"] {
            (3..7).for_each(|n| drop(write(n)));
            let (modes, open) = pass(&mut pool);
            assert_eq!((&modes[3..], open), ([expected; 4].map(String::from).as_slice(), 3));
        }
        // All are written to at the same time, and their apps keep them open. Some start their WAL over, some close.
        apps.extend((3..7).map(write));
        for round in 0..6 {
            assert!(pass(&mut pool).1 <= 3);
            apps[round].execute_batch("INSERT INTO t VALUES (2); PRAGMA wal_checkpoint(TRUNCATE); INSERT INTO t VALUES (3)").unwrap(); // or it's busy
            apps[(round + 1) % 7] = write((round + 1) % 7);
            apps.iter().for_each(|app| app.execute_batch("INSERT INTO t VALUES (4)").unwrap());
        }
        drop(apps);
        assert!(pass(&mut pool).1 <= 3);
        for n in 0..7 {
            let back = dir.join(format!("back{n}"));
            crate::pull_sqlite_file_with_store(store.clone(), &format!("tenants/t{n}"), &back, None).unwrap();
            assert_eq!(count_rows(&back), count_rows(&tenants.join(format!("t{n}.sqlite3"))), "t{n}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An app, a replicator that looks in every pass, and what the backup has.
    struct Watched {
        dir: PathBuf,
        path: PathBuf,
        store: Arc<MemStore>,
        app: Connection,
        pool: WalReplicatorPool,
    }

    impl Watched {
        fn new(passive_shadow: bool) -> Self {
            let mut watched = Self::before_the_first_pass(passive_shadow);
            watched.pass().unwrap();
            for _ in 0..2 {
                watched.row();
                watched.pass().unwrap();
            }
            watched
        }
        fn before_the_first_pass(passive_shadow: bool) -> Self {
            let dir = std::env::temp_dir().join(format!("lb's standstill {}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (path, store) = (dir.join("app.sqlite3"), Arc::new(MemStore::default()));
            let app = open_local_sqlite(&path).unwrap();
            app.execute_batch("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (x)").unwrap();
            let pool = Self::start(&store, &path, passive_shadow);
            Self { dir, path, store, app, pool }
        }
        fn start(store: &Arc<MemStore>, path: &Path, passive_shadow: bool) -> WalReplicatorPool {
            let replicator = WalReplicatorConfig { look_every: Some(std::time::Duration::ZERO), passive_shadow, ..Default::default() };
            let dbs = vec![ReplicateDbTarget { path: path.into(), prefix: "t".into(), tenant_key_id: None }];
            WalReplicatorPool::new(store.clone(), None, ReplicatePoolConfig { dbs, replicator, ..Default::default() })
        }
        fn start_again(&mut self) {
            self.pool = Self::start(&self.store, &self.path, false);
        }
        /// Puts something else into the WAL. SQLite's index still counts the same frames.
        fn change_the_wal(&self, change: impl FnOnce(&mut [u8])) -> Vec<u8> {
            let wal = wal_path_for(&self.path);
            let before = std::fs::read(&wal).unwrap();
            let mut raw = before.clone();
            change(&mut raw);
            // raw open: a WAL, and nobody locks those.
            OpenOptions::new().write(true).open(&wal).unwrap().write_all(&raw).unwrap();
            before
        }
        /// Frame number `n` doesn't fit its checksum any more, so nobody can read it, or the ones after it.
        fn make_unreadable(&self, n: usize) -> Vec<u8> {
            self.change_the_wal(|raw| {
                let size = WAL_FRAME_HEADER_SIZE + parse_wal_header(raw).unwrap().page_size;
                raw[WAL_HEADER_SIZE + n * size + 16] ^= 1;
            })
        }
        fn row(&self) {
            self.app.execute("INSERT INTO t VALUES (hex(randomblob(1500)))", []).unwrap();
        }
        /// As PHP does it: the last one that closes it takes the WAL along.
        fn write_and_close(&mut self) {
            self.change_and_close("INSERT INTO t VALUES (hex(randomblob(1500)))");
        }
        fn change_and_close(&mut self, sql: &str) {
            let nothing = || Connection::open_in_memory().unwrap();
            self.app = nothing();
            self.pool.replicators.values_mut().for_each(|r| r.read_mark_conn = None);
            self.app = open_local_sqlite(&self.path).unwrap();
            self.app.execute_batch(sql).unwrap();
            self.app = nothing();
        }
        /// So many pages that a whole upload goes up in pieces, and the last commit has only a few pages.
        fn large_and_closed(passive_shadow: bool) -> Self {
            let mut watched = Self::new(passive_shadow);
            watched.pool.config.replicator.snapshot_chunk_pages = 16;
            watched.replicator().config.snapshot_chunk_pages = 16;
            watched.change_and_close("WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200) INSERT INTO t SELECT hex(randomblob(1500)) FROM n");
            for _ in 0..3 {
                watched.write_and_close();
                watched.pass().unwrap();
            }
            assert_eq!(watched.pass().unwrap(), "noop");
            assert!(!watched.replicator().own.unwrap().0.is_chunk_commit());
            watched
        }
        fn last_commit(&mut self) -> String {
            format!("t/ltx/{:016x}.ltx", self.replicator().current_txid)
        }
        fn pass(&mut self) -> Result<String, String> {
            let [result] = &self.pool.sync_pass()[..] else { panic!("one database") };
            result.as_ref().map(|report| report.mode.clone()).map_err(|(_, e)| e.to_string())
        }
        fn replicator(&mut self) -> &mut WalReplicator {
            self.pool.replicators.get_mut("t").unwrap()
        }
        fn backup(&self) -> i64 {
            let out = self.dir.join(format!("back-{}", uuid::Uuid::new_v4()));
            crate::pull_sqlite_file_with_store(self.store.clone(), "t", &out, None).unwrap();
            count_rows(&out)
        }
        fn has(&self, metric: &str) -> bool {
            self.pool.prometheus_metrics().lines().any(|line| line == metric)
        }
    }

    impl Drop for Watched {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// PHP does that for each request. SQLite takes the WAL along then, so every write used to cost a whole upload.
    #[test]
    fn an_app_that_closes_its_database_uploads_only_the_pages_that_have_changed() {
        for passive_shadow in [false, true] {
            let mut watched = Watched::new(passive_shadow);
            watched.app.execute_batch("WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200) INSERT INTO t SELECT hex(randomblob(1500)) FROM n").unwrap();
            watched.pass().unwrap();
            let mut rows = 202;
            let mut expect = |watched: &mut Watched, mode: &str, why: &str| {
                rows += 1;
                watched.write_and_close();
                assert_eq!(watched.pass().unwrap(), mode, "{why}, passive: {passive_shadow}");
                assert_eq!(watched.backup(), rows, "{why}, passive: {passive_shadow}");
            };
            expect(&mut watched, if passive_shadow { "wal_reset_delta" } else { "wal_reset_sync" }, "nothing to compare with yet");
            let stored = |watched: &Watched| watched.store.objs.read().values().map(|(object, _)| object.len()).sum::<usize>();
            let before = stored(&watched);
            (0..5).for_each(|_| expect(&mut watched, "wal_reset_delta", "each write"));
            assert!(stored(&watched) - before < 5 * 10 * 4096, "{} bytes", stored(&watched) - before);

            // In a large one, a whole upload is named on stderr. This isn't one.
            watched.replicator().config.snapshot_chunk_pages = 16;
            watched.replicator().said_whole = None;
            expect(&mut watched, "wal_reset_delta", "a large one");
            assert!(watched.replicator().said_whole.is_none());
            watched.replicator().config.snapshot_chunk_pages = 0;

            // Another file can be another database, also if most of its pages are the same.
            let copy = watched.dir.join("copy");
            std::fs::copy(&watched.path, &copy).unwrap();
            std::fs::rename(&copy, &watched.path).unwrap();
            expect(&mut watched, "wal_reset_sync", "another file");
            expect(&mut watched, "wal_reset_delta", "the same one again");

            // Some of it is missing in the bucket. More changes on top of that would help nobody.
            watched.replicator().broken.looks = 2;
            watched.replicator().config.look_every = Some(std::time::Duration::from_secs(1000));
            expect(&mut watched, "wal_reset_sync", "a broken backup");
            watched.replicator().broken.looks = 0;

            // A backup that had to begin anew remembers its pages as well.
            let everything = watched.replicator().current_txid;
            watched.replicator().begin_anew_after = Some(everything);
            expect(&mut watched, "bootstrap", "everything once more");
            expect(&mut watched, "wal_reset_delta", "after everything once more");

            // Another commit has the number of our last one, or nobody has it any more.
            let name = watched.last_commit();
            let (header, pages) = decode_ltx_pages_with_key(&watched.store.objs.read()[&name].0, None).unwrap();
            let again = |pages: &[(u32, Vec<u8>)]| {
                let txid = header.max_txid;
                encode_ltx_entries_with_key(LTX_FLAG_INCREMENTAL, 4096, header.commit_pages, txid, txid, header.timestamp_ms, pages, None).unwrap()
            };
            watched.store.objs.write().insert(name, (again(&pages), "theirs".into()));
            expect(&mut watched, "wal_reset_sync", "somebody else's commit");
            assert_eq!(watched.replicator().current_txid, header.max_txid + 1, "nothing else has gone up on top of that");
            expect(&mut watched, "wal_reset_delta", "ours again");
            let name = watched.last_commit();
            let ours = watched.store.objs.write().remove(&name).unwrap();
            watched.write_and_close();
            assert_eq!(watched.pass().unwrap(), "wal_reset_sync", "our last commit is gone");
            watched.store.objs.write().insert(name, ours);

            // It stays open now, so the WAL does, too. Then nobody needs the hashes, and each one costs 16 bytes.
            watched.write_and_close();
            watched.app = open_local_sqlite(&watched.path).unwrap();
            watched.row();
            assert_eq!(watched.pass().unwrap(), "wal_reset_delta");
            assert_eq!(watched.replicator().read_mark_active, !passive_shadow, "we keep our place");
            watched.row();
            assert_eq!(watched.pass().unwrap(), "incremental_wal");
            assert_eq!(watched.replicator().synced_page_hashes.is_some(), passive_shadow);
            assert_eq!(watched.replicator().own.unwrap().0.max_txid, watched.replicator().current_txid);
            assert_eq!(watched.backup(), count_rows(&watched.path));
        }
    }

    /// A file in an archive, or on a broken disk. Whatever goes on top of it would help nobody. A new start only knows from its position that the
    /// commit was ours, and of this very file.
    #[test]
    fn an_unreadable_last_commit_costs_a_whole_upload() {
        for (passive_shadow, starts_again, is_empty) in (0..8).map(|n| (n & 1 > 0, n & 2 > 0, n & 4 > 0)) {
            let what = format!("passive: {passive_shadow}, a new start: {starts_again}, empty: {is_empty}");
            let mut watched = Watched::large_and_closed(passive_shadow);
            let older = watched.dir.join("older");
            std::fs::copy(&watched.path, &older).unwrap();
            watched.write_and_close();
            watched.pass().unwrap();
            let name = watched.last_commit();
            if is_empty {
                watched.store.objs.write().get_mut(&name).unwrap().0.clear();
            } else {
                *watched.store.instead.write() = Some((name, 0, Box::new(|_, _| Err(403))));
            }
            if starts_again {
                let (aside, position) = (watched.dir.join("aside"), wal_pos_path_for(&watched.path));
                let (before, bookmark) = (watched.store.objs.read().len(), std::fs::read(&position).unwrap());
                std::fs::rename(&watched.path, &aside).unwrap();
                // A new server, empty or with some rows, and one that got an older copy, each with the position or without. Nobody knows what a
                // whole upload would replace.
                for (new_rows, has_position) in [None, Some(0), Some(200)].into_iter().flat_map(|rows| [(rows, false), (rows, true)]) {
                    watched.pool.replicators.clear();
                    let _ = std::fs::remove_file(&watched.path);
                    match new_rows {
                        Some(new_rows) => drop(rows(&watched.path, new_rows)),
                        None => drop(std::fs::copy(&older, &watched.path).unwrap()),
                    }
                    if has_position {
                        std::fs::write(&position, &bookmark).unwrap();
                    } else {
                        let _ = std::fs::remove_file(&position);
                    }
                    watched.pass().unwrap_err();
                    assert_eq!(watched.store.objs.read().len(), before, "{what}: {new_rows:?} rows, a position: {has_position}");
                }
                watched.pool.replicators.clear();
                std::fs::rename(&aside, &watched.path).unwrap();
                std::fs::write(&position, &bookmark).unwrap();
            }
            watched.write_and_close();
            assert_eq!(watched.pass().unwrap(), if starts_again { "bootstrap" } else { "wal_reset_sync" }, "{what}");
            watched.write_and_close();
            assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), ("wal_reset_delta", count_rows(&watched.path)), "{what}");
        }
    }

    /// Wherever `replicate` asks for our last commit: no answer says nothing about it, and neither does one that is cut off or has wrong bytes. A
    /// 503 used to be taken for a damaged commit at a start, and everything went up for nothing.
    #[test]
    fn no_answer_never_costs_a_whole_upload() {
        type Answer = fn(&mut Vec<u8>) -> Result<(), u16>;
        let cut_off: Answer = |there| {
            there.truncate(10);
            Ok(())
        };
        let wrong_bytes: Answer = |there| {
            there[0] ^= 1;
            Ok(())
        };
        let another_number: Answer = |there| {
            there[LTX_HEADER_SIZE - 1] ^= 1;
            Ok(())
        };
        // How often it arrives in a row. A second question in the same pass helps against a bad connection, but not against a busy server.
        let answers = [("503", (|_| Err(503)) as Answer, 1), ("503", |_| Err(503), 3), ("520", |_| Err(520), 2), ("cut off", cut_off, 1), ("wrong bytes", wrong_bytes, 1), ("another number", another_number, 1)];
        for (when, asked_before) in [("a start", 0), ("before the pages", 0), ("after the pages", 1), ("after a late answer", 1)] {
            for (answer, arrives, times) in answers {
                let what = format!("{when}: {answer}, {times} times");
                let mut watched = Watched::large_and_closed(false);
                let (name, whole) = (watched.last_commit(), watched.replicator().full_sync_count);
                *watched.store.instead.write() = Some((name, 0, Box::new(move |asked, there| if (asked_before..asked_before + times).contains(&asked) { arrives(there) } else { Ok(()) })));
                let whole = if when == "a start" {
                    watched.start_again();
                    0
                } else {
                    watched.write_and_close();
                    whole
                };
                if when == "after a late answer" {
                    watched.store.no_answer.store(true, Ordering::Relaxed);
                    watched.pass().unwrap_err();
                    watched.store.arrives();
                }
                if arrives(&mut vec![0; LTX_HEADER_SIZE]).is_err() {
                    for _ in 0..times {
                        if when == "before the pages" {
                            // In a long outage, every pass would read the whole database for nothing.
                            watched.replicator().mutants.while_comparing = Some(|_| panic!("it already knows that there is no answer"));
                        }
                        assert!(watched.pass().unwrap_err().contains("s3 status 5"), "{what}");
                    }
                    if when != "a start" {
                        watched.replicator().mutants.while_comparing = None;
                    }
                }
                let mode = if when == "before the pages" || when == "after the pages" && arrives(&mut vec![0; LTX_HEADER_SIZE]).is_ok() { "wal_reset_delta" } else { "noop" };
                assert_eq!((watched.pass().unwrap().as_str(), watched.replicator().full_sync_count), (mode, whole), "{what}");
                assert!(watched.store.instead.read().as_ref().unwrap().1 >= asked_before + times, "{what}: it never arrived");
                assert_eq!(watched.backup(), count_rows(&watched.path), "{what}");
            }
        }
    }

    /// Some servers answer like that for a file that is damaged on their disk, for as long as it is there. The backup has to go on.
    #[test]
    fn a_minute_without_an_answer_counts_as_unreadable() {
        for asked_before in [0, 1] {
            let mut watched = Watched::large_and_closed(false);
            let name = watched.last_commit();
            *watched.store.instead.write() = Some((name, 0, Box::new(move |asked, _| if asked < asked_before { Ok(()) } else { Err(503) })));
            watched.write_and_close();
            for _ in 0..3 {
                watched.pass().unwrap_err();
            }
            watched.replicator().no_answer = watched.replicator().no_answer.map(|since| since - Duration::from_secs(60));
            assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), ("wal_reset_sync", count_rows(&watched.path)));
            watched.write_and_close();
            assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), ("wal_reset_delta", count_rows(&watched.path)));

            // The minute begins anew after a whole upload that had another reason.
            let name = watched.last_commit();
            *watched.store.instead.write() = Some((name, 0, Box::new(|_, _| Err(503))));
            watched.write_and_close();
            watched.pass().unwrap_err();
            watched.replicator().broken.looks = 2;
            assert_eq!(watched.pass().unwrap(), "wal_reset_sync");
            assert!(watched.replicator().no_answer.is_none());
        }
    }

    /// The app writes once, for example at night. That used to be a whole upload, which repaired it.
    #[test]
    fn a_large_backup_with_a_hole_is_repaired_without_another_write() {
        for (passive_shadow, hole) in [false, true].into_iter().flat_map(|passive| ["a piece", "a commit", "all of it", "one wrong answer", "a commit, no answer", "a commit, slowly"].map(|hole| (passive, hole))) {
            let mut watched = Watched::large_and_closed(passive_shadow);
            // The first looks after the last write. Nobody writes again, but they have to go on.
            watched.store.unanswered_looks.store(if hole == "a commit, no answer" { 3 } else { 0 }, Ordering::SeqCst);
            if hole == "a commit, slowly" {
                *watched.store.meanwhile.write() = Some(Box::new(|| {
                    if std::thread::current().name() == Some("litebucket-wal-look") {
                        std::thread::sleep(Duration::from_millis(300));
                    }
                }));
            }
            if hole == "one wrong answer" {
                // Exactly one look may see the hole. So none is on its way when it begins.
                watched.replicator().config.look_every = Some(Duration::from_secs(1000));
                while watched.replicator().look.is_some() {
                    assert_eq!(watched.pass().unwrap(), "noop");
                }
                watched.replicator().config.look_every = Some(Duration::ZERO);
            }
            let last = watched.last_commit();
            let gone = watched.store.objs.read().keys().rfind(|key| key.contains(if hole == "a piece" { "/snapshots/c" } else { "/ltx/" }) && **key != last).cloned().unwrap();
            let there = watched.store.objs.write().remove(&gone).unwrap();
            watched.write_and_close();
            assert_eq!(watched.pass().unwrap(), "wal_reset_delta");
            let until = Instant::now() + Duration::from_secs(20);
            if hole == "one wrong answer" {
                watched.replicator().config.look_every = Some(Duration::from_secs(1000));
                while watched.replicator().broken.looks == 0 && Instant::now() < until {
                    assert_eq!(watched.pass().unwrap(), "noop");
                }
                watched.store.objs.write().insert(gone, there);
                watched.replicator().config.look_every = Some(Duration::ZERO);
            }
            if hole == "all of it" {
                // `shred`. What somebody has deleted doesn't come back by itself.
                watched.store.objs.write().clear();
            }
            // The looks have a thread of their own.
            let (expected, mut passes, mut n) = (if hole.starts_with("a ") { vec!["wal_reset_sync"] } else { vec![] }, vec![], 0);
            while n < 20 || passes.len() < expected.len() && Instant::now() < until {
                n += 1;
                passes.extend(Some(watched.pass().unwrap()).filter(|mode| mode != "noop"));
                std::thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(passes, expected, "{hole}, passive: {passive_shadow}");
            if hole == "all of it" {
                assert!(watched.store.objs.read().is_empty());
            } else {
                assert_eq!((watched.backup(), watched.replicator().is_broken()), (count_rows(&watched.path), false), "{hole}, passive: {passive_shadow}");
                // The next look can be a minute away. Until then, one whole upload is enough. And one look alone can be wrong.
                watched.replicator().config.look_every = Some(Duration::from_secs(1000));
                for (looks, mode) in [(1, "wal_reset_delta"), (2, "wal_reset_sync"), (0, "wal_reset_delta")] {
                    if looks > 0 {
                        watched.replicator().broken.looks = looks;
                    }
                    watched.write_and_close();
                    assert_eq!(watched.pass().unwrap(), mode, "{looks} looks");
                }
            }
        }
    }

    /// Between the look at our last commit and the upload, or while that one has no answer, somebody else gets the name.
    #[test]
    fn a_few_pages_never_stay_on_top_of_another_database() {
        for no_answer in [false, true] {
            let mut watched = Watched::large_and_closed(false);
            let name = watched.last_commit();
            let mut theirs = watched.store.objs.read().clone();
            let last = LtxHeader::decode(&theirs[&name].0).unwrap();
            let page = vec![(2, vec![7; 4096])];
            let other = encode_ltx_entries_with_key(LTX_FLAG_INCREMENTAL, 4096, last.commit_pages, last.max_txid, last.max_txid, 0, &page, None).unwrap();
            theirs.insert(name, (other, "theirs".into()));
            *watched.store.before_a_commit.write() = (!no_answer).then(|| theirs.clone());
            watched.write_and_close();
            if no_answer {
                watched.store.no_answer.store(true, Ordering::Relaxed);
                watched.pass().unwrap_err();
                *watched.store.objs.write() = theirs;
                watched.store.arrives();
            }
            assert_eq!(watched.pass().unwrap(), "wal_reset_sync", "no answer: {no_answer}");
            assert_eq!(watched.backup(), count_rows(&watched.path), "no answer: {no_answer}");
        }
    }

    /// Pages of another size have nothing to be compared with. And a file can get shorter although none of the others has changed.
    #[test]
    fn a_comparison_needs_pages_of_the_same_size() {
        let mut watched = Watched::new(false);
        for _ in 0..2 {
            watched.write_and_close();
            watched.pass().unwrap();
        }
        watched.change_and_close("PRAGMA journal_mode = DELETE; PRAGMA page_size = 1024; VACUUM; PRAGMA journal_mode = WAL");
        assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), ("wal_reset_sync", 4));
        watched.write_and_close();
        assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), ("wal_reset_delta", 5));

        let pages = |watched: &mut Watched| watched.replicator().last_commit_pages;
        let before = pages(&mut watched);
        // raw open: nobody has it open. SQLite does that if it is killed while it makes the file larger.
        let file = OpenOptions::new().write(true).open(&watched.path).unwrap();
        for longer in [3, 0] {
            file.set_len(u64::from(before + longer) * 1024).unwrap();
            assert_eq!(watched.pass().unwrap(), "wal_reset_delta");
            assert_eq!((pages(&mut watched), watched.backup()), (before + longer, 5));
        }
    }

    /// Whatever the reason is: here, we remember a wrong place in the WAL. Each pass said "nothing new", and nobody noticed.
    #[test]
    fn a_backup_that_stands_still_goes_on_after_a_whole_upload() {
        for passive_shadow in [false, true] {
            let mut watched = Watched::new(passive_shadow);
            watched.replicator().running_wal_cksum.0 ^= 1;
            let mut modes = Vec::new();
            for _ in 0..5 {
                watched.row();
                modes.push(watched.pass().unwrap());
            }
            // `--passive` compares, and only uploads the pages that have changed.
            let whole = if passive_shadow { "wal_reset_delta" } else { "wal_reset_sync" };
            assert_eq!(modes, ["noop", "noop", whole, "incremental_wal", "incremental_wal"]);
            assert_eq!(watched.backup(), 7);
            assert!(watched.has("litebucket_wal_standstills_total 1") && watched.has("litebucket_wal_prefix_failing{prefix=\"t\"} 0"));
            // Again so soon, and it only says so, until it's time for the next whole upload.
            let last = watched.replicator().standstill.last.as_mut().unwrap();
            assert!(last.1 > std::time::Duration::ZERO);
            last.1 = std::time::Duration::from_secs(1000);
            watched.replicator().running_wal_cksum.0 ^= 1;
            watched.row();
            let passes: Vec<_> = (0..5).map(|_| watched.pass()).collect();
            let stands_still = |pass: &Result<String, String>| pass.as_ref().is_err_and(|e| e.contains("the backup stands still"));
            assert!(passes[..2].iter().all(Result::is_ok) && passes[2..].iter().all(stands_still), "{passes:?}");
            // In every pass, not only when the next look is due.
            watched.replicator().config.look_every = Some(std::time::Duration::from_secs(1000));
            assert!((0..3).all(|_| stands_still(&watched.pass())));
            // We keep our place. Without it, the app could start the WAL over again and again, and each time we would upload everything.
            assert!(watched.replicator().read_mark_active || passive_shadow);
            assert!(watched.has("litebucket_wal_standstills_total 1") && watched.has("litebucket_wal_prefix_failing{prefix=\"t\"} 1"));
            // Credentials that have run out are the bucket's business, and no reason to wait.
            watched.replicator().standstill.last = None;
            watched.store.no_credentials.store(true, Ordering::Relaxed);
            assert!((0..2).all(|_| watched.pass().unwrap_err().contains("credential fetch failed")));
            watched.store.no_credentials.store(false, Ordering::Relaxed);
            assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), (whole, 8));
            // All databases are counted.
            let another = WalReplicator::with_config(watched.store.clone(), &watched.path, "a", None, Default::default());
            watched.pool.replicators.insert("a".into(), another);
            assert!(watched.has("litebucket_wal_standstills_total 2") && watched.has("litebucket_wal_prefix_failing{prefix=\"t\"} 0"));
        }
    }

    /// Two looks have found something, and then all is well again. The next two begin to count anew.
    #[test]
    fn only_looks_in_a_row_count() {
        for by_a_checkpoint in [false, true] {
            let mut watched = Watched::new(false);
            for _ in 0..3 {
                watched.replicator().running_wal_cksum.0 ^= 1;
                // One frame is enough.
                let before = committed_wal_frames(&watched.path).unwrap();
                watched.app.execute("UPDATE t SET x = x || 1 WHERE rowid = 1", []).unwrap();
                assert_eq!(committed_wal_frames(&watched.path).unwrap(), before + 1);
                assert_eq!([watched.pass().unwrap(), watched.pass().unwrap()], ["noop", "noop"]);
                assert_eq!(watched.replicator().standstill.looks, 2);
                if by_a_checkpoint {
                    watched.replicator().release_read_mark();
                    watched.app.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(())).unwrap();
                } else {
                    watched.replicator().running_wal_cksum.0 ^= 1;
                }
                assert_eq!(watched.pass().unwrap(), if by_a_checkpoint { "wal_reset_sync" } else { "incremental_wal" });
                assert_eq!(watched.replicator().standstill.looks, 0);
                if by_a_checkpoint {
                    watched.row();
                    assert_eq!(watched.pass().unwrap(), "incremental_wal");
                }
            }
            assert!(watched.has("litebucket_wal_standstills_total 0"));
        }
    }

    /// Whoever starts it again must not wait for three looks, and with `--once`, there is only this one pass.
    #[test]
    fn after_a_start_one_look_is_enough() {
        let mut watched = Watched::new(false);
        let from = committed_wal_frames(&watched.path).unwrap();
        watched.start_again();
        assert_eq!(watched.pass().unwrap(), "noop");
        assert!(watched.replicator().standstill.looked.is_some(), "at rest, the WAL isn't read in every pass");
        watched.row();
        let before = watched.make_unreadable(from);
        watched.start_again();
        assert!(watched.pass().unwrap_err().contains(UNREADABLE));
        assert!(watched.replicator().standstill.said.is_some());
        watched.change_the_wal(|raw| raw.copy_from_slice(&before));
        watched.start_again();
        assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), ("incremental_wal", 3));
        assert!(watched.has("litebucket_wal_standstills_total 0"));
    }

    /// Once, and not in each pass that fails. The bucket's own errors aren't said, and neither is a standstill that a whole upload has ended.
    ///
    /// CI runs this test alone, because it starts programs: see `an_inherited_connection_never_waits_for_a_lock_of_the_parent`.
    #[test]
    #[ignore = "starts programs, so it must run alone"]
    fn a_line_on_stderr_says_it_once() {
        // How many lines, and how many of them have the command.
        for (test, lines, commands) in [
            ("a_backup_that_stands_still_goes_on_after_a_whole_upload", 2, 2),
            ("a_first_upload_that_is_refused_is_said_at_once", 2, 2),
            ("without_the_shm_only_the_app_itself_can_copy", 1, 0),
            ("only_looks_in_a_row_count", 0, 0),
        ] {
            let test = format!("wal_replicator::tests::{test}");
            let run = std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact", &test, "--nocapture"]).output().unwrap();
            let said = String::from_utf8_lossy(&run.stderr);
            assert!(run.status.success(), "{said}");
            let count = |what| said.matches(what).count();
            assert_eq!((count("[litebucket] t: DON'T STOP OR RESTART ANYTHING YET"), count("VACUUM INTO")), (lines, commands), "{test}: {said}");
        }
    }

    /// An earlier upload of ours got no answer, and arrives just before the whole upload. That isn't another writer, so the pool must not
    /// give up the database.
    #[test]
    fn a_whole_upload_after_a_standstill_knows_our_own_uploads() {
        let mut watched = Watched::new(false);
        watched.row();
        watched.store.no_answer.store(true, Ordering::Relaxed);
        assert!(watched.pass().is_err());
        watched.replicator().running_wal_cksum.0 ^= 1;
        for _ in 0..3 {
            assert_eq!(watched.pass().unwrap(), "noop");
        }
        assert!(watched.store.on_its_way.read().is_empty() && watched.pool.fenced_prefixes().is_empty());
        watched.row();
        assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), ("incremental_wal", 4));
    }

    /// The same, but the WAL has frames that we can't read. A whole upload would put a state together that never was. So
    /// the backup stays as it is, and each pass fails, until SQLite has put everything into the file, or the frames can be read after all.
    #[test]
    fn a_whole_upload_never_replaces_a_better_backup() {
        for by_a_checkpoint in [true, false] {
            let mut watched = Watched::new(false);
            let from = committed_wal_frames(&watched.path).unwrap();
            watched.row();
            watched.row();
            let before = watched.make_unreadable(from);
            let objects = watched.store.objs.read().len();
            let passes: Vec<_> = (0..6).map(|_| watched.pass()).collect();
            assert!(passes[..2].iter().all(|pass| pass.as_deref() == Ok("noop")) && passes[2..].iter().all(Result::is_err), "{passes:?}");
            watched.pool.last_good_pass = None;
            assert!(watched.pass().is_err() && !watched.pool.is_healthy(60), "/ready says 503");
            assert_eq!((watched.store.objs.read().len(), watched.backup()), (objects, 2));
            assert!(watched.has("litebucket_wal_standstills_total 0") && watched.has("litebucket_wal_prefix_failing{prefix=\"t\"} 1"));
            // Nothing has changed for the app. Our read-mark is before these frames, so SQLite doesn't copy them.
            assert!(watched.replicator().read_mark_active);
            // Also if there are too few files for all databases.
            let connections = std::mem::replace(&mut watched.pool.connections, 0);
            assert!(watched.pass().is_err() && watched.replicator().read_mark_active);
            watched.pool.connections = connections;
            let checkpoint = "PRAGMA wal_checkpoint(TRUNCATE)";
            assert_eq!(watched.app.query_row(checkpoint, [], |r| r.get::<_, i64>(0)).unwrap(), 1, "busy");
            if by_a_checkpoint {
                watched.replicator().release_read_mark();
                watched.app.query_row(checkpoint, [], |_| Ok(())).unwrap();
            } else {
                watched.change_the_wal(|raw| raw.copy_from_slice(&before));
            }
            // A large WAL isn't read again in every pass.
            if !by_a_checkpoint {
                assert!(watched.pass().unwrap_err().contains(UNREADABLE), "not before a minute has passed");
                watched.replicator().standstill.refused = None;
            }
            watched.row();
            let mode = if by_a_checkpoint { "wal_reset_sync" } else { "incremental_wal" };
            assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), (mode, 5));
            assert!(watched.has("litebucket_wal_prefix_failing{prefix=\"t\"} 0"));
        }
    }

    /// Nothing is in the bucket yet, so no look can notice it. In the packages, nobody would see the error either.
    #[test]
    fn a_first_upload_that_is_refused_is_said_at_once() {
        for passive_shadow in [false, true] {
            let mut watched = Watched::before_the_first_pass(passive_shadow);
            let from = committed_wal_frames(&watched.path).unwrap();
            watched.row();
            watched.row();
            let before = watched.make_unreadable(from);
            assert!(watched.pass().unwrap_err().contains(UNREADABLE));
            assert!(watched.replicator().standstill.said.is_some());
            // It's the same WAL, so nobody reads it again before a minute has passed.
            let unreadable = watched.change_the_wal(|raw| raw.copy_from_slice(&before));
            assert!(watched.pass().is_err());
            watched.change_the_wal(|raw| raw.copy_from_slice(&unreadable));
            assert!(watched.store.objs.read().is_empty());
            // Now it's another WAL, or none. The next pass sees that, also if it's the last one before a stop.
            let busy: i64 = watched.app.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0)).unwrap();
            assert_eq!((busy, watched.pass().unwrap().as_str(), watched.backup()), (0, "bootstrap", 2));
        }
    }

    /// The header of the WAL is damaged while the app runs. To us, that looks like no WAL at all, but SQLite still counts its frames. The main
    /// file alone is older than the backup.
    #[test]
    fn a_wal_without_a_readable_header_never_replaces_the_backup() {
        for damage in [1, WAL_HEADER_SIZE] {
            let mut watched = Watched::new(false);
            watched.row();
            watched.change_the_wal(|raw| raw[WAL_HEADER_SIZE - damage..WAL_HEADER_SIZE].iter_mut().for_each(|byte| *byte = !*byte));
            assert!(watched.pass().unwrap_err().contains(UNREADABLE));
            assert_eq!((watched.backup(), watched.replicator().read_mark_active), (2, true));
        }
    }

    /// The order in the README: whoever stops the replicator first and then the app has every row in the file, and the backup goes on.
    #[test]
    fn stopping_in_the_order_of_the_readme_keeps_every_row() {
        let mut watched = Watched::new(false);
        let from = committed_wal_frames(&watched.path).unwrap();
        watched.row();
        watched.make_unreadable(from);
        watched.row();
        assert!((0..3).map(|_| watched.pass()).last().unwrap().is_err());
        // It has stopped, and the next one hasn't begun yet.
        watched.start_again();
        watched.app = Connection::open_in_memory().unwrap();
        assert_eq!(count_rows(&watched.path), 4);
        assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), ("wal_reset_sync", 4));
    }

    /// While the line is out, the command in it is all that saves the newest rows: the app writes, and we have the database open.
    ///
    /// It starts programs, so CI runs it alone.
    #[cfg(unix)]
    #[test]
    #[ignore = "starts programs, so it must run alone"]
    fn the_command_in_the_line_copies_every_row() {
        use std::os::unix::fs::PermissionsExt as _;
        if let (Some(file), Some(sql)) = (std::env::var_os("LITEBUCKET_TEST_FILE"), std::env::var("LITEBUCKET_TEST_SQL").ok()) {
            return Connection::open(file).unwrap().execute_batch(&sql).unwrap();
        }
        let mut watched = Watched::new(false);
        let from = committed_wal_frames(&watched.path).unwrap();
        watched.row();
        watched.make_unreadable(from);
        assert!((0..3).map(|_| watched.pass()).last().unwrap().is_err());
        assert!(watched.replicator().read_mark_active);
        // Another process with an SQLite of its own, also where there is no `sqlite3`.
        let program = watched.dir.join("sqlite3");
        let test = "wal_replicator::tests::the_command_in_the_line_copies_every_row";
        std::fs::write(&program, format!("#!/bin/sh\nLITEBUCKET_TEST_FILE=\"$1\" LITEBUCKET_TEST_SQL=\"$2\" exec \"$TEST\" --ignored --exact {test} --nocapture\n")).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let line = Standstill::line("t", watched.replicator().db_path(), "it stands still", false);
        let command = &line[line.find("cd '").unwrap()..line.find(". It's only good if").unwrap()];
        let path = std::env::join_paths(std::iter::once(watched.dir.clone()).chain(std::env::split_paths(&std::env::var_os("PATH").unwrap()))).unwrap();
        let (file, stop) = (&watched.path, AtomicBool::new(false));
        let (before, after) = std::thread::scope(|scope| {
            scope.spawn(|| {
                let app = open_local_sqlite(file).unwrap();
                app.execute_batch("PRAGMA wal_autocheckpoint = 0").unwrap();
                while !stop.load(Ordering::Relaxed) {
                    app.execute("INSERT INTO t VALUES (1)", []).unwrap();
                }
            });
            let before = count_rows(file);
            let done = std::process::Command::new("sh").args(["-c", command]).env("PATH", &path).env("TEST", std::env::current_exe().unwrap()).output();
            stop.store(true, Ordering::Relaxed);
            let done = done.unwrap();
            assert!(done.status.success(), "{command}: {}", String::from_utf8_lossy(&done.stderr));
            (before, count_rows(file))
        });
        let is_copy = |path: &PathBuf| path.file_name().unwrap().to_string_lossy().starts_with("copy-");
        let copies: Vec<_> = std::fs::read_dir(&watched.dir).unwrap().map(|entry| entry.unwrap().path()).filter(is_copy).collect();
        let copy = Connection::open(&copies[0]).unwrap();
        let sql = "SELECT count(*), max(rowid), (SELECT integrity_check FROM pragma_integrity_check) FROM t";
        let (rows, last, whole): (i64, i64, String) = copy.query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
        assert!(copies.len() == 1 && (before..=after).contains(&rows) && rows > 2, "{before} rows, then {rows} in the copy, then {after}");
        assert_eq!((last, whole.as_str(), watched.backup()), (rows, "ok", 2));
        // Now the disk is too small: SQLite leaves half a copy there.
        std::fs::write(&program, "#!/bin/sh\nc=$(echo \"$2\" | cut -d \"'\" -f 2)\ntouch new-$c $c $c-journal\nexit 1\n").unwrap();
        std::fs::remove_file(&copies[0]).unwrap();
        assert!(!std::process::Command::new("sh").args(["-c", command]).env("PATH", &path).status().unwrap().success());
        let left = |start: &str| std::fs::read_dir(&watched.dir).unwrap().filter(|entry| entry.as_ref().unwrap().file_name().to_string_lossy().starts_with(start)).count();
        assert_eq!((left("new-copy-"), left("copy-")), (1, 0));
    }

    /// Somebody has deleted the `-shm`. Every new process would only copy the rows that can be read, and say OK. So the line has no command.
    #[test]
    fn without_the_shm_only_the_app_itself_can_copy() {
        let mut watched = Watched::new(false);
        let from = committed_wal_frames(&watched.path).unwrap();
        watched.row();
        watched.make_unreadable(from);
        std::fs::remove_file(beside_real_file(&watched.path, "-shm")).unwrap();
        assert!((0..3).map(|_| watched.pass()).last().unwrap().is_err());
        let copy = watched.dir.join("copy");
        watched.app.execute("VACUUM INTO ?1", [copy.to_str().unwrap()]).unwrap();
        assert_eq!((count_rows(&copy), watched.backup()), (3, 2));
    }

    /// A deploy switches the link to the database to another file while uploads are refused. That one is healthy, and must not wait.
    #[cfg(unix)]
    #[test]
    fn a_refusal_ends_when_the_link_points_to_another_database() {
        let mut watched = Watched::new(false);
        let (link, other) = (watched.dir.join("link.sqlite3"), watched.dir.join("other.sqlite3"));
        std::os::unix::fs::symlink(&watched.path, &link).unwrap();
        watched.pool = Watched::start(&watched.store, &link, false);
        let from = committed_wal_frames(&watched.path).unwrap();
        watched.row();
        watched.make_unreadable(from);
        assert!((0..2).all(|_| watched.pass().is_err()));
        let app = open_local_sqlite(&other).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x); INSERT INTO t VALUES (1), (2), (3), (4), (5)").unwrap();
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(&other, &link).unwrap();
        assert_eq!((watched.pass().unwrap().as_str(), watched.backup()), ("wal_reset_sync", 5));
    }

    #[test]
    fn the_line_about_a_standstill_begins_with_what_not_to_do() {
        let line = Standstill::line("app/db", Path::new("/da'ta/it's.sqlite3"), "the backup stands still", false);
        let command = r#"cd '/da'\''ta' && c=copy-$(date +%s) && { sqlite3 './it'\''s.sqlite3' "VACUUM INTO '$c'" || { rm -f $c $c-journal; false; }; }"#;
        let parts = [
            "app/db: DON'T STOP OR RESTART ANYTHING YET",
            "Copy them first. That needs clearly more free space than the database has",
            command,
            "It's only good if it has the newest row that the app shows",
            "Then, or if there's no sqlite3, read this before you stop anything: https://github.com/cole-robertson/litebucket#a-backup-that-stands-still",
            "the backup stands still",
        ];
        let at: Vec<_> = parts.iter().map(|part| line.find(part).unwrap_or_else(|| panic!("{part} is missing: {line}"))).collect();
        assert!(at[0] == 0 && at.is_sorted(), "{line}");
        // Another refusal, which has a line of its own.
        let encrypted = VfsError::S3(S3Error::Config("NOTHING IS UPLOADED: its rows can be read in the bucket".into()));
        assert_eq!(Standstill::refusal(&encrypted), None);
    }

    /// If the WAL has started over since, the frames that were counted in the old one are all in the main file. And what has been uploaded
    /// from one WAL says nothing about another.
    #[test]
    fn a_look_at_the_backup_belongs_to_one_wal() {
        let mut watched = Watched::new(false);
        let (path, replicator) = (watched.path.clone(), watched.replicator());
        let now = read_wal_header_and_len(&wal_path_for(&path)).unwrap().0;
        let old = WalHeader { salt1: now.salt1.wrapping_sub(1), ..now.clone() };
        let other = WalHeader { salt2: !now.salt2, ..now.clone() };
        let uploaded = replicator.synced_wal_frames;
        assert!(uploaded > 0);
        assert_eq!([&now, &old, &other].map(|hdr| replicator.uploaded_of(hdr)), [uploaded, 0, 0]);
        let report = replicator.sync_once().unwrap();
        for _ in 0..2 * Standstill::LOOKS {
            assert_eq!(replicator.look_after_a_pass(&old, uploaded + 100, report.clone()).unwrap().mode, "noop");
        }
        assert_eq!(replicator.standstill.looks, 0);
    }

    /// All of this is healthy: a transaction that isn't committed yet, one that is taken back, a WAL that starts over, also between two
    /// looks at it, a checkpoint of ours, and an app that never stops writing.
    #[test]
    fn a_healthy_backup_never_stands_still() {
        for passive_shadow in [false, true] {
            let mut watched = Watched::new(passive_shadow);
            watched.app.execute_batch("PRAGMA cache_size = 1").unwrap();
            let large = "BEGIN; INSERT INTO t SELECT hex(randomblob(1500)) FROM t, t LIMIT 300";
            for round in 0..6 {
                watched.replicator().config.checkpoint_threshold_pages = [1, 1000][round % 2];
                watched.app.execute_batch(large).unwrap();
                (0..5).for_each(|_| drop(watched.pass().unwrap()));
                watched.app.execute_batch(["COMMIT", "ROLLBACK", "COMMIT; PRAGMA wal_checkpoint(TRUNCATE)"][round % 3]).unwrap();
                (0..5).for_each(|_| drop(watched.pass().unwrap()));
            }
            let (path, stop) = (watched.path.clone(), Arc::new(AtomicBool::new(false)));
            let busy = std::thread::spawn({
                let stop = stop.clone();
                move || {
                    let app = open_local_sqlite(&path).unwrap();
                    app.busy_timeout(std::time::Duration::from_secs(20)).unwrap();
                    app.execute_batch("PRAGMA wal_autocheckpoint = 20").unwrap();
                    while !stop.load(Ordering::Relaxed) {
                        app.execute("INSERT INTO t VALUES (1)", []).unwrap();
                    }
                }
            });
            let until = Instant::now() + std::time::Duration::from_secs(2);
            while Instant::now() < until {
                watched.pass().unwrap();
            }
            stop.store(true, Ordering::Relaxed);
            busy.join().unwrap();
            watched.pass().unwrap();
            assert_eq!(watched.backup(), count_rows(&watched.path));
            assert!(watched.has("litebucket_wal_standstills_total 0") && watched.replicator().standstill.looks == 0);
        }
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
        // The listing has the bucket's names, so the pool needs them, too.
        let typed = ReplicatePoolConfig { prefix_root: "app//t".into(), ..config.clone() };
        assert_eq!(WalReplicatorPool::try_new(Arc::new(MemStore::default()), None, typed).unwrap().config.prefix_root, "app/t");
        // Its command, as it stands there: it only gets a file that is missing.
        let command = line.trim_end().split_once("run: ").unwrap().1.replace("litebucket pull", "echo").replace("<tenant>", "acme");
        let (there, missing) = (dir.join("its file"), dir.join("another"));
        std::fs::write(&there, "rows").unwrap();
        for (file, gets) in [(&there, ""), (&missing, "--prefix app/t/acme -o ")] {
            let done = std::process::Command::new("sh").args(["-c", &command.replace("<its file>", &format!("'{}'", file.display()))]).output().unwrap();
            let ran = String::from_utf8(done.stdout).unwrap();
            assert!(ran.starts_with(gets) && ran.is_empty() == gets.is_empty(), "{command}: {ran}");
        }
        // No database has such a size.
        std::fs::write(dir.join("photo.jpg"), [1; 1000]).unwrap();
        std::fs::create_dir(dir.join("lost+found")).unwrap();
        // The database that was named with its own place says nothing about the others, however it was named.
        add_tenant(&dir, "main");
        let open = Connection::open(dir.join("main")).unwrap();
        open.execute_batch("INSERT INTO who VALUES ('open')").unwrap(); // with a -wal and a -shm
        assert_eq!(said(), line);
        #[cfg(unix)]
        {
            let elsewhere = dir.with_extension("link");
            std::os::unix::fs::symlink(dir.join("main"), &elsewhere).unwrap();
            for path in [dir.join("lost+found/../main"), elsewhere.clone()] {
                let main = ReplicateDbTarget { path, prefix: "app/t/main".into(), tenant_key_id: None };
                let mut log = Vec::new();
                name_tenants_left_in_bucket(&store, &ReplicatePoolConfig { dbs: vec![main], ..config.clone() }, &mut log);
                assert_eq!(String::from_utf8(log).unwrap(), line);
            }
            std::fs::remove_file(elsewhere).unwrap();
        }
        drop(open);
        add_tenant(&dir, "main-2");
        assert!(said().contains("Don't restore them before") && said().contains("main-2: that could be"), "{}", said());
        std::fs::remove_file(dir.join("main-2")).unwrap();
        // They may have been deleted here on purpose.
        std::fs::write(dir.join("gamma.sqlite3"), "").unwrap();
        assert_eq!(said(), "");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `pull` would replace a database that is newer than its backup.
    #[cfg(unix)]
    #[test]
    fn nobody_is_told_to_restore_where_a_database_could_be() {
        let store = MemStore::default();
        store.put_object("app/t/acme/ltx/1.ltx", vec![1]).unwrap();
        for case in ["Acme GmbH.sqlite3", "acme.data", "acme/data/app.db", "a link", "only half of it", "only half of it.db"] {
            let (dir, _) = tenants_with(&[case]);
            if case.starts_with("only half of it") {
                std::fs::write(dir.join(case), [1; 1000]).unwrap();
            }
            if case == "only half of it" {
                std::fs::write(dir.join("only half of it-journal"), "").unwrap();
            }
            if case == "a link" {
                std::fs::remove_file(dir.join(case)).unwrap();
                std::os::unix::fs::symlink("/not/mounted/acme.sqlite3", dir.join("acme.sqlite3")).unwrap();
            }
            let config = ReplicatePoolConfig { tenants_dir: Some(dir.clone()), prefix_root: "app/t".into(), ..Default::default() };
            let mut log = Vec::new();
            name_tenants_left_in_bucket(&store, &config, &mut log);
            let line = String::from_utf8(log).unwrap();
            assert!(line.contains(" 1 TENANTS") && line.contains("Don't restore them before") && !line.contains("litebucket pull"), "{case}: {line}");
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    /// Closing a file drops every lock that this process has on it, also those of the app's own connections.
    #[cfg(target_os = "linux")]
    #[test]
    fn looking_for_databases_leaves_the_locks_of_the_app_alone() {
        use std::os::fd::AsRawFd;
        let store = MemStore::default();
        store.put_object("app/t/acme/ltx/1.ltx", vec![1]).unwrap();
        for (file, is_given) in [("named", true), ("Acme GmbH.sqlite3", false), ("acme.data", false)] {
            let (dir, _) = tenants_with(&[file]);
            let app = Connection::open(dir.join(file)).unwrap();
            app.execute_batch("PRAGMA journal_mode = DELETE; BEGIN EXCLUSIVE").unwrap();
            // It may only be closed at the end. Asked through it, our own locks are somebody else's.
            let same = File::open(dir.join(file)).unwrap();
            let is_locked = || {
                // SAFETY: zeros are a valid `flock`, and it stays where it is during the call.
                unsafe {
                    let mut lock: libc::flock = std::mem::zeroed();
                    lock.l_type = libc::F_WRLCK as libc::c_short;
                    assert_eq!(libc::fcntl(same.as_raw_fd(), libc::F_OFD_GETLK, &mut lock), 0);
                    lock.l_type != libc::F_UNLCK as libc::c_short
                }
            };
            assert!(is_locked());
            let named = ReplicateDbTarget { path: dir.join(file), prefix: "app/named".into(), tenant_key_id: None };
            let dbs = if is_given { vec![named] } else { vec![] };
            let config = ReplicatePoolConfig { dbs, tenants_dir: Some(dir.clone()), prefix_root: "app/t".into(), ..Default::default() };
            let mut log = Vec::new();
            name_tenants_left_in_bucket(&store, &config, &mut log);
            assert!(!log.is_empty() && is_locked(), "{file}: the locks are gone");
            drop(app);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    /// Nobody can tell which databases are in there, so it isn't the same as a folder without any.
    #[cfg(unix)]
    #[test]
    fn a_folder_that_cant_be_read_is_not_an_empty_one() {
        use std::os::unix::fs::PermissionsExt;
        for (which, whole) in [("", true), ("acme", false)] {
            for mode in [0o000, 0o400] {
                for from_the_start in [true, false] {
                    let (dir, store) = tenants_with(&["acme/main.sqlite3", "beta/main.sqlite3"]);
                    std::fs::create_dir(dir.join("lost+found")).unwrap();
                    let may = |folder: PathBuf, mode| std::fs::set_permissions(folder, std::fs::Permissions::from_mode(mode)).unwrap();
                    may(dir.join("lost+found"), 0o000);
                    if std::fs::read_dir(dir.join("lost+found")).is_ok() {
                        return; // root may read everything
                    }
                    let (what, closed) = (format!("{which:?}, {mode:o}, from the start: {from_the_start}"), dir.join(which));
                    let mut pool = pool_for(&dir, &store, vec![]);
                    let passes = |pool: &mut WalReplicatorPool| {
                        pool.last_good_pass = None;
                        assert!(pool.sync_pass().iter().all(Result::is_ok), "{what}");
                        (pool.is_healthy(60), pool.left_out, pool.said_closed.len(), pool.replicators.len())
                    };
                    if !from_the_start {
                        assert_eq!(passes(&mut pool), (true, 0, 0, 2), "{what}");
                    }
                    // Twice: once it could be read, it is said again.
                    for _ in 0..2 {
                        may(closed.clone(), mode);
                        let now = [passes(&mut pool), passes(&mut pool)];
                        let mut log = Vec::new();
                        name_tenants_left_in_bucket(store.as_ref(), &pool.config, &mut log);
                        may(closed.clone(), 0o700);
                        assert_eq!(String::from_utf8(log).unwrap(), "", "{what}: it has a line already");
                        assert_eq!(now, [(!whole, 1, 1, if whole { 0 } else { 1 }); 2], "{what}");
                        assert_eq!(passes(&mut pool), (true, 0, 0, 2), "{what}");
                    }
                    assert_eq!(backed_up(&dir, &store).len(), 2, "{what}");
                    may(dir.join("lost+found"), 0o700);
                    std::fs::remove_dir_all(&dir).unwrap();
                }
            }
        }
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

    fn names_in(folder: &Path) -> Vec<String> {
        std::fs::read_dir(folder).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect()
    }

    /// An empty database under the name of the real one would look like a restored one.
    #[test]
    fn a_copy_that_somebody_deletes_does_not_become_an_empty_database() {
        let dir = std::env::temp_dir().join(format!("lb-restore-deleted-{}", uuid::Uuid::new_v4()));
        let new_server = dir.join("new-server");
        std::fs::create_dir_all(&new_server).unwrap();
        let mem = Arc::new(MemStore::default());
        let store: Arc<dyn BlockingObjectStore> = mem.clone();
        let live = dir.join("live.sqlite3");
        let app = open_local_sqlite(&live).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v); INSERT INTO t VALUES (1), (2);").unwrap();
        WalReplicator::new(Arc::clone(&store), &live, "shop/main", None).sync_once().unwrap();

        let path = new_server.join("app.sqlite3");
        let files = || names_in(&new_server);
        let rows = || -> i64 {
            open_local_sqlite(&path).unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
        };
        let target = ReplicateDbTarget { path: path.clone(), prefix: "shop/main".into(), tenant_key_id: None };
        let config = ReplicatePoolConfig { dbs: vec![target], ..ReplicatePoolConfig::default() };
        let mut pool = WalReplicatorPool::new(Arc::clone(&store), None, config);
        let pull = || pull_sqlite_file_with_store_opts(Arc::clone(&store), "shop/main", &path, None, None);

        // After it was written and before it is checked.
        let somebody_tidies_up = || {
            let folder = new_server.clone();
            *mem.meanwhile.write() = Some(Box::new(move || {
                let copies = names_in(&folder).into_iter().filter(|name| name.contains(".restoring.") && !name.ends_with(".lock"));
                copies.for_each(|copy| std::fs::remove_file(folder.join(copy)).unwrap());
            }));
        };
        somebody_tidies_up();
        for error in [pool.restore_missing_explicit_dbs().map(drop), pull().map(drop)] {
            let error = error.expect_err("the copy is gone").to_string();
            assert!(error.contains("was deleted") && !error.contains("damaged"), "{error}");
            assert_eq!(files(), [""; 0]);
        }
        // What a restore leaves that was killed. Docker starts it again and again. It goes before the new copy is there,
        // because both may be too large for the disk.
        let half = "app.sqlite3.restoring.0123456789abcdef";
        ["", ".lock"].iter().for_each(|end| std::fs::write(new_server.join(format!("{half}{end}")), "half").unwrap());
        let (folder, copies) = (new_server.clone(), Arc::new(Mutex::new(Vec::new())));
        let seen = Arc::clone(&copies);
        *mem.meanwhile.write() = Some(Box::new(move || {
            let copies = names_in(&folder).into_iter().filter(|name| name.contains(".restoring.") && !name.ends_with(".lock"));
            *seen.lock() = copies.collect();
        }));
        pool.restore_missing_explicit_dbs().unwrap();
        *mem.meanwhile.write() = None;
        let copies = copies.lock().clone();
        assert!(copies.len() == 1 && copies[0] != half, "{copies:?}");
        assert!(files().iter().all(|file| !file.contains(".restoring.")), "{:?}", files());
        assert_eq!(rows(), 2);

        // A database that is there stays as it is.
        somebody_tidies_up();
        pull().expect_err("the copy is gone");
        assert_eq!(rows(), 2);

        // After it was checked.
        let copy = new_server.join("app.sqlite3.restoring.1");
        prepare_unnamed_db(&copy, &path, "shop/main", 1, 2).expect_err("the copy is gone");
        assert!(!copy.exists());

        // `clone --redact` would upload it.
        crate::ops::redact(&copy, "DROP TABLE IF EXISTS secrets").expect_err("the copy is gone");
        assert!(!copy.exists());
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

    /// About one page for each row.
    fn rows(file: &Path, rows: usize) -> Connection {
        let c = open_local_sqlite(file).unwrap();
        c.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t (x)").unwrap();
        for _ in 0..rows {
            c.execute("INSERT INTO t VALUES (hex(randomblob(1500)))", []).unwrap();
        }
        c
    }

    /// Who is meant by the line, and who isn't.
    #[test]
    fn a_smaller_or_refused_database_that_takes_over_is_counted_once() {
        let start = |store: &Arc<MemStore>, file: &Path, force: bool| {
            let config = WalReplicatorConfig { allow_destructive_shrink: force, ..Default::default() };
            WalReplicator::with_config(store.clone(), file, "t", None, config)
        };
        // Rows that the new server has at the first look, whether it is forced, rows that come later, and how often it is said.
        for (at_first, force, later, said) in [
            (30, false, 0, 1),
            (1, true, 0, 1),
            (1, false, 30, 1),
            // Larger than the backup at once. The refusal before it is the only sign that it is another one.
            (1, false, 90, 1),
            (60, false, 5, 0),
            (90, false, 0, 0),
        ] {
            let dir = std::env::temp_dir().join(format!("lb-takeover-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (store, old, new) = (Arc::new(MemStore::default()), dir.join("old"), dir.join("new"));
            let app = rows(&old, 60);
            let mut there = start(&store, &old, false);
            there.sync_once().unwrap();
            // The first backup replaces nothing. And a database that shrinks while it is watched, or beside its position, is its own.
            app.execute_batch("DELETE FROM t WHERE rowid > 50; VACUUM").unwrap();
            there.sync_once().unwrap();
            assert_eq!(there.takeovers(), 0);
            drop((app, there));

            let _app = rows(&new, at_first);
            let mut r = start(&store, &new, force);
            let refused = r.sync_once().is_err();
            assert_eq!(refused, at_first == 1 && !force);
            drop(rows(&new, later));
            // An upload that fails is tried again, without another line.
            store.takes_no_commits.store(true, Ordering::Relaxed);
            for _ in 0..3 {
                assert!(r.sync_once().is_err() || (!refused && later == 0));
            }
            store.takes_no_commits.store(false, Ordering::Relaxed);
            r.sync_once().unwrap();
            drop(rows(&new, 1));
            r.sync_once().unwrap();
            assert_eq!(r.takeovers(), said, "{at_first} rows, forced: {force}, then {later}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// A server that was put back to the disk of yesterday, or an old one that is started again. Its position says so. Everybody else who has
    /// a position is on time, or behind by the commit that they were killed after.
    #[test]
    fn a_database_that_is_behind_its_backup_is_said() {
        let start = |store: &Arc<MemStore>, file: &Path| WalReplicator::new(store.clone(), file, "t", None);
        // Commits of another server since, what has happened to the file or its position, and whether it is said.
        type Then = fn(&Arc<MemStore>, &Path);
        fn an_own_commit(store: &Arc<MemStore>, file: &Path) {
            let old = std::fs::read(wal_pos_path_for(file)).unwrap();
            // Whoever is killed closes nothing.
            std::mem::forget(rows(file, 1));
            WalReplicator::new(store.clone(), file, "t", None).sync_once().unwrap();
            std::fs::write(wal_pos_path_for(file), old).unwrap();
        }
        /// The first start uploads it once more, and is killed as well before it can note that.
        fn an_own_commit_and_another_kill(store: &Arc<MemStore>, file: &Path) {
            an_own_commit(store, file);
            store.no_answer.store(true, Ordering::Relaxed);
            WalReplicator::new(store.clone(), file, "t", None).sync_once().unwrap_err();
            store.arrives();
        }
        let cases: [(&str, usize, Then, bool); 10] = [
            ("an ordinary start", 0, |_, _| {}, false),
            ("written without a replicator", 0, |_, file| drop(rows(file, 3)), false),
            ("killed right after an upload", 0, an_own_commit, false),
            ("killed twice in a row", 0, an_own_commit_and_another_kill, false),
            ("yesterday", 40, |_, _| {}, true),
            ("yesterday, one commit ago", 1, |_, _| {}, true),
            ("yesterday, and the app has written since", 40, |_, file| drop(rows(file, 3)), true),
            ("yesterday, copied without the time", 40, |_, file| File::open(file).unwrap().set_modified(std::time::UNIX_EPOCH).unwrap(), true),
            ("no position", 40, |_, file| std::fs::remove_file(wal_pos_path_for(file)).unwrap(), false),
            ("the position is about another backup", 40, |_, file| {
                let pos = std::fs::read_to_string(wal_pos_path_for(file)).unwrap();
                std::fs::write(wal_pos_path_for(file), pos.replace("\"prefix\":\"t\"", "\"prefix\":\"other\"")).unwrap();
            }, false),
        ];
        for journal in ["WAL", "DELETE"] {
            for (what, commits, then, said) in cases {
                let dir = std::env::temp_dir().join(format!("lb-behind-{}", uuid::Uuid::new_v4()));
                std::fs::create_dir_all(&dir).unwrap();
                let (store, old, other) = (Arc::new(MemStore::default()), dir.join("old"), dir.join("other"));
                let app = rows(&old, 20);
                app.execute_batch(&format!("PRAGMA journal_mode = {journal}")).unwrap();
                let mut r = start(&store, &old);
                r.sync_once().unwrap();
                app.execute("INSERT INTO t VALUES (1)", []).unwrap();
                r.sync_once().unwrap();
                // The app is stopped first, so nothing changes the file after the last look.
                drop((app, r));
                if commits > 0 {
                    crate::vfs::pull_sqlite_file_for_replication(store.clone(), "t", &other, None).unwrap();
                    let (app, mut r) = (rows(&other, 0), start(&store, &other));
                    for _ in 0..commits {
                        app.execute("INSERT INTO t VALUES (2)", []).unwrap();
                        r.sync_once().unwrap();
                    }
                }
                then(&store, &old);
                let mut r = start(&store, &old);
                r.sync_once().unwrap();
                assert_eq!(r.takeovers(), u64::from(said), "{what}, {journal}");
                // It is the newest one now.
                drop(rows(&old, 1));
                r.sync_once().unwrap();
                assert_eq!(r.takeovers(), u64::from(said), "{what}, {journal}, and the next commit");
                let _ = std::fs::remove_dir_all(&dir);
            }
        }
    }

    /// The note after the first kill says that the commit was ours. It must not say that nothing else can have happened to the file.
    #[test]
    fn after_a_kill_the_old_state_stays() {
        let dir = std::env::temp_dir().join(format!("lb-killed-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (store, file) = (Arc::new(MemStore::default()), dir.join("app"));
        let start = || {
            let config = WalReplicatorConfig { retain_duration_secs: 24 * 3600, ..Default::default() };
            WalReplicator::with_config(store.clone(), &file, "t", None, config)
        };
        let app = rows(&file, 20);
        // It has as many pages afterwards, so only the note says that the place is lost.
        let commit = || app.execute("UPDATE t SET x = hex(randomblob(1500)) WHERE rowid = 3", []).unwrap();
        start().sync_once().unwrap();
        let before = std::fs::read(wal_pos_path_for(&file)).unwrap();
        commit();
        start().sync_once().unwrap();
        std::fs::write(wal_pos_path_for(&file), before).unwrap();
        commit();
        store.takes_no_commits.store(true, Ordering::Relaxed);
        start().sync_once().unwrap_err();
        store.takes_no_commits.store(false, Ordering::Relaxed);
        start().sync_once().unwrap();
        let commit = store.get_object("t/ltx/0000000000000003.ltx").unwrap().body;
        assert_eq!(LtxHeader::decode(&commit).unwrap().flags & LTX_FLAG_SNAPSHOT, LTX_FLAG_SNAPSHOT);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The first whole upload of an older state arrives, but its answer doesn't. The next one replaces our own state, not the newer one.
    #[test]
    fn a_takeover_without_an_answer_is_said_once() {
        let dir = std::env::temp_dir().join(format!("lb-no-answer-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (store, old, other) = (Arc::new(MemStore::default()), dir.join("old"), dir.join("other"));
        let start = |file: &Path| {
            let config = WalReplicatorConfig { snapshot_chunk_pages: 8, ..Default::default() };
            WalReplicator::with_config(store.clone(), file, "t", None, config)
        };
        // Then each commit is a whole upload.
        let app = rows(&old, 30);
        app.execute_batch("PRAGMA journal_mode = DELETE").unwrap();
        start(&old).sync_once().unwrap();
        crate::vfs::pull_sqlite_file_for_replication(store.clone(), "t", &other, None).unwrap();
        let (newer, mut r) = (rows(&other, 0), start(&other));
        for _ in 0..3 {
            newer.execute("INSERT INTO t VALUES (2)", []).unwrap();
            r.sync_once().unwrap();
        }
        let mut r = start(&old);
        store.no_answer.store(true, Ordering::Relaxed);
        r.sync_once().unwrap_err();
        store.arrives();
        for _ in 0..2 {
            app.execute("INSERT INTO t VALUES (1)", []).unwrap();
            r.sync_once().unwrap();
        }
        assert_eq!(r.takeovers(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `--once` from cron: the app has closed its database, so its place in the WAL is gone. After a VACUUM, most pages are others.
    #[test]
    fn a_vacuum_between_two_starts_is_said_only_if_little_is_left() {
        for (pieces, left, said) in [(0, 50, 0), (8, 50, 0), (0, 20, 1), (8, 20, 1)] {
            let dir = std::env::temp_dir().join(format!("lb-vacuum-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (store, file) = (Arc::new(MemStore::default()), dir.join("app"));
            let once = || {
                let config = WalReplicatorConfig { retain_duration_secs: 24 * 3600, snapshot_chunk_pages: pieces, ..Default::default() };
                let mut r = WalReplicator::with_config(store.clone(), &file, "t", None, config);
                r.sync_once().unwrap();
                r.takeovers()
            };
            drop(rows(&file, 60));
            assert_eq!(once(), 0);
            rows(&file, 0).execute_batch(&format!("DELETE FROM t WHERE rowid <= {}; VACUUM", 60 - left)).unwrap();
            assert_eq!(once(), said, "{left} of 60 rows left, {pieces} pages in a piece");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Here no new file can be created beside the database, because its name would be too long. On a full disk, the reason is another one.
    #[test]
    fn a_position_is_saved_where_no_new_file_can_be() {
        let dir = std::env::temp_dir().join(format!("lb-full-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (store, file) = (Arc::new(MemStore::default()), dir.join("a".repeat(230)));
        let at = || read_persisted_position(&wal_pos_path_for(&file)).map(|pos| pos.txid);
        let app = rows(&file, 5);
        let mut r = WalReplicator::new(store.clone(), &file, "t", None);
        r.sync_once().unwrap();
        assert_eq!(at(), None, "it can be created after all");
        // Longer than ours, so the rest has to go.
        std::fs::write(wal_pos_path_for(&file), "x".repeat(5000)).unwrap();
        for txid in 2..5 {
            app.execute("INSERT INTO t VALUES (1)", []).unwrap();
            r.sync_once().unwrap();
            assert_eq!(at(), Some(txid));
        }
        // The next start goes on where this one was.
        drop(r);
        app.execute("INSERT INTO t VALUES (1)", []).unwrap();
        let mut r = WalReplicator::new(store.clone(), &file, "t", None);
        r.sync_once().unwrap();
        assert_eq!((r.current_txid(), r.full_sync_count(), r.takeovers()), (5, 0, 0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The command of a refusal, pasted hours later. By then, the running replicator has the database, and must not be fenced.
    #[test]
    fn the_command_of_a_refusal_uploads_only_what_is_refused() {
        let dir = std::env::temp_dir().join(format!("lb-only-refused-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (store, old, new) = (Arc::new(MemStore::default()), dir.join("old"), dir.join("new"));
        let pasted = |store: &Arc<MemStore>| {
            let config = WalReplicatorConfig { allow_destructive_shrink: true, only_if_refused: true, ..Default::default() };
            WalReplicator::with_config(store.clone(), &new, "t", None, config).sync_once().map(|r| r.txid).map_err(|e| e.to_string())
        };
        let nothing = |said: Result<u64, String>| assert!(said.as_ref().is_err_and(|e| e.contains("isn't refused any more, so nothing was uploaded")), "{said:?}");
        let _app = rows(&new, 1);
        nothing(pasted(&store));
        assert!(store.objs.read().is_empty(), "there was no backup, and nobody asked for the first one");
        drop(rows(&old, 60));
        WalReplicator::new(store.clone(), &old, "t", None).sync_once().unwrap();
        assert_eq!(pasted(&store), Ok(2));
        // The running one goes on from there. If somebody pastes it once more, it isn't in its way.
        let mut running = WalReplicator::new(store.clone(), &new, "t", None);
        for txid in 3..5 {
            drop(rows(&new, 1));
            nothing(pasted(&store));
            assert_eq!(running.sync_once().unwrap().txid, txid);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// One that goes up in pieces is said by the same rules, although its old state always stays.
    #[test]
    fn a_database_in_pieces_that_gets_smaller_is_its_own() {
        let dir = std::env::temp_dir().join(format!("lb-pieces-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (store, own, new) = (Arc::new(MemStore::default()), dir.join("own"), dir.join("new"));
        let start = |file: &Path| {
            let config = WalReplicatorConfig { snapshot_chunk_pages: 8, ..Default::default() };
            WalReplicator::with_config(store.clone(), file, "t", None, config)
        };
        let app = rows(&own, 60);
        // Then each commit is a whole upload.
        app.execute_batch("PRAGMA journal_mode = DELETE").unwrap();
        let mut r = start(&own);
        r.sync_once().unwrap();
        app.execute_batch("DELETE FROM t WHERE rowid > 40; VACUUM").unwrap();
        r.sync_once().unwrap();
        assert_eq!((r.full_sync_count(), r.takeovers()), (2, 0));
        drop((r, app));
        drop(rows(&new, 30));
        let mut r = start(&new);
        r.sync_once().unwrap();
        assert_eq!((r.full_sync_count(), r.takeovers()), (1, 1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `--force-overwrite` for a whole start would count for all databases of the process.
    #[test]
    fn the_command_that_keeps_a_small_database_is_for_that_one_only() {
        let dir = std::env::temp_dir().join(format!("lb-wal-refused-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let dir = dir.canonicalize().unwrap();
        let command = |file: &str, key: Option<EncryptionKey>, config: WalReplicatorConfig| {
            std::fs::write(dir.join(file), b"").unwrap();
            let config = WalReplicatorConfig { program: Some("/bin/lb".into()), ..config };
            let mut r = WalReplicator::with_config(Arc::new(MemStore::default()), dir.join(file), "t/acme", key.clone(), config);
            r.tenant_key_id = key.map(|_| "acme".into());
            r.how_to_keep_the_local_one()
        };
        let at = dir.display();
        let says = "this uploads only this one, and everything can keep running: '/bin/lb' replicate --once --force-overwrite --only-if-refused";
        let week = WalReplicatorConfig { retain_duration_secs: 7 * 24 * 3600, ..Default::default() };
        assert_eq!(command("a.db", None, week), format!("{says} --retain-hours 168 --db '{at}/a.db=t/acme'"));
        let all = WalReplicatorConfig { passive_shadow: true, position_dir: Some(dir.join("state")), retain_duration_secs: 5 * 3600, ..Default::default() };
        assert_eq!(
            command("it's.db", Some(EncryptionKey::from_bytes([7; 32])), all),
            format!("{says} --tenant-key-id 'acme' --retain-hours 5 --passive --state-dir '{at}/state' --db '{at}/it'\\''s.db=t/acme'")
        );
        assert!(!command("a=b.db", None, WalReplicatorConfig::default()).contains("/bin/lb"), "it would take `b.db=t/acme` for the name");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// It has to work as it stands there, also years later in a log.
    #[test]
    fn the_line_about_a_takeover_has_the_whole_command() {
        let dir = std::env::temp_dir().join(format!("lb-takeover-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("it's.sqlite3");
        drop(rows(&file, 0));
        let line = |program: Option<&str>, key_id: Option<&str>, hours: u64| {
            let config = WalReplicatorConfig { program: program.map(Into::into), retain_duration_secs: hours * 3600, ..Default::default() };
            let mut r = WalReplicator::with_config(Arc::new(MemStore::default()), &file, "tenants/a b", None, config);
            (r.tenant_key_id, r.current_txid, r.last_commit_pages) = (key_id.map(Into::into), 57, 300);
            r.about_the_takeover(65, false)
        };
        let path = file.canonicalize().unwrap().display().to_string().replace('\'', r"'\''");
        let what = format!("THIS BACKUP IS BEING REPLACED by a smaller or new database: '{path}'. It has 260 KB, the old one had 1200 KB");
        let until = (Utc::now() + chrono::TimeDelta::hours(168)).format("%Y-%m-%d ");
        let said = line(Some("/my bin/litebucket"), Some("a b"), 168);
        assert!(said.starts_with(&format!("tenants/a b: {what}. If that is wrong, stop the app. Until {until}")), "{said}");
        let command = format!("'/my bin/litebucket' pull --prefix 'tenants/a b' --tenant-key-id 'a b' --txid 57 -o '{path}.txid-57'");
        assert!(said.ends_with(&format!("everything can keep running: {command}")), "{said}");
        // Without retention, nobody can say how long it stays.
        let command = format!("litebucket pull --prefix 'tenants/a b' --txid 57 -o '{path}.txid-57'");
        let now = format!("tenants/a b: FETCH THE OLD ONE NOW if you need it, the next cleanup deletes it: {command}. {what}");
        assert_eq!(line(None, None, 0), now);
        assert!(!said.contains("  ") && !now.contains("  "), "{said}");

        // The one of yesterday. The bucket knows when its last commit was.
        let behind = |hours: u64| {
            let config = WalReplicatorConfig { retain_duration_secs: hours * 3600, ..Default::default() };
            let store = Arc::new(MemStore::default());
            let commit = crate::ltx::encode_ltx_with_key(LTX_FLAG_INCREMENTAL, 4096, 1, 60, 60, 1_800_000_000_000, &BTreeMap::new(), None).unwrap();
            store.put_if_none_match("tenants/a b/ltx/000000000000003c.ltx", commit).unwrap();
            let mut r = WalReplicator::with_config(store, &file, "tenants/a b", None, config);
            (r.current_txid, r.last_commit_pages, r.behind) = (60, 300, Some(20));
            r.about_the_takeover(300, false)
        };
        let what = format!(
            "THIS BACKUP IS BEING REPLACED by an older state of the same database: '{path}' stands at number 20, the backup at 60, from \
             2027-01-15 08:00 UTC"
        );
        let command = format!("litebucket pull --prefix 'tenants/a b' --txid 60 -o '{path}.txid-60'");
        let said = behind(168);
        let fine = format!("If this server was put back to an older state on purpose, or '{path}-litebucket-pos.json' couldn't be written, that's fine");
        assert!(said.starts_with(&format!("tenants/a b: {what}. {fine}. If not, stop the app. Until {until}")), "{said}");
        assert!(said.ends_with(&format!("this fetches the newer one as it was at its last commit, and everything can keep running: {command}")), "{said}");
        let now = format!("tenants/a b: FETCH THE NEWER ONE NOW if you need it, the next cleanup deletes it: {command}. {what}");
        assert_eq!(behind(0), now);
        assert!(!said.contains("  "), "{said}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// For a moment, the refused file is no database, or no more files may be opened. The next look must compare again, not go on.
    #[test]
    fn a_look_that_cannot_read_the_database_does_not_end_the_refusal() {
        let dir = std::env::temp_dir().join(format!("lb-unreadable-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (store, old, new) = (Arc::new(MemStore::default()), dir.join("old"), dir.join("new"));
        drop(rows(&old, 60));
        WalReplicator::new(store.clone(), &old, "t", None).sync_once().unwrap();
        drop(rows(&new, 1));
        let mut r = WalReplicator::new(store.clone(), &new, "t", None);
        r.sync_once().unwrap_err();
        let small = std::fs::read(&new).unwrap();
        std::fs::write(&new, vec![0; 8192]).unwrap();
        let said = r.sync_once().unwrap_err().to_string();
        assert!(said.contains("can't be read now"), "{said}");
        std::fs::write(&new, small).unwrap();
        assert!(r.sync_once().unwrap_err().to_string().contains("refusing to overwrite"));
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
        assert_eq!(rep.own.unwrap().0.max_txid, rep.current_txid);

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

    /// After some that have failed, however much is uploaded meanwhile. And nobody waits for that pause at the end.
    #[test]
    fn a_cleanup_waits_for_its_pause() {
        let (server, store) = (Server::new(5), Arc::new(MemStore::default()));
        let mut replicator = server.replicator("app.db", &store, None, false);
        (replicator.config.compact_every_txids, replicator.config.async_compact) = (2, true);
        let cleanups_after_uploads = |replicator: &mut WalReplicator, pause| {
            replicator.growing.lock().not_before = Some(Instant::now() + pause);
            for _ in 0..5 {
                server.app.execute("INSERT INTO t (v) VALUES ('new')", []).unwrap();
                replicator.sync_once().unwrap();
                while replicator.is_compacting() {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            replicator.bg_compaction_count.load(Ordering::Acquire)
        };
        assert_eq!(cleanups_after_uploads(&mut replicator, Duration::from_secs(3600)), 0);
        assert!(cleanups_after_uploads(&mut replicator, Duration::ZERO) > 0);
        replicator.growing.lock().not_before = Some(Instant::now() + Duration::from_secs(3600));
        let ends = Instant::now();
        drop(replicator);
        assert!(ends.elapsed() < Duration::from_secs(60));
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

    /// The app is stopped, another database gets the place of its own, and only then somebody deletes what lay beside the old one. Until then, nobody may copy the old WAL into
    /// the new file.
    #[cfg(unix)]
    #[test]
    fn a_database_put_in_place_gets_nothing_of_the_old_wal() {
        fn put_in_place(db: &Path) {
            if db.with_extension("new").exists() {
                std::fs::rename(db.with_extension("new"), db).unwrap();
            }
        }
        // The file keeps its number. In a process of its own: closing it here would drop our locks on it.
        fn copied_over(db: &Path) {
            if db.with_extension("new").exists() {
                assert!(std::process::Command::new("cp").args([&db.with_extension("new"), db]).status().unwrap().success());
                std::fs::remove_file(db.with_extension("new")).unwrap();
            }
        }
        for (when, comes) in [
            ("between two passes", put_in_place as fn(&Path)),
            ("right before the checkpoint", put_in_place),
            ("copied over it between two passes", copied_over),
            ("copied over it right before the checkpoint", copied_over),
            ("copied over it right after a checkpoint of the app, between two passes", copied_over),
        ] {
            let dir = std::env::temp_dir().join(format!("lb's place {}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
            let new = db.with_extension("new");
            let app = rows(&db, 20);
            app.execute("VACUUM INTO ?1", [new.to_str().unwrap()]).unwrap();
            open_local_sqlite(&new).unwrap().execute_batch("PRAGMA journal_mode = DELETE; INSERT INTO t VALUES ('only in the new one')").unwrap();
            let mut rep = WalReplicator::new(store.clone(), &db, "t", None);
            rep.sync_once().unwrap();
            for _ in 0..20 {
                app.execute("UPDATE t SET x = hex(randomblob(1500))", []).unwrap();
            }
            rep.sync_once().unwrap();
            if when.contains("checkpoint of the app") {
                app.execute_batch("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
                assert!(contents_of(&db).unwrap().checkpoints.unwrap().done > 100);
            }
            drop(app);
            assert!(std::fs::metadata(wal_path_for(&db)).unwrap().len() > 0, "our connection keeps it");
            let is_new = std::fs::read(&new).unwrap();
            rep.config.checkpoint_threshold_pages = 10; // due now
            match when.ends_with("between two passes") {
                true => comes(&db),
                false => rep.mutants.in_checkpoint_window = Some(comes),
            }
            let passes: Vec<_> = (0..3).map(|_| rep.sync_once().map(|r| (r.mode, r.checkpointed)).map_err(|e| e.to_string())).collect();
            assert!(std::fs::read(&db).unwrap() == is_new, "{when}: somebody has written into the new file. {} checkpoints, {passes:?}", rep.checkpoint_count());
            assert!(passes[2].as_ref().is_err_and(|why| why.contains("for a moment")), "{when}: {passes:?}");
            rep.waits = rep.waits.map(|(since, then, is_sure)| (since - Duration::from_secs(5), then, is_sure));
            let why = rep.sync_once().unwrap_err().to_string();
            // The commands work as they stand there, and then all of the new one is in the backup.
            let commands = &why[why.find("mv ").unwrap()..];
            let commands = commands.split_once(". (Only if").map_or(commands, |commands| commands.0);
            assert!(std::process::Command::new("sh").args(["-c", commands]).status().unwrap().success(), "{commands}");
            let app = rows(&db, 1);
            rep.sync_once().unwrap();
            assert_eq!(rep.takeovers(), 1, "{when}: one line says that all of it goes up");
            pull_sqlite_file_with_store_opts(store.clone(), "t", &dir.join("copy"), None, None).unwrap();
            let all = |db: &Connection| {
                assert_eq!(db.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok", "{when}");
                db.prepare("SELECT x FROM t ORDER BY rowid").unwrap().query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap).collect::<Vec<_>>()
            };
            assert_eq!((all(&app).len(), all(&app)[20].as_str()), (22, "only in the new one"), "{when}");
            assert_eq!(all(&Connection::open(dir.join("copy")).unwrap()), all(&app), "{when}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// The same, but it's only a copy of the same database. Nobody can prove that, so all of it goes up once. Here, nobody can tell either whether an app has it open: it's in our own process.
    /// Then it goes on once a checkpoint has copied pages into it. That somebody writes into the `-wal` says nothing: it can be an app that still has the old file open.
    #[cfg(unix)]
    #[test]
    fn a_copy_of_the_same_database_in_its_place_is_backed_up() {
        for is_busy in [false, true] {
            let dir = std::env::temp_dir().join(format!("lb-same-copy-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
            let mut rep = WalReplicator::new(store.clone(), &db, "t", None);
            let app = rows(&db, 5);
            app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA wal_autocheckpoint = 0; INSERT INTO t VALUES ('in the wal')").unwrap();
            rep.sync_once().unwrap();
            // The newest ones are only in the `-wal`.
            drop(rows(&db, 5));
            rep.sync_once().unwrap();
            drop(app);
            assert!(std::process::Command::new("sh").args(["-c", "cp -p app.db same && mv same app.db"]).current_dir(&dir).status().unwrap().success());
            rep.config.checkpoint_threshold_pages = 10;
            let app = rows(&db, 10);
            assert!(rep.sync_once().unwrap_err().to_string().contains("for a moment"));
            app.execute("INSERT INTO t VALUES ('later')", []).unwrap();
            assert!(rep.sync_once().is_err(), "it can be an app with the old file");
            app.execute_batch("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
            if is_busy {
                // Its `-wal` has started over before we looked. The sentence says what to do then.
                app.execute("INSERT INTO t VALUES ('later')", []).unwrap();
                rep.waits = rep.waits.map(|(since, then, is_sure)| (since - Duration::from_secs(5), then, is_sure));
                assert!(rep.sync_once().unwrap_err().to_string().contains("start the app, then restart the replicator"));
                rep = WalReplicator::new(store.clone(), &db, "t", None);
                rep.config.checkpoint_threshold_pages = 10;
            }
            let mut checkpoints = 0;
            for _ in 0..12 {
                checkpoints += u32::from(rep.sync_once().unwrap().checkpointed);
                app.execute("INSERT INTO t VALUES ('later')", []).unwrap();
            }
            rep.sync_once().unwrap();
            assert!(checkpoints > 0);
            pull_sqlite_file_with_store_opts(store.clone(), "t", &dir.join("copy"), None, None).unwrap();
            let count = |db: &Connection| db.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
            let rows = 34 + i64::from(is_busy);
            assert_eq!((count(&app), count(&Connection::open(dir.join("copy")).unwrap())), (rows, rows));
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Somebody starts the app with another file and the old `-wal`, although nobody should. Then the backup has what the app sees, and not only what it writes from now on.
    #[cfg(unix)]
    #[test]
    fn a_database_put_in_place_that_is_used_with_the_old_wal_is_backed_up_as_the_app_sees_it() {
        let dir = std::env::temp_dir().join(format!("lb-used-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
        let app = rows(&db, 5);
        app.execute_batch("CREATE TABLE u (x); INSERT INTO u VALUES ('before'); PRAGMA wal_checkpoint(TRUNCATE); PRAGMA wal_autocheckpoint = 0; INSERT INTO t VALUES ('in the wal')").unwrap();
        let mut rep = WalReplicator::new(store.clone(), &db, "t", None);
        rep.sync_once().unwrap();
        drop(app);
        let other = dir.join("other");
        std::fs::copy(&db, &other).unwrap();
        open_local_sqlite(&other).unwrap().execute_batch("PRAGMA journal_mode = DELETE; UPDATE u SET x = 'after'; PRAGMA journal_mode = WAL").unwrap();
        std::fs::rename(&other, &db).unwrap();
        rep.sync_once().unwrap_err();
        let app = rows(&db, 1);
        rep.sync_once().unwrap_err();
        app.execute_batch("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        rep.sync_once().unwrap();
        pull_sqlite_file_with_store_opts(store.clone(), "t", &dir.join("copy"), None, None).unwrap();
        let sees = |db: &Connection| db.query_row("SELECT (SELECT x FROM u), count(*), sum(x = 'in the wal') FROM t", [], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))).unwrap();
        assert_eq!((sees(&app), sees(&Connection::open(dir.join("copy")).unwrap())), (("after".into(), 7, 1), ("after".into(), 7, 1)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Another process that has a database open, as a shell or an app would. In this one, SQLite wouldn't ask the system for its locks.
    #[cfg(unix)]
    struct Shell(std::process::Child, std::io::BufReader<std::process::ChildStdout>);

    #[cfg(unix)]
    impl Shell {
        const OPENS: &str = "LITEBUCKET_TEST_A_SHELL_OPENS";

        fn opens(db: &Path) -> Self {
            let mut shell = std::process::Command::new(std::env::current_exe().unwrap());
            shell.args(["--exact", "wal_replicator::tests::a_shell_for_other_tests", "--nocapture"]).env(Self::OPENS, db);
            let mut child = shell.stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).spawn().unwrap();
            let says = std::io::BufReader::new(child.stdout.take().unwrap());
            let mut shell = Self(child, says);
            shell.run("SELECT count(*) FROM sqlite_schema");
            shell
        }

        fn run(&mut self, sql: &str) {
            use std::io::{BufRead as _, Write as _};
            writeln!(self.0.stdin.as_mut().unwrap(), "{sql}").unwrap();
            let done = self.1.by_ref().lines().map(Result::unwrap).find(|line| line.starts_with("done")).expect("the shell has ended");
            assert_eq!(done, "done: Ok(())", "{sql}");
        }
    }

    #[cfg(unix)]
    impl Drop for Shell {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_shell_for_other_tests() {
        let Some(db) = std::env::var_os(Shell::OPENS) else { return };
        let conn = open_local_sqlite(Path::new(&db)).unwrap();
        for sql in std::io::stdin().lines() {
            println!("\ndone: {:?}", conn.execute_batch(&sql.unwrap()));
        }
        std::process::exit(0); // without closing it
    }

    /// `db` with 20 rows and `u`, which says "before", and beside it `app.new`, where it says "after". All rows are only in the `-wal` as they are now.
    #[cfg(unix)]
    fn an_old_wal_with_nothing_copied(db: &Path) -> Connection {
        let app = rows(db, 20);
        app.execute_batch("CREATE TABLE u (x); INSERT INTO u VALUES ('before'); PRAGMA wal_checkpoint(TRUNCATE); PRAGMA wal_autocheckpoint = 0").unwrap();
        assert!(std::process::Command::new("cp").args([db, &db.with_extension("new")]).status().unwrap().success());
        open_local_sqlite(&db.with_extension("new")).unwrap().execute_batch("PRAGMA journal_mode = DELETE; UPDATE u SET x = 'after'; PRAGMA journal_mode = WAL").unwrap();
        app.execute("UPDATE t SET x = hex(randomblob(1500))", []).unwrap();
        app
    }

    /// If nothing can be compared, it's enough that somebody has the new file open: all of it goes up once, as they see it, and a line says so. But it can be somebody who only looks at a
    /// file that is about to get its own `-wal`. So nothing is written into it until a checkpoint of theirs has decided it.
    #[cfg(unix)]
    #[test]
    fn whoever_only_looks_at_a_database_put_in_place_finds_it_as_it_was() {
        let dir = std::env::temp_dir().join(format!("lb-looks-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
        let app = an_old_wal_with_nothing_copied(&db);
        let mut rep = WalReplicator::new(store.clone(), &db, "t", None);
        rep.config.retain_duration_secs = 3600;
        rep.sync_once().unwrap();
        let sees = |db: &Connection| -> (String, String) { db.query_row("SELECT (SELECT x FROM u), group_concat(x) FROM t", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap() };
        let (old, saw) = (rep.current_txid(), sees(&app));
        drop(app);
        std::fs::rename(db.with_extension("new"), &db).unwrap();
        assert_eq!(somebody_has_it_open(&db), Some(false));
        rep.config.checkpoint_threshold_pages = 10;
        assert!(rep.sync_once().unwrap_err().to_string().contains("for a moment"));
        let mut shell = Shell::opens(&db);
        assert_eq!(somebody_has_it_open(&db), Some(true));
        let both = || (std::fs::read(&db).unwrap(), std::fs::read(wal_path_for(&db)).unwrap());
        let as_it_was = both();
        let passes: Vec<_> = (0..4).map(|_| rep.sync_once().map(|done| (done.mode, done.checkpointed)).unwrap()).collect();
        assert!(both() == as_it_was, "somebody has written into the new file or its -wal: {passes:?}");
        assert_eq!((passes[0].0.as_str(), passes.iter().any(|(_, checkpointed)| *checkpointed), rep.takeovers()), ("wal_reset_sync", false, 1), "{passes:?}");
        let copy = |txid| {
            let copy = dir.join(format!("copy-{txid:?}"));
            pull_sqlite_file_with_store_opts(store.clone(), "t", &copy, txid, None).unwrap();
            sees(&Connection::open(copy).unwrap())
        };
        assert_eq!((copy(None), copy(Some(old))), (("after".into(), saw.1.clone()), saw));

        // The app does it itself. From then on, both belong together.
        shell.run("PRAGMA wal_checkpoint(PASSIVE); INSERT INTO t VALUES ('later')");
        let checkpointed = (0..3).filter(|_| {
            shell.run("INSERT INTO t VALUES (hex(randomblob(9000)))");
            rep.sync_once().unwrap().checkpointed
        });
        assert!(checkpointed.count() > 0);
        assert_eq!(rep.takeovers(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Between two looks, an app has opened the new file with the old `-wal`, and its checkpoint has copied everything. So the pages that were copied are in the new file, too. But the others
    /// are not those that the backup has.
    #[cfg(unix)]
    #[test]
    fn a_database_put_in_place_that_an_app_has_mixed_before_we_look_goes_up_whole() {
        let dir = std::env::temp_dir().join(format!("lb-mixed-before-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
        let app = an_old_wal_with_nothing_copied(&db);
        let mut rep = WalReplicator::new(store.clone(), &db, "t", None);
        rep.sync_once().unwrap();
        drop(app);
        std::fs::rename(db.with_extension("new"), &db).unwrap();
        let mut app = Shell::opens(&db);
        app.run("PRAGMA wal_checkpoint(PASSIVE)");
        for _ in 0..3 {
            app.run("INSERT INTO t VALUES ('later')");
            rep.sync_once().unwrap();
        }
        pull_sqlite_file_with_store_opts(store.clone(), "t", &dir.join("copy"), None, None).unwrap();
        let sees = |db: &Connection| -> (String, i64) { db.query_row("SELECT (SELECT x FROM u), count(*) FROM t", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap() };
        assert_eq!((sees(&Connection::open(dir.join("copy")).unwrap()), rep.takeovers()), (("after".into(), 23), 1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An app that has opened the new file with the old `-wal`, and always changes the same pages. There is never anything to compare, and our own checkpoints have to wait. But the app's
    /// own ones go on, and then ours.
    #[cfg(unix)]
    #[test]
    fn the_wal_of_a_database_put_in_place_does_not_grow_without_end() {
        for due_after in [30, 50] {
            let dir = std::env::temp_dir().join(format!("lb-hot-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
            let app = an_old_wal_with_nothing_copied(&db);
            let mut rep = WalReplicator::new(store.clone(), &db, "t", None);
            rep.config.checkpoint_threshold_pages = due_after;
            rep.sync_once().unwrap();
            drop(app);
            std::fs::rename(db.with_extension("new"), &db).unwrap();
            let mut app = Shell::opens(&db);
            app.run("PRAGMA wal_autocheckpoint = 30");
            let (mut ours, mut whole) = (0, Vec::new());
            for n in 0..30 {
                app.run("UPDATE t SET x = hex(randomblob(1500))");
                let done = rep.sync_once().unwrap();
                ours += u32::from(done.checkpointed);
                whole.extend((done.mode == "wal_reset_sync").then_some(n));
            }
            let frames = std::fs::metadata(wal_path_for(&db)).unwrap().len() / 4120;
            assert!(ours > 5 && frames < 120, "{ours} checkpoints of ours, and {frames} frames in the -wal");
            // Once for the new file. The app starts the `-wal` over without us, and then only the changed pages go up, or all of it once more if there was a commit in between.
            assert!((1..=1 + usize::from(due_after > 40)).contains(&whole.len()) && whole.iter().all(|n| *n < 6), "{due_after}: everything went up in the passes {whole:?}");
            pull_sqlite_file_with_store_opts(store.clone(), "t", &dir.join("copy"), None, None).unwrap();
            let sees = |db: &Connection| -> (String, String) { db.query_row("SELECT (SELECT x FROM u), group_concat(x) FROM t", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap() };
            assert_eq!(sees(&Connection::open(dir.join("copy")).unwrap()), sees(&open_local_sqlite_ro(&db).unwrap()));
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Somebody copies another database into the same file with `cp`, while the app runs on. If the pages show it, nothing is uploaded. Whoever reads that has to know that the database can be
    /// damaged, and where the old one is.
    #[cfg(unix)]
    #[test]
    fn an_app_that_runs_while_another_database_is_copied_over_its_own_hears_that_both_are_mixed() {
        // Then the copy gets the same time as the checkpoint just before it.
        for stands_still in [false, true] {
            simulate_a_file_clock_that_stands_still(stands_still);
            let dir = std::env::temp_dir().join(format!("lb-mixed-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
            let app = an_old_wal_with_nothing_copied(&db);
            let mut rep = WalReplicator::new(store, &db, "t", None);
            rep.sync_once().unwrap();
            app.execute_batch("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
            rep.sync_once().unwrap();
            let _runs_on = Shell::opens(&db);
            drop(app);
            assert!(std::process::Command::new("cp").args([&db.with_extension("new"), &db]).status().unwrap().success());
            assert!(rep.sync_once().unwrap_err().to_string().contains("for a moment"), "the clock stands still: {stands_still}");
            rep.waits = rep.waits.map(|(since, then, is_sure)| (since - Duration::from_secs(5), then, is_sure));
            let why = rep.sync_once().unwrap_err().to_string();
            assert!(why.contains("an app uses it together with the old one's -wal") && why.contains(&format!("--txid {}", rep.current_txid())) && !why.contains("DON'T START"), "{why}");
            let _ = std::fs::remove_dir_all(&dir);
        }
        simulate_a_file_clock_that_stands_still(false);
    }

    /// Somebody goes back to a copy from just before. It has all pages that were copied last, and the newest rows are only in the old `-wal`, which is about to be deleted. So our checkpoint
    /// must not bring them back.
    #[cfg(unix)]
    #[test]
    fn a_copy_from_just_before_put_in_place_stays_as_it_is() {
        let dir = std::env::temp_dir().join(format!("lb-just-before-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let app = an_old_wal_with_nothing_copied(&db);
        let mut rep = WalReplicator::new(Arc::new(MemStore::default()), &db, "t", None);
        rep.sync_once().unwrap();
        app.execute_batch("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        let sh = |command: &str| assert!(std::process::Command::new("sh").args(["-c", command]).current_dir(&dir).status().unwrap().success());
        sh("cp -p app.db before");
        app.execute("INSERT INTO t VALUES ('a mistake')", []).unwrap();
        rep.sync_once().unwrap();
        // It still runs, and is about to be started again.
        let _runs_on = Shell::opens(&db);
        drop(app);
        sh("mv before app.db");
        let as_it_was = std::fs::read(&db).unwrap();
        rep.config.checkpoint_threshold_pages = 10;
        let passes: Vec<_> = (0..3).map(|_| rep.sync_once().map(|done| (done.mode, done.checkpointed)).map_err(|why| why.to_string())).collect();
        assert!(std::fs::read(&db).unwrap() == as_it_was && passes.iter().all(Result::is_err), "{passes:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Somebody only sets the time of the file, and nothing of the `-wal` is copied yet. That looks the same as another database that was copied over it. So all of it goes up once, and
    /// nothing stands still. With the app's next commit, our checkpoints go on, also if it makes none itself.
    #[cfg(unix)]
    #[test]
    fn a_touch_while_an_app_has_it_open_is_not_somebody_else() {
        let dir = std::env::temp_dir().join(format!("lb-touch-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let app = an_old_wal_with_nothing_copied(&db);
        let mut rep = WalReplicator::new(Arc::new(MemStore::default()), &db, "t", None);
        rep.sync_once().unwrap();
        rep.config.checkpoint_threshold_pages = 10;
        let mut runs_on = Shell::opens(&db);
        drop(app);
        runs_on.run("PRAGMA wal_autocheckpoint = 0");
        let as_it_was = std::fs::read(&db).unwrap();
        assert!(std::process::Command::new("touch").arg(&db).status().unwrap().success());
        let passes: Vec<_> = (0..3).map(|_| rep.sync_once().map(|done| (done.mode, done.checkpointed)).unwrap()).collect();
        assert_eq!(passes, [("wal_reset_sync".into(), false), ("noop".into(), false), ("noop".into(), false)]);
        assert!(std::fs::read(&db).unwrap() == as_it_was && rep.takeovers() == 1);
        runs_on.run("INSERT INTO t VALUES (1)");
        assert!(rep.sync_once().unwrap().checkpointed);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Somebody looks at the new file, and an app still writes with the old one. That it writes says nothing about the new one.
    #[cfg(unix)]
    #[test]
    fn an_app_that_writes_with_the_old_file_decides_nothing_about_a_database_put_in_place() {
        let dir = std::env::temp_dir().join(format!("lb-old-file-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let app = an_old_wal_with_nothing_copied(&db);
        let mut rep = WalReplicator::new(Arc::new(MemStore::default()), &db, "t", None);
        rep.sync_once().unwrap();
        rep.config.checkpoint_threshold_pages = 10;
        let mut runs_on = Shell::opens(&db);
        drop(app);
        std::fs::rename(db.with_extension("new"), &db).unwrap();
        let _looks = Shell::opens(&db);
        let as_it_was = std::fs::read(&db).unwrap();
        for _ in 0..4 {
            runs_on.run("INSERT INTO t VALUES (hex(randomblob(9000)))");
            rep.sync_once().unwrap();
        }
        assert!(std::fs::read(&db).unwrap() == as_it_was, "{} checkpoints of ours", rep.checkpoint_count());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Until all of the new file is uploaded, there is no checkpoint of ours, also if the bucket takes nothing for a while and it's clear by then that both files belong together.
    #[cfg(unix)]
    #[test]
    fn a_database_put_in_place_gets_no_checkpoint_of_ours_before_it_is_uploaded() {
        let dir = std::env::temp_dir().join(format!("lb-refused-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
        let app = an_old_wal_with_nothing_copied(&db);
        let mut rep = WalReplicator::new(store.clone(), &db, "t", None);
        rep.sync_once().unwrap();
        drop(app);
        std::fs::rename(db.with_extension("new"), &db).unwrap();
        let mut app = Shell::opens(&db);
        rep.config.checkpoint_threshold_pages = 10;
        store.takes_no_commits.store(true, Ordering::Relaxed);
        rep.sync_once().unwrap_err();
        app.run("PRAGMA wal_checkpoint(PASSIVE); INSERT INTO t VALUES ('later'); INSERT INTO t VALUES (hex(randomblob(9000)))");
        let both = || (std::fs::read(&db).unwrap(), std::fs::read(wal_path_for(&db)).unwrap());
        let as_it_was = both();
        for _ in 0..3 {
            rep.sync_once().unwrap_err();
        }
        assert!(both() == as_it_was && rep.checkpoint_count() == 0, "{} checkpoints", rep.checkpoint_count());
        store.takes_no_commits.store(false, Ordering::Relaxed);
        assert_eq!(rep.sync_once().unwrap().mode, "wal_reset_sync");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Some network drives give the same file another number each time, or every now and then. That must not cost a whole upload each time. One line says that nobody can tell here.
    #[test]
    fn a_file_that_gets_another_number_again_and_again_is_not_uploaded_whole_each_time() {
        for every in [1, 3, 7, 20u64] {
            let dir = std::env::temp_dir().join(format!("lb-unsteady-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
            let app = rows(&db, 5);
            let lines = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
            let hears = std::rc::Rc::clone(&lines);
            crate::vfs::WHILE_SAYING.set(Some(Box::new(move |line| hears.borrow_mut().push(line.to_string()))));
            UNSTEADY.set(Some((every, 0)));
            let mut rep = WalReplicator::new(store.clone(), &db, "t", None);
            let mut modes = Vec::new();
            for n in 0..60 {
                app.execute("INSERT INTO t VALUES ('more')", []).unwrap();
                if (every, n) == (1, 2) {
                    // As if only the number of the database had changed, and not the one of the `-wal`: then it waits already.
                    rep.waits = Some((Instant::now(), (file_stamp(&db), None), true));
                }
                modes.push(rep.sync_once().map_or_else(|why| why.to_string(), |done| done.mode));
            }
            UNSTEADY.set(None);
            crate::vfs::WHILE_SAYING.set(None);
            // The first upload, and until it has noticed. In between, it can wait for a few passes, because it can't see that an app in its own process has the file open.
            let others: Vec<_> = modes.iter().enumerate().filter(|(_, mode)| *mode != "incremental_wal").collect();
            assert!(others.len() <= 6 && others.iter().all(|(n, _)| *n < 20), "every {every} looks: {others:?}");
            assert_eq!(lines.borrow().iter().filter(|line| line.contains("gets another file number again and again")).count(), 1, "every {every} looks: {lines:?}");
            pull_sqlite_file_with_store_opts(store.clone(), "t", &dir.join("copy"), None, None).unwrap();
            assert_eq!(Connection::open(dir.join("copy")).unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 65);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// If the new file and its own `-wal` were both there at the next look, nobody knows whether an app had opened it before the old `-wal` was gone. So the line comes there, too.
    #[cfg(unix)]
    #[test]
    fn a_database_put_in_place_between_two_looks_is_announced() {
        let dir = std::env::temp_dir().join(format!("lb-announced-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let app = an_old_wal_with_nothing_copied(&db);
        let mut rep = WalReplicator::new(Arc::new(MemStore::default()), &db, "t", None);
        rep.sync_once().unwrap();
        drop(app);
        for suffix in ["-wal", "-shm"] {
            std::fs::remove_file(dir.join(format!("app.db{suffix}"))).unwrap();
        }
        std::fs::rename(db.with_extension("new"), &db).unwrap();
        let app = rows(&db, 1);
        rep.sync_once().unwrap();
        assert_eq!(rep.takeovers(), 1);
        app.execute("INSERT INTO t VALUES (1)", []).unwrap();
        rep.sync_once().unwrap();
        assert_eq!(rep.takeovers(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// While we compare, the app makes a checkpoint, starts the `-wal` over, and changes the same pages once more. What we read then belongs to two different moments.
    #[cfg(unix)]
    #[test]
    fn a_checkpoint_while_we_compare_is_not_somebody_else() {
        fn goes_on(db: &Path) {
            open_local_sqlite(db).unwrap().execute_batch("UPDATE t SET x = hex(randomblob(1500)); PRAGMA wal_checkpoint(PASSIVE); UPDATE t SET x = hex(randomblob(1500))").unwrap();
        }
        let dir = std::env::temp_dir().join(format!("lb-while-we-compare-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let app = an_old_wal_with_nothing_copied(&db);
        app.execute_batch("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        assert_eq!(contents_of(&db).unwrap().has_what_was_copied, Some(true));
        crate::local_snapshot::DURING_A_LOOK.set(Some(goes_on));
        let seen = contents_of(&db).unwrap();
        assert_eq!((seen.checkpoints, seen.has_what_was_copied), (None, None));

        // The `-wal` still has pages that the database no longer has. Nobody copies those.
        app.execute_batch("DELETE FROM t WHERE rowid > 3; VACUUM; PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        assert_eq!(contents_of(&db).unwrap().has_what_was_copied, Some(true));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An app that makes its own checkpoints changes the file all the time. That's never taken for somebody else's, also not in the middle of one, or after one that was killed.
    #[cfg(unix)]
    #[test]
    fn the_checkpoints_of_the_app_are_not_somebody_else() {
        let dir = std::env::temp_dir().join(format!("lb-own-ckpt-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
        let app = rows(&db, 300);
        app.execute_batch("PRAGMA wal_autocheckpoint = 20").unwrap();
        let mut rep = WalReplicator::new(store, &db, "t", None);
        rep.sync_once().unwrap();
        let ends = Arc::new(AtomicBool::new(false));
        let goes_on = Arc::clone(&ends);
        let writes = std::thread::spawn(move || {
            while !goes_on.load(Ordering::Relaxed) {
                app.execute("UPDATE t SET x = hex(randomblob(1500)) WHERE rowid % 7 = abs(random()) % 7", []).unwrap();
            }
            app
        });
        let (mut seen, mut last) = (0, None);
        let begin = Instant::now();
        // On a slow machine, it takes longer until it has seen something.
        while begin.elapsed() < Duration::from_secs(5) || seen < 6 && begin.elapsed() < Duration::from_secs(60) {
            rep.sync_once().unwrap();
            seen += u32::from(rep.main.is_some_and(|(.., now)| now.is_some_and(|now| now.has_what_was_copied == Some(true))) && rep.main != last);
            last = rep.main;
        }
        ends.store(true, Ordering::Relaxed);
        let app = writes.join().unwrap();
        assert!(seen > 5, "it has seen only {seen} states of the file, so this shows nothing");
        for _ in 0..5 {
            rep.sync_once().unwrap();
            let before = rep.main;
            assert!(!rep.is_another_database(), "{before:?}, now {:?}", contents_of(&db));
            app.execute("UPDATE t SET x = hex(randomblob(1500)) WHERE rowid % 7 = 3", []).unwrap();
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Another time of the file alone is nothing, as long as it has what was copied last. If nothing is copied yet, somebody else has written into it. And nobody can tell after a
    /// checkpoint that was killed: then only another number of the file counts.
    #[cfg(unix)]
    #[test]
    fn only_another_time_of_the_file_is_not_somebody_else() {
        for is_copied in [true, false] {
            let dir = std::env::temp_dir().join(format!("lb-touched-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let db = dir.join("app.db");
            let app = rows(&db, 5);
            app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA wal_autocheckpoint = 0").unwrap();
            drop(rows(&db, 5));
            let mut rep = WalReplicator::new(Arc::new(MemStore::default()), &db, "t", None);
            rep.sync_once().unwrap();
            let touch = |time: &str| assert!(std::process::Command::new("touch").args(["-t", time]).arg(&db).status().unwrap().success());
            let noted = |rep: &WalReplicator| rep.main.unwrap().2.unwrap();
            if is_copied {
                app.execute_batch("PRAGMA wal_checkpoint(PASSIVE); INSERT INTO t VALUES (2)").unwrap();
                rep.sync_once().unwrap();
                assert_eq!(noted(&rep).has_what_was_copied, Some(true), "{:?}", noted(&rep));
                touch("200101010000");
                assert!(!rep.is_another_database());
                crate::local_snapshot::a_checkpoint_was_killed(&app);
                touch("200202020000");
                assert!(!rep.is_another_database());
                assert_eq!(noted(&rep).checkpoints, None);
            } else {
                // Once everything is copied, the `-wal` starts over, and the file still has its time. What we have noted must not be about the one before.
                app.execute_batch("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
                // One that isn't fresh any more.
                touch("200202020000");
                rep.sync_once().unwrap();
                rep.release_read_mark();
                app.execute_batch("INSERT INTO t VALUES (3)").unwrap();
                assert!(!rep.is_another_database());
                assert_eq!(noted(&rep).checkpoints.map(|now| now.done), Some(0));
                touch("200303030000");
                assert!(rep.sync_once().unwrap_err().to_string().contains("for a moment"));
                rep.waits = rep.waits.map(|(since, then, is_sure)| (since - Duration::from_secs(5), then, is_sure));
                let why = rep.sync_once().unwrap_err().to_string();
                assert!(why.contains("just start the app, and the backup goes on") && !why.contains("DON'T START"), "{why}");
                app.execute_batch("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
                rep.sync_once().unwrap();
                assert!(!rep.is_another_database());
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// A checkpoint has written its first pages when we look at the time of the file, and is over when we look what's in it. By then, the app has changed each of those pages again, so
    /// there is nothing to compare.
    #[cfg(unix)]
    #[test]
    fn a_checkpoint_that_ends_during_a_look_is_not_somebody_else() {
        fn it_ends(db: &Path) {
            open_local_sqlite(db).unwrap().execute_batch("PRAGMA wal_checkpoint(PASSIVE); UPDATE t SET x = hex(randomblob(1500))").unwrap();
        }
        let dir = std::env::temp_dir().join(format!("lb-during-a-look-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let app = rows(&db, 5);
        app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA wal_autocheckpoint = 0; UPDATE t SET x = hex(randomblob(1500))").unwrap();
        let mut rep = WalReplicator::new(Arc::new(MemStore::default()), &db, "t", None);
        rep.sync_once().unwrap();
        assert!(std::process::Command::new("touch").args(["-t", "200101010000"]).arg(&db).status().unwrap().success());
        rep.mutants.in_a_look = Some(it_ends);
        assert!(!rep.is_another_database());
        rep.mutants.in_a_look = None;
        let now = contents_of(&db).unwrap();
        assert!(now.checkpoints.unwrap().done > 0 && now.has_what_was_copied.is_none(), "{now:?}");
        assert!(!rep.is_another_database());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The other file comes while the pass asks the bucket, right before the database is opened.
    #[cfg(unix)]
    #[test]
    fn a_database_put_in_place_during_a_pass_is_not_uploaded_with_the_old_wal() {
        let dir = std::env::temp_dir().join(format!("lb-in-pass-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
        let app = rows(&db, 20);
        app.execute("VACUUM INTO ?1", [db.with_extension("new").to_str().unwrap()]).unwrap();
        app.execute("UPDATE t SET x = 1", []).unwrap();
        let mut rep = WalReplicator::new(store.clone(), &db, "t", None);
        let (from, to) = (db.with_extension("new"), db.clone());
        *store.meanwhile.write() = Some(Box::new(move || {
            let _ = std::fs::rename(&from, &to);
        }));
        let why = rep.sync_once().unwrap_err().to_string();
        *store.meanwhile.write() = None;
        assert!(why.contains("during the upload") && !db.with_extension("new").exists() && store.objs.read().is_empty(), "{why}");
        drop(app);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn it_knows_that_the_shm_was_deleted() {
        let dir = std::env::temp_dir().join(format!("lb-shm-gone-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let app = Connection::open(&db).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x); INSERT INTO t VALUES (1)").unwrap();
        let mut rep = WalReplicator::new(Arc::new(MemStore::default()), &db, "t", None);
        assert!(!rep.side_files_were_exchanged());
        for x in 2..5 {
            rep.sync_once().unwrap();
            app.execute_batch(&format!("INSERT INTO t VALUES ({x})")).unwrap();
            assert!(rep.read_mark_conn.is_some() && !rep.side_files_were_exchanged());
        }
        std::fs::remove_file(dir.join("app.db-shm")).unwrap();
        assert!(rep.side_files_were_exchanged());
        rep.sync_once().unwrap();
        assert!(rep.side_files_were_exchanged(), "the old one is still open");
        rep.read_mark_conn = None;
        rep.pin_or_advance_read_mark();
        assert!(!rep.side_files_were_exchanged(), "a new connection doesn't have the old one");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// When the last connection that can write closes, SQLite copies what it has in its WAL into the database, and deletes the `-wal` and `-shm` by name. If somebody has
    /// deleted them meanwhile, a new app has files of its own there, and newer pages. The first upload has such a connection until it's through, also while it checks the
    /// database before that, and with too few files for a reading one, the one with the write lock is alone.
    #[cfg(unix)]
    #[test]
    fn our_last_connection_leaves_the_files_of_a_new_app_alone() {
        let moments = ["our checkpoint", "the first upload", "the check before it"];
        for (during, gone) in moments.into_iter().flat_map(|during| [&["-shm"][..], &["-shm", "-wal"], &["-wal"]].map(|gone| (during, gone))) {
            let case = format!("during {during}, deleted: {gone:?}");
            let dir = std::env::temp_dir().join(format!("lb-last-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
            let app = rows(&db, 5);
            app.execute_batch("PRAGMA wal_autocheckpoint = 0; PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 10, ..Default::default() };
            let mut rep = WalReplicator::with_config(store.clone(), &db, "t", None, cfg);
            let then = Arc::new(std::sync::Mutex::new(None));
            // The app ends, somebody deletes the files, and a new app makes others.
            let (seen, path) = (Arc::clone(&then), db.clone());
            let ends = move |app: Connection| {
                drop(app);
                for name in gone {
                    let file = beside_real_file(&path, name);
                    std::fs::rename(&file, path.with_extension(format!("old{name}"))).unwrap();
                    std::fs::write(&file, "of the new app").unwrap();
                }
                *seen.lock().unwrap() = Some((std::fs::read(&path).unwrap(), SideFiles::of(&path)));
            };
            let a_row = "INSERT INTO t VALUES ('only in the WAL')";
            if during != "our checkpoint" {
                let writes_and_ends = move || {
                    app.execute_batch(a_row).unwrap();
                    ends(app);
                };
                match during {
                    "the first upload" => *store.during_an_upload.lock().unwrap() = Some(Box::new(writes_and_ends)),
                    _ => crate::vfs::DURING_THE_CHECK.set(Some(Box::new(writes_and_ends))),
                }
            } else {
                rep.sync_once().unwrap();
                (0..20).for_each(|_| app.execute_batch(a_row).unwrap());
                rep.release_read_mark();
                rep.read_mark_conn = None;
                // One more row while the others are uploaded. That one goes up under the write lock, and meanwhile the app ends.
                let bucket = Arc::clone(&store);
                *store.during_an_upload.lock().unwrap() = Some(Box::new(move || {
                    app.execute_batch(a_row).unwrap();
                    *bucket.during_an_upload.lock().unwrap() = Some(Box::new(move || ends(app)));
                }));
            }
            // Whether the backup goes on after that isn't the question here.
            let _ = rep.sync_once();
            let (file, files) = then.lock().unwrap().take().expect("nobody has exchanged them");
            assert!(std::fs::read(&db).unwrap() == file, "{case}: old rows were written into the database");
            assert!(SideFiles::of(&db) == files, "{case}: the files of the new app are gone");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Nobody else has the database open, and nobody has touched its files. Only if nobody can tell, they stay.
    #[cfg(unix)]
    #[test]
    fn an_upload_of_a_database_that_nobody_uses_leaves_nothing_beside_it() {
        for (can_tell, somebody_is_there) in [(true, false), (false, false), (true, true)] {
            let dir = std::env::temp_dir().join(format!("lb-tidy-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let db = dir.join("app.db");
            let app = rows(&db, 5);
            let app = somebody_is_there.then_some(app);
            // Whoever comes while we look at the files for the last time has to wait until our connection is closed.
            let (path, could_open) = (db.clone(), Arc::new(std::sync::Mutex::new(Vec::new())));
            let each_time = Arc::clone(&could_open);
            crate::side_files::WHILE_LOOKING.set(Some(Box::new(move || {
                let app = open_local_sqlite_ro(&path).unwrap();
                app.busy_timeout(std::time::Duration::ZERO).unwrap();
                each_time.lock().unwrap().push(app.query_row("SELECT count(*) FROM t", [], |_| Ok(())).is_ok());
                can_tell
            })));
            push_sqlite_file_with_store_opts(Arc::new(MemStore::default()), "t", &db, false, None).unwrap();
            crate::side_files::WHILE_LOOKING.set(None);
            let could_open = could_open.lock().unwrap();
            // Beside an app, there's nothing to look for at the end, and nobody is kept waiting. Whoever can't tell looks twice each time.
            let expected = if somebody_is_there { vec![true] } else { [true, false].into_iter().flat_map(|free| vec![free; if can_tell { 1 } else { 2 }]).collect() };
            assert_eq!(*could_open, expected, "somebody can tell: {can_tell}");
            assert_eq!(["-wal", "-shm"].map(|name| beside_real_file(&db, name).exists()), [!can_tell || somebody_is_there; 2], "somebody can tell: {can_tell}");
            drop(app);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// The app is in this process and still has the old `-shm`, and so has our connection. Its checkpoint would write old pages over newer ones, and the backup would be a mix.
    /// After an app that was killed, nobody has one open, and the one that lies there is fine.
    #[cfg(unix)]
    #[test]
    fn an_upload_is_refused_with_an_old_shm() {
        for (what, refuses) in [("nobody has touched it", false), ("replaced", true), ("deleted", true), ("the app was killed", false), ("without WAL mode", false)] {
            let dir = std::env::temp_dir().join(format!("lb-old-shm-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let mut db = dir.join("app.db");
            let app = rows(&db, 5);
            let shm = beside_real_file(&db, "-shm");
            match what {
                "replaced" => {
                    std::fs::copy(&shm, dir.join("new")).unwrap();
                    std::fs::rename(dir.join("new"), &shm).unwrap();
                }
                "deleted" => std::fs::remove_file(&shm).unwrap(),
                "the app was killed" => {
                    let left = dir.join("left.db");
                    for name in ["", "-wal", "-shm"] {
                        std::fs::copy(beside_real_file(&db, name), beside_real_file(&left, name)).unwrap();
                    }
                    db = left;
                }
                "without WAL mode" => app.execute_batch("PRAGMA journal_mode = DELETE").unwrap(),
                _ => {}
            }
            let (file, store) = (std::fs::read(&db).unwrap(), Arc::new(MemStore::default()));
            let is_refusal = |e: VfsError| e.to_string().contains("deleted or replaced the -shm") && e.to_string().contains("was not uploaded");
            let result = push_sqlite_file_with_store_opts(store.clone(), "t", &db, false, None);
            assert_eq!(result.is_ok(), !refuses, "{what}");
            if refuses {
                assert!(result.is_err_and(is_refusal) && std::fs::read(&db).unwrap() == file && store.objs.read().is_empty(), "{what}: nothing is written, here or there");
                // `replicate` begins like that if nothing is in the WAL. Once the app has ended, it goes on by itself.
                app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
                let mut rep = WalReplicator::new(store.clone(), &db, "t", None);
                assert!((0..2).all(|_| rep.sync_once().is_err_and(is_refusal)) && store.objs.read().is_empty(), "{what}");
                drop(app);
                let copy = dir.join("copy.db");
                rep.sync_once().unwrap();
                pull_sqlite_file_with_store_opts(store, "t", &copy, None, None).unwrap();
                let count = |db: &Path| open_local_sqlite(db).unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
                assert_eq!(count(&copy), count(&db), "{what}");
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// The app commits during the first upload and ends, and somebody deletes the `-wal`. Only we still have those rows. They go into the database if it's certain that nobody has
    /// written anything since. Otherwise they are lost, and nobody hears more than that somebody has deleted something.
    #[cfg(unix)]
    #[test]
    fn rows_that_only_we_still_have_go_into_the_database_if_nobody_has_written_since() {
        let cases = [
            ("nobody comes", &["-wal"][..], true), ("somebody only opens it and ends", &["-wal"], true), ("somebody has written", &["-wal"], false),
            ("a new -wal has something in it", &["-wal"], false), ("somebody has it open", &["-wal"], false), ("nobody can tell what is open", &["-wal"], false),
            ("the -shm is gone as well", &["-wal", "-shm"], false), ("only the -shm is gone", &["-shm"], false),
            ("somebody has written before we knew how the database looked", &["-wal"], false),
        ];
        for (what, gone, are_saved) in cases {
            let dir = std::env::temp_dir().join(format!("lb-only-ours-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
            let app = rows(&db, 5);
            app.execute_batch("PRAGMA wal_autocheckpoint = 0").unwrap();
            let (path, seen) = (db.clone(), Arc::new(std::sync::Mutex::new(None)));
            let then = Arc::clone(&seen);
            // As the checkpoint of a new app does it.
            let writes = |db: &Path| std::fs::write(db, std::fs::read(db).unwrap()).unwrap();
            let is_early = what == "somebody has written before we knew how the database looked";
            *store.during_an_upload.lock().unwrap() = Some(Box::new(move || {
                app.execute_batch("INSERT INTO t VALUES ('only we have it')").unwrap();
                drop(app);
                for name in gone.iter().filter(|_| !is_early) {
                    std::fs::remove_file(beside_real_file(&path, name)).unwrap();
                }
                let mut holds = None;
                match what {
                    "somebody only opens it and ends" => std::fs::write(beside_real_file(&path, "-wal"), "").unwrap(),
                    "somebody has written" => writes(&path),
                    "a new -wal has something in it" => std::fs::write(beside_real_file(&path, "-wal"), "of the new app").unwrap(),
                    "somebody has it open" => holds = Some(open_local_sqlite_ro(&path).unwrap()),
                    _ => {}
                }
                holds.iter().for_each(|new: &Connection| new.execute_batch("BEGIN; SELECT count(*) FROM sqlite_schema").unwrap());
                *then.lock().unwrap() = Some((std::fs::read(&path).unwrap(), SideFiles::of(&path), holds));
            }));
            if what == "nobody can tell what is open" {
                crate::side_files::WHILE_LOOKING.set(Some(Box::new(|| false)));
            }
            if is_early {
                // Right after we have noted the files.
                let mut once = Some(db.clone());
                crate::side_files::WHILE_LOOKING.set(Some(Box::new(move || {
                    if let Some(path) = once.take() {
                        std::fs::remove_file(beside_real_file(&path, "-wal")).unwrap();
                        writes(&path);
                    }
                    true
                })));
            }
            // Whoever hears the line can open the database already: stderr can keep us waiting, and nobody else may wait for that.
            let (path, said) = (db.clone(), Arc::new(std::sync::Mutex::new(Vec::new())));
            let hears = Arc::clone(&said);
            crate::vfs::WHILE_SAYING.set(Some(Box::new(move |line| {
                let files = SideFiles::of(&path);
                let app = open_local_sqlite_ro(&path).unwrap();
                app.busy_timeout(std::time::Duration::ZERO).unwrap();
                let is_free = app.query_row("SELECT count(*) FROM t", [], |_| Ok(())).err().is_none_or(|e| e.sqlite_error_code() != Some(rusqlite::ErrorCode::DatabaseBusy));
                hears.lock().unwrap().push((line.contains("can be missing in the database now"), is_free, files));
            })));
            let _ = push_sqlite_file_with_store_opts(store, "t", &db, false, None);
            crate::side_files::WHILE_LOOKING.set(None);
            crate::vfs::WHILE_SAYING.set(None);
            let (file, files, holds) = seen.lock().unwrap().take().expect("nobody has done anything");
            let now = std::fs::read(&db).unwrap();
            assert_eq!(now.windows(15).any(|text| text == b"only we have it"), are_saved, "{what}");
            assert_eq!(*said.lock().unwrap(), if are_saved { vec![] } else { vec![(true, true, files)] }, "{what}: the line, whether the database is free, and what lies beside it");
            if are_saved {
                assert!(!["-wal", "-shm"].iter().any(|name| beside_real_file(&db, name).exists()), "{what}");
            } else {
                assert!(now == file, "{what}: nothing is touched");
            }
            drop(holds);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// One worker of the pool crashes. Its databases count as failed, or a stop would say that everything is uploaded. The others go on, and so do these in the next pass.
    #[test]
    fn a_worker_that_crashes_counts_as_failed_for_each_of_its_databases() {
        let dir = std::env::temp_dir().join(format!("lb-crash-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let apps: Vec<_> = (0..4).map(|i| rows(&dir.join(format!("t{i}.sqlite3")), 3)).collect();
        let cfg = ReplicatePoolConfig { tenants_dir: Some(dir.clone()), max_workers: 2, ..Default::default() };
        let mut pool = WalReplicatorPool::try_new(Arc::new(MemStore::default()), None, cfg).unwrap();
        assert!(pool.sync_pass().iter().all(Result::is_ok));
        let something_new = |pool: &mut WalReplicatorPool| {
            for app in &apps {
                app.execute("INSERT INTO t VALUES (1)", []).unwrap();
            }
            pool.replicators.values_mut().for_each(|rep| rep.read_mark_conn = None);
        };
        something_new(&mut pool);
        pool.replicators.get_mut("tenants/t2").unwrap().mutants.after_opening = Some(|_| panic!("only this worker"));
        let said = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let hears = std::rc::Rc::clone(&said);
        crate::vfs::WHILE_SAYING.set(Some(Box::new(move |line| hears.borrow_mut().push(line.to_string()))));
        let results = pool.sync_pass();
        let failed: Vec<_> = results.iter().filter_map(|result| result.as_ref().err()).map(|(prefix, why)| (prefix.as_str(), why.to_string().contains("has crashed"))).collect();
        assert!(results.len() == 4 && failed.contains(&("tenants/t2", true)) && failed.len() == 2, "{failed:?} of {}", results.len());
        // The line comes at once, and not again with every pass.
        something_new(&mut pool);
        assert!(pool.sync_pass().iter().any(Result::is_err));
        crate::vfs::WHILE_SAYING.set(None);
        assert!(said.borrow().len() == 1 && said.borrow()[0].contains("crashed at 2 of its databases") && said.borrow()[0].contains("only this worker"), "{:?}", said.borrow());
        pool.replicators.get_mut("tenants/t2").unwrap().mutants.after_opening = None;
        assert!(pool.sync_pass().iter().all(Result::is_ok));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn everything_from_one_file_has_the_same_mark() {
        let (file, prefix) = (Some((17, 1_798_000_000_123_456_789)), "app");
        let mark = mark_of(file, prefix).unwrap();
        assert_eq!(mark_of(file, "/app/"), Some(mark), "after a restart");
        let others = [(Some((18, 1_798_000_000_123_456_789)), prefix), (Some((17, 1_798_000_000_123_456_790)), prefix), (file, "app2")];
        assert!(others.iter().all(|(file, prefix)| mark_of(*file, prefix).unwrap() != mark));
        // Without a time of creation, two servers can have the same number.
        assert_eq!([mark_of(Some((17, 0)), prefix), mark_of(None, prefix)], [None, None]);
        let no_file = || WalReplicator::new(Arc::new(MemStore::default()), "/nowhere/app.sqlite3", "app", None);
        let ltx = || encode_chunk_commit_ltx(4096, 1, 1, 0, b"{}");
        let (one, other) = (no_file(), no_file());
        let marks = [&one, &one, &other].map(|rep| rep.mark_as_ours(&mut ltx()).unwrap().mark);
        assert!(marks[0] == marks[1] && marks[0] != marks[2] && marks[0] != 0, "until the next start: {marks:?}");
    }

    /// Such a copy gets its name later, and what lies beside it doesn't come along.
    #[test]
    fn a_copy_that_nobody_else_knows_is_whole_by_itself() {
        let dir = std::env::temp_dir().join(format!("lb-whole-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let copy = dir.join("copy.db");
        drop(rows(&copy, 5));
        crate::ops::redact(&copy, "DELETE FROM t WHERE rowid > 1").unwrap();
        assert!(!beside_real_file(&copy, "-wal").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Whoever opens the database after that uses a new one, and may have written newer pages into the file.
    #[cfg(unix)]
    #[test]
    fn there_is_no_checkpoint_after_the_shm_was_deleted() {
        fn delete(db: &Path) {
            std::fs::remove_file(beside_real_file(db, "-shm")).unwrap();
        }
        // In good order, before the checkpoint, and at the last moment, when we have the lock already. If nobody can tell what is open, what we have noted counts.
        for (before, in_window, can_tell) in [(false, false, true), (true, false, true), (false, true, true), (false, false, false), (true, false, false)] {
            let dir = std::env::temp_dir().join(format!("lb-shm-ckpt-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let db = dir.join("app.db");
            let app = open_local_sqlite(&db).unwrap();
            app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x); INSERT INTO t VALUES (1)").unwrap();
            let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 10, ..Default::default() };
            let mut rep = WalReplicator::with_config(Arc::new(MemStore::default()), &db, "t", None, cfg);
            rep.sync_once().unwrap();
            app.execute_batch("INSERT INTO t VALUES (2)").unwrap();
            assert!(!rep.sync_once().unwrap().checkpointed && rep.read_mark_conn.is_some());
            let file = std::fs::read(&db).unwrap();
            for x in 3..13 {
                app.execute_batch(&format!("INSERT INTO t VALUES ({x})")).unwrap();
            }
            if before {
                delete(&db);
            }
            rep.mutants.in_checkpoint_window = in_window.then_some(delete);
            crate::side_files::WHILE_LOOKING.set((!can_tell).then(|| Box::new(|| false) as Box<dyn FnMut() -> bool>));
            let checkpointed = rep.sync_once().unwrap().checkpointed;
            crate::side_files::WHILE_LOOKING.set(None);
            let exchanged = before || in_window;
            assert_eq!((checkpointed, rep.said_exchanged), (!exchanged, exchanged), "somebody can tell: {can_tell}");
            assert_eq!(std::fs::read(&db).unwrap() == file, exchanged, "nothing was written into the file");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// An app whose checkpoint stands still as soon as it has begun, until we let it go on. SQLite has told nobody else how far it is by then.
    mod an_app_at_its_checkpoint {
        use rusqlite::ffi;
        use std::sync::{Condvar, Mutex, OnceLock, atomic::{AtomicBool, Ordering::SeqCst}};

        static STAGE: (Mutex<u8>, Condvar) = (Mutex::new(0), Condvar::new());
        pub static STOPS: AtomicBool = AtomicBool::new(false);
        type Control = unsafe extern "C" fn(*mut ffi::sqlite3_file, std::ffi::c_int, *mut std::ffi::c_void) -> std::ffi::c_int;
        static OWN: OnceLock<Control> = OnceLock::new();

        pub const DUE: u8 = 1;
        pub const HAS_BEGUN: u8 = 2;
        pub const GOES_ON: u8 = 3;
        pub const IS_DONE: u8 = 4;

        pub fn set(stage: u8) {
            *STAGE.0.lock().unwrap() = stage;
            STAGE.1.notify_all();
        }
        pub fn is_at(stage: u8) -> bool {
            *STAGE.0.lock().unwrap() == stage
        }
        pub fn wait_for(stage: u8) {
            let mut now = STAGE.0.lock().unwrap();
            while *now < stage {
                let (next, waited) = STAGE.1.wait_timeout(now, std::time::Duration::from_secs(20)).unwrap();
                now = next;
                assert!(!waited.timed_out(), "it never got to {stage}");
            }
        }
        unsafe extern "C" fn control(file: *mut ffi::sqlite3_file, op: std::ffi::c_int, arg: *mut std::ffi::c_void) -> std::ffi::c_int {
            if op == ffi::SQLITE_FCNTL_CKPT_START && STOPS.swap(false, SeqCst) {
                set(HAS_BEGUN);
                wait_for(GOES_ON);
            }
            unsafe { OWN.get().unwrap()(file, op, arg) }
        }
        unsafe extern "C" fn open(
            _: *mut ffi::sqlite3_vfs, name: ffi::sqlite3_filename, file: *mut ffi::sqlite3_file, flags: std::ffi::c_int, out: *mut std::ffi::c_int,
        ) -> std::ffi::c_int {
            unsafe {
                let unix = ffi::sqlite3_vfs_find(c"unix".as_ptr());
                let opened = (*unix).xOpen.unwrap()(unix, name, file, flags, out);
                if opened == ffi::SQLITE_OK && flags & ffi::SQLITE_OPEN_MAIN_DB != 0 {
                    OWN.get_or_init(|| (*(*file).pMethods).xFileControl.unwrap());
                    (*file).pMethods = Box::leak(Box::new(ffi::sqlite3_io_methods { xFileControl: Some(control), ..*(*file).pMethods }));
                }
                opened
            }
        }
        /// The name of the VFS.
        pub fn vfs() -> &'static str {
            static REGISTERED: OnceLock<()> = OnceLock::new();
            REGISTERED.get_or_init(|| unsafe {
                let unix = ffi::sqlite3_vfs_find(c"unix".as_ptr());
                let ours = ffi::sqlite3_vfs { zName: c"stops-in-a-checkpoint".as_ptr(), xOpen: Some(open), pNext: std::ptr::null_mut(), ..*unix };
                assert_eq!(ffi::sqlite3_vfs_register(Box::leak(Box::new(ours)), 0), ffi::SQLITE_OK);
            });
            "stops-in-a-checkpoint"
        }
    }

    /// The app makes checkpoints, too, by default after as many pages as we do. If both meet, SQLite gives us no numbers. We took that for a WAL
    /// that we don't know, and uploaded the whole database for nothing.
    ///
    /// The app's checkpoint can end at any moment. And whatever the app does next, not one row may be missing.
    #[cfg(unix)]
    #[test]
    fn two_checkpoints_at_once_cost_nothing_and_lose_nothing() {
        use an_app_at_its_checkpoint as app_ckpt;
        fn it_begins(_: &Path) {
            app_ckpt::STOPS.store(true, Ordering::SeqCst);
            app_ckpt::set(app_ckpt::DUE);
            app_ckpt::wait_for(app_ckpt::HAS_BEGUN);
        }
        // Otherwise a commit could come between what we have uploaded and our mark.
        fn it_ends_and_nobody_can_write(db: &Path) {
            let other = Connection::open(db).unwrap();
            other.busy_timeout(std::time::Duration::ZERO).unwrap();
            assert!(other.execute_batch("BEGIN IMMEDIATE").is_err(), "somebody can write");
            it_ends(db);
        }
        fn it_ends(_: &Path) {
            if app_ckpt::is_at(app_ckpt::HAS_BEGUN) {
                app_ckpt::set(app_ckpt::GOES_ON);
                app_ckpt::wait_for(app_ckpt::IS_DONE);
            }
        }
        type Then = fn(&Connection);
        fn a_row(app: &Connection) {
            app.execute("INSERT INTO t(v) VALUES (hex(randomblob(1500)))", []).unwrap();
        }
        fn many_rows(app: &Connection) {
            app.execute_batch("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) INSERT INTO t(v) SELECT hex(randomblob(1500)) FROM n").unwrap();
        }
        fn checkpoint(app: &Connection, how: &str) {
            let _: i64 = app.query_row(&format!("PRAGMA wal_checkpoint({how})"), [], |r| r.get(0)).unwrap();
        }
        // Whether that can cost a whole upload if our checkpoint was the last thing before: then we have no mark, so the app can copy new commits into the
        // main file, or start the WAL over twice.
        let next: [(&str, bool, Then); 9] = [
            ("nothing", false, |_| {}),
            ("a row", false, a_row),
            ("many rows and its own checkpoint", true, |app| (0..3).for_each(|_| many_rows(app))),
            ("TRUNCATE", false, |app| checkpoint(app, "TRUNCATE")),
            ("TRUNCATE twice and a row", true, |app| {
                checkpoint(app, "TRUNCATE");
                checkpoint(app, "TRUNCATE");
                a_row(app);
            }),
            ("RESTART", false, |app| checkpoint(app, "RESTART")),
            ("RESTART twice and a row", false, |app| {
                checkpoint(app, "RESTART");
                checkpoint(app, "RESTART");
                a_row(app);
            }),
            ("a row, TRUNCATE, a row", true, |app| {
                a_row(app);
                checkpoint(app, "TRUNCATE");
                a_row(app);
            }),
            ("VACUUM", true, |app| app.execute_batch("DELETE FROM t WHERE id % 2; VACUUM").unwrap()),
        ];
        for (when, ends_before_our_mark, ends_after_our_mark) in
            [("before our mark", true, false), ("after our mark", false, true), ("after the pass", false, false), ("before the pass takes a mark again", false, false)]
        {
            for (what, can_cost_one, then) in next {
                let dir = std::env::temp_dir().join(format!("lb-two-ckpt-{}", uuid::Uuid::new_v4()));
                std::fs::create_dir_all(&dir).unwrap();
                let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
                let app = Connection::open_with_flags_and_vfs(&db, Default::default(), app_ckpt::vfs()).unwrap();
                let _ = app.busy_timeout(std::time::Duration::from_millis(20));
                app.execute_batch("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (id INTEGER PRIMARY KEY, v)").unwrap();
                let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 100, ..Default::default() };
                let mut rep = WalReplicator::with_config(store.clone(), &db, "t", None, cfg);
                many_rows(&app);
                rep.sync_once().unwrap();
                // The WAL file stays as long as it has ever been.
                for times in [1, 3, 1] {
                    (0..times).for_each(|_| many_rows(&app));
                    rep.sync_once().unwrap();
                }
                many_rows(&app);
                app_ckpt::set(0);
                rep.mutants.in_checkpoint_window = Some(it_begins);
                rep.mutants.after_a_part = ends_before_our_mark.then_some(it_ends_and_nobody_can_write);
                rep.mutants.after_opening = ends_after_our_mark.then_some(it_ends_and_nobody_can_write);
                let app = std::thread::spawn(move || {
                    app_ckpt::wait_for(app_ckpt::DUE);
                    checkpoint(&app, "PASSIVE");
                    app_ckpt::set(app_ckpt::IS_DONE);
                    app
                });
                let first = rep.full_sync_count();
                let report = rep.sync_once().unwrap();
                (rep.mutants.in_checkpoint_window, rep.mutants.after_a_part, rep.mutants.after_opening) = (None, None, None);
                it_ends(&db);
                let app = app.join().unwrap();
                assert_eq!(report.checkpointed, ends_before_our_mark || ends_after_our_mark, "{when}");
                assert_eq!(rep.read_mark_active, !report.checkpointed, "{when}: it could be mark 0");
                assert_eq!(rep.full_sync_count(), first, "it ends {when}: everything was uploaded again");
                if when.ends_with("again") {
                    rep.pin_or_advance_read_mark(); // the end of each pass
                }
                app.execute_batch("PRAGMA wal_autocheckpoint = 100").unwrap();
                for round in 0..4 {
                    then(&app);
                    rep.sync_once().unwrap();
                    let copy = dir.join(format!("copy-{round}"));
                    pull_sqlite_file_with_store_opts(store.clone(), "t", &copy, None, None).unwrap();
                    let rows = |db: &Connection| db.query_row("SELECT count(*) || ' ' || total(length(v)) || ' ' || max(id || v) FROM t", [], |r| r.get::<_, String>(0)).unwrap();
                    assert_eq!(rows(&Connection::open(&copy).unwrap()), rows(&app), "it ends {when}, then {what}, round {round}");
                    if !(can_cost_one && (report.checkpointed || round > 0)) {
                        assert_eq!(rep.full_sync_count(), first, "it ends {when}, then {what}, round {round}: everything was uploaded again");
                    }
                }
                let _ = std::fs::remove_dir_all(&dir);
            }
        }
    }

    /// After our checkpoint, somebody still reads, so the next commit goes on in the same WAL. The app copies it into the main file, and the one
    /// after that starts the WAL over: once, as we expect. But the first one is only in the main file.
    #[test]
    fn a_commit_that_is_only_in_the_main_file_is_not_missed() {
        let dir = std::env::temp_dir().join(format!("lb-only-main-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
        let (app, reader) = (rows(&db, 20), rows(&db, 0));
        app.execute_batch("PRAGMA wal_autocheckpoint = 0").unwrap();
        let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 10, ..Default::default() };
        let mut rep = WalReplicator::with_config(store.clone(), &db, "t", None, cfg);
        rep.sync_once().unwrap();
        drop(rows(&db, 20));
        reader.execute_batch("BEGIN; SELECT count(*) FROM t").unwrap();
        rep.sync_once().unwrap();
        assert!(rep.cleanly_truncated);
        let salt = || read_wal_header_and_len(&wal_path_for(&db)).unwrap().0.salt1;
        let before = salt();
        app.execute("INSERT INTO t VALUES ('only in the main file')", []).unwrap();
        assert_eq!(salt(), before);
        reader.execute_batch("COMMIT").unwrap();
        app.execute_batch("PRAGMA wal_checkpoint(PASSIVE); INSERT INTO t VALUES ('in the new WAL')").unwrap();
        assert_eq!(salt(), before.wrapping_add(1));
        rep.sync_once().unwrap();
        pull_sqlite_file_with_store_opts(store, "t", &dir.join("copy"), None, None).unwrap();
        let count = |db: &Connection| db.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
        assert_eq!((count(&Connection::open(dir.join("copy")).unwrap()), count(&app)), (42, 42));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// SQLite starts a WAL over, but leaves the file as long as it ever was. This one was 256 MB long, and Linux counts what a thread reads.
    #[cfg(target_os = "linux")]
    #[test]
    fn nobody_reads_the_old_rest_of_a_wal() {
        const LONG: u64 = 256 << 20;
        let bytes_read = || {
            let io = std::fs::read_to_string("/proc/thread-self/io").unwrap();
            io.lines().find_map(|line| line.strip_prefix("rchar: ")).unwrap().parse::<u64>().unwrap()
        };
        let dir = std::env::temp_dir().join(format!("lb-old-rest-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
        let app = rows(&db, 20);
        app.execute_batch("PRAGMA wal_autocheckpoint = 0").unwrap();
        // raw open: a WAL, and nobody locks those.
        std::fs::File::options().write(true).open(wal_path_for(&db)).unwrap().set_len(LONG).unwrap();
        let start = || WalReplicator::with_config(store.clone(), &db, "t", None, WalReplicatorConfig::default());
        let mut rep = start();
        let pass = |rep: &mut WalReplicator, mode: &str| {
            app.execute("INSERT INTO t VALUES ('one more')", []).unwrap();
            let before = bytes_read();
            assert_eq!(rep.sync_once().unwrap().mode, mode);
            let read = bytes_read() - before;
            assert!(read > 0 && read < LONG / 8, "{mode}: {read} bytes");
        };
        pass(&mut rep, "bootstrap");
        pass(&mut rep, "incremental_wal");
        // A start without its place, and one that finds a larger backup than its database.
        rep.last_wal_header = None;
        pass(&mut rep, "wal_reset_sync");
        drop(rep);
        std::fs::remove_file(wal_pos_path_for(&db)).unwrap();
        pass(&mut start(), "wal_reset_sync");
        assert_eq!(std::fs::metadata(wal_path_for(&db)).unwrap().len(), LONG, "nobody has cut it");
        pull_sqlite_file_with_store_opts(store.clone(), "t", &dir.join("copy"), None, None).unwrap();
        let count = |db: &Connection| db.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
        assert_eq!((count(&Connection::open(dir.join("copy")).unwrap()), count(&app)), (24, 24));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Too few files, or somebody has locked the database: then nothing keeps the WAL, and we have to know that.
    #[test]
    fn a_mark_that_we_did_not_get_is_none() {
        let dir = std::env::temp_dir().join(format!("lb-no-mark-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let mut rep = WalReplicator::with_config(Arc::new(MemStore::default()), &db, "t", None, WalReplicatorConfig::default());
        let app = rows(&db, 1);
        app.execute_batch("PRAGMA locking_mode = EXCLUSIVE; INSERT INTO t VALUES (1)").unwrap();
        rep.mark_this_place();
        assert!(!rep.read_mark_active && rep.marked.is_none());
        drop(app);
        drop(rows(&db, 1));
        rep.pin_or_advance_read_mark();
        assert!(rep.read_mark_active);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// If there is any doubt, everything is uploaded.
    #[test]
    fn what_nobody_can_explain_is_uploaded_again() {
        fn a_row(db: &Path) {
            Connection::open(db).unwrap().execute("INSERT INTO t VALUES ('in between')", []).unwrap();
        }
        fn a_row_once(db: &Path) {
            static DONE: AtomicBool = AtomicBool::new(false);
            if !DONE.swap(true, Ordering::Relaxed) {
                a_row(db);
            }
        }
        // How often the app starts the WAL over, and how many whole uploads there are then.
        for (what, times, whole) in [("a commit during our checkpoint", 0, 2), ("started over once without our mark", 1, 1), ("started over twice without our mark", 2, 2)] {
            let dir = std::env::temp_dir().join(format!("lb-doubt-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (db, store) = (dir.join("app.db"), Arc::new(MemStore::default()));
            let app = rows(&db, 20);
            app.execute_batch("PRAGMA wal_autocheckpoint = 0").unwrap();
            let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 10, ..Default::default() };
            let mut rep = WalReplicator::with_config(store.clone(), &db, "t", None, cfg);
            rep.sync_once().unwrap();
            drop(rows(&db, 20));
            if what.starts_with("a commit") {
                rep.mutants.skip_checkpoint_write_lock = true;
                rep.mutants.in_checkpoint_window = Some(a_row_once);
            }
            rep.sync_once().unwrap();
            assert!(rep.checkpoint_count() > 0, "{what}");
            if what.starts_with("started") {
                assert_eq!((rep.full_sync_count(), rep.read_mark_active), (1, false), "{what}");
                (0..times).for_each(|_| assert_eq!(app.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get::<_, i64>(0)).unwrap(), 0));
                // A new connection would choose its salts by chance.
                app.execute("INSERT INTO t VALUES ('in between')", []).unwrap();
                rep.sync_once().unwrap();
            }
            assert_eq!(rep.full_sync_count(), whole, "{what}");
            let copy = dir.join("copy");
            pull_sqlite_file_with_store_opts(store, "t", &copy, None, None).unwrap();
            let count = |db: &Connection| db.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
            assert_eq!((count(&Connection::open(&copy).unwrap()), count(&app)), (41, 41), "{what}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// With a large database, that takes minutes. Then somebody has to see how often, and why.
    #[test]
    fn a_whole_upload_is_counted_and_said_with_its_reason() {
        let dir = std::env::temp_dir().join(format!("lb-whole-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let (db, small) = (dir.join("app.db"), dir.join("small.db"));
        let said = |rep: &WalReplicator| rep.said_whole.is_some();
        for (file, pages) in [(&db, 300), (&small, 2)] {
            let app = rows(file, pages);
            app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            let start = || {
                let cfg = WalReplicatorConfig { snapshot_chunk_pages: 100, ..Default::default() };
                WalReplicator::with_config(Arc::new(MemStore::default()), file, "t", None, cfg)
            };
            let mut rep = start();
            rep.sync_once().unwrap();
            app.execute("INSERT INTO t VALUES (1)", []).unwrap();
            rep.sync_once().unwrap();
            assert_eq!((rep.full_sync_count(), said(&rep)), (1, false), "the first upload, and a small one");
            for whole in 2..4 {
                // Somebody else copies a commit into the file while we have no mark.
                rep.release_read_mark();
                app.execute("INSERT INTO t VALUES (2)", []).unwrap();
                app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
                rep.synced_page_hashes = None; // or only the changed pages go up
                rep.sync_once().unwrap();
                assert_eq!((rep.full_sync_count(), said(&rep)), (whole, pages == 300), "{pages} pages");
                rep.said_whole = rep.said_whole.map(|at| at - Duration::from_secs(1));
            }
            assert!(rep.said_whole.is_none_or(|at| at.elapsed() >= Duration::from_secs(2)), "not again within an hour");
        }
        // Beside Litestream, only the changed pages go up then, so the line would be wrong.
        let shadowed = dir.join("shadowed.db");
        let app = rows(&shadowed, 300);
        let cfg = WalReplicatorConfig { snapshot_chunk_pages: 100, passive_shadow: true, ..Default::default() };
        let mut rep = WalReplicator::with_config(Arc::new(MemStore::default()), &shadowed, "t", None, cfg);
        rep.sync_once().unwrap();
        app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); INSERT INTO t VALUES (3)").unwrap();
        assert_eq!(rep.sync_once().unwrap().mode, "wal_reset_delta");
        assert_eq!((rep.full_sync_count(), said(&rep)), (1, false));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// As with a restore: the app is stopped, the database deleted with everything beside it, and another one put there.
    #[cfg(unix)]
    #[test]
    fn a_replaced_database_gets_its_checkpoints_and_no_message() {
        let dir = std::env::temp_dir().join(format!("lb-replaced-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let start_app = || {
            let app = open_local_sqlite(&db).unwrap();
            app.execute_batch("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (x); INSERT INTO t VALUES (1)").unwrap();
            app
        };
        let app = start_app();
        let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 10, ..Default::default() };
        let mut rep = WalReplicator::with_config(Arc::new(MemStore::default()), &db, "t", None, cfg);
        rep.sync_once().unwrap();
        app.execute_batch("INSERT INTO t VALUES (2)").unwrap();
        rep.sync_once().unwrap();
        assert!(rep.read_mark_conn.is_some());
        drop(app);
        // Our connection still has the old one open, so the new one gets another number.
        for file in ["app.db", "app.db-wal", "app.db-shm"] {
            let _ = std::fs::remove_file(dir.join(file));
        }
        let app = start_app();
        assert!(!rep.side_files_were_exchanged(), "another database, not other files of the same one");
        let mut checkpoints = 0;
        for x in 2..30 {
            app.execute_batch(&format!("INSERT INTO t VALUES ({x})")).unwrap();
            checkpoints += u32::from(rep.sync_once().unwrap().checkpointed);
        }
        assert_eq!((checkpoints > 0, rep.said_exchanged), (true, false));
        app.execute_batch("INSERT INTO t VALUES (30)").unwrap();
        rep.sync_once().unwrap();
        std::fs::remove_file(dir.join("app.db-shm")).unwrap();
        assert!(rep.side_files_were_exchanged(), "it looks at the files of the new one");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn a_connection_is_not_kept_if_the_shm_goes_while_it_opens() {
        fn replace(db: &Path) {
            let shm = beside_real_file(db, "-shm");
            std::fs::copy(&shm, db.with_extension("new")).unwrap();
            std::fs::rename(db.with_extension("new"), shm).unwrap();
        }
        let dir = std::env::temp_dir().join(format!("lb-shm-opening-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let app = open_local_sqlite(&db).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x); INSERT INTO t VALUES (1)").unwrap();
        let mut rep = WalReplicator::new(Arc::new(MemStore::default()), &db, "t", None);
        rep.mutants.after_opening = Some(replace);
        rep.pin_or_advance_read_mark();
        assert!(rep.read_mark_conn.is_none(), "it has the old one, and we would take it for the new one");
        rep.mutants.after_opening = None;
        rep.pin_or_advance_read_mark();
        assert!(rep.read_mark_conn.is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The first transaction in a new WAL is so large that it's written before its commit, and then it's taken back. The next connection of
    /// the app writes the header again: with the same salts, but with its own counter, and so with another checksum. The backup stood still
    /// from then on, without a word, until the replicator started again.
    #[test]
    fn the_backup_goes_on_if_somebody_else_writes_the_header_again() {
        for passive_shadow in [false, true] {
            let dir = std::env::temp_dir().join(format!("lb-wal-header-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let (path, store) = (dir.join("app.sqlite3"), Arc::new(MemStore::default()));
            let app = Connection::open(&path).unwrap();
            app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x)").unwrap();
            let other = Connection::open(&path).unwrap();
            let row = || app.execute("INSERT INTO t VALUES (hex(randomblob(1500)))", []).unwrap();
            // Each connection counts how often it has started a WAL over.
            for conn in [&other, &app, &app] {
                row();
                assert_eq!(conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
            }
            let config = WalReplicatorConfig { passive_shadow, ..Default::default() };
            let mut replicator = WalReplicator::with_config(store.clone(), &path, "t", None, config.clone());
            replicator.sync_once().unwrap();
            other.execute_batch("PRAGMA cache_size = 1; BEGIN; INSERT INTO t SELECT hex(randomblob(1500)) FROM t, t, t").unwrap();
            let header = || read_wal_header_and_len(&wal_path_for(&path)).unwrap().0;
            let before = header();
            assert_eq!(replicator.sync_once().unwrap().mode, "noop");
            other.execute_batch("ROLLBACK").unwrap();
            row();
            let after = header();
            assert!((before.salt1, before.salt2) == (after.salt1, after.salt2) && before != after);
            assert_eq!(replicator.sync_once().unwrap().mode, "incremental_wal");
            // The new header is in the position file, too, or the next start uploads the whole database.
            let mut next = WalReplicator::with_config(store.clone(), &path, "t", None, config);
            assert_eq!(next.sync_once().unwrap().mode, "noop");
            let out = dir.join("back");
            crate::pull_sqlite_file_with_store(store, "t", &out, None).unwrap();
            assert_eq!(count_rows(&out), 4);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
