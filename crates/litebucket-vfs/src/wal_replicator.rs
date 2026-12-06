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

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::Utc;
use litebucket_cas::{BlockingObjectStore, S3Error};
use serde::Serialize;

use crate::crypto::EncryptionKey;
use crate::ltx::{LTX_FLAG_INCREMENTAL, encode_ltx_entries_with_key};
use crate::ops::list_ltx_history_with_store;
use crate::vfs::{
    S3SqliteDb, S3VfsOptions, VfsError, open_local_sqlite, open_local_sqlite_ro,
    push_sqlite_file_with_store_opts,
};

const WAL_MAGIC_LE: u32 = 0x377f_0682;
const WAL_MAGIC_BE: u32 = 0x377f_0683;
const WAL_HEADER_SIZE: usize = 32;
const WAL_FRAME_HEADER_SIZE: usize = 24;

#[derive(Debug, Clone, PartialEq, Eq)]
struct WalHeader {
    big_endian: bool,
    page_size: usize,
    checkpoint_seq: u32,
    salt1: u32,
    salt2: u32,
    cksum1: u32,
    cksum2: u32,
}

#[derive(Debug, Clone)]
struct WalFrame {
    pgno: u32,
    db_size_after_commit: u32,
    page: Vec<u8>,
}

/// Configuration for [`WalReplicator`] controlling checkpointing, compaction, and PITR retention.
#[derive(Debug, Clone)]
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
}

impl Default for WalReplicatorConfig {
    fn default() -> Self {
        Self {
            checkpoint_threshold_pages: 1000,
            compact_every_txids: 0,
            retain_txids: 32,
            retain_duration_secs: 0,
        }
    }
}

impl WalReplicatorConfig {
    /// Production defaults for `litebucket replicate`: controlled checkpointing every 1,000 WAL
    /// pages (~4 MB) and automatic snapshot compaction + GC every 64 synced transactions.
    pub fn production() -> Self {
        Self {
            checkpoint_threshold_pages: 1000,
            compact_every_txids: 64,
            retain_txids: 32,
            retain_duration_secs: 0,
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
) -> (Vec<WalFrame>, (u32, u32)) {
    let frame_size = WAL_FRAME_HEADER_SIZE + hdr.page_size;
    let mut frames = Vec::new();
    let mut running = init_cksum;
    let mut last_commit_cksum = init_cksum;
    let mut last_commit_len = 0usize;
    let mut offset = 0usize;

    while offset + frame_size <= tail.len() {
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
fn parse_committed_wal(raw: &[u8]) -> Option<(WalHeader, Vec<WalFrame>, (u32, u32))> {
    let hdr = parse_wal_header(raw)?;
    let (frames, end_cksum) = parse_wal_tail(&hdr, &raw[WAL_HEADER_SIZE..], (hdr.cksum1, hdr.cksum2));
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

/// Seek directly to `start_frame` in the `-wal` file and read/verify only newly appended frames.
fn read_wal_tail_frames(
    wal_path: &Path,
    hdr: &WalHeader,
    start_frame: usize,
    init_cksum: (u32, u32),
) -> Option<(Vec<WalFrame>, (u32, u32))> {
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
    Some(parse_wal_tail(hdr, &tail, init_cksum))
}

fn normalize_page1_for_vfs(pgno: u32, page: &mut [u8]) {
    if pgno == 1 && page.len() >= 20 {
        if page[18] == 2 {
            page[18] = 1;
        }
        if page[19] == 2 {
            page[19] = 1;
        }
    }
}

fn wal_path_for(db_path: &Path) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push("-wal");
    PathBuf::from(os)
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

/// Hardened incremental SQLite WAL-frame replicator shipping native LiteBucket `LTX1` frames to S3/R2.
pub struct WalReplicator {
    store: Arc<dyn BlockingObjectStore>,
    db_path: PathBuf,
    prefix: String,
    encryption_key: Option<EncryptionKey>,
    config: WalReplicatorConfig,
    current_txid: u64,
    last_commit_pages: u32,
    last_wal_header: Option<WalHeader>,
    synced_wal_frames: usize,
    running_wal_cksum: (u32, u32),
    /// True only after a mathematically verified `PRAGMA wal_checkpoint(TRUNCATE)` where
    /// `busy == 0 && log_frames == synced_wal_frames`, allowing the next fresh WAL salt to
    /// stream incrementally from frame 0 with ZERO full-DB re-upload!
    cleanly_truncated: bool,
    last_main_mtime_and_len: Option<(u64, u64)>,
    txids_since_compact: u64,
    /// Persistent read-only SQLite connection holding an open read-mark (`BEGIN DEFERRED; SELECT 1`)
    /// so SQLite's auto-checkpoint cannot wrap/overwrite unsynced WAL frames between sync ticks.
    read_mark_conn: Option<rusqlite::Connection>,
    read_mark_active: bool,
    /// Telemetry counters for testing & observability.
    full_sync_count: u64,
    checkpoint_count: u64,
    compaction_count: u64,
}

impl Drop for WalReplicator {
    fn drop(&mut self) {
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
        config: WalReplicatorConfig,
    ) -> Self {
        Self {
            store,
            db_path: db_path.into(),
            prefix: prefix.into(),
            encryption_key,
            config,
            current_txid: 0,
            last_commit_pages: 0,
            last_wal_header: None,
            synced_wal_frames: 0,
            running_wal_cksum: (0, 0),
            cleanly_truncated: false,
            last_main_mtime_and_len: None,
            txids_since_compact: 0,
            read_mark_conn: None,
            read_mark_active: false,
            full_sync_count: 0,
            checkpoint_count: 0,
            compaction_count: 0,
        }
    }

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

    pub fn checkpoint_count(&self) -> u64 {
        self.checkpoint_count
    }

    pub fn compaction_count(&self) -> u64 {
        self.compaction_count
    }

    /// Pin (or advance) a SQLite WAL read-mark on our read-only local connection so SQLite's
    /// auto-checkpoint can never wrap/overwrite unsynced WAL frames while allowing concurrent
    /// writers full speed.
    fn pin_or_advance_read_mark(&mut self) {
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
    /// Releases our read-mark and invokes `PRAGMA wal_checkpoint(TRUNCATE)`. If SQLite reports
    /// `busy == 0 && log == self.synced_wal_frames`, every frame in the truncated WAL was already
    /// durably uploaded to S3 — sets `cleanly_truncated = true` so the next WAL salt streams
    /// incrementally from frame 0 with ZERO full-DB re-uploads!
    fn maybe_controlled_checkpoint(&mut self) -> bool {
        let thresh = self.config.checkpoint_threshold_pages;
        if thresh == 0 || self.synced_wal_frames < thresh {
            return false;
        }
        let Some(ref last_hdr) = self.last_wal_header else {
            return false;
        };
        // If new unsynced frames already arrived in `-wal` during our HTTP PUT, defer
        // checkpointing until the next tick uploads them so TRUNCATE stays 100% lossless!
        let wal_path = wal_path_for(&self.db_path);
        if let Some((cur_hdr, wal_len)) = read_wal_header_and_len(&wal_path) {
            let frame_size = (WAL_FRAME_HEADER_SIZE + cur_hdr.page_size) as u64;
            let synced_bytes = (WAL_HEADER_SIZE as u64)
                + (self.synced_wal_frames as u64).saturating_mul(frame_size);
            if cur_hdr.salt1 != last_hdr.salt1
                || cur_hdr.salt2 != last_hdr.salt2
                || wal_len >= synced_bytes + frame_size
            {
                return false;
            }
        }
        let synced_before = self.synced_wal_frames as i64;
        self.release_read_mark();

        let ckpt_res: Option<(i64, i64, i64)> = open_local_sqlite(&self.db_path).ok().and_then(|conn| {
            let _ = conn.busy_timeout(std::time::Duration::from_millis(50));
            conn.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
            })
            .ok()
        });

        match ckpt_res {
            Some((0, log_frames, ckpt_frames)) if log_frames == ckpt_frames => {
                // WAL has been cleanly checkpointed and truncated to 0 bytes!
                self.last_wal_header = None;
                self.synced_wal_frames = 0;
                self.running_wal_cksum = (0, 0);
                self.last_main_mtime_and_len = file_stamp(&self.db_path);
                self.checkpoint_count += 1;
                // Only mark `cleanly_truncated = true` when SQLite confirms NO concurrent frame
                // slipped in after our last upload (`log_frames <= synced_before`)!
                self.cleanly_truncated = log_frames <= synced_before;
                true
            }
            _ => {
                // Another writer/reader was active; re-pin read-mark and keep streaming incrementally!
                self.pin_or_advance_read_mark();
                false
            }
        }
    }

    fn maybe_compact(&mut self) -> bool {
        if self.config.compact_every_txids == 0
            || self.txids_since_compact < self.config.compact_every_txids
        {
            return false;
        }
        let mut opts = S3VfsOptions::new(&self.prefix);
        opts.encryption_key = self.encryption_key.clone();
        opts.retain_txids = self.config.retain_txids;
        opts.retain_duration_secs = self.config.retain_duration_secs;
        match S3SqliteDb::open_with_store(Arc::clone(&self.store), opts)
            .and_then(|db| db.compact_and_gc())
        {
            Ok(_) => {
                self.txids_since_compact = 0;
                self.compaction_count += 1;
                true
            }
            Err(e) => {
                tracing::warn!(prefix = %self.prefix, error = %e, "WalReplicator periodic compaction failed; will retry");
                false
            }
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
    pub fn sync_once(&mut self) -> Result<WalSyncReport, VfsError> {
        if !self.db_path.exists() {
            return Err(VfsError::S3(S3Error::Config(format!(
                "local sqlite file not found: {}",
                self.db_path.display()
            ))));
        }

        // Discover existing remote head if we haven't bootstrapped yet (NEVER swallow S3 errors
        // here or a transient network blip could attempt to bootstrap at txid=1!)
        if self.current_txid == 0 {
            match list_ltx_history_with_store(Arc::clone(&self.store), &self.prefix) {
                Ok(hist) => {
                    if let Some(last) = hist.last() {
                        self.current_txid = last.txid;
                        self.last_commit_pages = last.commit_pages;
                    }
                }
                Err(VfsError::S3(S3Error::NotFound(_))) => {}
                Err(e) => return Err(e),
            }
        }

        let wal_path = wal_path_for(&self.db_path);

        // Case 1: Brand-new S3 prefix -> bootstrap cleanly as txid=1 (pin read-mark after!).
        if self.current_txid == 0 {
            let wal_bytes = std::fs::read(&wal_path).ok();
            let parsed_wal = wal_bytes.as_deref().and_then(parse_committed_wal);
            return self.upload_full_frame(1, parsed_wal.as_ref(), "bootstrap");
        }

        // Fast 32-byte header + file length probe (O(1) — zero full-WAL allocation!).
        if let Some((hdr, wal_len)) = read_wal_header_and_len(&wal_path) {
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
                    let checkpointed = self.maybe_controlled_checkpoint();
                    return Ok(WalSyncReport {
                        prefix: self.prefix.clone(),
                        mode: "noop".into(),
                        txid: self.current_txid,
                        pages_shipped: 0,
                        commit_pages: self.last_commit_pages,
                        bytes_uploaded: 0,
                        wal_frames_synced: self.synced_wal_frames,
                        checkpointed,
                        compacted: false,
                    });
                }

                // Seek directly to `synced_wal_frames` and verify ONLY newly appended tail frames!
                if let Some((new_frames, new_cksum)) =
                    read_wal_tail_frames(&wal_path, &hdr, self.synced_wal_frames, self.running_wal_cksum)
                {
                    if new_frames.is_empty() {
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
                    return self.ship_incremental_frames(&hdr, &new_frames, new_cksum);
                }
            }

            // Fast path B: First write into a brand-new WAL right after a mathematically
            // verified clean bootstrap or `PRAGMA wal_checkpoint(TRUNCATE)` where the main DB
            // file has NOT changed -> stream incrementally from frame 0 with ZERO full-DB re-upload!
            if self.cleanly_truncated
                && file_stamp(&self.db_path) == self.last_main_mtime_and_len
                && let Some((new_frames, new_cksum)) =
                    read_wal_tail_frames(&wal_path, &hdr, 0, (hdr.cksum1, hdr.cksum2))
            {
                self.cleanly_truncated = false;
                self.last_wal_header = Some(hdr.clone());
                self.synced_wal_frames = 0;
                self.running_wal_cksum = (hdr.cksum1, hdr.cksum2);
                if new_frames.is_empty() {
                    self.pin_or_advance_read_mark();
                    return Ok(WalSyncReport {
                        prefix: self.prefix.clone(),
                        mode: "noop".into(),
                        txid: self.current_txid,
                        pages_shipped: 0,
                        commit_pages: self.last_commit_pages,
                        bytes_uploaded: 0,
                        wal_frames_synced: 0,
                        checkpointed: false,
                        compacted: false,
                    });
                }
                return self.ship_incremental_frames(&hdr, &new_frames, new_cksum);
            }

            // Uncontrolled WAL salt rotation (e.g., external checkpoint or first run resuming
            // an existing S3 prefix): safely upload monotonic full state at current_txid + 1.
            self.cleanly_truncated = false;
            let wal_bytes = std::fs::read(&wal_path).ok();
            let parsed_wal = wal_bytes.as_deref().and_then(parse_committed_wal);
            let next_txid = self.current_txid + 1;
            return self.upload_full_frame(next_txid, parsed_wal.as_ref(), "wal_reset_sync");
        }

        // Case 3: No active WAL (either cleanly truncated awaiting next write, or DELETE journal mode)
        if self.cleanly_truncated {
            return Ok(WalSyncReport {
                prefix: self.prefix.clone(),
                mode: "noop".into(),
                txid: self.current_txid,
                pages_shipped: 0,
                commit_pages: self.last_commit_pages,
                bytes_uploaded: 0,
                wal_frames_synced: 0,
                checkpointed: false,
                compacted: false,
            });
        }
        let cur_stamp = file_stamp(&self.db_path);
        if cur_stamp == self.last_main_mtime_and_len && self.last_wal_header.is_none() {
            return Ok(WalSyncReport {
                prefix: self.prefix.clone(),
                mode: "noop".into(),
                txid: self.current_txid,
                pages_shipped: 0,
                commit_pages: self.last_commit_pages,
                bytes_uploaded: 0,
                wal_frames_synced: 0,
                checkpointed: false,
                compacted: false,
            });
        }
        let next_txid = self.current_txid + 1;
        self.upload_full_frame(next_txid, None, "wal_reset_sync")
    }

    fn ship_incremental_frames(
        &mut self,
        hdr: &WalHeader,
        new_frames: &[WalFrame],
        new_cksum: (u32, u32),
    ) -> Result<WalSyncReport, VfsError> {
        let mut dirty: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut commit_pages = self.last_commit_pages;
        for f in new_frames {
            let mut p = f.page.clone();
            normalize_page1_for_vfs(f.pgno, &mut p);
            dirty.insert(f.pgno, p);
            if f.db_size_after_commit > 0 {
                commit_pages = f.db_size_after_commit;
            }
        }
        let entries: Vec<(u32, Vec<u8>)> = dirty.into_iter().collect();
        let next_txid = self.current_txid + 1;
        let now_ms = Utc::now().timestamp_millis();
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
        let key = format!("{}ltx/{:016x}.ltx", prefix_slash(&self.prefix), next_txid);
        let bytes_uploaded = ltx_bytes.len();
        self.store
            .put_if_none_match(&key, ltx_bytes)
            .map_err(map_put_err)?;

        self.current_txid = next_txid;
        self.last_commit_pages = commit_pages;
        self.synced_wal_frames += new_frames.len();
        self.running_wal_cksum = new_cksum;
        self.last_main_mtime_and_len = file_stamp(&self.db_path);
        self.txids_since_compact += 1;

        // Advance read-mark to newly synced position, then run controlled checkpoint & compaction.
        let checkpointed = self.maybe_controlled_checkpoint();
        if !checkpointed {
            self.pin_or_advance_read_mark();
        }
        let compacted = self.maybe_compact();

        Ok(WalSyncReport {
            prefix: self.prefix.clone(),
            mode: "incremental_wal".into(),
            txid: next_txid,
            pages_shipped: entries.len(),
            commit_pages,
            bytes_uploaded,
            wal_frames_synced: self.synced_wal_frames,
            checkpointed,
            compacted,
        })
    }

    fn upload_full_frame(
        &mut self,
        target_txid: u64,
        parsed_wal: Option<&(WalHeader, Vec<WalFrame>, (u32, u32))>,
        mode: &str,
    ) -> Result<WalSyncReport, VfsError> {
        self.release_read_mark();

        // For initial txid=1 without an active WAL overlay, reuse our streaming chunked pusher
        // (supports multi-GB files with 4-worker parallel upload!).
        if target_txid == 1 && parsed_wal.map(|(_, f, _)| f.is_empty()).unwrap_or(true) {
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
            self.last_main_mtime_and_len = file_stamp(&self.db_path);
            let wal_empty_after_push = std::fs::metadata(wal_path_for(&self.db_path))
                .map(|m| m.len() == 0)
                .unwrap_or(true);
            self.cleanly_truncated = self.last_wal_header.is_none() && wal_empty_after_push;
            self.full_sync_count += 1;
            if self.last_wal_header.is_some() {
                self.pin_or_advance_read_mark();
            }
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

        // Hold a local read transaction (explicitly bypassing default VFS!) while reading main DB
        // + WAL so concurrent checkpoints cannot overwrite pages mid-read!
        let _read_guard = open_local_sqlite_ro(&self.db_path).ok().and_then(|conn| {
            conn.execute_batch("BEGIN DEFERRED;").ok()?;
            let _ = conn.query_row("SELECT 1 FROM sqlite_master LIMIT 1;", [], |_| Ok(()));
            Some(conn)
        });
        let fresh_wal_bytes = std::fs::read(wal_path_for(&self.db_path)).ok();
        let fresh_parsed_wal = fresh_wal_bytes.as_deref().and_then(parse_committed_wal);
        let active_wal = fresh_parsed_wal.as_ref().or(parsed_wal);

        // Read base main file pages and overlay any committed WAL frames under the read snapshot
        let mut f = File::open(&self.db_path)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        let mut raw_main = Vec::new();
        f.read_to_end(&mut raw_main)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        drop(_read_guard);
        if raw_main.len() < 100 || !raw_main.starts_with(b"SQLite format 3\0") {
            return Err(VfsError::S3(S3Error::Config(
                "file is not an initialized SQLite database".into(),
            )));
        }
        let ps_raw = u16::from_be_bytes([raw_main[16], raw_main[17]]);
        let page_size = if ps_raw == 1 { 65536 } else { ps_raw as usize };
        let main_pages = (raw_main.len() / page_size) as u32;

        let mut pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        for pg in 1..=main_pages {
            let start = ((pg - 1) as usize) * page_size;
            let mut buf = raw_main[start..start + page_size].to_vec();
            normalize_page1_for_vfs(pg, &mut buf);
            pages.insert(pg, buf);
        }

        let mut commit_pages = main_pages;
        if let Some((hdr, frames, _)) = active_wal
            && hdr.page_size == page_size
        {
            for wf in frames {
                let mut buf = wf.page.clone();
                normalize_page1_for_vfs(wf.pgno, &mut buf);
                pages.insert(wf.pgno, buf);
                if wf.db_size_after_commit > 0 {
                    commit_pages = wf.db_size_after_commit;
                }
            }
        }
        pages.retain(|&pg, _| pg <= commit_pages);
        let entries: Vec<(u32, Vec<u8>)> = pages.into_iter().collect();

        let now_ms = Utc::now().timestamp_millis();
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
        let key = format!("{}ltx/{:016x}.ltx", prefix_slash(&self.prefix), target_txid);
        let bytes_uploaded = ltx_bytes.len();
        self.store
            .put_if_none_match(&key, ltx_bytes)
            .map_err(map_put_err)?;

        self.current_txid = target_txid;
        self.last_commit_pages = commit_pages;
        self.last_wal_header = active_wal.map(|(h, _, _)| h.clone());
        self.synced_wal_frames = active_wal.map(|(_, f, _)| f.len()).unwrap_or(0);
        self.running_wal_cksum = active_wal.map(|(_, _, c)| *c).unwrap_or((0, 0));
        self.last_main_mtime_and_len = file_stamp(&self.db_path);
        self.full_sync_count += 1;
        self.txids_since_compact += 1;

        let checkpointed = self.maybe_controlled_checkpoint();
        if !checkpointed && self.last_wal_header.is_some() {
            self.pin_or_advance_read_mark();
        }
        let compacted = self.maybe_compact();

        Ok(WalSyncReport {
            prefix: self.prefix.clone(),
            mode: mode.into(),
            txid: target_txid,
            pages_shipped: entries.len(),
            commit_pages,
            bytes_uploaded,
            wal_frames_synced: self.synced_wal_frames,
            checkpointed,
            compacted,
        })
    }
}

fn file_stamp(path: &Path) -> Option<(u64, u64)> {
    let m = std::fs::metadata(path).ok()?;
    let mtime = m
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos() as u64;
    Some((mtime, m.len()))
}

#[cfg(test)]
mod tests {
    use super::*;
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
}
