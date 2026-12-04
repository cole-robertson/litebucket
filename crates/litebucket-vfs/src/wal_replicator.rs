//! Gear 1 — True Incremental SQLite WAL-Frame Replicator (Litestream-Parity Sidecar).
//!
//! Lets persistent-disk deployments (Kamal / single VPS) run 100% stock WAL SQLite on local
//! NVMe with zero VFS in the app's hot path while streaming **incremental 4 KB page diffs**
//! directly into LiteBucket's native `LTX1` S3/R2 bucket format (with `If-None-Match: *`
//! monotonic TXID fencing, AES-256-GCM / per-tenant HKDF encryption, timestamp PITR, and
//! instant interoperability with Gear 2 VFS pods, read replicas, `clone`, and `pitr`).

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::Utc;
use litebucket_cas::{BlockingObjectStore, S3Error};
use serde::Serialize;

use crate::crypto::EncryptionKey;
use crate::ltx::{LTX_FLAG_INCREMENTAL, encode_ltx_entries_with_key};
use crate::ops::list_ltx_history_with_store;
use crate::vfs::{VfsError, push_sqlite_file_with_store_opts};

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

#[derive(Debug, Clone, Serialize)]
pub struct WalSyncReport {
    pub prefix: String,
    pub mode: String, // "bootstrap", "incremental_wal", "wal_reset_sync", "noop"
    pub txid: u64,
    pub pages_shipped: usize,
    pub commit_pages: u32,
    pub bytes_uploaded: usize,
    pub wal_frames_synced: usize,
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

/// Parse all valid, checksum-verified, committed frames from a SQLite `-wal` byte slice.
/// Stops cleanly before any recycled old-generation frame, partial write, or uncommitted frame.
fn parse_committed_wal(raw: &[u8]) -> Option<(WalHeader, Vec<WalFrame>)> {
    let hdr = parse_wal_header(raw)?;
    let frame_size = WAL_FRAME_HEADER_SIZE + hdr.page_size;
    let mut frames = Vec::new();
    let mut running = (hdr.cksum1, hdr.cksum2);
    let mut offset = WAL_HEADER_SIZE;
    let mut last_commit_len = 0usize;

    while offset + frame_size <= raw.len() {
        let fh = &raw[offset..offset + WAL_FRAME_HEADER_SIZE];
        let page = &raw[offset + WAL_FRAME_HEADER_SIZE..offset + frame_size];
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
        }
        offset += frame_size;
    }

    frames.truncate(last_commit_len);
    Some((hdr, frames))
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

/// Incremental SQLite WAL-frame replicator shipping native LiteBucket `LTX1` frames to S3/R2.
pub struct WalReplicator {
    store: Arc<dyn BlockingObjectStore>,
    db_path: PathBuf,
    prefix: String,
    encryption_key: Option<EncryptionKey>,
    current_txid: u64,
    last_commit_pages: u32,
    last_wal_salt: Option<(u32, u32)>,
    synced_wal_frames: usize,
    last_main_mtime_and_len: Option<(u64, u64)>,
}

impl WalReplicator {
    pub fn new(
        store: Arc<dyn BlockingObjectStore>,
        db_path: impl Into<PathBuf>,
        prefix: impl Into<String>,
        encryption_key: Option<EncryptionKey>,
    ) -> Self {
        Self {
            store,
            db_path: db_path.into(),
            prefix: prefix.into(),
            encryption_key,
            current_txid: 0,
            last_commit_pages: 0,
            last_wal_salt: None,
            synced_wal_frames: 0,
            last_main_mtime_and_len: None,
        }
    }

    pub fn current_txid(&self) -> u64 {
        self.current_txid
    }

    /// Perform one incremental sync pass:
    /// - First run (empty S3 prefix): bootstraps `txid=1` cleanly from the local DB (+ WAL).
    /// - Subsequent runs (same WAL salt): ships ONLY newly committed 4 KB WAL frames as a tiny
    ///   incremental `LTX1` object via `If-None-Match: *` (zero full DB re-upload!).
    /// - WAL salt rotation / non-WAL file change: reads current committed state (main file +
    ///   any new WAL overlay) and uploads a monotonic frame at `current_txid + 1`.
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
        let wal_bytes = std::fs::read(&wal_path).ok();
        let parsed_wal = wal_bytes.as_deref().and_then(parse_committed_wal);

        // Case 1: Brand-new S3 prefix -> bootstrap cleanly as txid=1 (without modifying/checkpointing
        // the live app's WAL in-place if WAL is active; we read main + overlay committed WAL frames!).
        if self.current_txid == 0 {
            return self.upload_full_frame(1, parsed_wal.as_ref(), "bootstrap");
        }

        // Case 2: Incremental WAL streaming! Same WAL salt & more committed frames -> ship ONLY delta!
        if let Some((ref hdr, ref frames)) = parsed_wal {
            let salt = (hdr.salt1, hdr.salt2);
            if self.last_wal_salt == Some(salt) {
                if frames.len() <= self.synced_wal_frames {
                    return Ok(WalSyncReport {
                        prefix: self.prefix.clone(),
                        mode: "noop".into(),
                        txid: self.current_txid,
                        pages_shipped: 0,
                        commit_pages: self.last_commit_pages,
                        bytes_uploaded: 0,
                        wal_frames_synced: self.synced_wal_frames,
                    });
                }

                // Collect ONLY newly committed frames (deduplicated by pgno, latest frame wins)
                let new_slice = &frames[self.synced_wal_frames..];
                let mut dirty: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
                let mut commit_pages = self.last_commit_pages;
                for f in new_slice {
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
                self.store.put_if_none_match(&key, ltx_bytes)?;

                self.current_txid = next_txid;
                self.last_commit_pages = commit_pages;
                self.synced_wal_frames = frames.len();
                self.last_main_mtime_and_len = file_stamp(&self.db_path);

                return Ok(WalSyncReport {
                    prefix: self.prefix.clone(),
                    mode: "incremental_wal".into(),
                    txid: next_txid,
                    pages_shipped: entries.len(),
                    commit_pages,
                    bytes_uploaded,
                    wal_frames_synced: self.synced_wal_frames,
                });
            }

            // WAL salt rotated (SQLite checkpointed & restarted WAL) -> ship monotonic full state
            // at current_txid + 1 so the LTX chain & PITR history remain 100% contiguous!
            let next_txid = self.current_txid + 1;
            return self.upload_full_frame(next_txid, parsed_wal.as_ref(), "wal_reset_sync");
        }

        // Case 3: No active WAL frames (DELETE journal mode or empty/truncated WAL after checkpoint)
        let cur_stamp = file_stamp(&self.db_path);
        if cur_stamp == self.last_main_mtime_and_len && self.last_wal_salt.is_none() {
            return Ok(WalSyncReport {
                prefix: self.prefix.clone(),
                mode: "noop".into(),
                txid: self.current_txid,
                pages_shipped: 0,
                commit_pages: self.last_commit_pages,
                bytes_uploaded: 0,
                wal_frames_synced: 0,
            });
        }
        let next_txid = self.current_txid + 1;
        self.upload_full_frame(next_txid, None, "wal_reset_sync")
    }

    fn upload_full_frame(
        &mut self,
        target_txid: u64,
        parsed_wal: Option<&(WalHeader, Vec<WalFrame>)>,
        mode: &str,
    ) -> Result<WalSyncReport, VfsError> {
        // For initial txid=1 without an active WAL overlay, reuse our streaming chunked pusher
        // (supports multi-GB files with 4-worker parallel upload!).
        if target_txid == 1 && parsed_wal.map(|(_, f)| f.is_empty()).unwrap_or(true) {
            let rep = push_sqlite_file_with_store_opts(
                Arc::clone(&self.store),
                &self.prefix,
                &self.db_path,
                false,
                self.encryption_key.clone(),
            )?;
            self.current_txid = rep.txid;
            self.last_commit_pages = rep.commit_pages;
            self.last_wal_salt = parsed_wal.map(|(h, _)| (h.salt1, h.salt2));
            self.synced_wal_frames = parsed_wal.map(|(_, f)| f.len()).unwrap_or(0);
            self.last_main_mtime_and_len = file_stamp(&self.db_path);
            return Ok(WalSyncReport {
                prefix: self.prefix.clone(),
                mode: mode.into(),
                txid: rep.txid,
                pages_shipped: rep.commit_pages as usize,
                commit_pages: rep.commit_pages,
                bytes_uploaded: rep.bytes_uploaded,
                wal_frames_synced: self.synced_wal_frames,
            });
        }

        // Hold a SQLite read transaction while reading main DB + WAL so concurrent checkpoints
        // cannot overwrite pages mid-read! (Read-only lock does NOT block concurrent WAL writers.)
        let _read_guard = rusqlite::Connection::open_with_flags(
            &self.db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .ok()
        .and_then(|conn| {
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
        if let Some((hdr, frames)) = active_wal {
            if hdr.page_size == page_size {
                for wf in frames {
                    let mut buf = wf.page.clone();
                    normalize_page1_for_vfs(wf.pgno, &mut buf);
                    pages.insert(wf.pgno, buf);
                    if wf.db_size_after_commit > 0 {
                        commit_pages = wf.db_size_after_commit;
                    }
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
        self.store.put_if_none_match(&key, ltx_bytes)?;

        self.current_txid = target_txid;
        self.last_commit_pages = commit_pages;
        self.last_wal_salt = parsed_wal.map(|(h, _)| (h.salt1, h.salt2));
        self.synced_wal_frames = parsed_wal.map(|(_, f)| f.len()).unwrap_or(0);
        self.last_main_mtime_and_len = file_stamp(&self.db_path);

        Ok(WalSyncReport {
            prefix: self.prefix.clone(),
            mode: mode.into(),
            txid: target_txid,
            pages_shipped: entries.len(),
            commit_pages,
            bytes_uploaded,
            wal_frames_synced: self.synced_wal_frames,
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

    /// Proves Gear 1 (stock local WAL SQLite + incremental WalReplicator) writes directly into
    /// LiteBucket's native encrypted LTX1 format, ships ONLY tiny 4 KB dirty WAL frames (NOT full
    /// DB re-uploads!), and is immediately readable + PITR-queryable from a zero-disk Gear 2 VFS!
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

        // 1. Stock local WAL SQLite app creates ~200 KB DB (50+ pages)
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

        // 2. First sync bootstraps txid=1
        let mut rep = WalReplicator::new(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            &db_path,
            "tenants/acme",
            Some(tenant_key.clone()),
        );
        let r1 = rep.sync_once().unwrap();
        assert_eq!(r1.txid, 1);
        assert!(r1.commit_pages >= 45, "expected >=45 pages, got {}", r1.commit_pages);

        // No-op poll uploads 0 bytes
        let r_noop = rep.sync_once().unwrap();
        assert_eq!(r_noop.mode, "noop");
        assert_eq!(r_noop.bytes_uploaded, 0);

        // 3. Local app inserts 1 small row into WAL -> replicator MUST ship ONLY tiny incremental delta!
        local
            .execute("INSERT INTO items (body) VALUES ('tiny-incremental-row');", [])
            .unwrap();
        let r2 = rep.sync_once().unwrap();
        assert_eq!(r2.mode, "incremental_wal");
        assert_eq!(r2.txid, 2);
        assert!(
            r2.pages_shipped <= 4,
            "expected <=4 dirty pages for 1-row insert, shipped {}",
            r2.pages_shipped
        );
        assert!(
            r2.bytes_uploaded < 20_000,
            "expected tiny incremental upload (<20KB), got {} bytes",
            r2.bytes_uploaded
        );

        // 4. Local app deletes all rows in txid=3 (simulating a mistake!)
        local.execute("DELETE FROM items;", []).unwrap();
        let r3 = rep.sync_once().unwrap();
        assert_eq!(r3.mode, "incremental_wal");
        assert_eq!(r3.txid, 3);

        // 5. Open the EXACT SAME S3 prefix from a zero-disk Gear 2 VFS container!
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

        // 6. PITR time-travel to txid=2 (right after incremental WAL insert, before DELETE!)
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

        drop(local);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
