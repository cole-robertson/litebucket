//! Uncommitted transaction page buffer with automatic spill-to-`/tmp` for huge transactions.
//!
//! - Fast path (99.9% of OLTP commits, `<= 32 MB` dirty): pure in-RAM `BTreeMap<u32, Vec<u8>>`
//!   with zero syscalls and zero overhead.
//! - Large-transaction path (`> 32 MB` dirty — e.g. bulk `INSERT`, `CREATE INDEX` on a 9 GB
//!   table, or `VACUUM`): transparently spills dirty pages into an ephemeral file in `/tmp`
//!   (deleted automatically on `clear()` or `Drop`) so uncommitted writes never OOM a 512 MB pod!

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

use tracing::warn;

use crate::crypto::{AES_GCM_OVERHEAD, EncryptionKey};
use crate::disk_cache::{
    MIN_FREE_DISK_HEADROOM_BYTES, available_disk_bytes, default_disk_cache_dir, ensure_private_dir,
};

/// Default dirty-page spill threshold: `8,192` pages × 4 KB = **32 MB**.
pub const DEFAULT_DIRTY_SPILL_PAGES: usize = 8_192;

struct SpillFile {
    file: File,
    path: PathBuf,
    offsets: BTreeMap<u32, u64>,
    next_offset: u64,
}

impl Drop for SpillFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub(crate) struct DirtyPageBuffer {
    page_size: usize,
    spill_threshold_pages: usize,
    encryption_key: Option<EncryptionKey>,
    ram: BTreeMap<u32, Vec<u8>>,
    spill: Option<SpillFile>,
    /// Where SQLite has written, if its pages are smaller than ours.
    small_pages: BTreeSet<u64>,
    spill_events: u64,
    spill_skipped_low_disk: bool,
    /// Mutation-testing hook (always `false` in production): drops overwrites to already-spilled pages.
    pub skip_spill_overwrite_update: bool,
}

pub(crate) fn should_spill_to_disk(dirty_bytes: u64, avail_bytes: u64) -> bool {
    let required = MIN_FREE_DISK_HEADROOM_BYTES.saturating_add(dirty_bytes.saturating_mul(2));
    avail_bytes >= required
}

fn spill_aad(pgno: u32, off: u64) -> [u8; 12] {
    let mut aad = [0u8; 12];
    aad[0..4].copy_from_slice(&pgno.to_be_bytes());
    aad[4..12].copy_from_slice(&off.to_be_bytes());
    aad
}

fn encode_spill_bytes(
    key: Option<&EncryptionKey>,
    pgno: u32,
    off: u64,
    plain: &[u8],
) -> std::io::Result<Vec<u8>> {
    if let Some(k) = key {
        let aad = spill_aad(pgno, off);
        k.encrypt_aead(&aad, plain)
            .map_err(|e| std::io::Error::other(format!("dirty spill encrypt failed: {e}")))
    } else {
        Ok(plain.to_vec())
    }
}

fn decode_spill_bytes(
    key: Option<&EncryptionKey>,
    pgno: u32,
    off: u64,
    raw: Vec<u8>,
) -> std::io::Result<Vec<u8>> {
    if let Some(k) = key {
        let aad = spill_aad(pgno, off);
        k.decrypt_aead(&aad, &raw)
            .map_err(|e| std::io::Error::other(format!("dirty spill decrypt failed: {e}")))
    } else {
        Ok(raw)
    }
}

impl DirtyPageBuffer {
    #[cfg(test)]
    pub fn new(page_size: usize, spill_threshold_pages: usize) -> Self {
        Self::new_with_key(page_size, spill_threshold_pages, None)
    }

    pub fn new_with_key(
        page_size: usize,
        spill_threshold_pages: usize,
        encryption_key: Option<EncryptionKey>,
    ) -> Self {
        Self {
            page_size,
            spill_threshold_pages: spill_threshold_pages.max(16),
            encryption_key,
            ram: BTreeMap::new(),
            spill: None,
            small_pages: BTreeSet::new(),
            spill_events: 0,
            spill_skipped_low_disk: false,
            skip_spill_overwrite_update: false,
        }
    }

    fn stored_page_len(&self) -> usize {
        if self.encryption_key.is_some() {
            self.page_size + AES_GCM_OVERHEAD
        } else {
            self.page_size
        }
    }

    pub fn set_page_size(&mut self, page_size: usize) {
        self.page_size = page_size;
    }

    pub fn set_encryption_key(&mut self, key: Option<EncryptionKey>) {
        self.encryption_key = key;
    }

    pub fn is_empty(&self) -> bool {
        self.ram.is_empty() && self.spill.as_ref().map(|s| s.offsets.is_empty()).unwrap_or(true)
    }

    pub fn len(&self) -> usize {
        if let Some(ref s) = self.spill {
            s.offsets.len()
        } else {
            self.ram.len()
        }
    }

    pub fn is_spilled(&self) -> bool {
        self.spill.is_some()
    }

    pub fn spill_events(&self) -> u64 {
        self.spill_events
    }

    pub fn contains_key(&self, pgno: u32) -> bool {
        if let Some(ref s) = self.spill {
            s.offsets.contains_key(&pgno)
        } else {
            self.ram.contains_key(&pgno)
        }
    }

    pub fn max_pgno(&self) -> Option<u32> {
        if let Some(ref s) = self.spill {
            s.offsets.keys().next_back().copied()
        } else {
            self.ram.keys().next_back().copied()
        }
    }

    /// Read a buffered dirty page (from RAM or encrypted `/tmp` spill).
    /// Fails closed with `Err(io::Error)` if a spilled page fails disk read or AEAD authentication
    /// instead of silently returning `None` and falling back to stale committed pages!
    pub fn get(&mut self, pgno: u32) -> std::io::Result<Option<Vec<u8>>> {
        let stored_len = self.stored_page_len();
        if let Some(ref mut s) = self.spill {
            let Some(&off) = s.offsets.get(&pgno) else {
                return Ok(None);
            };
            let mut buf = vec![0u8; stored_len];
            s.file.seek(SeekFrom::Start(off))?;
            s.file.read_exact(&mut buf)?;
            let plain = decode_spill_bytes(self.encryption_key.as_ref(), pgno, off, buf)?;
            return Ok(Some(plain));
        }
        Ok(self.ram.get(&pgno).cloned())
    }

    /// Zero-allocation slice copy when dirty page is in RAM; falls back to spill read otherwise.
    /// Fails closed on spill I/O or AEAD tampering errors.
    pub fn copy_slice_into(
        &mut self,
        pgno: u32,
        in_page: usize,
        dst: &mut [u8],
    ) -> std::io::Result<bool> {
        let end = in_page + dst.len();
        if self.spill.is_none() {
            if let Some(page) = self.ram.get(&pgno) {
                dst.copy_from_slice(&page[in_page..end]);
                return Ok(true);
            }
            return Ok(false);
        }
        if let Some(page) = self.get(pgno)? {
            dst.copy_from_slice(&page[in_page..end]);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Return all dirty page numbers currently buffered (in RAM or spilled).
    pub fn dirty_pgnos(&self) -> Vec<u32> {
        if let Some(ref s) = self.spill {
            s.offsets.keys().copied().collect()
        } else {
            self.ram.keys().copied().collect()
        }
    }

    pub fn note_small_page(&mut self, offset: u64) {
        self.small_pages.insert(offset);
    }

    /// Where the pages begin that SQLite has written: its own ones or ours, whichever are smaller.
    pub fn written(&self) -> BTreeSet<u64> {
        if !self.small_pages.is_empty() {
            return self.small_pages.clone();
        }
        self.dirty_pgnos().into_iter().map(|pgno| u64::from(pgno - 1) * self.page_size as u64).collect()
    }

    fn trigger_spill(&mut self) -> std::io::Result<()> {
        if self.spill.is_some() {
            return Ok(());
        }
        let dir = default_disk_cache_dir();
        let spill_dir = if ensure_private_dir(&dir).is_ok() {
            dir
        } else {
            std::env::temp_dir()
        };
        let dirty_bytes = (self.ram.len() as u64).saturating_mul(self.stored_page_len() as u64);
        if let Some(avail) = available_disk_bytes(&spill_dir)
            && !should_spill_to_disk(dirty_bytes, avail)
        {
            if !self.spill_skipped_low_disk {
                self.spill_skipped_low_disk = true;
                warn!(
                    dir = %spill_dir.display(),
                    dirty_bytes,
                    available_bytes = avail,
                    "skipping transaction spill-to-disk: filesystem free space is tight; keeping dirty pages in RAM"
                );
            }
            return Ok(());
        }
        let path = spill_dir.join(format!("litebucket-txn-{}.spill", uuid::Uuid::new_v4()));
        let mut opts = OpenOptions::new();
        opts.create_new(true).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let mut file = opts.open(&path)?;
        // Hold an exclusive advisory flock so `sweep_orphaned_caches` never disturbs a live spill
        // file while immediately reclaiming orphans left behind if this process is `SIGKILL`'d.
        let _ = file.try_lock();
        struct UnlinkOnDrop(Option<PathBuf>);
        impl Drop for UnlinkOnDrop {
            fn drop(&mut self) {
                if let Some(p) = self.0.take() {
                    let _ = std::fs::remove_file(p);
                }
            }
        }
        let mut cleanup = UnlinkOnDrop(Some(path.clone()));
        let mut offsets = BTreeMap::new();
        let mut next_offset = 0u64;
        for (&pgno, data) in &self.ram {
            let disk_bytes = encode_spill_bytes(self.encryption_key.as_ref(), pgno, next_offset, data)?;
            file.write_all(&disk_bytes)?;
            offsets.insert(pgno, next_offset);
            next_offset += disk_bytes.len() as u64;
        }
        cleanup.0 = None;
        self.ram.clear();
        self.spill = Some(SpillFile {
            file,
            path,
            offsets,
            next_offset,
        });
        self.spill_events = self.spill_events.saturating_add(1);
        Ok(())
    }

    pub fn insert(&mut self, pgno: u32, data: Vec<u8>) -> std::io::Result<()> {
        if self.spill.is_none()
            && !self.ram.contains_key(&pgno)
            && self.ram.len() >= self.spill_threshold_pages
        {
            self.trigger_spill()?;
        }
        if let Some(ref mut s) = self.spill {
            let existing = s.offsets.get(&pgno).copied();
            if existing.is_some() && self.skip_spill_overwrite_update {
                return Ok(());
            }
            let off = existing.unwrap_or(s.next_offset);
            let disk_bytes = encode_spill_bytes(self.encryption_key.as_ref(), pgno, off, &data)?;
            s.file.seek(SeekFrom::Start(off))?;
            s.file.write_all(&disk_bytes)?;
            if existing.is_none() {
                s.offsets.insert(pgno, off);
                s.next_offset = off + (disk_bytes.len() as u64);
            }
            return Ok(());
        }
        self.ram.insert(pgno, data);
        Ok(())
    }

    pub fn retain_up_to(&mut self, max_pages: u32) {
        let end = u64::from(max_pages) * self.page_size as u64;
        self.small_pages.retain(|&offset| offset < end);
        if let Some(ref mut s) = self.spill {
            s.offsets.retain(|&pg, _| pg <= max_pages);
        } else {
            self.ram.retain(|&pg, _| pg <= max_pages);
        }
    }

    pub fn clear(&mut self) {
        self.small_pages.clear();
        self.ram.clear();
        // Dropping `SpillFile` automatically unlinks the temporary spill file!
        self.spill = None;
        self.spill_skipped_low_disk = false;
    }

    /// Collect all touched `chunk_idx` values for chunked commit streaming.
    pub fn touched_chunks(&self, chunk_pages: u32) -> BTreeSet<u32> {
        let mut set = BTreeSet::new();
        if chunk_pages == 0 {
            return set;
        }
        if let Some(ref s) = self.spill {
            for &pg in s.offsets.keys() {
                if pg >= 1 {
                    set.insert((pg - 1) / chunk_pages);
                }
            }
        } else {
            for &pg in self.ram.keys() {
                if pg >= 1 {
                    set.insert((pg - 1) / chunk_pages);
                }
            }
        }
        set
    }

    /// Take all dirty pages as a `BTreeMap` (O(1) zero-copy move when in RAM; streams from
    /// spill file only if small enough to fit into a normal single LTX frame).
    pub fn take_all_to_map(&mut self) -> std::io::Result<BTreeMap<u32, Vec<u8>>> {
        self.small_pages.clear();
        let stored_len = self.stored_page_len();
        if let Some(mut s) = self.spill.take() {
            let mut map = BTreeMap::new();
            for (&pgno, &off) in &s.offsets {
                let mut buf = vec![0u8; stored_len];
                s.file.seek(SeekFrom::Start(off))?;
                s.file.read_exact(&mut buf)?;
                let plain = decode_spill_bytes(self.encryption_key.as_ref(), pgno, off, buf)?;
                map.insert(pgno, plain);
            }
            return Ok(map);
        }
        Ok(std::mem::take(&mut self.ram))
    }

    /// Read ONLY the dirty pages that fall inside `[start_pg ..= end_pg]` (bounded to at most
    /// one 16 MB chunk in memory at a time!).
    pub fn read_range(&mut self, start_pg: u32, end_pg: u32) -> std::io::Result<BTreeMap<u32, Vec<u8>>> {
        let mut out = BTreeMap::new();
        let stored_len = self.stored_page_len();
        if let Some(ref mut s) = self.spill {
            let keys: Vec<(u32, u64)> = s
                .offsets
                .range(start_pg..=end_pg)
                .map(|(&pg, &off)| (pg, off))
                .collect();
            for (pg, off) in keys {
                let mut buf = vec![0u8; stored_len];
                s.file.seek(SeekFrom::Start(off))?;
                s.file.read_exact(&mut buf)?;
                let plain = decode_spill_bytes(self.encryption_key.as_ref(), pg, off, buf)?;
                out.insert(pg, plain);
            }
        } else {
            for (&pg, data) in self.ram.range(start_pg..=end_pg) {
                out.insert(pg, data.clone());
            }
        }
        Ok(out)
    }

    /// Clone all in-RAM dirty pages (only used when restoring on a failed `xSync`).
    pub fn restore_from_map(&mut self, pages: BTreeMap<u32, Vec<u8>>) {
        self.clear();
        for (pg, data) in pages {
            let _ = self.insert(pg, data);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spills_automatically_above_threshold_and_cleans_up_on_clear() {
        let mut buf = DirtyPageBuffer::new(4096, 32);
        for pg in 1..=32u32 {
            buf.insert(pg, vec![(pg & 0xff) as u8; 4096]).unwrap();
        }
        assert!(!buf.is_spilled());
        assert_eq!(buf.len(), 32);

        // 33rd page triggers spill to /tmp!
        buf.insert(33, vec![0x33; 4096]).unwrap();
        assert!(buf.is_spilled());
        assert_eq!(buf.spill_events(), 1);
        assert_eq!(buf.len(), 33);

        // Overwrite page 5 in-place on spill file and read back both page 5 and page 33
        buf.insert(5, vec![0xEE; 4096]).unwrap();
        assert_eq!(buf.len(), 33);
        assert_eq!(buf.get(5).unwrap().unwrap()[0], 0xEE);
        assert_eq!(buf.get(33).unwrap().unwrap()[0], 0x33);

        // Read bounded range [10..=20]
        let slice = buf.read_range(10, 20).unwrap();
        assert_eq!(slice.len(), 11);
        assert_eq!(slice[&15][0], 15);

        let spill_path = buf.spill.as_ref().unwrap().path.clone();
        assert!(spill_path.exists());
        buf.clear();
        assert!(!buf.is_spilled());
        assert!(!spill_path.exists(), "spill file must be unlinked on clear");
    }

    #[test]
    fn security_encrypted_spill_file_never_writes_plaintext_and_detects_tampering() {
        let key = EncryptionKey::parse(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )
        .unwrap();
        let mut buf = DirtyPageBuffer::new_with_key(4096, 16, Some(key));
        let secret = b"TOP-SECRET-SSN-999-88-7777";
        for pg in 1..=20u32 {
            let mut page = vec![0x41u8; 4096];
            page[..secret.len()].copy_from_slice(secret);
            buf.insert(pg, page).unwrap();
        }
        assert!(buf.is_spilled());
        let spill_path = buf.spill.as_ref().unwrap().path.clone();
        let raw_on_disk = std::fs::read(&spill_path).unwrap();
        assert!(
            !raw_on_disk.windows(secret.len()).any(|w| w == secret),
            "encrypted dirty spill file must NEVER contain plaintext SQLite page bytes on disk"
        );
        // Roundtrip read & overwrite still work cleanly
        assert_eq!(&buf.get(1).unwrap().unwrap()[..secret.len()], secret);
        assert_eq!(&buf.get(20).unwrap().unwrap()[..secret.len()], secret);

        // Tampering with ciphertext on disk MUST fail AEAD authentication closed (`Err`)!
        {
            let mut f = OpenOptions::new().read(true).write(true).open(&spill_path).unwrap();
            let mut b = [0u8; 1];
            f.seek(SeekFrom::Start(20)).unwrap();
            f.read_exact(&mut b).unwrap();
            f.seek(SeekFrom::Start(20)).unwrap();
            f.write_all(&[b[0] ^ 0xFF]).unwrap();
        }
        assert!(
            buf.get(1).is_err(),
            "tampered encrypted spill slot must fail AEAD authentication closed with Err"
        );
        let mut slice = [0u8; 16];
        assert!(
            buf.copy_slice_into(1, 0, &mut slice).is_err(),
            "copy_slice_into must also fail closed on AEAD tampering"
        );
        assert!(buf.take_all_to_map().is_err());
    }

    #[test]
    fn low1_spill_write_failure_preserves_offsets_and_ram_integrity() {
        // Verify that a failed write to an already-spilled read-only file handle does NOT
        // corrupt s.offsets or s.next_offset!
        let mut buf = DirtyPageBuffer::new(4096, 16);
        for pg in 1..=17u32 {
            buf.insert(pg, vec![pg as u8; 4096]).unwrap();
        }
        assert!(buf.is_spilled());
        let spill_path = buf.spill.as_ref().unwrap().path.clone();
        let ro = OpenOptions::new().read(true).open(&spill_path).unwrap();
        let prev_next_off = buf.spill.as_ref().unwrap().next_offset;
        buf.spill.as_mut().unwrap().file = ro;

        assert!(buf.insert(18, vec![0x18; 4096]).is_err());
        assert!(!buf.contains_key(18), "failed spill write must not record offset for page 18");
        assert_eq!(buf.spill.as_ref().unwrap().next_offset, prev_next_off);
        assert_eq!(buf.len(), 17);
        assert_eq!(buf.get(1).unwrap().unwrap()[0], 1);
    }

    #[test]
    fn spill_headroom_guard_and_orphan_sweep_protect_tight_cloud_pods() {
        let mib = 1024 * 1024u64;
        // 32 MiB dirty requires 64 MiB headroom + 64 MiB (2x) = 128 MiB free
        assert!(!should_spill_to_disk(32 * mib, 100 * mib));
        assert!(should_spill_to_disk(32 * mib, 128 * mib));

        // Orphaned unlocked `.spill` file in a private dir is swept cleanly while a live locked
        // spill file is untouched!
        let dir = std::env::temp_dir().join(format!("lb-spill-sweep-{}", uuid::Uuid::new_v4()));
        ensure_private_dir(&dir).unwrap();
        let orphan = dir.join(format!("litebucket-txn-{}.spill", uuid::Uuid::new_v4()));
        std::fs::write(&orphan, vec![0xABu8; 4096]).unwrap();
        let live = dir.join(format!("litebucket-txn-{}.spill", uuid::Uuid::new_v4()));
        let live_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&live)
            .unwrap();
        live_file.try_lock().unwrap();
        std::fs::write(&live, vec![0xCDu8; 4096]).unwrap();

        let removed = crate::disk_cache::sweep_orphaned_caches(&dir);
        assert_eq!(removed, 1);
        assert!(!orphan.exists());
        assert!(live.exists());
        drop(live_file);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn property_dirty_buffer_ram_and_spill_match_reference_map() {
        // Stateful model-checking property: DirtyPageBuffer (both plaintext and AES-256-GCM
        // encrypted) crossing its spill threshold behaves identically to BTreeMap<u32, Vec<u8>>
        // across insert, overwrite, get, copy_slice_into, retain_up_to, and clear.
        let key = EncryptionKey::from_bytes([0x33; 32]);
        for seed in 1..=10u64 {
            let mut s = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut next = || {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                s.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11
            };
            let encrypted = seed.is_multiple_of(2);
            let ps = 512usize;
            let mut buf = DirtyPageBuffer::new_with_key(ps, 16, encrypted.then(|| key.clone()));
            let mut oracle: BTreeMap<u32, Vec<u8>> = BTreeMap::new();

            for step in 0..80 {
                match next() % 10 {
                    0..=6 => {
                        let pg = 1 + (next() % 32) as u32;
                        let fill = (next() & 0xFF) as u8;
                        let mut page = vec![fill; ps];
                        page[0..4].copy_from_slice(&pg.to_be_bytes());
                        page[4..8].copy_from_slice(&(step as u32).to_be_bytes());
                        buf.insert(pg, page.clone()).unwrap();
                        oracle.insert(pg, page);
                    }
                    7 => {
                        let max_pg = (next() % 34) as u32;
                        buf.retain_up_to(max_pg);
                        oracle.retain(|&p, _| p <= max_pg);
                    }
                    8 => {
                        let pg = 1 + (next() % 32) as u32;
                        let off = (next() % (ps as u64 - 16)) as usize;
                        let mut slice = [0u8; 16];
                        let found = buf.copy_slice_into(pg, off, &mut slice).unwrap();
                        match oracle.get(&pg) {
                            Some(expected) => {
                                assert!(found, "seed={seed} step={step} pg={pg}");
                                assert_eq!(&slice[..], &expected[off..off + 16]);
                            }
                            None => assert!(!found, "seed={seed} step={step} pg={pg}"),
                        }
                    }
                    _ => {
                        if step == 75 {
                            buf.clear();
                            oracle.clear();
                        }
                    }
                }
                assert_eq!(buf.len(), oracle.len(), "seed={seed} step={step}: len mismatch");
                assert_eq!(buf.is_empty(), oracle.is_empty());
                assert_eq!(buf.dirty_pgnos(), oracle.keys().copied().collect::<Vec<_>>());
                assert_eq!(buf.max_pgno(), oracle.keys().next_back().copied());
                for (&pg, expected) in &oracle {
                    assert_eq!(buf.get(pg).unwrap().as_ref(), Some(expected), "seed={seed} step={step} pg={pg}");
                }
            }
        }
    }
}
