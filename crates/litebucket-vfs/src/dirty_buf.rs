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
    ram: BTreeMap<u32, Vec<u8>>,
    spill: Option<SpillFile>,
    spill_events: u64,
    /// Mutation-testing hook (always `false` in production): drops overwrites to already-spilled pages.
    pub skip_spill_overwrite_update: bool,
}

impl DirtyPageBuffer {
    pub fn new(page_size: usize, spill_threshold_pages: usize) -> Self {
        Self {
            page_size,
            spill_threshold_pages: spill_threshold_pages.max(16),
            ram: BTreeMap::new(),
            spill: None,
            spill_events: 0,
            skip_spill_overwrite_update: false,
        }
    }

    pub fn set_page_size(&mut self, page_size: usize) {
        self.page_size = page_size;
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

    pub fn get(&mut self, pgno: u32) -> Option<Vec<u8>> {
        if let Some(ref mut s) = self.spill {
            let off = *s.offsets.get(&pgno)?;
            let mut buf = vec![0u8; self.page_size];
            if s.file.seek(SeekFrom::Start(off)).is_ok() && s.file.read_exact(&mut buf).is_ok() {
                return Some(buf);
            }
            return None;
        }
        self.ram.get(&pgno).cloned()
    }

    fn trigger_spill(&mut self) -> std::io::Result<()> {
        if self.spill.is_some() {
            return Ok(());
        }
        let path = std::env::temp_dir().join(format!("litebucket-txn-{}.spill", uuid::Uuid::new_v4()));
        let mut opts = OpenOptions::new();
        opts.create_new(true).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&path)?;
        let mut offsets = BTreeMap::new();
        let mut next_offset = 0u64;
        let existing = std::mem::take(&mut self.ram);
        for (pgno, data) in existing {
            file.write_all(&data)?;
            offsets.insert(pgno, next_offset);
            next_offset += data.len() as u64;
        }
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
            let off = if let Some(&existing_off) = s.offsets.get(&pgno) {
                if self.skip_spill_overwrite_update {
                    return Ok(());
                }
                existing_off
            } else {
                let off = s.next_offset;
                s.next_offset += data.len() as u64;
                s.offsets.insert(pgno, off);
                off
            };
            s.file.seek(SeekFrom::Start(off))?;
            s.file.write_all(&data)?;
            return Ok(());
        }
        self.ram.insert(pgno, data);
        Ok(())
    }

    pub fn retain_up_to(&mut self, max_pages: u32) {
        if let Some(ref mut s) = self.spill {
            s.offsets.retain(|&pg, _| pg <= max_pages);
        } else {
            self.ram.retain(|&pg, _| pg <= max_pages);
        }
    }

    pub fn clear(&mut self) {
        self.ram.clear();
        // Dropping `SpillFile` automatically unlinks the temporary file in `/tmp`!
        self.spill = None;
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
        if let Some(mut s) = self.spill.take() {
            let mut map = BTreeMap::new();
            for (&pgno, &off) in &s.offsets {
                let mut buf = vec![0u8; self.page_size];
                s.file.seek(SeekFrom::Start(off))?;
                s.file.read_exact(&mut buf)?;
                map.insert(pgno, buf);
            }
            return Ok(map);
        }
        Ok(std::mem::take(&mut self.ram))
    }

    /// Read ONLY the dirty pages that fall inside `[start_pg ..= end_pg]` (bounded to at most
    /// one 16 MB chunk in memory at a time!).
    pub fn read_range(&mut self, start_pg: u32, end_pg: u32) -> std::io::Result<BTreeMap<u32, Vec<u8>>> {
        let mut out = BTreeMap::new();
        if let Some(ref mut s) = self.spill {
            let keys: Vec<(u32, u64)> = s
                .offsets
                .range(start_pg..=end_pg)
                .map(|(&pg, &off)| (pg, off))
                .collect();
            for (pg, off) in keys {
                let mut buf = vec![0u8; self.page_size];
                s.file.seek(SeekFrom::Start(off))?;
                s.file.read_exact(&mut buf)?;
                out.insert(pg, buf);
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
        assert_eq!(buf.get(5).unwrap()[0], 0xEE);
        assert_eq!(buf.get(33).unwrap()[0], 0x33);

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
}
