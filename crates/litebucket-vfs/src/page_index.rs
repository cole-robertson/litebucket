//! O(1)-per-chunk page index for arbitrary-size SQLite databases (1 MB → 100 GB+).
//!
//! Instead of storing a heap-allocated `String` per 4 KB page (~350 MB for a 9 GB DB),
//! `PageIndex` keeps:
//! 1. An ordered `Vec<SnapshotChunk>` describing immutable dense 16 MB base snapshot chunks
//!    (`4,096` pages/chunk → only 576 entries ≈ **46 KB** for a 9 GB DB!).
//! 2. A sparse interned `overlay` map ONLY for incremental pages written since the base chunks.
//!
//! Lookup (`get(pgno)`) is O(1) with zero per-page heap allocations (`Arc<str>` key handles).

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::crypto::AES_GCM_OVERHEAD;

/// Default pages per immutable snapshot chunk: `4096 × 4096 B = 16 MB`.
pub const DEFAULT_SNAPSHOT_CHUNK_PAGES: u32 = 4_096;

/// Metadata for a single immutable dense snapshot chunk inside `manifest.json`.
/// Covers contiguous SQLite pages `[chunk_idx * chunk_pages + 1 ..= chunk_idx * chunk_pages + page_count]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotChunk {
    pub chunk_idx: u32,
    pub key: String,
    pub txid: u64,
    pub page_count: u32,
    pub data_offset: u64,
    #[serde(default)]
    pub encrypted: bool,
    /// Cumulative XOR of `page_checksum(pgno, plain_bytes)` across all pages in this chunk
    /// (enables O(1) whole-database `db_checksum` calculation across untouched CoW chunks!).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checksum: Option<u64>,
}

impl SnapshotChunk {
    /// True when both entries read their pages from the same bytes. Only names with a random
    /// suffix (`…-{txid:016x}-{12 hex}.ltx`, 8 hex after a promote) count: nothing writes those
    /// twice, while `ltx/{txid}.ltx` comes back with other bytes after `push --force` or a shred.
    fn same_bytes(&self, other: &Self) -> bool {
        self.key == other.key
            && self.txid == other.txid
            && self.data_offset == other.data_offset
            && self.encrypted == other.encrypted
            && self.checksum == other.checksum
            && self
                .key
                .strip_suffix(".ltx")
                .and_then(|k| k.rsplit_once('-'))
                .is_some_and(|(_, id)| {
                    matches!(id.len(), 8 | 12) && id.bytes().all(|b| b.is_ascii_hexdigit())
                })
    }
}

/// Resolved byte-range location of a single SQLite page in S3/R2.
#[derive(Debug, Clone)]
pub(crate) struct PageLocation {
    pub key: Arc<str>,
    pub start: u64,
    pub end: u64,
    pub encrypted: bool,
    pub min_txid: u64,
    pub txid: u64,
    pub is_snapshot: bool,
}

#[derive(Debug, Clone, Copy)]
struct CompactOverlayLoc {
    key_id: u32,
    start: u64,
    min_txid: u64,
    txid: u64,
    flags: u8, // bit 0 = encrypted, bit 1 = is_snapshot
}

const FLAG_ENC: u8 = 1 << 0;
const FLAG_SNAP: u8 = 1 << 1;

#[derive(Debug, Clone)]
pub(crate) struct PageIndex {
    page_size: usize,
    chunk_pages: u32,
    base_snapshot_txid: u64,
    chunks: Vec<SnapshotChunk>,
    chunk_keys: Vec<Arc<str>>,
    interned_keys: Vec<Arc<str>>,
    key_to_id: HashMap<Arc<str>, u32>,
    overlay: HashMap<u32, CompactOverlayLoc>,
}

impl PageIndex {
    pub fn new(page_size: usize) -> Self {
        Self {
            page_size,
            chunk_pages: 0,
            base_snapshot_txid: 0,
            chunks: Vec::new(),
            chunk_keys: Vec::new(),
            interned_keys: Vec::new(),
            key_to_id: HashMap::new(),
            overlay: HashMap::new(),
        }
    }

    pub fn set_page_size(&mut self, page_size: usize) {
        self.page_size = page_size;
    }

    pub fn base_snapshot_txid(&self) -> u64 {
        self.base_snapshot_txid
    }

    pub fn chunk_pages(&self) -> u32 {
        self.chunk_pages
    }

    pub fn chunks(&self) -> &[SnapshotChunk] {
        &self.chunks
    }

    pub(crate) fn overlay_pgnos(&self) -> BTreeSet<u32> {
        self.overlay.keys().copied().collect()
    }

    pub fn overlay_len(&self) -> usize {
        self.overlay.len()
    }

    /// Replace the O(1) dense base snapshot chunks (e.g. on cold boot, compaction, or chunk-commit).
    /// Any existing overlay entries for `txid <= max_base_txid` can be pruned via `prune_overlay_up_to_txid`.
    #[cfg(test)]
    pub fn set_base_chunks(&mut self, chunk_pages: u32, chunks: Vec<SnapshotChunk>) {
        let max_tx = chunks.iter().map(|c| c.txid).max().unwrap_or(0);
        self.set_base_chunks_at(chunk_pages, chunks, max_tx);
    }

    /// Replace the O(1) dense base snapshot chunks and record `snapshot_txid` monotonically.
    pub fn set_base_chunks_at(
        &mut self,
        chunk_pages: u32,
        chunks: Vec<SnapshotChunk>,
        snapshot_txid: u64,
    ) {
        self.chunk_pages = chunk_pages;
        self.base_snapshot_txid = snapshot_txid;
        self.chunk_keys = chunks.iter().map(|c| Arc::<str>::from(c.key.as_str())).collect();
        self.chunks = chunks;
    }

    fn intern_key(&mut self, key: &str) -> u32 {
        if let Some(&id) = self.key_to_id.get(key) {
            return id;
        }
        let arc: Arc<str> = Arc::from(key);
        let id = self.interned_keys.len() as u32;
        self.interned_keys.push(Arc::clone(&arc));
        self.key_to_id.insert(arc, id);
        id
    }

    #[allow(clippy::too_many_arguments)]
    pub fn insert_overlay(
        &mut self,
        pgno: u32,
        key: &str,
        start: u64,
        min_txid: u64,
        txid: u64,
        encrypted: bool,
        is_snapshot: bool,
    ) {
        let key_id = self.intern_key(key);
        let mut flags = 0u8;
        if encrypted {
            flags |= FLAG_ENC;
        }
        if is_snapshot {
            flags |= FLAG_SNAP;
        }
        self.overlay.insert(
            pgno,
            CompactOverlayLoc {
                key_id,
                start,
                min_txid,
                txid,
                flags,
            },
        );
    }

    /// Look up the S3 object & byte range of `pgno` in O(1) time.
    pub fn get(&self, pgno: u32) -> Option<PageLocation> {
        if pgno == 0 {
            return None;
        }
        if let Some(ov) = self.overlay.get(&pgno) {
            let encrypted = (ov.flags & FLAG_ENC) != 0;
            let is_snapshot = (ov.flags & FLAG_SNAP) != 0;
            let slot_len = if encrypted {
                self.page_size + AES_GCM_OVERHEAD
            } else {
                self.page_size
            } as u64;
            return Some(PageLocation {
                key: Arc::clone(&self.interned_keys[ov.key_id as usize]),
                start: ov.start,
                end: ov.start + slot_len - 1,
                encrypted,
                min_txid: ov.min_txid,
                txid: ov.txid,
                is_snapshot,
            });
        }
        if self.chunk_pages == 0 || self.chunks.is_empty() {
            return None;
        }
        let zero_based = pgno - 1;
        let cidx = (zero_based / self.chunk_pages) as usize;
        let slot = (zero_based % self.chunk_pages) as u64;
        let chunk = self.chunks.get(cidx)?;
        if slot >= chunk.page_count as u64 {
            return None;
        }
        let slot_len = if chunk.encrypted {
            self.page_size + AES_GCM_OVERHEAD
        } else {
            self.page_size
        } as u64;
        let start = chunk.data_offset + slot * slot_len;
        Some(PageLocation {
            key: Arc::clone(&self.chunk_keys[cidx]),
            start,
            end: start + slot_len - 1,
            encrypted: chunk.encrypted,
            min_txid: 1,
            txid: chunk.txid,
            is_snapshot: true,
        })
    }

    /// A test for pages whose bytes are the same under `old` and `self`, or `None` when no page
    /// qualifies. A page qualifies only if both indexes read it from the same write-once snapshot
    /// chunk; pages in any `ltx/` frame, before or after, never do.
    pub fn unmoved_since<'a>(&'a self, old: &'a Self) -> Option<impl Fn(u32) -> bool + 'a> {
        if self.chunk_pages == 0
            || self.chunk_pages != old.chunk_pages
            || self.page_size != old.page_size
        {
            return None;
        }
        // Leading slots of each chunk that are valid in both. A shrink can cut `page_count` while
        // the object stays, and the pages past it must go.
        let slots: Vec<u32> = self
            .chunks
            .iter()
            .zip(&old.chunks)
            .map(|(new, old)| if new.same_bytes(old) { new.page_count.min(old.page_count) } else { 0 })
            .collect();
        slots.iter().any(|&n| n > 0).then_some(move |pgno: u32| {
            pgno.checked_sub(1).is_some_and(|slot| {
                slots
                    .get((slot / self.chunk_pages) as usize)
                    .is_some_and(|&n| slot % self.chunk_pages < n)
            }) && !self.overlay.contains_key(&pgno)
                && !old.overlay.contains_key(&pgno)
        })
    }

    /// Truncate all pages `> max_pages` (used on `VACUUM` / `xTruncate` shrink).
    pub fn retain_up_to(&mut self, max_pages: u32) {
        self.overlay.retain(|&pg, _| pg <= max_pages);
        if self.chunk_pages == 0 || self.chunks.is_empty() {
            return;
        }
        if max_pages == 0 {
            self.chunks.clear();
            self.chunk_keys.clear();
            return;
        }
        let needed_chunks = max_pages.div_ceil(self.chunk_pages) as usize;
        if self.chunks.len() > needed_chunks {
            self.chunks.truncate(needed_chunks);
            self.chunk_keys.truncate(needed_chunks);
        }
        if let Some(last) = self.chunks.last_mut() {
            let chunk_start_pg = last.chunk_idx * self.chunk_pages + 1;
            let max_in_last = max_pages.saturating_sub(chunk_start_pg - 1);
            if last.page_count > max_in_last {
                last.page_count = max_in_last;
            }
        }
    }

    /// Drop overlay entries already folded into compacted chunks (`txid <= max_txid`) and compact
    /// `interned_keys` when bloated so steady writes with `async_compact = true` never leak RAM.
    pub fn prune_overlay_up_to_txid(&mut self, max_txid: u64) {
        self.overlay.retain(|_, loc| loc.txid > max_txid);
        if self.overlay.is_empty() {
            self.interned_keys.clear();
            self.key_to_id.clear();
        } else if self.interned_keys.len() > self.overlay.len().max(64).saturating_mul(2) {
            let mut new_keys: Vec<Arc<str>> = Vec::with_capacity(self.overlay.len().min(256));
            let mut new_map: HashMap<Arc<str>, u32> = HashMap::with_capacity(new_keys.capacity());
            for loc in self.overlay.values_mut() {
                if let Some(old_key) = self.interned_keys.get(loc.key_id as usize) {
                    let new_id = if let Some(&id) = new_map.get(old_key.as_ref()) {
                        id
                    } else {
                        let id = new_keys.len() as u32;
                        let cloned = Arc::clone(old_key);
                        new_keys.push(Arc::clone(&cloned));
                        new_map.insert(cloned, id);
                        id
                    };
                    loc.key_id = new_id;
                }
            }
            self.interned_keys = new_keys;
            self.key_to_id = new_map;
        }
    }

    /// Compute the exact minimal set of `chunk_idx` values that need rewriting during incremental
    /// compaction to bring the base snapshot chunks cleanly up to `commit_pages`.
    pub fn dirty_chunk_indices(&self, commit_pages: u32, target_chunk_pages: u32) -> BTreeSet<u32> {
        let mut dirty = BTreeSet::new();
        if commit_pages == 0 || target_chunk_pages == 0 {
            return dirty;
        }
        let total_chunks = commit_pages.div_ceil(target_chunk_pages);
        if self.chunk_pages != target_chunk_pages || self.chunks.is_empty() {
            for c in 0..total_chunks {
                dirty.insert(c);
            }
            return dirty;
        }
        // 1. Any chunk with at least one modified page in the delta overlay
        for &pgno in self.overlay.keys() {
            if pgno >= 1 && pgno <= commit_pages {
                dirty.insert((pgno - 1) / target_chunk_pages);
            }
        }
        // 2. Any newly grown chunks beyond the previous chunk count, or any chunk whose
        //    expected page_count changed (e.g. last chunk grew or shrunk via VACUUM).
        for c in 0..total_chunks {
            let start_pg = c * target_chunk_pages + 1;
            let expected_pages = (commit_pages - start_pg + 1).min(target_chunk_pages);
            match self.chunks.get(c as usize) {
                Some(existing) if existing.page_count == expected_pages => {}
                _ => {
                    dirty.insert(c);
                }
            }
        }
        dirty
    }

    /// Estimate exact in-memory footprint of this `PageIndex` in bytes (for telemetry & profiling).
    pub fn estimated_ram_bytes(&self) -> usize {
        let chunks_bytes = self.chunks.capacity() * std::mem::size_of::<SnapshotChunk>()
            + self.chunks.iter().map(|c| c.key.capacity()).sum::<usize>()
            + self.chunk_keys.capacity() * std::mem::size_of::<Arc<str>>();
        let interned_bytes = self.interned_keys.capacity() * std::mem::size_of::<Arc<str>>()
            + self.interned_keys.iter().map(|k| k.len() + 16).sum::<usize>();
        let overlay_bytes =
            self.overlay.capacity() * (std::mem::size_of::<u32>() + std::mem::size_of::<CompactOverlayLoc>() + 8);
        std::mem::size_of::<Self>() + chunks_bytes + interned_bytes + overlay_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Three chunks of ten pages, the last one half full.
    fn three_chunks() -> PageIndex {
        let chunk = |i: u32, pages| SnapshotChunk {
            chunk_idx: i,
            key: format!("db/snapshots/c{i:08x}-0000000000000005-0123456789a{i}.ltx"),
            txid: 5,
            page_count: pages,
            data_offset: 104,
            encrypted: false,
            checksum: Some(i as u64),
        };
        let mut idx = PageIndex::new(4096);
        idx.set_base_chunks(10, vec![chunk(0, 10), chunk(1, 10), chunk(2, 5)]);
        idx
    }

    fn unmoved(old: &PageIndex, new: &PageIndex) -> Vec<u32> {
        match new.unmoved_since(old) {
            Some(same) => (0..=40).filter(|&pg| same(pg)).collect(),
            None => Vec::new(),
        }
    }

    #[test]
    fn only_pages_read_from_the_same_write_once_bytes_are_unmoved() {
        let old = three_chunks();
        let all: Vec<u32> = (1..=25).collect();
        assert_eq!(unmoved(&old, &old.clone()), all);

        // In a frame before or after: moved, whichever side it is on.
        let mut framed = old.clone();
        framed.insert_overlay(7, "db/ltx/0000000000000006.ltx", 68, 6, 6, false, false);
        let without_7: Vec<u32> = all.iter().copied().filter(|&pg| pg != 7).collect();
        assert_eq!(unmoved(&old, &framed), without_7);
        assert_eq!(unmoved(&framed, &old), without_7);
        assert_eq!(unmoved(&framed, &framed.clone()), without_7);

        // The object stays, but fewer of its pages belong to the database.
        let mut shrunk = old.clone();
        shrunk.retain_up_to(13);
        let first_13: Vec<u32> = (1..=13).collect();
        assert_eq!(unmoved(&old, &shrunk), first_13);
        assert_eq!(unmoved(&shrunk, &old), first_13);

        // Any difference in what chunk 1 is read from moves all of it.
        let outside: Vec<u32> = all.iter().copied().filter(|pg| !(11..=20).contains(pg)).collect();
        let edits: [fn(&mut SnapshotChunk); 5] = [
            |c| c.key = c.key.replace("0123456789a1", "0123456789ff"),
            |c| c.txid = 6,
            |c| c.data_offset += 4,
            |c| c.encrypted = true,
            |c| c.checksum = Some(99),
        ];
        for edit in edits {
            let mut new = old.clone();
            edit(&mut new.chunks[1]);
            assert_eq!(unmoved(&old, &new), outside);
        }

        // A name without a random suffix may be written again, so equal names prove nothing.
        let mut plain = old.clone();
        plain.chunks[1].key = "db/snapshots/c00000001-0000000000000005.ltx".into();
        assert_eq!(unmoved(&plain, &plain.clone()), outside);

        // Another layout: nothing qualifies.
        let mut other = old.clone();
        other.set_page_size(8192);
        assert!(unmoved(&old, &other).is_empty());
        let mut other = old.clone();
        other.chunk_pages = 20;
        assert!(unmoved(&old, &other).is_empty());
        assert!(unmoved(&PageIndex::new(4096), &old).is_empty());
    }

    #[test]
    fn nine_gigabyte_page_index_uses_under_200kb_ram_and_o1_lookup() {
        // 9 GB = 9 * 1024^3 bytes = 2,359,296 pages of 4 KB → 576 chunks of 4,096 pages (16 MB each)
        let commit_pages: u32 = 2_359_296;
        let chunk_pages = DEFAULT_SNAPSHOT_CHUNK_PAGES;
        let total_chunks = commit_pages.div_ceil(chunk_pages);
        assert_eq!(total_chunks, 576);

        let chunks: Vec<SnapshotChunk> = (0..total_chunks)
            .map(|c| SnapshotChunk {
                chunk_idx: c,
                key: format!("prod/big/snapshots/c{c:08x}-0000000000000001.ltx"),
                txid: 1,
                page_count: chunk_pages,
                data_offset: 64 + (chunk_pages as u64) * 4,
                encrypted: false,
                checksum: None,
            })
            .collect();

        let mut idx = PageIndex::new(4096);
        idx.set_base_chunks(chunk_pages, chunks);

        // Modify 100 random pages across 2 chunks in overlay
        for i in 0..50u32 {
            idx.insert_overlay(100 + i, "prod/big/ltx/0000000000000002.ltx", 1024 + (i as u64) * 4096, 2, 2, false, false);
            idx.insert_overlay(2_000_000 + i, "prod/big/ltx/0000000000000002.ltx", 300_000 + (i as u64) * 4096, 2, 2, false, false);
        }

        let ram = idx.estimated_ram_bytes();
        assert!(
            ram < 200 * 1024,
            "9 GB DB PageIndex RAM should be < 200 KB, got {ram} bytes"
        );

        // Verify O(1) lookup on base chunk page, last page of 9 GB DB, and overlay page
        let p1 = idx.get(1).unwrap();
        assert!(p1.key.contains("c00000000-"));
        assert_eq!(p1.start, 64 + 4096 * 4);
        assert_eq!(p1.end, p1.start + 4095);

        let plast = idx.get(commit_pages).unwrap();
        assert!(plast.key.contains("c0000023f-")); // chunk 575 = 0x23f
        assert_eq!(plast.start, 64 + 4096 * 4 + 4095 * 4096);

        let pov = idx.get(2_000_010).unwrap();
        assert!(pov.key.contains("/ltx/0000000000000002.ltx"));
        assert_eq!(pov.txid, 2);

        // Incremental compaction must mark ONLY the 2 touched chunks out of 576!
        let dirty = idx.dirty_chunk_indices(commit_pages, chunk_pages);
        assert_eq!(dirty.len(), 2);
        assert!(dirty.contains(&0));
        assert!(dirty.contains(&((2_000_000 - 1) / chunk_pages)));
    }
}
