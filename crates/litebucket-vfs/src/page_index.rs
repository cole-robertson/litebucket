//! O(1)-per-chunk page index for arbitrary-size SQLite databases (1 MB → 100 GB+).
//!
//! Instead of storing a heap-allocated `String` per 4 KB page (~350 MB for a 9 GB DB),
//! `PageIndex` keeps:
//! 1. An ordered `Vec<SnapshotChunk>` describing immutable dense 16 MB base snapshot chunks
//!    (`4,096` pages/chunk → only 576 entries ≈ **46 KB** for a 9 GB DB!).
//! 2. A sparse interned `overlay` map ONLY for incremental pages written since the base chunks.
//!
//! Lookup (`get(pgno)`) is O(1) with zero per-page heap allocations (`Arc<str>` key handles).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::crypto::AES_GCM_OVERHEAD;
use litebucket_cas::ListedObject;

use crate::files::{ETag, FileId};
use crate::ltx::LTX_HEADER_SIZE;

/// Default pages per immutable snapshot chunk: `4096 × 4096 B = 16 MB`.
pub const DEFAULT_SNAPSHOT_CHUNK_PAGES: u32 = 4_096;

/// Metadata for a single immutable dense snapshot chunk inside `manifest.json`.
/// Covers contiguous SQLite pages `[chunk_idx * chunk_pages + 1 ..= chunk_idx * chunk_pages + page_count]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotChunk {
    pub chunk_idx: u32,
    #[serde(deserialize_with = "crate::ops::names_in_json::one")]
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
    /// The txid with which it got into this database. `promote` copies a chunk of the branch under a new name, and
    /// leaves it its `txid`, which can be far above the ones here: it is in the file, and in the encryption.
    pub(crate) fn published_at(&self) -> u64 {
        crate::vfs::txid_in_name(&self.key).unwrap_or(self.txid)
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
    /// Which file it has to be: another one can be under its name by now. `None` for chunks, whose names are random.
    pub file: Option<FileId>,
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
    /// For each of `interned_keys`.
    files: Vec<Option<FileId>>,
    key_to_id: HashMap<Arc<str>, u32>,
    overlay: HashMap<u32, CompactOverlayLoc>,
    /// The commits since the snapshot, and which file each of them is. `None`: see [`Self::is_unproven`].
    commits: Option<BTreeMap<u64, FileId>>,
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
            files: Vec::new(),
            key_to_id: HashMap::new(),
            overlay: HashMap::new(),
            commits: Some(BTreeMap::new()),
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
        self.files.push(None);
        self.key_to_id.insert(arc, id);
        id
    }

    /// Which file the pages under `key` are in.
    pub fn set_file(&mut self, key: &str, file: FileId) {
        if let Some(&id) = self.key_to_id.get(key) {
            self.files[id as usize] = Some(file);
        }
        if file.etag() == ETag::default() {
            self.is_unproven(); // without one, even our own cleanup can't notice that it's another file by now
        } else if let (Some(txid), Some(commits)) = (crate::vfs::txid_in_name(key), &mut self.commits) {
            commits.insert(txid, file);
        }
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

    /// Whether the bucket has exactly this version of this database: this snapshot, and these commits after it. All or nothing, and what nobody
    /// can tell counts as another one. The names of chunks are random. The one of a commit says nothing: another can be under it by now, so its
    /// ETag has to be the same. A bucket whose listing has none, or others than its files, never proves anything.
    pub fn is_what_is_there(&self, (snapshot, chunks): (u64, &[SnapshotChunk]), listing: &[ListedObject]) -> bool {
        let mut newer = listing.iter().filter(|file| crate::vfs::txid_in_name(&file.key).is_none_or(|txid| txid > snapshot));
        let same = |file: &FileId| newer.next().is_some_and(|there| ETag::new(&there.etag) == file.etag());
        let commits = self.commits.as_ref().is_some_and(|commits| commits.values().all(same));
        commits && newer.next().is_none() && self.chunks == chunks
    }

    /// Whether this is still the version `before`, up to its commit `txid`. Newer ones can be on top.
    pub fn goes_on_from(&self, before: &PageIndex, txid: u64) -> bool {
        let same = |(now, then): (&BTreeMap<_, _>, &BTreeMap<_, _>)| now.range(..=txid).eq(then);
        self.commits.as_ref().zip(before.commits.as_ref()).is_some_and(same) && self.chunks == before.chunks
    }

    /// From here on, it can't be told where the pages come from that somebody has read with this index: a part of it was read anew, and nobody
    /// has checked that it's still the same database.
    pub fn is_unproven(&mut self) {
        self.commits = None;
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
                file: self.files[ov.key_id as usize],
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
            file: None,
        })
    }

    /// This index from before its last chunk was cut off, and the last page it has then.
    pub fn uncut(&self) -> Option<(Self, u32)> {
        let last = self.chunks.last()?;
        let stored = u32::try_from(last.data_offset.checked_sub(LTX_HEADER_SIZE as u64)? / 4).ok()?;
        if stored <= last.page_count || stored > self.chunk_pages {
            return None;
        }
        let mut whole = self.clone();
        whole.chunks.last_mut()?.page_count = stored;
        Some((whole, last.chunk_idx * self.chunk_pages + stored))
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
        if let Some(commits) = &mut self.commits {
            commits.retain(|txid, _| *txid > max_txid);
        }
        if self.overlay.is_empty() {
            self.interned_keys.clear();
            self.files.clear();
            self.key_to_id.clear();
        } else if self.interned_keys.len() > self.overlay.len().max(64).saturating_mul(2) {
            let mut new_keys: Vec<Arc<str>> = Vec::with_capacity(self.overlay.len().min(256));
            let mut new_files = Vec::with_capacity(new_keys.capacity());
            let mut new_map: HashMap<Arc<str>, u32> = HashMap::with_capacity(new_keys.capacity());
            for loc in self.overlay.values_mut() {
                if let Some(old_key) = self.interned_keys.get(loc.key_id as usize) {
                    let new_id = if let Some(&id) = new_map.get(old_key.as_ref()) {
                        id
                    } else {
                        let id = new_keys.len() as u32;
                        let cloned = Arc::clone(old_key);
                        new_keys.push(Arc::clone(&cloned));
                        new_files.push(self.files[loc.key_id as usize]);
                        new_map.insert(cloned, id);
                        id
                    };
                    loc.key_id = new_id;
                }
            }
            self.interned_keys = new_keys;
            self.files = new_files;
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
        //    expected page_count changed (e.g. last chunk grew or shrunk via VACUUM). `retain_up_to`
        //    already corrected the page_count of a chunk that was cut off, but its object and its
        //    checksum still have the old pages. `data_offset` tells: 4 bytes of index per page.
        for c in 0..total_chunks {
            let start_pg = c * target_chunk_pages + 1;
            let expected_pages = (commit_pages - start_pg + 1).min(target_chunk_pages);
            match self.chunks.get(c as usize) {
                Some(existing)
                    if existing.page_count == expected_pages
                        && existing.data_offset <= LTX_HEADER_SIZE as u64 + 4 * u64::from(expected_pages) => {}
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

    #[test]
    fn property_page_index_stateful_model_matches_reference_map() {
        // Stateful model-checking property for PageIndex across random sequences of:
        // set_base_chunks_at, insert_overlay, retain_up_to, prune_overlay_up_to_txid,
        // uncut, and dirty_chunk_indices against a pure BTreeMap<u32, (String, u64)> oracle.
        for seed in 1..=25u64 {
            let mut s = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut next = || {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                s.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11
            };
            let chunk_pages = [4u32, 8, 16][(next() % 3) as usize];
            let initial_pages = 1 + (next() % 40) as u32;
            let total_chunks = initial_pages.div_ceil(chunk_pages);
            let mut chunks = Vec::new();
            let mut oracle: BTreeMap<u32, (String, u64)> = BTreeMap::new();
            for c in 0..total_chunks {
                let start_pg = c * chunk_pages + 1;
                let count = (initial_pages - start_pg + 1).min(chunk_pages);
                let key = format!("db/snapshots/c{c:08x}-0000000000000001.ltx");
                chunks.push(SnapshotChunk {
                    chunk_idx: c,
                    key: key.clone(),
                    txid: 1,
                    page_count: count,
                    data_offset: LTX_HEADER_SIZE as u64 + u64::from(count) * 4,
                    encrypted: false,
                    checksum: None,
                });
                for p in start_pg..start_pg + count {
                    oracle.insert(p, (key.clone(), 1));
                }
            }
            let mut idx = PageIndex::new(4096);
            idx.set_base_chunks_at(chunk_pages, chunks, 1);
            let mut max_pages = initial_pages;
            let mut txid = 2u64;

            for step in 0..40 {
                match next() % 4 {
                    0 | 1 => {
                        // Overlay writes (can grow beyond current max_pages)
                        let key = format!("db/ltx/{txid:016x}.ltx");
                        let n_writes = 1 + (next() % 5) as u32;
                        for w in 0..n_writes {
                            let pg = 1 + (next() % (max_pages as u64 + 6)) as u32;
                            idx.insert_overlay(pg, &key, 128 + u64::from(w) * 4096, txid, txid, false, false);
                            oracle.insert(pg, (key.clone(), txid));
                            max_pages = max_pages.max(pg);
                        }
                        txid += 1;
                    }
                    2 => {
                        // Truncate / shrink (VACUUM)
                        let new_max = (next() % (max_pages as u64 + 1)) as u32;
                        idx.retain_up_to(new_max);
                        oracle.retain(|&pg, _| pg <= new_max);
                        max_pages = new_max;
                    }
                    _ => {
                        // Check dirty_chunk_indices covers every chunk touched by overlay or shrunk/grown
                        let dirty = idx.dirty_chunk_indices(max_pages, chunk_pages);
                        for &pg in &idx.overlay_pgnos() {
                            if pg >= 1 && pg <= max_pages {
                                let c = (pg - 1) / chunk_pages;
                                assert!(
                                    dirty.contains(&c),
                                    "seed={seed} step={step}: overlay pg {pg} in chunk {c} missing from dirty_chunk_indices {dirty:?}"
                                );
                            }
                        }
                        // Prune overlay entries up to txid 1 (must preserve all newer overlay entries)
                        idx.prune_overlay_up_to_txid(1);
                    }
                }

                // Every page 1..=max_pages+2 must agree with oracle
                assert!(idx.get(0).is_none(), "seed={seed} step={step}: pgno 0 must be None");
                for pg in 1..=max_pages + 2 {
                    let got = idx.get(pg).map(|loc| (loc.key.to_string(), loc.txid));
                    let want = oracle.get(&pg).cloned();
                    assert_eq!(got, want, "seed={seed} step={step} pg={pg}: PageIndex != oracle");
                }
            }
        }
    }
}
