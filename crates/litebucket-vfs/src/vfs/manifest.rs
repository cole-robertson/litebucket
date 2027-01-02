//! Snapshot manifests, hot-page ranges, and virtual branch pin records.

use super::*;

/// Maximum number of coalesced `[start_pgno, count]` runs allowed in `SnapshotManifest::hot_page_ranges`.
pub const MAX_HOT_PAGE_RANGES: usize = 4_096;
/// Maximum total pages allowed in `SnapshotManifest::hot_page_ranges` (32,768 × 4 KB = 128 MiB).
pub const MAX_HOT_PAGES_TOTAL: u32 = 32_768;
/// Default cap on hotlist pages persisted during compaction (16,384 × 4 KB = 64 MiB).
pub const DEFAULT_HOTLIST_MAX_PAGES: usize = 16_384;
/// The cache of a database that shares none with others.
pub(super) const DEFAULT_CACHE_PAGES: usize = 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotManifest {
    pub snapshot_txid: u64,
    #[serde(default, deserialize_with = "crate::ops::names_in_json::one")]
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
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::ops::names_in_json::maybe")]
    pub boot_pack_key: Option<String>,
    /// Ancestor prefixes for instant 1-PUT virtual CoW branches (Neon-style branching).
    /// Chunks or boot packs under `{parent}/snapshots/` are immutable shared parent objects:
    /// reads fetch them with zero copies, compaction rewrites only dirty chunks under this
    /// branch's own prefix, and parent Phase 3 GC preserves any chunk pinned under
    /// `{parent}/branches/*.json`.
    #[serde(default, skip_serializing_if = "Vec::is_empty", deserialize_with = "crate::ops::names_in_json::many")]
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

/// The snapshot in the manifest, as somebody has seen it. The next look costs only a `304` if it's still the same one.
#[derive(Clone)]
pub(super) struct SeenSnapshot {
    pub(super) etag: String,
    pub(super) txid: u64,
    pub(super) last_ltx: Option<u64>,
}

impl SeenSnapshot {
    /// Looks again. Returns the whole manifest if it's another one. `seen` is `None` after that if there is none.
    pub(super) fn look(seen: &mut Option<Self>, s3: &dyn BlockingObjectStore, manifest_key: &str) -> Result<Option<SnapshotManifest>, VfsError> {
        let found = match seen.as_ref().filter(|seen| !seen.etag.is_empty()) {
            Some(seen) => s3.get_object_if_none_match(manifest_key, &seen.etag),
            None => s3.get_object(manifest_key).map(Some),
        };
        let obj = match found {
            Ok(Some(obj)) => obj,
            Ok(None) => return Ok(None),
            Err(S3Error::NotFound(_)) => {
                *seen = None;
                return Ok(None);
            }
            Err(e) => return Err(VfsError::S3(e)),
        };
        let manifest: SnapshotManifest = serde_json::from_slice(&obj.body).map_err(S3Error::Json)?;
        *seen = Some(Self { etag: obj.etag, txid: manifest.snapshot_txid, last_ltx: manifest.last_ltx });
        Ok(Some(manifest))
    }

    /// Whether this commit is the last one in here. Of the ones before it, a snapshot doesn't say whose they are.
    pub(super) fn ends_with(&self, txid: u64, tag: u64) -> bool {
        self.txid == txid && self.last_ltx == Some(tag)
    }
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

    /// Whether `commit` is in here, which went up in pieces. `new`: the ones that were uploaded for it. Only somebody who
    /// has read it can name one of those: part of the name is random. And the same pieces at the same txid are the
    /// same database, whoever has put them together.
    pub(super) fn has_pieces_of(&self, commit: &Self, new: &[String]) -> bool {
        let whole = |m: &Self| {
            let pieces: Vec<_> = m.chunks.iter().map(|c| (c.key.clone(), c.page_count)).collect();
            (m.snapshot_txid, m.page_size, m.commit_pages, pieces)
        };
        self.chunks.iter().any(|c| new.contains(&c.key)) || whole(self) == whole(commit)
    }

    /// Whether another process has written this chunk again since we did. Then cleanup deletes ours. A chunk that
    /// is newer than this manifest comes from a commit that brought its own. Chunks are listed in their order.
    pub(super) fn has_replaced(&self, chunk: &SnapshotChunk) -> bool {
        chunk.published_at() <= self.snapshot_txid
            && self.chunks.get(chunk.chunk_idx as usize).is_none_or(|live| live.key != chunk.key)
    }

    /// The same pages under the name that they have here.
    pub(super) fn same_chunk(&self, chunk: &SnapshotChunk) -> Option<&SnapshotChunk> {
        let content = |c: &SnapshotChunk| (c.chunk_idx, c.page_count, c.encrypted, c.checksum);
        chunk.checksum?;
        self.chunks.get(chunk.chunk_idx as usize).filter(|live| content(live) == content(chunk))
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
    #[serde(deserialize_with = "crate::ops::names_in_json::many")]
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

pub(super) fn is_safe_snapshot_object_key(key: &str, snapshots_prefix: &str) -> bool {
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

