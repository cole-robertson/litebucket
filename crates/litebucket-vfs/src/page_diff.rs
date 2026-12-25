//! Which pages differ between two open databases, without reading either one in full.
//!
//! `diff` and `merge` look only at the rows on these pages, so a page missing from the answer is a
//! change missing from a merge. Txids and frame lists can't carry that: txids repeat after a forced
//! push or a full clone, and compaction rolls frames up or collects them. A page is left out only
//! when one of these holds, whatever happened to the two histories:
//!
//! 1. Both sides read it from the same bytes: the same slot of one object, or of a frame that was
//!    copied whole.
//! 2. Its chunk was rewritten and the chunk checksums account for it. Each is the XOR of its pages'
//!    checksums, so once the pages known to have changed are taken out of both, the rest must
//!    cancel. Frame headers only suggest which pages to take out: a wrong list fails the sum.
//! 3. Both versions were read and are equal.

use super::*;

/// A chunk with more suspects than this is compared whole: 128 small reads cost more than 2 big ones.
const MAX_SUSPECTS_PER_CHUNK: usize = 64;
/// Pages compared by one worker at a time (4 MB a side with 4 KB pages).
const COMPARE_PAGES: usize = 1024;
/// How much of each side's changed pages is kept in memory for the reader that needs them next.
const MAX_LOADED_BYTES: usize = 16 * 1024 * 1024;

/// One database as SQLite reads it, copied out so no lock is held during S3 requests.
struct Side {
    s3: Arc<dyn BlockingObjectStore>,
    key: Option<EncryptionKey>,
    allow_plaintext_read: bool,
    page_size: usize,
    commit_pages: u32,
    /// Where each page is read from.
    head: PageIndex,
    /// The snapshot chunks alone, without the frames on top of them.
    chunks: PageIndex,
    object_tags: HashMap<Arc<str>, u64>,
}

pub(crate) type Pages = HashMap<u32, Vec<u8>>;

impl Side {
    fn new(db: &S3SqliteDb) -> Option<Self> {
        let g = db.state.inner.lock();
        if g.local.is_some() || g.has_staged() || !g.flushing_pages.is_empty() {
            return None;
        }
        let mut chunks = PageIndex::new(g.page_size);
        chunks.set_base_chunks_at(
            g.page_index.chunk_pages(),
            g.page_index.chunks().to_vec(),
            g.page_index.base_snapshot_txid(),
        );
        Some(Self {
            s3: Arc::clone(&g.s3),
            key: g.encryption_key.clone(),
            allow_plaintext_read: g.allow_plaintext_read,
            page_size: g.page_size,
            commit_pages: g.commit_pages,
            head: g.page_index.clone(),
            chunks,
            object_tags: g.object_tags.clone(),
        })
    }

    fn chunk(&self, idx: u32) -> Option<&SnapshotChunk> {
        self.chunks.chunks().get(idx as usize)
    }

    fn read(&self, span: &PullSpan) -> Result<Vec<(u32, Vec<u8>)>, VfsError> {
        let raw = self.s3.get_range(&span.key, span.fetch_start, span.fetch_end)?;
        span.pages
            .iter()
            .map(|(pg, loc)| {
                let from = (loc.start - span.fetch_start) as usize;
                let to = (loc.end - span.fetch_start) as usize;
                let stored = raw.get(from..=to).unwrap_or_default();
                let key = self.key.as_ref();
                let page = decode_stored_page(
                    stored,
                    self.page_size,
                    loc,
                    *pg,
                    key,
                    self.allow_plaintext_read,
                )?;
                Ok((*pg, page))
            })
            .collect()
    }
}

/// Whether two object keys hold the same bytes. The tag is the frame's CRC64 and timestamp, so it
/// also recognises a frame that `branch` copied, and tells apart two objects that reused a key.
fn same_object(a: &Side, a_key: &str, b: &Side, b_key: &str) -> bool {
    match (a.object_tags.get(a_key), b.object_tags.get(b_key)) {
        (Some(x), Some(y)) => x == y,
        _ => a_key == b_key,
    }
}

fn same_bytes(a: &Side, b: &Side, pg: u32) -> bool {
    match (a.head.get(pg), b.head.get(pg)) {
        (None, None) => true, // Never written: both read as zeros.
        (Some(x), Some(y)) => {
            x.start == y.start
                && x.encrypted == y.encrypted
                && same_object(a, &x.key, b, &y.key)
        }
        _ => false,
    }
}

/// The checksum of a chunk, unless a truncation left the index with only part of its pages.
fn whole_chunk_checksum(c: &SnapshotChunk) -> Option<u64> {
    let stored_pages = c.data_offset.checked_sub(LTX_HEADER_SIZE as u64)? / 4;
    (stored_pages == u64::from(c.page_count))
        .then_some(c.checksum)
        .flatten()
}

fn par_map<T: Sync, R: Send>(workers: usize, items: &[T], f: impl Fn(&T) -> R + Sync) -> Vec<R> {
    if workers <= 1 || items.len() <= 1 {
        return items.iter().map(f).collect();
    }
    let next = AtomicUsize::new(0);
    let out: Vec<Mutex<Option<R>>> = items.iter().map(|_| Mutex::new(None)).collect();
    std::thread::scope(|s| {
        for _ in 0..workers.min(items.len()) {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(item) = items.get(i) else { break };
                    *out[i].lock() = Some(f(item));
                }
            });
        }
    });
    out.into_iter()
        .map(|slot| slot.into_inner().expect("worker result"))
        .collect()
}

/// Read each list of pages from its side and index, all in parallel. Pages the index does not know
/// are absent from the result: they read as zeros.
fn read_lists(lists: &[(&Side, &PageIndex, &[u32])], workers: usize) -> Result<Vec<Pages>, VfsError> {
    let mut jobs: Vec<(usize, &Side, PullSpan)> = Vec::new();
    for (i, (side, index, pages)) in lists.iter().enumerate() {
        let (spans, _) = plan_parallel_pull_spans(index, pages.iter().copied());
        jobs.extend(spans.into_iter().map(|s| (i, *side, s)));
    }
    let mut out: Vec<Pages> = lists.iter().map(|_| Pages::new()).collect();
    let done = par_map(workers, &jobs, |(_, side, span)| side.read(span));
    for ((i, _, _), pages) in jobs.iter().zip(done) {
        out[*i].extend(pages?);
    }
    Ok(out)
}

/// A chunk whose two versions are different objects with different contents.
struct Rewritten {
    first: u32,
    last: u32,
    /// XOR of the two chunk checksums.
    sums: u64,
    /// Pages to take out of `sums`. What is left must be zero.
    suspects: BTreeSet<u32>,
}

pub(crate) struct Changed {
    pub pages: BTreeSet<u32>,
    /// Both versions of some of them, for a reader that would otherwise ask for them one by one.
    pub loaded: [Pages; 2],
}

/// Every page whose content differs between `a` and `b`, and possibly a few that don't. `suggest`
/// is asked for the pages that probably changed only when a rewritten chunk makes that useful.
/// `None` when the page sizes differ, or when so much differs that reading everything is as good.
pub(crate) fn differing_pages(
    a: &S3SqliteDb,
    b: &S3SqliteDb,
    suggest: impl FnOnce() -> BTreeSet<u32>,
) -> Result<Option<Changed>, VfsError> {
    let (Some(a), Some(b)) = (&Side::new(a), &Side::new(b)) else {
        return Ok(None);
    };
    if a.page_size != b.page_size {
        return Ok(None);
    }
    let parallel = a.s3.supports_parallel_io() && b.s3.supports_parallel_io();
    let shared = a.commit_pages.min(b.commit_pages);
    // Pages only one side has.
    let mut out: BTreeSet<u32> = (shared + 1..=a.commit_pages.max(b.commit_pages)).collect();

    let (pages_a, pages_b) = (a.head.chunk_pages(), b.head.chunk_pages());
    let aligned = pages_a == pages_b;
    let grid = if aligned && pages_a > 0 {
        pages_a
    } else {
        DEFAULT_SNAPSHOT_CHUNK_PAGES
    };
    let (frames_a, frames_b) = (a.head.overlay_pgnos(), b.head.overlay_pgnos());
    let in_frames: BTreeSet<u32> = frames_a.union(&frames_b).copied().collect();

    let mut rewritten: Vec<Rewritten> = Vec::new();
    let mut unknown: Vec<(u32, u32)> = Vec::new();
    for idx in 0..shared.div_ceil(grid) {
        let first = idx * grid + 1;
        let last = (idx * grid).saturating_add(grid).min(shared);
        let chunks = match (a.chunk(idx), b.chunk(idx)) {
            _ if !aligned => None,
            (None, None) => Some(None),
            (Some(x), Some(y))
                if x.page_count == y.page_count
                    && x.data_offset == y.data_offset
                    && same_object(a, &x.key, b, &y.key) =>
            {
                Some(None)
            }
            (Some(x), Some(y)) => whole_chunk_checksum(x)
                .zip(whole_chunk_checksum(y))
                .map(|(sx, sy)| (sx != sy || x.page_count != y.page_count).then_some((x, y, sx ^ sy))),
            _ => None,
        };
        match chunks {
            None => unknown.push((first, last)),
            Some(Some((x, y, sums))) => {
                // The last chunk grows with the database: its new pages are on one side only.
                let (short, long) = (x.page_count.min(y.page_count), x.page_count.max(y.page_count));
                rewritten.push(Rewritten {
                    first,
                    last,
                    sums,
                    suspects: (first + short..first + long).collect(),
                });
            }
            // Equal chunks: only frames on top of them can make a difference.
            Some(None) => {
                let frames = in_frames.range(first..=last).copied();
                out.extend(frames.filter(|&pg| !same_bytes(a, b, pg)));
            }
        }
    }

    if !rewritten.is_empty() {
        let suggested = suggest();
        for c in &mut rewritten {
            c.suspects.extend(in_frames.range(c.first..=c.last));
            c.suspects.extend(suggested.range(c.first..=c.last));
        }
        let (provable, crowded): (Vec<_>, Vec<_>) = rewritten
            .into_iter()
            .partition(|c| c.suspects.len() <= MAX_SUSPECTS_PER_CHUNK);
        unknown.extend(crowded.iter().map(|c| (c.first, c.last)));
        let zeros = vec![0u8; a.page_size];
        for batch in provable.chunks(32) {
            let suspects: Vec<u32> = batch.iter().flat_map(|c| &c.suspects).copied().collect();
            // Those that a frame replaced since: the chunk holds an older version.
            let framed = |own: &BTreeSet<u32>| -> Vec<u32> {
                suspects.iter().copied().filter(|pg| own.contains(pg)).collect()
            };
            let (framed_a, framed_b) = (framed(&frames_a), framed(&frames_b));
            let lists = [
                (a, &a.chunks, &suspects[..]),
                (b, &b.chunks, &suspects[..]),
                (a, &a.head, &framed_a[..]),
                (b, &b.head, &framed_b[..]),
            ];
            let got = read_lists(&lists, if parallel { 16 } else { 1 })?;
            let in_chunk = |side: usize, pg: u32| got[side].get(&pg);
            let current = |side: usize, pg: u32| {
                got[side + 2].get(&pg).or(in_chunk(side, pg)).unwrap_or(&zeros)
            };
            for c in batch {
                let rest = c.suspects.iter().fold(c.sums, |sum, &pg| {
                    (0..2)
                        .filter_map(|side| in_chunk(side, pg))
                        .fold(sum, |sum, page| sum ^ page_checksum(pg, page))
                });
                if rest == 0 {
                    let differs = |pg: &u32| current(0, *pg) != current(1, *pg);
                    out.extend(c.suspects.iter().copied().filter(differs));
                } else {
                    unknown.push((c.first, c.last));
                }
            }
        }
    }

    // Read what nothing above could settle, until it is clear that most of the database differs.
    let to_read: Vec<u32> = unknown
        .iter()
        .flat_map(|&(first, last)| first..=last)
        .filter(|&pg| !same_bytes(a, b, pg))
        .collect();
    let units: Vec<&[u32]> = to_read.chunks(COMPARE_PAGES).collect();
    let too_many = (shared as usize / 2).max(COMPARE_PAGES);
    let found = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let mut loaded = [Pages::new(), Pages::new()];
    let compared = par_map(if parallel { 8 } else { 1 }, &units, |pages| {
        if failed.load(Ordering::Relaxed) || found.load(Ordering::Relaxed) > too_many {
            return Ok(Default::default());
        }
        let mut got = read_lists(&[(a, &a.head, pages), (b, &b.head, pages)], 1)
            .inspect_err(|_| failed.store(true, Ordering::Relaxed))?;
        let differ: Vec<u32> = pages
            .iter()
            .copied()
            .filter(|pg| got[0].get(pg) != got[1].get(pg))
            .collect();
        let before = found.fetch_add(differ.len(), Ordering::Relaxed);
        let keep = (before + differ.len()) * a.page_size <= MAX_LOADED_BYTES;
        let mut kept = |side: usize| -> Vec<(u32, Vec<u8>)> {
            let pages = differ.iter().filter(|_| keep);
            pages.filter_map(|pg| got[side].remove_entry(pg)).collect()
        };
        let both = [kept(0), kept(1)];
        Ok::<_, VfsError>((differ, both))
    });
    for unit in compared {
        let (pages, [in_a, in_b]) = unit?;
        out.extend(pages);
        loaded[0].extend(in_a);
        loaded[1].extend(in_b);
    }
    Ok((found.into_inner() <= too_many).then_some(Changed { pages: out, loaded }))
}

/// Loads the changed pages that are not loaded yet, all together. A few are left alone: reading
/// those through the cache also serves the rows on them. `None` when there are so many that reading
/// both databases from end to end is faster.
pub(crate) fn preload(
    a: &S3SqliteDb,
    b: &S3SqliteDb,
    mut changed: Changed,
) -> Result<Option<Changed>, VfsError> {
    const FEW: usize = 64;
    let (Some(a), Some(b)) = (&Side::new(a), &Side::new(b)) else {
        return Ok(None);
    };
    let n = changed.pages.len();
    if n <= FEW {
        return Ok(Some(changed));
    }
    if n * a.page_size <= MAX_LOADED_BYTES {
        let [in_a, in_b] = &mut changed.loaded;
        let missing = |have: &Pages| -> Vec<u32> {
            changed.pages.iter().copied().filter(|pg| !have.contains_key(pg)).collect()
        };
        let (for_a, for_b) = (missing(in_a), missing(in_b));
        let parallel = a.s3.supports_parallel_io() && b.s3.supports_parallel_io();
        let lists = [(a, &a.head, &for_a[..]), (b, &b.head, &for_b[..])];
        let got = read_lists(&lists, if parallel { 16 } else { 1 })?;
        for (have, more) in [in_a, in_b].into_iter().zip(got) {
            have.extend(more);
        }
        return Ok(Some(changed));
    }
    // One request a page and side, against three databases read with the default read-ahead.
    let one_by_one = n as u64 * 2;
    let everything = u64::from(a.commit_pages.max(b.commit_pages)) * 3 / 256;
    Ok((one_by_one < everything).then_some(changed))
}

#[cfg(test)]
#[path = "page_diff_tests.rs"]
mod tests;
